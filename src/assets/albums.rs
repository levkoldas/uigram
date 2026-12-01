//! Album access to immutable snapshots and the shared upload cache.
use super::*;
use crate::album::{self, Command, Outcome, Transport as AlbumAdapter};

pub struct AlbumTransport {
    media: AssetTransport,
    inner: Arc<dyn AlbumAdapter>,
}

// The projection changes only the item media Arcs. Preserve the original
// captions, routing and operation ID without cloning the command again.
fn restore_media(mapped: &mut Command, original: &Command) {
    for (item, original) in mapped.items.iter_mut().zip(&original.items) {
        if !Arc::ptr_eq(&item.media, &original.media) {
            item.media = Arc::clone(&original.media);
        }
    }
}

impl AlbumTransport {
    pub fn new<T: Transport + AlbumAdapter>(inner: Arc<T>, assets: Arc<Assets>) -> Self {
        Self {
            media: AssetTransport::new(inner.clone(), assets),
            inner,
        }
    }
    pub fn with_upload_cache(mut self, uploads: Arc<UploadCache>) -> Self {
        self.media = self.media.with_upload_cache(uploads);
        self
    }
    pub fn upload_cache(&self) -> &Arc<UploadCache> {
        self.media.upload_cache()
    }

    async fn freeze_items(&self, command: &mut Command) -> Result<()> {
        let budget = self.media.budget_media(self.bot(), command.media_items())?;
        let mut remaining = self.media.remaining_file_bytes(budget);
        for item in &mut command.items {
            if needs_freezing(&item.media) {
                self.media
                    .freeze_media(Arc::make_mut(&mut item.media), &mut remaining)
                    .await?;
            }
        }
        Ok(())
    }

    async fn dispatch<'a>(
        &'a self,
        mapped: &mut Command,
        bindings: &mut [Vec<Binding<'a>>],
    ) -> Result<DispatchAssets<'a>> {
        let mut dispatch = self
            .media
            .dispatch_assets(bindings.iter().flatten().map(|binding| binding.key.clone()))
            .await;
        for (item, item_bindings) in mapped.items.iter_mut().zip(bindings) {
            self.media
                .apply_cached_sources(item_bindings, true, |binding, cached| {
                    binding.apply_cached(Arc::make_mut(&mut item.media), cached);
                    Ok(())
                })
                .await?;
        }
        // A slow cache lookup for a later item must not hold spool admission.
        for item in &mut mapped.items {
            if contains_stored(&item.media) {
                dispatch
                    .materialization
                    .replace_media_sources(Arc::make_mut(&mut item.media))
                    .await?;
            }
        }
        mapped.validate(self.bot(), self.protocol())?;
        Ok(dispatch)
    }
}
#[async_trait]
impl AlbumAdapter for AlbumTransport {
    fn bot(&self) -> BotId {
        self.inner.bot()
    }
    fn protocol(&self) -> Protocol {
        self.inner.protocol()
    }
    async fn prepare(&self, mut command: Command, cancel: &CancellationToken) -> Result<Command> {
        command.validate(self.bot(), self.protocol())?;
        const CANCELLED: &str = "album snapshot cancelled before dispatch";
        cancellable_preparation(cancel, self.freeze_items(&mut command), CANCELLED).await?;
        let mut command =
            cancellable_preparation(cancel, self.inner.prepare(command, cancel), CANCELLED).await?;
        command.validate(self.bot(), self.protocol())?;
        let work = async {
            // The adapter hook can introduce new media. Recheck the entire
            // returned command against the asset budget before freezing it.
            self.freeze_items(&mut command).await?;
            command.validate_durable()?;
            Ok(command)
        };
        cancellable_preparation(cancel, work, CANCELLED).await
    }
    async fn send(&self, command: &Command, cancel: &CancellationToken) -> Result<Outcome> {
        command.validate(self.bot(), self.protocol())?;
        crate::transport::reject_local_files(command.media_items())?;
        let budget = self.media.budget_media(self.bot(), command.media_items())?;
        const CANCELLED: &str = "album materialization cancelled before dispatch";
        if cancel.is_cancelled() {
            return Err(TransportError::Retryable(CANCELLED.into()));
        }
        if !budget.has_stored {
            let outcome = self.inner.send(command, cancel).await?;
            if outcome.command != *command {
                return Err(album::uncertain());
            }
            outcome.validate_evidence()?;
            return Ok(outcome);
        }
        let mut bindings: Vec<_> = command
            .media_items()
            .map(|media| {
                self.media.bind_media(
                    &command.scope,
                    std::iter::once((MediaPosition::Single, media)),
                )
            })
            .collect();
        let mut mapped = command.clone();
        let mut dispatch =
            cancellable_preparation(cancel, self.dispatch(&mut mapped, &mut bindings), CANCELLED)
                .await?;
        let mut outcome = match self.inner.send(&mapped, cancel).await {
            Err(error) if self.media.reject_cached(bindings.iter().flatten(), &error) => {
                drop(dispatch);
                restore_media(&mut mapped, command);
                dispatch = cancellable_preparation(
                    cancel,
                    self.dispatch(&mut mapped, &mut bindings),
                    "album fallback cancelled after definite rejection",
                )
                .await?;
                self.inner
                    .send(&mapped, cancel)
                    .await
                    .inspect_err(|error| {
                        self.media.reject_cached(bindings.iter().flatten(), error);
                    })?
            }
            other => other?,
        };
        if outcome.command != mapped {
            return Err(album::uncertain());
        }
        // Wire sources are transient. Durable evidence always names the original
        // immutable snapshots, including partial native results.
        restore_media(&mut mapped, command);
        outcome.command = mapped;
        outcome.validate_evidence()?;
        for delivery in &outcome.deliveries {
            if let Some(index) = delivery
                .item
                .as_ref()
                .and_then(|key| command.items.iter().position(|i| i.key == *key))
            {
                self.media.remember(&bindings[index], &delivery.media);
            }
        }
        drop(dispatch);
        Ok(outcome)
    }
}
