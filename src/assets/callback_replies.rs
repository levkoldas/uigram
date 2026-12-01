//! Immutable callback-reply uploads with the shared spool and reuse cache.
use super::*;
use crate::{
    callback_reply::{self, Command, Outcome},
    operation,
};

pub struct CallbackReplyTransport {
    media: AssetTransport,
    inner: Arc<dyn operation::Transport<Command>>,
}

// Materialization changes only attachment media, not the callback query,
// caption, keyboard, or (potentially large) rich block tree.
fn restore_media(mapped: &mut Command, original: &Command) {
    match (&mut mapped.message.content, &original.message.content) {
        (
            Content::Media { media, .. },
            Content::Media {
                media: original, ..
            },
        ) => {
            *media = Arc::clone(original);
        }
        (Content::Rich(rich), Content::Rich(original)) => {
            *rich = Arc::clone(original);
        }
        _ => unreachable!("stored callback replies are media or rich messages"),
    }
}

impl CallbackReplyTransport {
    pub fn new<T: Transport + operation::Transport<Command>>(
        inner: Arc<T>,
        assets: Arc<Assets>,
    ) -> Self {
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
    /// Freeze local bytes/files before the immutable command enters its journal.
    /// Store the returned command, including its asset references, for replay.
    pub async fn prepare(
        &self,
        mut command: Command,
        cancel: &CancellationToken,
    ) -> Result<Command> {
        command.validate(self.inner.bot(), self.inner.protocol())?;
        let work = async {
            let budget = self
                .media
                .budget(self.inner.bot(), std::iter::once(&command.message))?;
            let mut remaining = self.media.remaining_file_bytes(budget);
            self.media
                .freeze(&mut command.message, &mut remaining)
                .await?;
            command.validate_durable()?;
            Ok(command)
        };
        cancellable_preparation(cancel, work, "callback reply snapshot cancelled").await
    }

    async fn dispatch<'a>(
        &'a self,
        mapped: &mut Command,
        bindings: &mut [Binding<'a>],
    ) -> Result<DispatchAssets<'a>> {
        let dispatch = self
            .media
            .dispatch_message(&mut mapped.message, bindings)
            .await?;
        mapped.validate(self.inner.bot(), self.inner.protocol())?;
        Ok(dispatch)
    }
}
#[async_trait]
impl operation::Transport<Command> for CallbackReplyTransport {
    fn bot(&self) -> BotId {
        self.inner.bot()
    }
    fn protocol(&self) -> Protocol {
        self.inner.protocol()
    }
    async fn execute(&self, command: &Command, cancel: &CancellationToken) -> Result<Outcome> {
        command.validate(self.inner.bot(), self.inner.protocol())?;
        crate::transport::reject_local_files(command.message.content.media_items())?;
        let budget = self
            .media
            .budget(self.inner.bot(), std::iter::once(&command.message))?;
        const CANCELLED: &str = "callback reply materialization cancelled";
        if cancel.is_cancelled() {
            return Err(TransportError::Retryable(CANCELLED.into()));
        }
        if !budget.has_stored {
            let outcome = self.inner.execute(command, cancel).await?;
            if outcome.command != *command {
                return Err(callback_reply::uncertain());
            }
            outcome.validate_evidence()?;
            return Ok(outcome);
        }
        let mut bindings = self.media.bindings(&command.query.scope, &command.message);
        let mut mapped = command.clone();
        let mut dispatch =
            cancellable_preparation(cancel, self.dispatch(&mut mapped, &mut bindings), CANCELLED)
                .await?;
        let mut outcome = match self.inner.execute(&mapped, cancel).await {
            Err(error) if self.media.reject_cached(bindings.iter(), &error) => {
                drop(dispatch);
                restore_media_projection(&mut mapped.message, &command.message);
                dispatch = cancellable_preparation(
                    cancel,
                    self.dispatch(&mut mapped, &mut bindings),
                    "callback reply fallback cancelled after rejection",
                )
                .await?;
                self.inner
                    .execute(&mapped, cancel)
                    .await
                    .inspect_err(|error| {
                        self.media.reject_cached(bindings.iter(), error);
                    })?
            }
            result => result?,
        };
        if outcome.command != mapped {
            return Err(callback_reply::uncertain());
        }
        restore_media(&mut mapped, command);
        outcome.command = mapped;
        outcome.validate_evidence()?;
        self.media.remember(&bindings, &outcome.media);
        drop(dispatch);
        Ok(outcome)
    }
}
