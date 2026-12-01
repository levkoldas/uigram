//! Bounded latest-value screen streaming with monotonic revisions and generation fencing.
use std::{sync::Mutex, time::Duration};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::{sync::watch, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::{
    engine::{Engine, EngineError},
    inbox::EventFence,
    model::{BoundedFrame, Scope, Screen},
    time::sleep_after,
};

#[derive(Debug, Clone)]
pub struct Config {
    /// Minimum time from settling a nonfinal frame to selecting the next.
    pub min_interval: Duration,
    /// Maximum MessagePack bytes of a screen, including after frame building.
    pub max_screen_bytes: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            min_interval: Duration::from_millis(300),
            max_screen_bytes: 256 * 1024,
        }
    }
}

#[derive(Debug, Error)]
pub enum StreamError {
    #[error(transparent)]
    Engine(#[from] EngineError),
    #[error("invalid stream update: {0}")]
    Invalid(String),
    #[error("stream revisions must strictly increase")]
    StaleRevision,
    #[error("stream is closed or finalized")]
    Closed,
    #[error("stream cancelled; unfinished rendering remains journaled")]
    Cancelled,
    #[error("all publishers were dropped without a final update")]
    Incomplete,
}

#[derive(Debug)]
struct Frame {
    revision: u64,
    // Keep the revision and final flag after taking the screen so publishers
    // still reject stale revisions and updates after finalization.
    screen: Mutex<Option<BoundedFrame>>,
    final_update: bool,
}

impl Frame {
    fn take_screen(&self) -> Option<BoundedFrame> {
        self.screen.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}

/// Cloneable producer. Publishing acknowledges bounded acceptance, not delivery.
/// Await Worker::run for confirmation of the final screen.
#[derive(Clone)]
pub struct Publisher {
    sender: watch::Sender<Option<Frame>>,
    max_bytes: usize,
    cancel: CancellationToken,
}

impl Publisher {
    pub fn update(&self, revision: u64, screen: Screen) -> Result<(), StreamError> {
        self.publish(revision, screen, false)
    }
    pub fn finish(&self, revision: u64, screen: Screen) -> Result<(), StreamError> {
        self.publish(revision, screen, true)
    }
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    /// Pass this stream's cancellation token to the producer's model or search request.
    /// Worker completion, failure, or drop cancels it without cancelling the parent.
    pub fn cancellation(&self) -> CancellationToken {
        self.cancel.clone()
    }

    fn check_revision(&self, latest: Option<&Frame>, revision: u64) -> Result<(), StreamError> {
        if self.cancel.is_cancelled()
            || self.sender.is_closed()
            || latest.is_some_and(|frame| frame.final_update)
        {
            return Err(StreamError::Closed);
        }
        if latest.is_some_and(|frame| frame.revision >= revision) {
            return Err(StreamError::StaleRevision);
        }
        Ok(())
    }

    fn publish(
        &self,
        revision: u64,
        screen: Screen,
        final_update: bool,
    ) -> Result<(), StreamError> {
        // Release the read guard before validating or dropping any screen.
        let eligibility = {
            let latest = self.sender.borrow();
            self.check_revision(latest.as_ref(), revision)
        };
        eligibility?;
        if revision == u64::MAX && !final_update {
            return Err(StreamError::Invalid(
                "maximum revision must be final".into(),
            ));
        }
        let screen = BoundedFrame::new(screen, self.max_bytes).map_err(StreamError::Invalid)?;
        let mut proposed = Some(Frame {
            revision,
            screen: Mutex::new(Some(screen)),
            final_update,
        });
        let mut result = Ok(());
        self.sender.send_if_modified(|latest| {
            // Another publisher may have advanced or finalized during validation.
            if let Err(error) = self.check_revision(latest.as_ref(), revision) {
                result = Err(error);
                return false;
            }
            // Drop the superseded payload after the channel releases its lock.
            std::mem::swap(latest, &mut proposed);
            true
        });
        result
    }
}

type FrameBuilder = dyn FnMut(&Scope, u64, &mut Screen) -> Result<(), StreamError> + Send + 'static;

// One checkpoint belongs to one durable inbox occurrence. A retry never
// regenerates the screen or creates a replacement outbox for this revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Checkpoint {
    pub(crate) generation: u64,
    starting_generation: u64,
    revision: u64,
    rendered_frames: u64,
    final_update: bool,
}

pub(crate) struct FrameWrite {
    pub(crate) previous: Option<Checkpoint>,
    pub(crate) next: Checkpoint,
}

#[derive(Clone, Copy)]
struct EventStream {
    fence: EventFence,
    checkpoint: Option<Checkpoint>,
}

pub struct Worker {
    engine: Engine,
    scope: Scope,
    generation: u64,
    min_interval: Duration,
    receiver: watch::Receiver<Option<Frame>>,
    cancel: CancellationToken,
    event: Option<EventStream>,
    frame_builder: Option<Box<FrameBuilder>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub final_revision: u64,
    pub generation: u64,
    /// Rendered frames, including identical screens which need no API call.
    pub rendered_frames: u64,
}

impl Checkpoint {
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    pub(crate) const DURABLE_BYTES: usize = 1 + 4 * size_of::<u64>();

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    pub(crate) fn durable_fields(self) -> [u8; Self::DURABLE_BYTES] {
        let mut bytes = [u8::from(self.final_update); Self::DURABLE_BYTES];
        for (out, value) in bytes[1..].as_chunks_mut::<8>().0.iter_mut().zip([
            self.generation,
            self.starting_generation,
            self.revision,
            self.rendered_frames,
        ]) {
            *out = value.to_le_bytes();
        }
        bytes
    }

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    pub(crate) fn from_durable_fields(bytes: &[u8; Self::DURABLE_BYTES]) -> Option<Self> {
        let final_update = match bytes[0] {
            0 => false,
            1 => true,
            _ => return None,
        };
        let fields: &[[u8; 8]; 4] = bytes[1..]
            .as_chunks::<8>()
            .0
            .try_into()
            .expect("checkpoint width");
        let [generation, starting_generation, revision, rendered_frames] =
            fields.map(u64::from_le_bytes);
        let checkpoint = Self {
            generation,
            starting_generation,
            revision,
            rendered_frames,
            final_update,
        };
        checkpoint.is_valid().then_some(checkpoint)
    }

    pub(crate) fn is_valid(self) -> bool {
        // Revisions may start at zero and skip values. Each committed frame
        // advances the render generation at most once.
        self.rendered_frames != 0
            && self.rendered_frames - 1 <= self.revision
            && self
                .generation
                .checked_sub(self.starting_generation)
                .is_some_and(|advance| advance <= self.rendered_frames)
    }

    fn report(self) -> Report {
        Report {
            final_revision: self.revision,
            generation: self.generation,
            rendered_frames: self.rendered_frames,
        }
    }
}

/// Open a standalone stream. No task is spawned. The first frame is immediate;
/// later frames are coalesced at the configured interval, including the final
/// frame. Use [`channel_for_event`] to stream from a runtime handler.
/// Dropping all publishers without a final frame discards any unselected
/// partial frame; rendering already in progress is still settled normally.
pub fn channel(
    engine: Engine,
    scope: Scope,
    generation: u64,
    config: Config,
    cancel: &CancellationToken,
) -> Result<(Publisher, Worker), StreamError> {
    scope
        .validate()
        .map_err(|e| StreamError::Invalid(e.to_string()))?;
    if config.min_interval.is_zero() || config.max_screen_bytes == 0 {
        return Err(StreamError::Invalid(
            "positive interval and screen bound required".into(),
        ));
    }
    let (sender, receiver) = watch::channel(None);
    let cancel = cancel.child_token();
    Ok((
        Publisher {
            sender,
            max_bytes: config.max_screen_bytes,
            cancel: cancel.clone(),
        },
        Worker {
            engine,
            scope,
            generation,
            min_interval: config.min_interval,
            receiver,
            cancel,
            event: None,
            frame_builder: None,
        },
    ))
}

/// Open a resumable stream in the claimed event's scope with its cancellation
/// token as parent. On retry, pass the original starting generation or the
/// last committed frame's generation, and keep producer revisions consistent.
pub fn channel_for_event(
    engine: Engine,
    context: &crate::runtime::Context,
    generation: u64,
    config: Config,
) -> Result<(Publisher, Worker), StreamError> {
    let checkpoint = context.stream_frame;
    if checkpoint.is_some_and(|saved| {
        generation != saved.starting_generation && generation != saved.generation
    }) {
        return Err(StreamError::Invalid(
            "stream retry must use its starting or last committed generation".into(),
        ));
    }
    let (publisher, mut worker) = channel(
        engine,
        context.envelope.scope.clone(),
        generation,
        config,
        &context.cancel,
    )?;
    worker.event = Some(EventStream {
        fence: context.fence,
        checkpoint,
    });
    Ok((publisher, worker))
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Exclude new publications before releasing any buffered payload.
        self.cancel.cancel();
        let pending = self.receiver.borrow().as_ref().and_then(Frame::take_screen);
        drop(pending);
    }
}

impl Worker {
    /// Decorate each selected frame with its candidate committed generation.
    /// Replaces any previous builder. The builder runs outside locks and must
    /// only mutate the screen; even a selected frame can later be rejected.
    /// A newer revision does not displace a successfully decorated frame.
    pub fn with_frame_builder(
        mut self,
        build: impl FnMut(&Scope, u64, &mut Screen) -> Result<(), StreamError> + Send + 'static,
    ) -> Self {
        self.frame_builder = Some(Box::new(build));
        self
    }

    pub async fn run(mut self) -> Result<Report, StreamError> {
        if self.cancel.is_cancelled() {
            return Err(StreamError::Cancelled);
        }
        let mut rendered_frames = 0u64;
        let mut last_settled = None;
        let starting_generation = if let Some(EventStream {
            fence,
            checkpoint: Some(saved),
        }) = self.event
        {
            self.engine
                .resume_stream_frame(&self.scope, fence, saved, &self.cancel)
                .await
                .map_err(render_error)?;
            if self.cancel.is_cancelled() {
                return Err(StreamError::Cancelled);
            }
            if saved.final_update {
                return Ok(saved.report());
            }
            self.generation = saved.generation;
            rendered_frames = saved.rendered_frames;
            last_settled = Some(Instant::now());
            saved.starting_generation
        } else {
            self.generation
        };
        loop {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(StreamError::Cancelled),
                changed = self.receiver.changed() => changed.map_err(|_| StreamError::Incomplete)?,
            }
            if let Some(started) = last_settled.take() {
                tokio::select! {
                    biased;
                    _ = self.cancel.cancelled() => return Err(StreamError::Cancelled),
                    _ = sleep_after(started, self.min_interval) => {},
                    _ = wait_for_abandonment(&mut self.receiver) => return Err(StreamError::Incomplete),
                }
            }
            // Never interrupt a send merely because more tokens arrived. At most
            // one frame is in flight and one latest frame is buffered. The engine
            // owns transport retries and uncertainty recovery.
            // A final published before closure remains visible in the watch slot.
            let closed = self.receiver.is_closed();
            let (revision, final_update, mut screen) = {
                let latest = self.receiver.borrow_and_update();
                let frame = latest
                    .as_ref()
                    .expect("changed watch value contains a frame");
                if self.cancel.is_cancelled() {
                    return Err(StreamError::Cancelled);
                }
                if !frame.final_update && closed {
                    return Err(StreamError::Incomplete);
                }
                let screen = frame
                    .take_screen()
                    .expect("unseen frame has not been rendered");
                (frame.revision, frame.final_update, screen)
            };
            if self
                .event
                .and_then(|event| event.checkpoint)
                .is_some_and(|saved| revision <= saved.revision)
            {
                if final_update {
                    return Err(StreamError::StaleRevision);
                }
                continue;
            }
            if let Some(build) = &mut self.frame_builder {
                let generation = self
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| StreamError::Invalid("stream generation exhausted".into()))?;
                let (mut edited, limit) = screen.into_parts();
                let built = build(&self.scope, generation, &mut edited);
                if self.cancel.is_cancelled() {
                    return Err(StreamError::Cancelled);
                }
                let built = built
                    .and_then(|()| BoundedFrame::new(edited, limit).map_err(StreamError::Invalid));
                screen = match built {
                    Ok(screen) => screen,
                    Err(_) if !final_update && self.receiver.borrow().has_changed() => {
                        // A newer frame can replace a rejected partial, even
                        // if its publisher has closed.
                        tokio::task::consume_budget().await;
                        continue;
                    }
                    Err(error) => return Err(error),
                };
            }
            if self.cancel.is_cancelled() {
                return Err(StreamError::Cancelled);
            }
            rendered_frames = rendered_frames
                .checked_add(1)
                .ok_or_else(|| StreamError::Invalid("frame counter exhausted".into()))?;
            let mut next = Checkpoint {
                generation: self.generation,
                starting_generation,
                revision,
                rendered_frames,
                final_update,
            };
            let generation = self
                .engine
                .transition_stream_frame(
                    &self.scope,
                    screen,
                    self.generation,
                    self.frame_builder.is_some(),
                    self.event.map(|event| {
                        (
                            event.fence,
                            FrameWrite {
                                previous: event.checkpoint,
                                next,
                            },
                        )
                    }),
                    &self.cancel,
                )
                .await
                .map_err(render_error)?;
            if self.cancel.is_cancelled() {
                return Err(StreamError::Cancelled);
            }
            self.generation = generation;
            next.generation = generation;
            if let Some(event) = &mut self.event {
                event.checkpoint = Some(next);
            }
            if final_update {
                return Ok(next.report());
            }
            last_settled = Some(Instant::now());
        }
    }
}

async fn wait_for_abandonment(receiver: &mut watch::Receiver<Option<Frame>>) {
    loop {
        // A staged final survives closure but still respects the interval.
        if receiver
            .borrow_and_update()
            .as_ref()
            .is_some_and(|frame| frame.final_update)
        {
            return std::future::pending().await;
        }
        // Observe closure without spinning on continuous partial updates.
        if receiver.changed().await.is_err() {
            return;
        }
    }
}

fn render_error(error: EngineError) -> StreamError {
    match error {
        EngineError::Cancelled => StreamError::Cancelled,
        error => error.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        model::{BotId, Content, Media, MediaKind, MediaSource, Message, UserId},
        simulation::SimulatedTransport,
        store::MemoryStore,
        text::Text,
    };
    use std::sync::Arc;

    fn document(size: usize) -> Screen {
        let mut message = Message::text("document", "");
        message.content = Content::Media {
            media: Arc::new(Media {
                kind: MediaKind::Document,
                source: MediaSource::Bytes {
                    data: vec![0xff; size].into(),
                    filename: "payload.bin".into(),
                },
                mime_type: "application/octet-stream".into(),
                filename: None,
                duration_seconds: None,
                width: None,
                height: None,
                performer: None,
                title: None,
                spoiler: false,
                options: Default::default(),
                live_photo_video: None,
            }),
            caption: Text::default(),
            caption_above: false,
        };
        Screen::new("attachment", [message])
    }

    #[tokio::test]
    async fn binary_budget_applies_to_published_and_built_screens() {
        const BYTES: usize = 4096;
        let exact = document(BYTES);
        let mut reference = Vec::new();
        let limit = crate::codec::binary::append(&exact, &mut reference, usize::MAX).unwrap();
        let transport = Arc::new(SimulatedTransport::default());
        let engine = Engine::new(Arc::new(MemoryStore::default()), transport.clone());
        let scope = Scope::private(BotId(1), UserId(2));
        let cancel = CancellationToken::new();
        let open = || {
            channel(
                engine.clone(),
                scope.clone(),
                0,
                Config {
                    max_screen_bytes: limit,
                    ..Default::default()
                },
                &cancel,
            )
            .unwrap()
        };

        let (publisher, worker) = open();
        assert!(matches!(
            publisher.finish(1, document(BYTES + 1)),
            Err(StreamError::Invalid(_))
        ));
        publisher.finish(1, exact.clone()).unwrap();
        drop(publisher);
        let rejected = worker
            .with_frame_builder(move |_, _, screen| {
                *screen = document(BYTES + 1);
                Ok(())
            })
            .run()
            .await;
        assert!(matches!(rejected, Err(StreamError::Invalid(_))));
        assert!(transport.messages(&scope).unwrap().is_empty());

        let (publisher, worker) = open();
        publisher.finish(2, Screen::text("stub", "ready")).unwrap();
        drop(publisher);
        let report = worker
            .with_frame_builder(move |_, _, screen| {
                *screen = document(BYTES);
                Ok(())
            })
            .run()
            .await
            .unwrap();
        assert_eq!(report.final_revision, 2);
        let messages = transport.messages(&scope).unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].message, exact.messages[0]);

        #[cfg(feature = "assets")]
        {
            use crate::assets::{AssetTransport, Assets, object_store::local::LocalFileSystem};

            let directory = tempfile::tempdir().unwrap();
            let objects = Arc::new(LocalFileSystem::new_with_prefix(directory.path()).unwrap());
            let assets = Arc::new(Assets::new("frames", objects).unwrap());
            let engine = Engine::new(
                Arc::new(MemoryStore::default()),
                Arc::new(AssetTransport::new(
                    Arc::new(SimulatedTransport::default()),
                    assets.clone(),
                )),
            );
            let (publisher, worker) = channel(
                engine.clone(),
                scope.clone(),
                0,
                Config {
                    max_screen_bytes: limit,
                    ..Default::default()
                },
                &cancel,
            )
            .unwrap();
            publisher.finish(1, exact).unwrap();
            worker.run().await.unwrap();
            let snapshot = engine.repository().load_snapshot(&scope).await.unwrap();
            let screen = snapshot.state().desired.as_ref().unwrap();
            let Content::Media { media, .. } = &screen.messages[0].content else {
                panic!("expected the frozen document");
            };
            let MediaSource::Stored(reference) = &media.source else {
                panic!("the in-memory document was not frozen before journaling");
            };
            assert_eq!(reference.size, BYTES as u64);
            assets.verify(reference).await.unwrap();
        }
    }

    #[tokio::test]
    async fn transport_edits_must_preserve_published_stream_and_draft_bounds() {
        use crate::{
            draft,
            model::{RemoteMessage, ValidationError},
            plan::{ActionBatch, EditKind, PlanError},
            store::OperationId,
            transport::{Capabilities, ScreenPreparation, Transport, TransportError},
        };

        struct Rewrite {
            replacement: Screen,
            simulation: SimulatedTransport,
        }

        #[async_trait::async_trait]
        impl Transport for Rewrite {
            fn capabilities(&self) -> Capabilities {
                self.simulation.capabilities()
            }

            async fn prepare(
                &self,
                _: &Scope,
                input: &mut ScreenPreparation<'_>,
            ) -> Result<(), TransportError> {
                input.edit().clone_from(&self.replacement);
                Ok(())
            }

            fn validate(
                &self,
                scope: &Scope,
                actions: ActionBatch<'_>,
            ) -> Result<(), TransportError> {
                self.simulation.validate(scope, actions)
            }

            async fn send(
                &self,
                scope: &Scope,
                id: OperationId,
                message: &Message,
            ) -> Result<RemoteMessage, TransportError> {
                self.simulation.send(scope, id, message).await
            }

            async fn edit(
                &self,
                scope: &Scope,
                remote: &RemoteMessage,
                message: &Message,
                kind: EditKind,
            ) -> Result<(), TransportError> {
                self.simulation.edit(scope, remote, message, kind).await
            }

            async fn delete(
                &self,
                scope: &Scope,
                remote: &RemoteMessage,
            ) -> Result<(), TransportError> {
                self.simulation.delete(scope, remote).await
            }
        }

        impl draft::DraftTransport for Rewrite {
            fn validate_session(&self, _: &draft::Session) -> Result<(), TransportError> {
                Ok(())
            }

            fn prepare<'a>(
                &'a self,
                _: &'a draft::Session,
                _: &'a Text,
            ) -> Result<
                futures_util::future::BoxFuture<'a, Result<(), TransportError>>,
                TransportError,
            > {
                panic!("a prepublished final screen must not dispatch a preview")
            }
        }

        let original = Screen::text("frame", "x".repeat(256));
        let limit = crate::codec::binary::append(&original, &mut Vec::new(), usize::MAX).unwrap();
        let variants = [
            Screen::text("frame", "x".repeat(257)),
            Screen::text("", "x"),
            Screen::text("frame", "y".repeat(256)),
        ];
        for (scenario, replacement) in variants.into_iter().enumerate() {
            let adapter = Arc::new(Rewrite {
                replacement,
                simulation: SimulatedTransport::default(),
            });
            let engine = Engine::new(Arc::new(MemoryStore::default()), adapter.clone());
            for as_draft in [false, true] {
                let scope = Scope::private(BotId(1), UserId(if as_draft { 2 } else { 3 }));
                let cancel = CancellationToken::new();
                let result = if as_draft {
                    let (publisher, worker) = draft::channel(
                        engine.clone(),
                        adapter.clone(),
                        Arc::new(
                            draft::Controller::new(
                                Arc::new(crate::rate::RateController::default()),
                                1,
                            )
                            .unwrap(),
                        ),
                        draft::Session::new(scope.clone(), 0),
                        draft::Config {
                            max_frame_bytes: limit,
                            ..Default::default()
                        },
                        &cancel,
                    )
                    .unwrap();
                    publisher.finish(1, original.clone()).unwrap();
                    worker.run().await.map(|_| ()).map_err(|error| match error {
                        draft::Error::Engine(error) => error,
                        other => panic!("unexpected draft result: {other}"),
                    })
                } else {
                    let (publisher, worker) = channel(
                        engine.clone(),
                        scope.clone(),
                        0,
                        Config {
                            max_screen_bytes: limit,
                            ..Default::default()
                        },
                        &cancel,
                    )
                    .unwrap();
                    publisher.finish(1, original.clone()).unwrap();
                    worker.run().await.map(|_| ()).map_err(|error| match error {
                        StreamError::Engine(error) => error,
                        other => panic!("unexpected stream result: {other}"),
                    })
                };
                let snapshot = engine.repository().load_snapshot(&scope).await.unwrap();
                match scenario {
                    0 => assert!(
                        matches!(result, Err(EngineError::Transition(reason)) if reason.contains("byte limit"))
                    ),
                    1 => assert!(matches!(
                        result,
                        Err(EngineError::Plan(PlanError::Invalid(
                            ValidationError::InvalidKey
                        )))
                    )),
                    2 => {
                        result.unwrap();
                        assert_eq!(
                            snapshot.state().desired.as_ref(),
                            Some(&adapter.replacement)
                        );
                        let messages = adapter.simulation.messages(&scope).unwrap();
                        assert_eq!(messages[0].message, adapter.replacement.messages[0]);
                        continue;
                    }
                    _ => unreachable!(),
                }
                assert!(snapshot.state().desired.is_none());
                assert!(snapshot.state().pending.is_empty());
                assert!(adapter.simulation.messages(&scope).unwrap().is_empty());
            }
        }

        #[cfg(feature = "assets")]
        {
            use crate::assets::{AssetTransport, Assets, object_store::local::LocalFileSystem};

            let source = document(4096);
            let limit = crate::codec::binary::append(&source, &mut Vec::new(), usize::MAX).unwrap();
            let directory = tempfile::tempdir().unwrap();
            let objects = Arc::new(LocalFileSystem::new_with_prefix(directory.path()).unwrap());
            let assets = Arc::new(Assets::new("nested", objects).unwrap());
            let adapter = Arc::new(Rewrite {
                replacement: document(1024),
                simulation: SimulatedTransport::default(),
            });
            let engine = Engine::new(
                Arc::new(MemoryStore::default()),
                Arc::new(AssetTransport::new(adapter.clone(), assets.clone())),
            );
            let scope = Scope::private(BotId(1), UserId(2));
            let (publisher, worker) = channel(
                engine.clone(),
                scope.clone(),
                0,
                Config {
                    max_screen_bytes: limit,
                    ..Default::default()
                },
                &CancellationToken::new(),
            )
            .unwrap();

            // The outer adapter edits once to freeze `source`, and its inner
            // adapter then introduces new media that must also be frozen.
            publisher.finish(1, source).unwrap();
            worker.run().await.unwrap();
            let snapshot = engine.repository().load_snapshot(&scope).await.unwrap();
            let screen = snapshot.state().desired.as_ref().unwrap();
            let Content::Media { media, .. } = &screen.messages[0].content else {
                panic!("expected the replaced document");
            };
            let MediaSource::Stored(reference) = &media.source else {
                panic!("the inner adapter's document was not frozen");
            };
            assert_eq!(reference.size, 1024);
            assets.verify(reference).await.unwrap();
            assert_eq!(adapter.simulation.call_count().unwrap(), 1);
        }
    }
}
