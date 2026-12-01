//! Bounded, nonblocking upload observations. Byte counts measure source reads,
//! never network acknowledgements. Delivery authority remains the request result
//! and, for engine operations, its durable journal.
use std::{num::NonZeroU64, sync::Arc};

use tokio::sync::broadcast;
use uuid::Uuid;

use crate::{
    model::BotId,
    receipt::{MediaSlot, Protocol},
    store::OperationId,
};

/// Identifies a file without exposing its path, filename, contents or credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadPart {
    Media(MediaSlot),
    Multipart { method: String, field: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadContext {
    pub bot: BotId,
    pub protocol: Protocol,
    /// Present for renderer sends. Retries retain this ID but get new transfer IDs.
    /// Direct HTTP calls, edits and drafts do not have an engine send ID.
    pub operation: Option<OperationId>,
    pub part: UploadPart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UploadPhase {
    /// Includes the initial zero-byte observation.
    Reading,
    /// All source bytes were read. Telegram may still reject or never receive them.
    SourceRead,
    /// Native upload RPCs succeeded. The file has not necessarily been sent.
    Uploaded,
    /// The enclosing request returned confirmed success. For raw HTTP calls this
    /// means a successful envelope matching the requested output type; it is not
    /// a message-identity check, a durable engine commit, or a read receipt.
    RequestSucceeded,
    /// The request ended without confirmed success, or its future was dropped.
    /// This does NOT imply that Telegram did not receive it. Consult the request
    /// result or pending journal.
    Stopped,
}

/// A complete snapshot for one file in one attempt. Slow subscribers can lose
/// snapshots, including terminal ones; `RecvError::Lagged` makes that explicit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadEvent {
    pub id: Uuid,
    pub context: Arc<UploadContext>,
    /// Source bytes observed before this snapshot, never bytes acknowledged by
    /// Telegram. A response can end a request before the body is fully read.
    pub read_bytes: u64,
    pub total_bytes: u64,
    pub phase: UploadPhase,
}

/// Share this monitor across transports and subscribe before starting work.
/// An upload part is tracked only if the monitor has a subscriber when it starts.
/// No callbacks, background tasks, payload buffers or unbounded history are kept.
#[derive(Debug, Clone)]
pub struct UploadProgress {
    events: broadcast::Sender<UploadEvent>,
    byte_interval: NonZeroU64,
}

impl Default for UploadProgress {
    fn default() -> Self {
        Self::new(128, NonZeroU64::new(256 * 1024).unwrap()).unwrap()
    }
}

impl UploadProgress {
    /// Capacity is bounded to 1..=65536 snapshots. Tokio may round it up to the
    /// next power of two. Phase changes always emit, regardless of byte interval.
    pub fn new(capacity: usize, byte_interval: NonZeroU64) -> Result<Self, &'static str> {
        if !(1..=65536).contains(&capacity) {
            return Err("upload progress capacity must be between 1 and 65536");
        }
        Ok(Self {
            events: broadcast::Sender::new(capacity),
            byte_interval,
        })
    }

    pub fn subscribe(&self) -> broadcast::Receiver<UploadEvent> {
        self.events.subscribe()
    }

    pub fn byte_interval(&self) -> NonZeroU64 {
        self.byte_interval
    }
}

#[cfg(feature = "bot-api")]
pub(crate) use implementation::Track;
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) use implementation::{Batch, MeasuredReader};

#[cfg(any(feature = "telegram", feature = "bot-api"))]
mod implementation {
    use super::*;
    use std::{
        io,
        pin::Pin,
        sync::Mutex,
        task::{Context, Poll, ready},
    };
    use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};

    struct State {
        event: UploadEvent,
        emitted_bytes: u64,
    }

    pub(crate) struct Track {
        progress: UploadProgress,
        state: Mutex<State>,
    }

    impl Track {
        fn emit(&self, state: &mut State, phase: UploadPhase) {
            state.event.phase = phase;
            state.emitted_bytes = state.event.read_bytes;
            // The HTTP body can be polled by a different task than the request
            // future. Serialize those observations with terminal reporting.
            let _ = self.progress.events.send(state.event.clone());
        }

        pub(crate) fn read(&self, bytes: u64) {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.event.phase != UploadPhase::Reading {
                return;
            }
            // Both sources bound reads to the declared length before reporting
            // them. Record the exact delta, not a clamped estimate.
            let read = state.event.read_bytes + bytes;
            debug_assert!(read <= state.event.total_bytes);
            state.event.read_bytes = read;
            if read == state.event.total_bytes {
                self.emit(&mut state, UploadPhase::SourceRead);
            } else if read - state.emitted_bytes >= self.progress.byte_interval.get() {
                self.emit(&mut state, UploadPhase::Reading);
            }
        }

        #[cfg(feature = "telegram")]
        fn uploaded(&self) {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.event.phase == UploadPhase::SourceRead {
                self.emit(&mut state, UploadPhase::Uploaded);
            }
        }

        fn finish(&self, phase: UploadPhase) {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            self.emit(&mut state, phase);
        }
    }

    /// The enclosing request owns terminal reporting, not the body reader. HTTP
    /// may drop a fully consumed reader before the response arrives.
    /// End the batch at that request boundary, before unrelated follow-up I/O.
    pub(crate) struct Batch {
        progress: Option<UploadProgress>,
        bot: BotId,
        protocol: Protocol,
        operation: Option<OperationId>,
        tracks: Vec<Arc<Track>>,
    }

    impl Batch {
        pub(crate) fn new(
            progress: Option<&UploadProgress>,
            bot: BotId,
            protocol: Protocol,
            operation: Option<OperationId>,
        ) -> Self {
            Self {
                progress: progress.cloned(),
                bot,
                protocol,
                operation,
                tracks: Vec::new(),
            }
        }

        pub(crate) fn start(
            &mut self,
            part: impl FnOnce() -> UploadPart,
            total_bytes: u64,
        ) -> Option<Arc<Track>> {
            let progress = self.progress.as_ref()?;
            if progress.events.receiver_count() == 0 {
                return None;
            }
            let mut event = UploadEvent {
                id: Uuid::new_v4(),
                context: Arc::new(UploadContext {
                    bot: self.bot,
                    protocol: self.protocol,
                    operation: self.operation,
                    part: part(),
                }),
                read_bytes: 0,
                total_bytes,
                phase: UploadPhase::Reading,
            };
            // The last subscriber can leave after the fast-path count check.
            // Do not track a part if its initial snapshot had no recipients.
            progress.events.send(event.clone()).ok()?;
            if total_bytes == 0 {
                event.phase = UploadPhase::SourceRead;
                let _ = progress.events.send(event.clone());
            }
            let track = Arc::new(Track {
                progress: progress.clone(),
                state: Mutex::new(State {
                    event,
                    emitted_bytes: 0,
                }),
            });
            self.tracks.push(track.clone());
            Some(track)
        }

        pub(crate) fn succeeded(mut self) {
            self.finish(UploadPhase::RequestSucceeded);
        }

        fn finish(&mut self, phase: UploadPhase) {
            for track in self.tracks.drain(..) {
                track.finish(phase);
            }
        }
    }

    impl Drop for Batch {
        fn drop(&mut self) {
            self.finish(UploadPhase::Stopped);
        }
    }

    /// Limit growth to the inspected length and reject truncation, including a
    /// short final native part that Grammers otherwise accepts as EOF.
    pub(crate) struct MeasuredReader<R> {
        inner: R,
        remaining: u64,
        track: Option<Arc<Track>>,
    }

    impl<R: AsyncRead + Unpin> MeasuredReader<R> {
        pub(crate) fn new(inner: R, length: u64, track: Option<Arc<Track>>) -> Self {
            Self {
                inner,
                remaining: length,
                track,
            }
        }

        #[cfg(feature = "bot-api")]
        pub(crate) fn remaining(&self) -> u64 {
            self.remaining
        }

        /// Record acknowledgement of all native upload-part RPCs, not delivery.
        #[cfg(feature = "telegram")]
        pub(crate) fn uploaded(&self) {
            debug_assert_eq!(self.remaining, 0);
            if let Some(track) = &self.track {
                track.uploaded();
            }
        }
    }

    impl<R: AsyncRead + Unpin> AsyncRead for MeasuredReader<R> {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            let capacity = buf.remaining() as u64;
            if capacity == 0 || this.remaining == 0 {
                return Poll::Ready(Ok(()));
            }
            let before = buf.filled().len();
            let result = if capacity <= this.remaining {
                // The caller's buffer already bounds this read. Preserve its
                // initialization state and avoid Take's temporary ReadBuf.
                Pin::new(&mut this.inner).poll_read(cx, buf)
            } else {
                let mut limited = (&mut this.inner).take(this.remaining);
                Pin::new(&mut limited).poll_read(cx, buf)
            };
            match ready!(result) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                    // Retry on the next poll so repeated interrupts cannot
                    // spin or prevent the enclosing request from cancelling.
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                result => result?,
            }
            let read = (buf.filled().len() - before) as u64;
            if read == 0 {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "upload source ended before its declared length",
                )));
            }
            this.remaining -= read;
            if let Some(track) = &this.track {
                track.read(read);
            }
            Poll::Ready(Ok(()))
        }
    }
}
