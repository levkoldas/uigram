//! Bounded streaming transfers with cancellation, byte limits and progress.
use crate::transport::TransportError;
use bytes::Bytes;
use std::{future::Future, io, num::NonZeroU64};
use thiserror::Error;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

pub mod download;
pub mod upload;

pub const MAX_CHUNK_BYTES: usize = 512 * 1024;

/// A statically dispatched chunk source; implementations can use `async fn`.
pub trait ChunkSource: Send {
    /// Return a nonempty chunk of at most [`MAX_CHUNK_BYTES`] bytes, or `None`
    /// at EOF. The copy may drop the `next` future on cancellation.
    fn next(&mut self) -> impl Future<Output = Result<Option<Bytes>, TransportError>> + Send;
}

#[derive(Debug, Error)]
pub enum TransferCause {
    #[error("transfer cancelled")]
    Cancelled,
    #[error("transfer exceeded its byte limit")]
    Limit,
    #[error("source returned an empty or oversized chunk")]
    InvalidChunk,
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Transport(#[from] TransportError),
}

#[derive(Debug, Error)]
#[error("transfer stopped after {written} bytes: {cause}")]
pub struct TransferFailure {
    pub written: u64,
    #[source]
    pub cause: TransferCause,
}

/// Copy one chunk at a time, without reading ahead of destination writes.
///
/// A chunk that would exceed `limit` is consumed from `source` but is not
/// written. Cancellation or a write error can also leave the source ahead of
/// [`TransferFailure::written`]; retrying this copy does not rewind that chunk.
/// If a read yields a chunk while cancelling the token, cancellation takes
/// precedence over rejecting that chunk. An error returned by the source is kept.
/// `progress` reports cumulative bytes accepted by `destination`, not bytes
/// flushed or persisted. Successful completion flushes the writer. Cancellation
/// during that flush still returns an error with the accepted byte count.
/// Interrupted writes and flushes are retried without reporting extra progress.
pub async fn copy_chunks<S: ChunkSource, W: AsyncWrite + Unpin>(
    source: &mut S,
    destination: &mut W,
    limit: NonZeroU64,
    cancel: &CancellationToken,
    mut progress: impl FnMut(u64),
) -> Result<u64, TransferFailure> {
    let mut written = 0u64;
    let result: Result<(), TransferCause> = async {
        // Keep the same waiter registered across reads, short writes and flush.
        let mut cancelled = std::pin::pin!(cancel.cancelled());
        loop {
            let next = tokio::select! {
                biased;
                _ = &mut cancelled => return Err(TransferCause::Cancelled),
                next = source.next() => next?,
            };
            let Some(bytes) = next else {
                break;
            };
            let rejected = if bytes.is_empty() || bytes.len() > MAX_CHUNK_BYTES {
                Some(TransferCause::InvalidChunk)
            } else if bytes.len() as u64 > limit.get().saturating_sub(written) {
                Some(TransferCause::Limit)
            } else {
                None
            };
            if let Some(cause) = rejected {
                // Writes and flush poll the waiter again, but a locally
                // rejected chunk would otherwise hide same-poll cancellation.
                return Err(if cancel.is_cancelled() {
                    TransferCause::Cancelled
                } else {
                    cause
                });
            }
            let mut remaining = bytes.as_ref();
            while !remaining.is_empty() {
                // Custom sources and writers can remain ready indefinitely.
                // Count short writes too, not just completed source chunks.
                let result = tokio::select! {
                    biased;
                    _ = &mut cancelled => return Err(TransferCause::Cancelled),
                    result = tokio::task::coop::cooperative(destination.write(remaining)) => result,
                };
                let n = match result {
                    Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero).into()),
                    Ok(n) => n,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) => return Err(error.into()),
                };
                remaining = remaining.get(n..).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "destination reported writing more bytes than supplied",
                    )
                })?;
                written += n as u64;
                progress(written);
            }
        }
        loop {
            let result = tokio::select! {
                biased;
                _ = &mut cancelled => return Err(TransferCause::Cancelled),
                result = tokio::task::coop::cooperative(destination.flush()) => result,
            };
            match result {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Ok(()) if cancel.is_cancelled() => return Err(TransferCause::Cancelled),
                result => return result.map_err(Into::into),
            }
        }
    }
    .await;
    result
        .map(|()| written)
        .map_err(|cause| TransferFailure { written, cause })
}
