use grammers_client::{Client, tl};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::Mutex,
};

use crate::{
    store::OperationId, telegram::io, transfer::MAX_CHUNK_BYTES, transport::TransportError,
};

use super::invalid;

const BIG_FILE_BYTES: usize = 10 * 1024 * 1024;

pub(super) fn length(size: u64, limit: Option<u64>) -> Result<usize, TransportError> {
    if size == 0 {
        return Err(invalid("upload requires a nonempty source"));
    }
    if limit.is_some_and(|limit| size > limit) {
        return Err(invalid("media source exceeds upload limit"));
    }
    let length =
        usize::try_from(size).map_err(|_| invalid("upload length exceeds platform bounds"))?;
    if length.div_ceil(MAX_CHUNK_BYTES) > i32::MAX as usize {
        return Err(invalid("upload has too many parts"));
    }
    Ok(length)
}

pub(super) fn source_error(error: std::io::Error) -> TransportError {
    let kind = error.kind();
    match kind {
        std::io::ErrorKind::NotFound
        | std::io::ErrorKind::PermissionDenied
        | std::io::ErrorKind::InvalidInput => {
            TransportError::Invalid(format!("cannot read media source: {kind}"))
        }
        _ => TransportError::Retryable("media upload failed before send".into()),
    }
}

struct Parts<R> {
    reader: R,
    remaining: usize,
    next: i32,
}

impl<R: AsyncRead + Unpin> Parts<R> {
    async fn read(&mut self, bytes: &mut Vec<u8>) -> Result<Option<i32>, TransportError> {
        if self.remaining == 0 {
            return Ok(None);
        }
        // Reuse the worker's buffer and read exactly the declared bytes, even
        // for the last part. A source that has grown is capped at its opened length.
        bytes.resize(self.remaining.min(MAX_CHUNK_BYTES), 0);
        self.reader.read_exact(bytes).await.map_err(source_error)?;
        let part = self.next;
        self.next += 1;
        self.remaining -= bytes.len();
        Ok(Some(part))
    }
}

pub(super) type PartReply = io::CanonicalReply<bool, 4>;

// A private staging seam, independent of rendering RPCs and media publication.
pub(super) trait PartRpc: Sync {
    fn invoke<R: tl::RemoteCall<Return = bool> + Sync>(
        &self,
        request: &R,
    ) -> impl Future<Output = Result<PartReply, TransportError>> + Send;
}

impl PartRpc for Client {
    async fn invoke<R: tl::RemoteCall<Return = bool> + Sync>(
        &self,
        request: &R,
    ) -> Result<PartReply, TransportError> {
        // Keep the SDK's home-DC routing and sender policy. Replace its prefix
        // Bool decoder before it can discard bytes from the response body.
        io::invoke_reply(self, request, None)
            .await
            .map_err(super::super::map_error)
    }
}

async fn save(
    rpc: &impl PartRpc,
    request: &(impl tl::RemoteCall<Return = bool> + Sync),
) -> Result<(), TransportError> {
    let reply = rpc.invoke(request).await.map_err(|error| match error {
        // These RPCs address a temporary file ID, not a recipient, message,
        // or reusable reference. Don't turn a staging rejection into evidence
        // for a campaign refusal, a settled edit, or cache eviction.
        TransportError::Uncertain(_) => {
            TransportError::Retryable("upload failed before send".into())
        }
        TransportError::NotFound | TransportError::NotModified => {
            invalid("upload part was rejected before send")
        }
        TransportError::Forbidden(reason) => {
            TransportError::Invalid(format!("upload part was forbidden before send: {reason}"))
        }
        error if super::super::references::is_reuse_rejection(&error) => {
            invalid("unexpected file-reference rejection while staging upload")
        }
        error => error,
    })?;
    let saved = reply.into_read().map_err(|error| match error {
        // A malformed acknowledgement is unusable, but it is safe to restage.
        TransportError::Invalid(reason) => TransportError::Retryable(reason),
        error => error,
    })?;
    if saved {
        Ok(())
    } else {
        Err(TransportError::Retryable(
            "Telegram did not store the upload part".into(),
        ))
    }
}

pub(super) async fn stage<R: AsyncRead + Unpin>(
    rpc: &impl PartRpc,
    reader: R,
    length: usize,
    name: String,
) -> Result<tl::enums::InputFile, TransportError> {
    let file_id = OperationId::default().random_id();
    let parts = length.div_ceil(MAX_CHUNK_BYTES) as i32;
    let name = if name.is_empty() { "a".into() } else { name };
    let mut source = Parts {
        reader,
        remaining: length,
        next: 0,
    };
    if length > BIG_FILE_BYTES {
        let source = Mutex::new(source);
        let worker = || async {
            let mut request = tl::functions::upload::SaveBigFilePart {
                file_id,
                file_part: 0,
                file_total_parts: parts,
                bytes: Vec::new(),
            };
            loop {
                // Release the ordered reader before doing any network IO.
                let part = source.lock().await.read(&mut request.bytes).await?;
                let Some(part) = part else {
                    return Ok::<_, TransportError>(());
                };
                request.file_part = part;
                save(rpc, &request).await?;
            }
        };
        // As in Grammers, four calls may be in flight. An error drops the other
        // workers instead of detaching them or waiting for their acknowledgements.
        tokio::try_join!(worker(), worker(), worker(), worker())?;
        Ok(tl::types::InputFileBig {
            id: file_id,
            parts,
            name,
        }
        .into())
    } else {
        let mut md5 = md5::Context::new();
        let mut request = tl::functions::upload::SaveFilePart {
            file_id,
            file_part: 0,
            bytes: Vec::new(),
        };
        while let Some(part) = source.read(&mut request.bytes).await? {
            md5.consume(&request.bytes);
            request.file_part = part;
            save(rpc, &request).await?;
        }
        Ok(tl::types::InputFile {
            id: file_id,
            parts,
            name,
            md5_checksum: format!("{:x}", md5.finalize()),
        }
        .into())
    }
}
