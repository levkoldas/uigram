//! Bounded multipart sources. Cloning a byte source shares its immutable buffer.
use std::{
    fmt, io, mem,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use bytes::{Bytes, BytesMut};
use futures_util::{Stream, stream};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::sync::CancellationToken;

use super::{ApiError, FieldNames};
use crate::transfer::upload::{Batch, MeasuredReader, Track, UploadPart};

const STREAM_CHUNK_BYTES: usize = 64 * 1024;
const MAX_MIME_BYTES: usize = 512;

/// Available bytes after charging all immutable byte sources. Path-backed
/// sources must fit in the remainder, irrespective of their multipart order.
pub(super) struct FileBudget(u64);

impl FileBudget {
    pub(super) fn check_count(count: usize, limit: usize) -> Result<(), ApiError> {
        if count > limit {
            return Err(ApiError::Invalid("too many upload parts".into()));
        }
        Ok(())
    }

    pub(super) fn validate(uploads: &[Upload], limit: u64) -> Result<Self, ApiError> {
        let mut budget = Self(limit);
        let mut keys = FieldNames::default();
        for upload in uploads {
            upload.validate()?;
            if !keys.insert(upload.field.as_str().into()) {
                return Err(ApiError::Invalid("duplicate upload field".into()));
            }
            if let UploadSource::Bytes(data) = &upload.source {
                budget.charge(data.len() as u64)?;
            }
        }
        Ok(budget)
    }

    fn charge(&mut self, length: u64) -> Result<(), ApiError> {
        self.0 = self
            .0
            .checked_sub(length)
            .ok_or_else(|| ApiError::Invalid("upload exceeds aggregate size limit".into()))?;
        Ok(())
    }
}

#[derive(Clone)]
pub enum UploadSource {
    File(PathBuf),
    Bytes(Bytes),
}

impl fmt::Debug for UploadSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::File(_) => f.write_str("File([redacted])"),
            Self::Bytes(data) => f
                .debug_struct("Bytes")
                .field("length", &data.len())
                .finish(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Upload {
    pub field: String,
    pub source: UploadSource,
    pub filename: Option<String>,
    /// Optional multipart Content-Type, at most 512 bytes.
    pub mime_type: Option<String>,
    pub(crate) thumbnail: bool,
    pub(super) sdk_file: bool,
}

impl Upload {
    fn filename(&self) -> Result<&str, ApiError> {
        self.filename
            .as_deref()
            .or_else(|| match &self.source {
                UploadSource::File(path) => path.file_name()?.to_str(),
                UploadSource::Bytes(_) => None,
            })
            .filter(|name| {
                !name.is_empty() && name.len() <= 512 && !name.chars().any(char::is_control)
            })
            .ok_or_else(|| ApiError::Invalid("invalid upload filename".into()))
    }

    fn validate(&self) -> Result<(), ApiError> {
        self.filename()?;
        if self.field.is_empty()
            || self.field.len() > 128
            || !self
                .field
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_')
        {
            return Err(ApiError::Invalid("invalid upload field".into()));
        }
        self.mime()?;
        Ok(())
    }

    fn mime(&self) -> Result<Option<mime::Mime>, ApiError> {
        let Some(mime) = &self.mime_type else {
            return Ok(None);
        };
        if mime.len() > MAX_MIME_BYTES {
            return Err(ApiError::Invalid(
                "upload MIME type exceeds size limit".into(),
            ));
        }
        mime.parse()
            .map(Some)
            .map_err(|_| ApiError::Invalid("invalid upload MIME type".into()))
    }
    pub fn file(field: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        Self {
            field: field.into(),
            source: UploadSource::File(path.into()),
            filename: None,
            mime_type: None,
            thumbnail: false,
            sdk_file: false,
        }
    }

    pub fn bytes(
        field: impl Into<String>,
        filename: impl Into<String>,
        data: impl Into<Bytes>,
    ) -> Self {
        Self {
            field: field.into(),
            source: UploadSource::Bytes(data.into()),
            filename: Some(filename.into()),
            mime_type: None,
            thumbnail: false,
            sdk_file: false,
        }
    }

    pub(super) async fn preflight(self, budget: &mut FileBudget) -> Result<(), ApiError> {
        if self.thumbnail {
            PreparedSource::open(self.source, true, budget).await?;
        } else if let UploadSource::File(path) = self.source {
            let length = crate::local_file::regular_len(path)
                .await
                .map_err(upload_file_error)?;
            budget.charge(length)?;
        }
        Ok(())
    }

    pub(super) async fn part(
        mut self,
        budget: &mut FileBudget,
        progress: &mut Batch,
        method: &str,
        cancel: &CancellationToken,
    ) -> Result<Part, ApiError> {
        let mime = self.mime()?;
        let filename = match self.filename.take() {
            Some(filename) => filename,
            None => self.filename()?.to_owned(),
        };
        let source = PreparedSource::open(self.source, self.thumbnail, budget).await?;
        let length = source.len();
        let label = || UploadPart::Multipart {
            method: method.into(),
            field: self.field.clone(),
        };
        let track = progress.start(label, length);
        let payload = match source {
            _ if length == 0 => Payload::Bytes(Bytes::new()),
            PreparedSource::Bytes(bytes) => Payload::UploadBytes {
                bytes,
                // The connection can retain the body after the request stops.
                cancel: cancel.clone(),
                track,
            },
            PreparedSource::File(file, _) => Payload::stream(file_chunks(
                MeasuredReader::new(file, length, track),
                cancel.clone(),
            )),
        };
        Ok(Part {
            name: self.field,
            filename,
            mime,
            length,
            payload,
        })
    }
}

pub(super) struct Part {
    pub(super) name: String,
    pub(super) filename: String,
    pub(super) mime: Option<mime::Mime>,
    pub(super) length: u64,
    pub(super) payload: Payload,
}

pub(super) enum Payload {
    Bytes(Bytes),
    UploadBytes {
        bytes: Bytes,
        cancel: CancellationToken,
        track: Option<Arc<Track>>,
    },
    Stream(Pin<Box<dyn Stream<Item = io::Result<Bytes>> + Send>>),
}

impl Payload {
    fn stream(stream: impl Stream<Item = io::Result<Bytes>> + Send + 'static) -> Self {
        Self::Stream(Box::pin(stream))
    }
}

impl Stream for Payload {
    type Item = io::Result<Bytes>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.get_mut() {
            Self::Bytes(bytes) if bytes.is_empty() => Poll::Ready(None),
            Self::Bytes(bytes) => Poll::Ready(Some(Ok(mem::take(bytes)))),
            Self::UploadBytes { bytes, .. } if bytes.is_empty() => Poll::Ready(None),
            Self::UploadBytes {
                bytes,
                cancel,
                track,
            } => {
                if cancel.is_cancelled() {
                    *bytes = Bytes::new();
                    return Poll::Ready(Some(Err(stopped())));
                }
                let chunk = if let Some(track) = track {
                    let chunk = bytes.split_to(bytes.len().min(STREAM_CHUNK_BYTES));
                    track.read(chunk.len() as u64);
                    chunk
                } else {
                    mem::take(bytes)
                };
                Poll::Ready(Some(Ok(chunk)))
            }
            Self::Stream(stream) => stream.as_mut().poll_next(cx),
        }
    }
}

enum PreparedSource {
    Bytes(Bytes),
    File(tokio::fs::File, u64),
}

impl PreparedSource {
    async fn open(
        source: UploadSource,
        thumbnail: bool,
        budget: &mut FileBudget,
    ) -> Result<Self, ApiError> {
        match source {
            UploadSource::Bytes(data) if thumbnail => {
                crate::media_options::check_thumbnail(&data)
                    .map_err(|error| ApiError::Invalid(error.to_string()))?;
                Ok(Self::Bytes(data))
            }
            UploadSource::Bytes(data) => Ok(Self::Bytes(data)),
            UploadSource::File(path) if thumbnail => {
                let data = crate::media_options::load_thumbnail_file(&path)
                    .await
                    .map_err(|error| ApiError::Invalid(error.to_string()))?;
                budget.charge(data.len() as u64)?;
                Ok(Self::Bytes(data))
            }
            UploadSource::File(path) => {
                let (file, length) = crate::local_file::open_regular(path)
                    .await
                    .map_err(upload_file_error)?;
                budget.charge(length)?;
                Ok(Self::File(file, length))
            }
        }
    }

    fn len(&self) -> u64 {
        match self {
            Self::Bytes(data) => data.len() as u64,
            Self::File(_, length) => *length,
        }
    }
}

fn file_chunks<R: AsyncRead + Unpin>(
    reader: MeasuredReader<R>,
    cancel: CancellationToken,
) -> impl Stream<Item = io::Result<Bytes>> {
    stream::try_unfold(
        (reader, BytesMut::new(), cancel),
        |(mut reader, mut buffer, cancel)| async move {
            let remaining = reader.remaining();
            if remaining == 0 {
                return Ok(None);
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(stopped()),
                read = async {
                    if buffer.capacity() == 0 {
                        buffer = BytesMut::with_capacity(
                            remaining.min(STREAM_CHUNK_BYTES as u64) as usize,
                        );
                    }
                    reader.read_buf(&mut buffer).await
                } => read?,
            };
            if cancel.is_cancelled() {
                return Err(stopped());
            }
            // Transfer the allocation intact on a full or final read; retain
            // unused capacity on a short read. No buffer is needed for EOF.
            let chunk = if buffer.len() == buffer.capacity() || reader.remaining() == 0 {
                mem::take(&mut buffer)
            } else {
                buffer.split()
            };
            Ok(Some((chunk.freeze(), (reader, buffer, cancel))))
        },
    )
}

fn stopped() -> io::Error {
    io::Error::new(io::ErrorKind::Interrupted, "multipart upload stopped")
}

fn upload_file_error(error: io::Error) -> ApiError {
    if error.kind() == io::ErrorKind::InvalidInput {
        ApiError::Invalid("upload source must be a regular file".into())
    } else {
        ApiError::NotSent("unable to open or inspect upload file".into())
    }
}
