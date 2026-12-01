//! Bot-bound file lookup and bounded HTTP downloads. Download paths and URLs
//! contain private information and are intentionally omitted from diagnostics.

use super::{ApiError, Client};
use crate::{
    event::RawFormat,
    model::{BotApiFile, valid_bot_api_file_id},
    rate::Deadline,
    receipt::{HttpObject, http_some},
    time::before_deadline,
    transfer::ChunkSource,
    transport::{RawResponse, TransportError},
};
use bytes::Bytes;
use reqwest::{Response, StatusCode, Url};
use serde::{Deserialize, Serialize};
use std::{
    fmt,
    future::Future,
    num::NonZeroU64,
    time::{Duration, SystemTime},
};
use tokio::{sync::OwnedSemaphorePermit, time::Instant};
use tokio_util::sync::CancellationToken;

/// Maximum bytes returned by one `ChunkSource::next` call. HTTP/TLS buffering is
/// additional; no complete response body is collected.
pub const CHUNK_BYTES: usize = 64 * 1024;

const METHOD: &str = "getFile";
// Each of the two IDs and the path can be 4096 decoded bytes, with up to
// six wire bytes per decoded byte. Leave 8 KiB for the envelope and extensions.
const MAX_METADATA_BYTES: usize = 80 * 1024;

pub(super) fn success_response_limit(method: &str) -> Option<usize> {
    method
        .eq_ignore_ascii_case(METHOD)
        .then_some(MAX_METADATA_BYTES)
}

/// Metadata returned by `getFile`. The request's media kind is caller provenance;
/// Telegram's File object does not independently report a media kind.
#[derive(Clone, PartialEq, Eq)]
pub struct FileInfo {
    pub request: BotApiFile,
    pub file_id: String,
    pub file_unique_id: String,
    pub size: Option<u64>,
    pub file_path: Option<String>,
    pub raw: RawResponse,
}

impl fmt::Debug for FileInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileInfo")
            .field("bot", &self.request.bot)
            .field("size", &self.size)
            .field("has_path", &self.file_path.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
struct FileMetadata {
    file_id: String,
    file_unique_id: String,
    #[serde(default, deserialize_with = "http_some")]
    file_size: Option<u64>,
    #[serde(default, deserialize_with = "http_some")]
    file_path: Option<String>,
}

impl FileMetadata {
    fn into_info(self, file: &BotApiFile, bytes: Bytes) -> FileInfo {
        FileInfo {
            request: file.clone(),
            file_id: self.file_id,
            file_unique_id: self.file_unique_id,
            size: self.file_size,
            file_path: self.file_path,
            raw: RawResponse {
                format: RawFormat::BotApi,
                bytes,
            },
        }
    }
}

fn has_url_scheme(path: &str) -> bool {
    // Recognize a scheme before parsing any URL components. A malformed
    // absolute URL is not a relative Telegram path either.
    let [first, rest @ ..] = path.trim_ascii_start().as_bytes() else {
        return false;
    };
    first.is_ascii_alphabetic()
        && rest
            .iter()
            .find(|&&byte| !byte.is_ascii_alphanumeric() && !matches!(byte, b'+' | b'-' | b'.'))
            == Some(&b':')
}

fn invalid(message: &str) -> TransportError {
    TransportError::Invalid(message.into())
}
fn retryable(message: &str) -> TransportError {
    TransportError::Retryable(message.into())
}

fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let mut values = headers.get_all(reqwest::header::RETRY_AFTER).into_iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }
    let delay = if value.bytes().all(|byte| byte.is_ascii_digit()) {
        Duration::from_secs(value.parse().ok()?)
    } else {
        let at = httpdate::parse_http_date(value).ok()?;
        at.duration_since(SystemTime::now()).ok()?
    };
    (!delay.is_zero()).then_some(delay)
}

fn declared_length(headers: &reqwest::header::HeaderMap) -> Result<Option<u64>, &'static str> {
    let mut length = None;
    for value in headers.get_all(reqwest::header::CONTENT_LENGTH).iter() {
        // RFC 9110 §8.6 allows recipients to normalize repeated identical
        // lengths, including when an intermediary combined them into a list.
        for item in value.as_bytes().split(|&byte| byte == b',') {
            let item = item.trim_ascii();
            let parsed = item
                .iter()
                .try_fold(0u64, |n, &digit| match digit {
                    b'0'..=b'9' => n.checked_mul(10)?.checked_add(u64::from(digit - b'0')),
                    _ => None,
                })
                .filter(|_| !item.is_empty())
                .ok_or("file endpoint returned an invalid length header")?;
            if length.is_some_and(|old| old != parsed) {
                return Err("file endpoint returned conflicting length headers");
            }
            length = Some(parsed);
        }
    }
    Ok(length)
}

pub(super) struct ResponseFraming {
    pub(super) length: Option<u64>,
    pub(super) close_delimited: bool,
}

pub(super) fn response_framing(response: &Response) -> Result<ResponseFraming, &'static str> {
    use reqwest::{Version, header};

    let headers = response.headers();
    // Content-Encoding is a list: a proxy can combine separate identity
    // fields, and empty list elements do not apply a coding (RFC 9110 §5.6.1).
    if headers
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .flat_map(|value| value.as_bytes().split(|&byte| byte == b','))
        .map(<[u8]>::trim_ascii)
        .any(|coding| !coding.is_empty() && !coding.eq_ignore_ascii_case(b"identity"))
    {
        return Err("file endpoint returned an encoded representation");
    }
    let version = response.version();
    let mut transfer_codings = headers.get_all(header::TRANSFER_ENCODING).into_iter();
    let transfer_coding = transfer_codings.next();
    let declared = if let Some(coding) = transfer_coding {
        // Hyper removes chunk framing, not other transfer codings. Its
        // body length also ignores Content-Length when this header exists.
        if version != Version::HTTP_11
            || !coding.as_bytes().eq_ignore_ascii_case(b"chunked")
            || transfer_codings.next().is_some()
        {
            return Err("file endpoint returned an unsupported transfer coding");
        }
        if headers.contains_key(header::CONTENT_LENGTH) {
            return Err("file endpoint returned conflicting length headers");
        }
        None
    } else {
        declared_length(headers)?
    };
    let body_length = response.content_length();
    if declared
        .zip(body_length)
        .is_some_and(|(header, body)| header != body)
    {
        return Err("file download length exceeds its limit or differs from getFile metadata");
    }
    Ok(ResponseFraming {
        length: declared.or(body_length),
        // RFC 9112 §6.3: a close alone cannot distinguish a complete
        // response from a partial response interrupted by network loss.
        close_delimited: declared.is_none()
            && matches!(version, Version::HTTP_10 | Version::HTTP_11)
            && transfer_coding.is_none(),
    })
}

fn check_content_type(headers: &reqwest::header::HeaderMap) -> Result<(), TransportError> {
    let mut values = headers.get_all(reqwest::header::CONTENT_TYPE).iter();
    let Some(value) = values.next() else {
        return Ok(());
    };
    let ambiguous = || invalid("file endpoint returned an ambiguous content type");
    // Content-Type is a singleton (RFC 9110 §8.3). Intermediaries can
    // combine duplicates into a comma-separated value; only commas inside
    // quoted parameters belong to a single media type.
    if values.next().is_some() {
        return Err(ambiguous());
    }
    let mut parts = value.as_bytes().splitn(2, |&byte| byte == b';');
    let kind = parts.next().expect("splitn includes the media type");
    if kind.contains(&b',') {
        return Err(ambiguous());
    }
    if kind
        .trim_ascii()
        .eq_ignore_ascii_case(b"multipart/byteranges")
    {
        return Err(invalid("file endpoint returned a partial representation"));
    }
    if let Some(parameters) = parts.next() {
        let mut quoted = false;
        let mut bytes = parameters.iter().copied();
        while let Some(byte) = bytes.next() {
            match byte {
                b'"' => quoted = !quoted,
                b'\\' if quoted => {
                    bytes.next().ok_or_else(ambiguous)?;
                }
                b',' if !quoted => return Err(ambiguous()),
                _ => {}
            }
        }
        if quoted {
            return Err(ambiguous());
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum ReadError {
    Cancelled,
    Deadline,
    Invalid(&'static str),
    Retryable(&'static str),
}

impl ReadError {
    fn transport_error(self) -> TransportError {
        match self {
            Self::Cancelled => retryable("file read cancelled"),
            Self::Deadline => retryable("file read deadline elapsed"),
            Self::Invalid(message) => invalid(message),
            Self::Retryable(message) => retryable(message),
        }
    }
}

fn check_read(cancel: &CancellationToken, deadline: Instant) -> Result<(), ReadError> {
    if cancel.is_cancelled() {
        Err(ReadError::Cancelled)
    } else if Instant::now() >= deadline {
        Err(ReadError::Deadline)
    } else {
        Ok(())
    }
}

async fn bounded<T>(
    cancel: &CancellationToken,
    deadline: Instant,
    work: impl Future<Output = T>,
) -> Result<T, ReadError> {
    tokio::select! { biased;
        _ = cancel.cancelled() => Err(ReadError::Cancelled),
        result = before_deadline(deadline, work) => result.ok_or(ReadError::Deadline),
    }
}

impl Client {
    fn file_deadline(&self) -> Result<Instant, TransportError> {
        self.request_cutoff()
            .ok_or_else(|| invalid("file read deadline out of range"))
    }

    /// Perform one bounded read. A changed returned file ID is allowed, while a
    /// supplied stable file_unique_id must match. The original request is retained.
    pub async fn file_info(&self, file: &BotApiFile) -> Result<FileInfo, TransportError> {
        let (bytes, metadata) = self
            .file_metadata_before(file, self.file_deadline()?)
            .await?;
        Ok(metadata.into_info(file, bytes))
    }

    async fn file_metadata_before(
        &self,
        file: &BotApiFile,
        deadline: Instant,
    ) -> Result<(Bytes, FileMetadata), TransportError> {
        check_read(&self.cancel, deadline).map_err(ReadError::transport_error)?;
        if !file.is_reusable_by(self.bot())
            || file
                .file_unique_id
                .as_deref()
                .is_some_and(|id| !valid_bot_api_file_id(id))
        {
            return Err(invalid("invalid or foreign-bot HTTP file reference"));
        }
        #[derive(Serialize)]
        struct GetFile<'a> {
            file_id: &'a str,
        }
        let params = self
            .encode(&GetFile {
                file_id: &file.file_id,
            })
            .map_err(|_| invalid("file lookup rejected or invalid"))?;
        let (bytes, result) = self
            .perform_decoded_before(
                METHOD,
                params,
                vec![],
                |_, raw| {
                    // The response envelope already validated UTF-8. Decode
                    // its borrowed result directly and classify it after the
                    // cancellation/deadline check.
                    Ok(serde_json::from_str(raw.get()))
                },
                deadline,
            )
            .await
            .map_err(|e| match e {
                ApiError::Rejected { retry_at, .. } if retry_at != Deadline::default() => {
                    TransportError::FloodWait(retry_at)
                }
                ApiError::Rejected {
                    code: 401 | 403, ..
                } => TransportError::Forbidden("file lookup denied".into()),
                ApiError::Rejected { code, .. } if matches!(code, 408 | 429) || code >= 500 => {
                    retryable("file lookup temporarily unavailable")
                }
                ApiError::NotSent(_) | ApiError::Uncertain(_) => {
                    retryable("file lookup failed without a usable response")
                }
                ApiError::ResponseTooLarge { .. } | ApiError::MethodResponseTooLarge { .. } => {
                    invalid("getFile response exceeds its byte limit")
                }
                _ => invalid("file lookup rejected or invalid"),
            })?;
        check_read(&self.cancel, deadline).map_err(ReadError::transport_error)?;
        let HttpObject(result): HttpObject<FileMetadata> =
            result.map_err(|_| invalid("invalid getFile response metadata"))?;
        if !valid_bot_api_file_id(&result.file_id)
            || !valid_bot_api_file_id(&result.file_unique_id)
            || result.file_size.is_some_and(|v| v > (1u64 << 52) - 1)
            || file
                .file_unique_id
                .as_ref()
                .is_some_and(|v| v != &result.file_unique_id)
            || result
                .file_path
                .as_ref()
                .is_some_and(|v| v.is_empty() || v.len() > 4096 || v.chars().any(char::is_control))
        {
            return Err(invalid("invalid or mismatched getFile response metadata"));
        }
        check_read(&self.cancel, deadline).map_err(ReadError::transport_error)?;
        Ok((bytes, result))
    }

    /// Resolve a fresh path and open one HTTP download. Admission, metadata, GET
    /// and body reads share this handle's total request deadline and cancellation.
    /// The stream retains one shared HTTP permit until EOF, error or drop.
    /// An HTTP/1 response framed only by connection close needs an exact size
    /// from `getFile`; otherwise a truncated download could look complete.
    pub async fn download(
        &self,
        file: &BotApiFile,
        max_bytes: NonZeroU64,
    ) -> Result<Download, TransportError> {
        let deadline = self.file_deadline()?;
        let (bytes, metadata) = self.file_metadata_before(file, deadline).await?;
        let size = metadata.file_size;
        if size.is_some_and(|size| size > max_bytes.get()) {
            return Err(invalid("file exceeds download byte limit"));
        }
        let url = self.file_url(metadata.file_path.as_deref())?;
        let key = crate::rate::Key::Requests(self.bot());
        let opened = bounded(&self.cancel, deadline, async {
            let permit = self.acquire_after_cooldown(
                &self.inner.rate,
                key,
                deadline,
                || async {
                    self.inner.permits.clone().acquire_owned().await
                        .map_err(|_| retryable("HTTP admission closed"))
                },
                |error| error.transport_error("file download"),
            ).await?;
            // Admission may finish in the same poll that starts the request.
            check_read(&self.cancel, deadline).map_err(ReadError::transport_error)?;
            let response = self.inner.http.get(url)
                .header(reqwest::header::ACCEPT_ENCODING, "identity")
                .send().await;
            if let Ok(response) = &response
                && matches!(
                    response.status(),
                    StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
                )
                && let Some(duration) = retry_after(response.headers())
            {
                // Keep a definite cooldown even if it arrives in the poll
                // that crosses the deadline.
                let retry_at = self.inner.rate.defer(key, duration);
                return Err(TransportError::FloodWait(retry_at));
            }
            check_read(&self.cancel, deadline).map_err(ReadError::transport_error)?;
            let response = response.map_err(|_| retryable("file download connection failed"))?;
            let status = response.status();
            if status == StatusCode::TOO_MANY_REQUESTS {
                return Err(retryable("file endpoint rate limited the download"));
            }
            if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
                return Err(TransportError::Forbidden("file download denied".into()));
            }
            if status == StatusCode::NOT_FOUND {
                return Err(retryable("file path expired or unavailable; obtain fresh getFile metadata"));
            }
            if status == StatusCode::REQUEST_TIMEOUT {
                return Err(retryable("file endpoint timed out receiving the request"));
            }
            if status.is_server_error() {
                return Err(retryable("file endpoint failed"));
            }
            if status != StatusCode::OK {
                return Err(invalid("file endpoint returned an unexpected status; redirects and partial responses are not accepted"));
            }
            let headers = response.headers();
            if headers.contains_key(reqwest::header::CONTENT_RANGE) {
                return Err(invalid("file endpoint returned a partial representation"));
            }
            check_content_type(headers)?;
            let ResponseFraming { length, close_delimited } =
                response_framing(&response).map_err(invalid)?;
            if close_delimited && size.is_none() {
                return Err(invalid("close-delimited file response has no declared length"));
            }
            if length.is_some_and(|v| v > max_bytes.get())
                || size.zip(length).is_some_and(|(expected, actual)| expected != actual)
            {
                return Err(invalid("file download length exceeds its limit or differs from getFile metadata"));
            }
            Ok((response, permit, size.or(length)))
        }).await.map_err(ReadError::transport_error)?;
        let (response, permit, expected) = match opened {
            Err(error @ TransportError::FloodWait(_)) => {
                // Preserve the definite rejection outside the request timeout.
                // A failed publication remains pending in the shared controller.
                let _ = self
                    .inner
                    .rate
                    .publish_before(key, &self.cancel, Some(deadline))
                    .await;
                return Err(error);
            }
            other => other?,
        };
        check_read(&self.cancel, deadline).map_err(ReadError::transport_error)?;
        Ok(Download {
            info: metadata.into_info(file, bytes),
            body: Some(Body {
                response,
                _permit: permit,
                pending: Bytes::new(),
            }),
            expected,
            max_bytes: max_bytes.get(),
            yielded: 0,
            deadline,
            cancel: self.cancel.clone(),
            failure: None,
        })
    }

    fn file_url(&self, path: Option<&str>) -> Result<Url, TransportError> {
        let path = path.ok_or_else(|| {
            TransportError::Unsupported("getFile returned no downloadable path".into())
        })?;
        if path.starts_with('/') || path.contains('\\') || has_url_scheme(path) {
            return Err(TransportError::Unsupported(
                "getFile returned a local or absolute path; use explicit application file access"
                    .into(),
            ));
        }
        let parts = path.split('/');
        if parts.clone().any(|s| s.is_empty() || s == "." || s == "..") {
            return Err(invalid("getFile returned a noncanonical relative path"));
        }
        // The configured API root already ends in the validated bot segment.
        let root = &self.inner.root;
        let bot_segment = root.path().rsplit('/').next().expect("bot path segment");
        let mut url = root.clone();
        let mut segments = url
            .path_segments_mut()
            .map_err(|_| invalid("invalid file endpoint"))?;
        segments
            .pop()
            .extend(["file", bot_segment].into_iter().chain(parts));
        drop(segments);
        Ok(url)
    }
}

/// A single HTTP response. Errors are terminal and remain errors on later reads;
/// they never become EOF or automatically restart a partially consumed file.
pub struct Download {
    info: FileInfo,
    body: Option<Body>,
    expected: Option<u64>,
    max_bytes: u64,
    yielded: u64,
    deadline: Instant,
    cancel: CancellationToken,
    failure: Option<ReadError>,
}

struct Body {
    response: Response,
    _permit: OwnedSemaphorePermit,
    pending: Bytes,
}

impl fmt::Debug for Download {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpDownload")
            .field("info", &self.info)
            .field("bytes_read", &self.yielded)
            .field("max_bytes", &self.max_bytes)
            .finish_non_exhaustive()
    }
}

impl Download {
    pub fn info(&self) -> &FileInfo {
        &self.info
    }
    /// Bytes returned to the consumer, not bytes written to its destination.
    pub fn bytes_read(&self) -> u64 {
        self.yielded
    }
}

impl Body {
    async fn read_frame(
        &mut self,
        yielded: u64,
        expected: Option<u64>,
        max_bytes: u64,
        cancel: &CancellationToken,
        deadline: Instant,
    ) -> Result<Option<Bytes>, ReadError> {
        loop {
            let bytes = self
                .response
                .chunk()
                .await
                .map_err(|_| ReadError::Retryable("file download body read failed"))?;
            let Some(bytes) = bytes else {
                if expected.is_some_and(|size| size != yielded) {
                    return Err(ReadError::Retryable(
                        "file download ended before its declared length",
                    ));
                }
                return Ok(None);
            };
            if bytes.is_empty() {
                tokio::task::consume_budget().await;
                // Another buffered read can start in the same poll, before
                // the outer deadline and cancellation waiter are polled again.
                check_read(cancel, deadline)?;
                continue;
            }
            // The pending buffer is empty, so all fetched bytes have been yielded.
            if bytes.len() as u64 > expected.unwrap_or(max_bytes).saturating_sub(yielded) {
                return Err(ReadError::Invalid(
                    "file body exceeds its download limit or declared length",
                ));
            }
            return Ok(Some(bytes));
        }
    }
}

impl ChunkSource for Download {
    async fn next(&mut self) -> Result<Option<Bytes>, TransportError> {
        if let Some(error) = self.failure {
            return Err(error.transport_error());
        }
        let Some(body) = self.body.as_mut() else {
            return Ok(None);
        };
        let result = async {
            let bytes = if body.pending.is_empty() {
                bounded(
                    &self.cancel,
                    self.deadline,
                    body.read_frame(
                        self.yielded,
                        self.expected,
                        self.max_bytes,
                        &self.cancel,
                        self.deadline,
                    ),
                )
                .await?
            } else {
                // This frame was already checked against the remaining byte
                // budget. Only a network read needs a cancellation waiter/timer.
                Ok(Some(std::mem::take(&mut body.pending)))
            };
            check_read(&self.cancel, self.deadline)?;
            Ok(bytes?.map(|mut bytes| {
                if bytes.len() > CHUNK_BYTES {
                    body.pending = bytes.split_off(CHUNK_BYTES);
                }
                bytes
            }))
        }
        .await;
        match result {
            Ok(Some(bytes)) => {
                self.yielded += bytes.len() as u64;
                Ok(Some(bytes))
            }
            Ok(None) => {
                self.body = None;
                Ok(None)
            }
            Err(error) => {
                self.body = None;
                self.failure = Some(error);
                Err(error.transport_error())
            }
        }
    }
}
