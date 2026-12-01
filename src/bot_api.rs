//! Optional current HTTP Bot API, using published Frankenstein types and methods.
//! One attempt per call: callers own retries and non-idempotent delivery journals.
use std::{borrow::Cow, collections::BTreeSet, fmt, path::PathBuf, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use reqwest::{Response, StatusCode, Url};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::value::RawValue;
use thiserror::Error;
use tokio::{sync::Semaphore, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::{
    model::BotId,
    rate::{Deadline, RateController},
    receipt::{HttpObject, http_some},
    time::before_deadline,
    transport::TransportError,
};

pub use frankenstein;
pub use frankenstein::AsyncTelegramApi;
pub mod administration;
pub mod album;
pub mod boost;
pub mod business_control;
pub mod business_photo;
mod callback_query;
pub mod callback_reply;
pub mod checklist;
pub mod command_menu;
pub mod download;
mod draft;
pub mod forum;
pub mod forwarding;
pub mod game;
pub mod gift;
pub mod gift_control;
pub mod guest;
pub mod ingestion;
pub mod inline;
pub mod invoice;
mod keyboard;
pub mod location;
pub mod managed;
pub mod mini_app;
pub mod paid_media;
pub mod params;
pub mod payment;
pub mod poll;
pub mod profile_account;
pub mod profile_audio;
pub mod profile_bot;
pub mod profile_emoji_status;
pub mod profile_photo;
pub mod profile_theme;
pub mod quota;
pub mod reaction;
mod receipts;
pub mod received_media;
pub mod render;
pub mod rich;
pub mod stars;
pub mod stars_transfer;
pub mod sticker;
pub mod story;
pub mod suggested_post;
pub mod updates;
pub mod upload;
pub mod verification;
pub mod wallet;
pub mod widget;
pub use upload::{Upload, UploadSource};

enum EncodedRequest<'a> {
    General {
        method: &'a str,
        params: Vec<u8>,
        files: Vec<Upload>,
    },
    Draft(draft::Encoded),
}

#[derive(Debug, Clone)]
pub struct Config {
    /// Origin plus optional path prefix, without `/bot<token>`. Custom HTTP origins
    /// explicitly opt into an unencrypted local/private Bot API server.
    pub api_base: String,
    pub request_timeout: Duration,
    pub connect_timeout: Duration,
    /// General request concurrency. Polling and callback acknowledgements use
    /// separate lanes shared by this client's clones.
    pub concurrency: usize,
    pub max_request_bytes: usize,
    pub max_response_bytes: usize,
    pub max_upload_bytes: u64,
    pub max_files: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            api_base: "https://api.telegram.org".into(),
            request_timeout: Duration::from_secs(90),
            connect_timeout: Duration::from_secs(10),
            concurrency: 16,
            max_request_bytes: 1024 * 1024,
            max_response_bytes: 8 * 1024 * 1024,
            max_upload_bytes: 50 * 1024 * 1024,
            max_files: 50,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct ResponseParameters {
    pub migrate_to_chat_id: Option<i64>,
    /// Kept at full width rather than truncating to the SDK's u16 field.
    pub retry_after: Option<u64>,
}

impl ResponseParameters {
    fn retry_delay(&self, code: u64) -> Option<Duration> {
        if !matches!(code, 408 | 429 | 500..=599) {
            return None;
        }
        self.retry_after
            .filter(|&seconds| seconds > 0)
            .map(Duration::from_secs)
    }
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum ApiError {
    #[error("invalid Bot API request: {0}")]
    Invalid(String),
    #[error("Bot API request was not sent: {0}")]
    NotSent(String),
    #[error("Bot API request outcome is uncertain: {0}")]
    Uncertain(String),
    /// An unsupported status or contradictory envelope is not usable as
    /// success or rejection evidence. A mutation may already have taken effect.
    #[error("invalid Bot API response: {0}")]
    InvalidResponse(&'static str),
    /// A response exceeded the configured read bound after dispatch. A
    /// mutation may already have taken effect.
    #[error("Bot API response exceeded the {limit}-byte size limit")]
    ResponseTooLarge { limit: usize },
    /// A successful HTTP status exceeded this method's response bound.
    /// This does not establish whether a mutation took effect.
    #[error("Bot API response exceeded the method's {limit}-byte size limit")]
    MethodResponseTooLarge { limit: usize },
    #[error("Bot API rejected request ({code}): {description}")]
    Rejected {
        code: u64,
        description: String,
        parameters: ResponseParameters,
        /// Absolute cooldown observed at the rejection, or the epoch when
        /// the response did not supply a usable retry hint.
        retry_at: Deadline,
        /// Cooldown publication failure does not change the server response.
        /// The pending extension is retried before another request. Batch errors
        /// may still represent partial delivery; use `batch_transport_error`.
        cooldown_error: Option<String>,
    },
}

impl ApiError {
    fn cooldown_admission(error: crate::rate::Error) -> Self {
        let reason = error.admission_reason("Bot API request");
        if error.is_retryable() {
            Self::NotSent(reason)
        } else {
            Self::Invalid(reason)
        }
    }

    /// Classify a multi-send response. The Bot API server can report one member's
    /// failure after other members succeeded; it does not return those receipts
    /// with the error. This includes flood waits and errors normalized to 400.
    /// A retry hint on a transient response can still pace future requests.
    pub fn batch_transport_error(&self) -> TransportError {
        match self {
            Self::Rejected { description, .. } => TransportError::Uncertain(format!(
                "batch failed; some messages may have been delivered: {description}"
            )),
            _ => self.transport_error(),
        }
    }

    pub fn transport_error(&self) -> TransportError {
        match self {
            Self::Invalid(reason) => TransportError::Invalid(reason.clone()),
            Self::NotSent(reason) => TransportError::Retryable(reason.clone()),
            Self::Uncertain(reason) => TransportError::Uncertain(reason.clone()),
            Self::InvalidResponse(reason) => TransportError::Uncertain((*reason).into()),
            Self::ResponseTooLarge { .. } | Self::MethodResponseTooLarge { .. } => {
                TransportError::Uncertain(self.to_string())
            }
            // A server error never proves non-delivery. Honor retry hints in
            // admission, but do not turn them into permission to replay.
            Self::Rejected {
                code, description, ..
            } if *code >= 500 => TransportError::Uncertain(description.clone()),
            Self::Rejected { retry_at, .. } if *retry_at != Deadline::default() => {
                TransportError::FloodWait(*retry_at)
            }
            Self::Rejected {
                code: 400,
                parameters:
                    ResponseParameters {
                        migrate_to_chat_id: Some(id),
                        retry_after: None | Some(0),
                    },
                ..
            } => match updates::peer_from_chat(*id, "supergroup") {
                Ok(to) => TransportError::ChatMigrated { to },
                Err(_) => TransportError::Invalid(
                    "invalid migration destination in Telegram response".into(),
                ),
            },
            Self::Rejected {
                code: 403,
                description,
                ..
            } => TransportError::Forbidden(description.clone()),
            Self::Rejected {
                code: 429,
                description,
                ..
            } => TransportError::Retryable(description.clone()),
            Self::Rejected { description, .. } => TransportError::Invalid(description.clone()),
        }
    }

    // Generic rejection mapping cannot attest to the state of a message.
    // Only the operation that was issued can use its exact 400 evidence.
    fn bad_request_description(&self) -> Option<&str> {
        let Self::Rejected {
            code: 400,
            description,
            parameters:
                ResponseParameters {
                    migrate_to_chat_id: None,
                    retry_after: None | Some(0),
                },
            ..
        } = self
        else {
            return None;
        };
        Some(
            description
                .strip_prefix("Bad Request: ")
                .unwrap_or(description),
        )
    }

    fn is_message_not_modified(&self) -> bool {
        matches!(
            self.bad_request_description(),
            Some(
                "message is not modified"
                    | "message is not modified: specified new message content and reply \
                       markup are exactly the same as a current content and reply markup of the message"
            )
        )
    }
}

struct Inner {
    http: reqwest::Client,
    root: Url,
    token: String,
    bot: BotId,
    config: Config,
    permits: Arc<Semaphore>,
    rate: Arc<RateController>,
    poll_permits: Semaphore,
    ack_permits: Semaphore,
    ack_rate: RateController,
    clock: crate::time::Clock,
}

/// Bot API client for typed requests, retained rendering, and domain operations.
/// Clones share credentials, admission permits, and cooldown state.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
    widget_quota: Arc<crate::widget::quota::Controller>,
    outbound_quota: Option<Arc<crate::quota::Controller>>,
    widget_admission: Option<crate::widget::Id>,
    cancel: CancellationToken,
    upload_progress: Option<crate::transfer::upload::UploadProgress>,
    upload_operation: Option<crate::store::OperationId>,
    request_deadline: Option<tokio::time::Instant>,
}
impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BotApiClient")
            .field("bot", &self.inner.bot)
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
#[serde(transparent)]
struct WireText<'a>(#[serde(borrow)] Cow<'a, str>);

/// Small objects need no heap index. Wide objects use ordered lookup
/// without copying unescaped field names.
#[derive(Default)]
struct FieldNames<'a> {
    inline: [Cow<'a, str>; 4],
    len: usize,
    wider: Option<BTreeSet<Cow<'a, str>>>,
}

impl<'a> FieldNames<'a> {
    fn contains(&self, name: &str) -> bool {
        if let Some(names) = &self.wider {
            names.contains(name)
        } else {
            self.inline[..self.len].iter().any(|key| key == name)
        }
    }

    fn insert(&mut self, name: Cow<'a, str>) -> bool {
        if let Some(names) = &mut self.wider {
            names.insert(name)
        } else if self.inline[..self.len].contains(&name) {
            false
        } else if let Some(slot) = self.inline.get_mut(self.len) {
            *slot = name;
            self.len += 1;
            true
        } else {
            self.wider
                .insert(BTreeSet::from(std::mem::take(&mut self.inline)))
                .insert(name)
        }
    }
}

#[derive(Deserialize)]
struct WireStatus<'a> {
    ok: bool,
    #[serde(default, borrow, deserialize_with = "http_some")]
    description: Option<WireText<'a>>,
    #[serde(default, deserialize_with = "http_some")]
    error_code: Option<u64>,
    #[serde(default, deserialize_with = "http_some")]
    parameters: Option<HttpObject<ResponseParameters>>,
    #[serde(default, borrow, deserialize_with = "http_some")]
    result: Option<&'a RawValue>,
}

fn invalid_encoding(_: serde_json::Error) -> ApiError {
    ApiError::Invalid("request serialization failed or exceeded size limit".into())
}

fn unexpected_schema(_: serde_json::Error) -> ApiError {
    ApiError::Uncertain("successful response did not match the expected schema".into())
}

fn raw_result_range(body: &str, raw: &RawValue) -> Result<core::range::Range<usize>, ApiError> {
    body.as_bytes()
        .subslice_range(raw.get().as_bytes())
        .ok_or_else(|| {
            ApiError::Uncertain("Bot API result does not reference its response body".into())
        })
}

async fn read_response_body(
    response: &mut Response,
    bound: usize,
    cancel: &CancellationToken,
    deadline: Instant,
) -> Result<Bytes, ApiError> {
    if response
        .headers()
        .contains_key(reqwest::header::CONTENT_RANGE)
    {
        return Err(ApiError::InvalidResponse(
            "unexpected partial representation",
        ));
    }
    let framing = download::response_framing(response)
        .map_err(|_| ApiError::InvalidResponse("unsupported response framing or encoding"))?;
    if framing.close_delimited {
        return Err(ApiError::InvalidResponse(
            "close-delimited Bot API response",
        ));
    }
    let expected = framing
        .length
        .map(|length| {
            usize::try_from(length)
                .ok()
                .filter(|&length| length <= bound)
                .ok_or(ApiError::ResponseTooLarge { limit: bound })
        })
        .transpose()?;
    let allocation_bound = expected.unwrap_or(bound);
    // Keep a single response chunk as-is. Only fragmented responses
    // need to be copied into a contiguous JSON buffer.
    let mut first = Bytes::new();
    let mut joined = None::<Vec<u8>>;
    loop {
        // A buffered response can yield multiple frames in one poll without
        // polling the request's cancellation and deadline waiters again.
        if cancel.is_cancelled() {
            return Err(ApiError::Uncertain("request cancelled".into()));
        }
        if Instant::now() >= deadline {
            return Err(ApiError::Uncertain("request deadline elapsed".into()));
        }
        let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| ApiError::Uncertain("response body interrupted".into()))?
        else {
            let bytes = joined.map_or(first, Bytes::from);
            if expected.is_some_and(|length| length != bytes.len()) {
                return Err(ApiError::Uncertain("response body length mismatch".into()));
            }
            return Ok(bytes);
        };
        if !chunk.is_empty() {
            let len = joined.as_ref().map_or(first.len(), Vec::len);
            if chunk.len() > bound - len {
                return Err(ApiError::ResponseTooLarge { limit: bound });
            }
            if len == 0 {
                first = chunk;
            } else {
                let buffer = joined.get_or_insert_with(Vec::new);
                let needed = len + chunk.len();
                // A known length caps spare capacity, not the body itself.
                // Keep the configured limit as the authoritative byte limit.
                crate::codec::reserve_buffer(buffer, needed, allocation_bound.max(needed))
                    .map_err(|_| ApiError::Uncertain("could not buffer Bot API response".into()))?;
                if !first.is_empty() {
                    buffer.extend_from_slice(&std::mem::take(&mut first));
                }
                buffer.extend_from_slice(&chunk);
            }
        }
        tokio::task::consume_budget().await;
    }
}

impl Client {
    pub fn new(token: String, config: Config) -> Result<Self, ApiError> {
        Self::with_rate_controller(token, config, Arc::new(RateController::default()))
    }

    pub fn with_rate_controller(
        token: String,
        config: Config,
        rate: Arc<RateController>,
    ) -> Result<Self, ApiError> {
        let (id, key) = token
            .split_once(':')
            .ok_or_else(|| ApiError::Invalid("invalid bot token format".into()))?;
        let bot = id
            .parse::<i64>()
            .ok()
            .filter(|id| *id > 0)
            .ok_or_else(|| ApiError::Invalid("invalid bot identity".into()))?;
        if key.is_empty()
            || token.len() > 512
            || !key
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        {
            return Err(ApiError::Invalid("invalid bot token format".into()));
        }
        if config.concurrency == 0
            || config.concurrency > Semaphore::MAX_PERMITS
            || config.max_files == 0
            || config.max_files > 128
            || config.max_request_bytes == 0
            || config.max_response_bytes == 0
            || config.max_upload_bytes == 0
            || config.request_timeout.is_zero()
            || config.connect_timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(config.request_timeout)
                .is_none()
            || tokio::time::Instant::now()
                .checked_add(config.connect_timeout)
                .is_none()
        {
            return Err(ApiError::Invalid(
                "invalid HTTP resource bounds or deadlines".into(),
            ));
        }
        let mut root = Url::parse(&config.api_base)
            .map_err(|_| ApiError::Invalid("invalid API base URL".into()))?;
        if !matches!(root.scheme(), "http" | "https")
            || root.host_str().is_none()
            || !root.username().is_empty()
            || root.password().is_some()
            || root.query().is_some()
            || root.fragment().is_some()
        {
            return Err(ApiError::Invalid(
                "API base must be HTTP(S) without credentials, query or fragment".into(),
            ));
        }
        root.path_segments_mut()
            .map_err(|_| ApiError::Invalid("invalid API path".into()))?
            .pop_if_empty()
            .push(&format!("bot{token}"));
        // The adapter owns the absolute deadline from admission through body
        // reads. A reqwest total timeout would start a second timer at dispatch.
        let http = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            // Keep representation headers visible to file downloads even if
            // a downstream crate enables reqwest's decompression features.
            .no_gzip()
            .no_brotli()
            .no_zstd()
            .no_deflate()
            .build()
            .map_err(|_| ApiError::Invalid("HTTP client initialization failed".into()))?;
        let permits = Arc::new(Semaphore::new(config.concurrency));
        Ok(Self {
            inner: Arc::new(Inner {
                http,
                root,
                token,
                bot: BotId(bot),
                config,
                permits,
                rate,
                poll_permits: Semaphore::new(1),
                ack_permits: Semaphore::new(4),
                ack_rate: RateController::default(),
                clock: crate::time::Clock::new(),
            }),
            cancel: CancellationToken::new(),
            widget_quota: Arc::new(crate::widget::quota::Controller::default()),
            outbound_quota: None,
            widget_admission: None,
            upload_progress: None,
            upload_operation: None,
            request_deadline: None,
        })
    }

    pub fn bot(&self) -> BotId {
        self.inner.bot
    }

    /// Fetch the username used for addressed commands and verify that `getMe`
    /// identifies the bot in this client's token. Call before starting polling.
    pub async fn verified_bot_username(&self) -> Result<String, ApiError> {
        let identity = AsyncTelegramApi::get_me(self)
            .await
            .map_err(|error| match error {
                ApiError::Rejected {
                    code,
                    parameters,
                    retry_at,
                    cooldown_error,
                    ..
                } => ApiError::Rejected {
                    code,
                    description: "getMe was rejected".into(),
                    parameters,
                    retry_at,
                    cooldown_error: cooldown_error.map(|_| "cooldown publication failed".into()),
                },
                other => other,
            })?
            .result;
        if !identity.is_bot || i64::try_from(identity.id).ok() != Some(self.bot().0) {
            return Err(ApiError::Invalid(
                "getMe did not identify the configured bot".into(),
            ));
        }
        identity
            .username
            .filter(|name| !name.is_empty())
            .ok_or_else(|| ApiError::Invalid("getMe returned no bot username".into()))
    }

    /// Configure shared-widget edit admission for this handle and its subsequent
    /// clones. Use a persistent controller across workers. Existing handles keep
    /// their controller; configure before constructing transports or cloning.
    pub fn with_widget_quota(&self, quota: Arc<crate::widget::quota::Controller>) -> Self {
        Self {
            widget_quota: quota,
            ..self.clone()
        }
    }

    /// Enable outbound admission on this handle and subsequent clones. All
    /// native/HTTP workers must share the policy and storage namespace.
    pub fn with_outbound_quota(&self, quota: Arc<crate::quota::Controller>) -> Self {
        Self {
            outbound_quota: Some(quota),
            ..self.clone()
        }
    }

    /// A request-scoped cancellation handle. Clones share connection/rate limits;
    /// cancelling this token does not cancel other client handles.
    pub fn with_cancellation(&self, cancel: CancellationToken) -> Self {
        Self {
            cancel,
            ..self.clone()
        }
    }

    /// Shorten this handle's request window, including permit/cooldown admission.
    /// Cancellation/timeout after submission still produces an uncertain result.
    pub fn with_deadline(&self, deadline: tokio::time::Instant) -> Self {
        let mut client = self.clone();
        client.limit_deadline(deadline);
        client
    }

    fn limit_deadline(&mut self, deadline: tokio::time::Instant) {
        self.request_deadline = Some(
            self.request_deadline
                .map_or(deadline, |old| old.min(deadline)),
        );
    }

    fn request_cutoff(&self) -> Option<Instant> {
        let configured = Instant::now().checked_add(self.inner.config.request_timeout);
        match (configured, self.request_deadline) {
            (Some(configured), Some(limit)) => Some(configured.min(limit)),
            (configured, limit) => configured.or(limit),
        }
    }

    /// Observe multipart source reads and request completion without blocking IO.
    /// Subscribe before issuing requests; clones retain the same bounded monitor.
    pub fn with_upload_progress(&self, progress: crate::transfer::upload::UploadProgress) -> Self {
        Self {
            upload_progress: Some(progress),
            ..self.clone()
        }
    }

    pub(crate) fn with_upload_operation(
        &self,
        operation: Option<crate::store::OperationId>,
    ) -> Self {
        Self {
            upload_operation: operation,
            ..self.clone()
        }
    }

    fn url(&self, method: &str) -> Result<Url, ApiError> {
        if method.is_empty()
            || method.len() > 128
            || !method.bytes().all(|c| c.is_ascii_alphanumeric())
        {
            return Err(ApiError::Invalid("invalid method name".into()));
        }
        let mut url = self.inner.root.clone();
        url.path_segments_mut()
            .map_err(|_| ApiError::Invalid("invalid API path".into()))?
            .push(method);
        Ok(url)
    }

    fn clean(&self, text: impl AsRef<str>) -> String {
        const LIMIT: usize = 1024;
        const REDACTED: &str = "[REDACTED]";
        let text = text.as_ref();
        let token = self.inner.token.as_str();
        // Each visible scalar needs at most four source bytes, plus a
        // complete token per replacement, including one crossing the cut.
        let bound = 4 * LIMIT + LIMIT.div_ceil(REDACTED.len()) * token.len();
        let mut parts = text[..text.floor_char_boundary(text.len().min(bound))].split(token);
        let first = parts.next().expect("split always yields the first segment");
        first
            .chars()
            .chain(parts.flat_map(|part| REDACTED.chars().chain(part.chars())))
            .take(LIMIT)
            .collect()
    }
    fn encode(&self, params: &impl Serialize) -> Result<Vec<u8>, ApiError> {
        crate::codec::encode_bounded(params, self.inner.config.max_request_bytes)
            .map_err(invalid_encoding)
    }

    /// Execute one bounded request with file or shared-byte multipart sources.
    /// The response includes Telegram's complete envelope, as with the SDK trait.
    pub async fn request_with_uploads<Output: DeserializeOwned>(
        &self,
        method: &str,
        params: &impl Serialize,
        uploads: Vec<Upload>,
    ) -> Result<Output, ApiError> {
        self.perform(method, self.encode(params)?, uploads).await
    }

    /// Execute one bounded request and deserialize just Telegram's `result`.
    /// A missing result or wrong result type makes successful delivery uncertain.
    /// Rejections, cooldowns and multipart admission are handled as for
    /// [`Self::request_with_uploads`].
    pub async fn request_result<Output: DeserializeOwned>(
        &self,
        method: &str,
        params: &impl Serialize,
        uploads: Vec<Upload>,
    ) -> Result<Output, ApiError> {
        self.perform_decoded(method, self.encode(params)?, uploads, |_, result| {
            serde_json::from_str(result.get()).map_err(unexpected_schema)
        })
        .await
        .map(|(_, result)| result)
    }

    // A projector sees the checked result while it still borrows the
    // response. It need not retain any wire data after confirming delivery.
    async fn request_projected_result<Output>(
        &self,
        method: &str,
        params: &impl Serialize,
        uploads: Vec<Upload>,
        project: impl FnOnce(&str) -> Result<Output, serde_json::Error>,
    ) -> Result<Output, ApiError> {
        self.perform_decoded(method, self.encode(params)?, uploads, |_, result| {
            project(result.get()).map_err(unexpected_schema)
        })
        .await
        .map(|(_, result)| result)
    }

    async fn perform<Output: DeserializeOwned>(
        &self,
        method: &str,
        params: Vec<u8>,
        files: Vec<Upload>,
    ) -> Result<Output, ApiError> {
        self.perform_decoded(method, params, files, |body, _| {
            serde_json::from_str(body).map_err(unexpected_schema)
        })
        .await
        .map(|(_, result)| result)
    }

    /// Return the exact successful HTTP envelope, including unknown fields and
    /// whitespace, using the same bounds, status checks and error handling as
    /// typed requests. This does not bypass Telegram's success envelope check.
    pub async fn request_raw(
        &self,
        method: &str,
        params: &impl Serialize,
        uploads: Vec<Upload>,
    ) -> Result<Bytes, ApiError> {
        self.perform_decoded(method, self.encode(params)?, uploads, |_, _| Ok(()))
            .await
            .map(|(body, ())| body)
    }

    /// Keep the checked envelope and the exact range of its borrowed result
    /// for callers that must decode from it after the HTTP request returns.
    async fn request_raw_result(
        &self,
        method: &str,
        params: &impl Serialize,
    ) -> Result<(Bytes, core::range::Range<usize>), ApiError> {
        self.request_raw_result_with_uploads(method, params, vec![])
            .await
    }

    async fn request_raw_result_with_uploads(
        &self,
        method: &str,
        params: &impl Serialize,
        uploads: Vec<Upload>,
    ) -> Result<(Bytes, core::range::Range<usize>), ApiError> {
        self.perform_decoded(method, self.encode(params)?, uploads, raw_result_range)
            .await
    }

    // A caller-owned buffer lets the checked result borrow from the response
    // across the request boundary without copying or validating UTF-8 again.
    async fn request_raw_result_in<'a>(
        &self,
        method: &str,
        params: &impl Serialize,
        body: &'a mut Bytes,
    ) -> Result<&'a str, ApiError> {
        let params = self.encode(params)?;
        let deadline = self
            .request_cutoff()
            .ok_or_else(|| ApiError::Invalid("HTTP request deadline out of range".into()))?;
        self.perform_decoded_into(
            EncodedRequest::General {
                method,
                params,
                files: Vec::new(),
            },
            |_, result| Ok(result.get()),
            deadline,
            body,
        )
        .await
    }

    // Call within the request's deadline and cancellation scope. Keep the
    // permit for the admission check and dispatch, never for a cooldown sleep.
    async fn acquire_after_cooldown<P, E, F: Future<Output = Result<P, E>>>(
        &self,
        rate: &RateController,
        key: crate::rate::Key,
        deadline: Instant,
        acquire: impl Fn() -> F,
        rate_error: impl Fn(crate::rate::Error) -> E,
    ) -> Result<P, E> {
        loop {
            let permit = acquire().await?;
            let delay = rate
                .admission_delay(key, &self.cancel, Some(deadline))
                .await
                .map_err(&rate_error)?;
            if delay.is_zero() {
                return Ok(permit);
            }
            drop(permit);
            // Timer slices are not admission attempts. The outer request
            // deadline/cancellation can still interrupt the full wait.
            crate::time::sleep_full(delay).await;
        }
    }

    async fn perform_decoded<Output>(
        &self,
        method: &str,
        params: Vec<u8>,
        files: Vec<Upload>,
        decode: impl FnOnce(&str, &RawValue) -> Result<Output, ApiError>,
    ) -> Result<(Bytes, Output), ApiError> {
        let deadline = self
            .request_cutoff()
            .ok_or_else(|| ApiError::Invalid("HTTP request deadline out of range".into()))?;
        self.perform_decoded_before(method, params, files, decode, deadline)
            .await
    }

    async fn perform_decoded_before<Output>(
        &self,
        method: &str,
        params: Vec<u8>,
        files: Vec<Upload>,
        decode: impl FnOnce(&str, &RawValue) -> Result<Output, ApiError>,
        deadline: Instant,
    ) -> Result<(Bytes, Output), ApiError> {
        let mut body = Bytes::new();
        let output = self
            .perform_decoded_into(
                EncodedRequest::General {
                    method,
                    params,
                    files,
                },
                decode,
                deadline,
                &mut body,
            )
            .await?;
        Ok((body, output))
    }

    async fn perform_decoded_into<'a, Output>(
        &self,
        request: EncodedRequest<'_>,
        decode: impl FnOnce(&'a str, &'a RawValue) -> Result<Output, ApiError>,
        deadline: Instant,
        body: &'a mut Bytes,
    ) -> Result<Output, ApiError> {
        let (method, params, mut files, normalize) = match request {
            EncodedRequest::General {
                method,
                params,
                files,
            } => (method, params, files, true),
            EncodedRequest::Draft(draft) => {
                // The typed encoder already guarantees the nonzero ID and canonical fields.
                let (method, params) = draft.into_parts();
                (method, params, Vec::new(), false)
            }
        };
        let is_ack = method.eq_ignore_ascii_case(callback_query::METHOD);
        if params.len() > self.inner.config.max_request_bytes {
            return Err(ApiError::Invalid("request exceeded size limit".into()));
        }
        let before_send = || {
            if self.cancel.is_cancelled() {
                Err(ApiError::NotSent(
                    "request cancelled before transmission".into(),
                ))
            } else if Instant::now() >= deadline {
                Err(ApiError::NotSent(
                    "request deadline elapsed before transmission".into(),
                ))
            } else {
                Ok(())
            }
        };
        before_send()?;
        let url = self.url(method)?;
        upload::FileBudget::check_count(files.len(), self.inner.config.max_files)?;
        let params = if normalize {
            params::normalize(
                method,
                params,
                self.inner.config.max_request_bytes,
                &mut files,
            )?
        } else {
            params
        };
        let mut file_budget =
            upload::FileBudget::validate(&files, self.inner.config.max_upload_bytes)?;
        let widget = self.widget_admission.as_ref().filter(|_| !is_ack);
        let outbound = match self.outbound_quota.as_deref() {
            Some(quota) if !is_ack && widget.is_none() => {
                quota::classify(method, &params)?.map(|request| (quota, request))
            }
            _ => None,
        };
        // Polling must neither monopolize the general lane nor wait behind
        // outbound calls sleeping on cooldown. Acknowledgements also keep
        // their own isolated permits and local cooldown.
        let bot = self.inner.bot;
        let (permits, rate, rate_key) = if is_ack {
            (
                &self.inner.ack_permits,
                &self.inner.ack_rate,
                crate::rate::Key::Requests(bot),
            )
        } else if method.eq_ignore_ascii_case("getUpdates") {
            (
                &self.inner.poll_permits,
                self.inner.rate.as_ref(),
                crate::rate::Key::Polling(bot),
            )
        } else {
            (
                self.inner.permits.as_ref(),
                self.inner.rate.as_ref(),
                crate::rate::Key::Requests(bot),
            )
        };
        let mut sent = false;
        let work = async {
            let response_body = body;
            let _permit = loop {
                let permit = self
                    .acquire_after_cooldown(
                        rate,
                        rate_key,
                        deadline,
                        || async {
                            permits
                                .acquire()
                                .await
                                .map_err(|_| ApiError::NotSent("HTTP admission closed".into()))
                        },
                        ApiError::cooldown_admission,
                    )
                    .await?;
                let delay = if let Some(widget) = widget {
                    self.widget_quota
                        .try_acquire_before(self.bot(), widget, &self.cancel, Some(deadline))
                        .await
                        .map_err(|error| {
                            if error.is_permanent() {
                                ApiError::Invalid(
                                    "invalid widget quota coordination record or configuration"
                                        .into(),
                                )
                            } else {
                                ApiError::NotSent("widget quota coordination failed".into())
                            }
                        })?
                        .map(|at| self.widget_quota.remaining(at))
                } else if let Some((quota, request)) = &outbound {
                    quota
                        .try_acquire_before(self.bot(), request, &self.cancel, Some(deadline))
                        .await
                        .map_err(|error| {
                            if let Some(reason) = error.permanent_reason() {
                                ApiError::Invalid(reason.into())
                            } else {
                                ApiError::NotSent("outbound quota coordination failed".into())
                            }
                        })?
                        .map(|at| quota.remaining(at))
                } else {
                    None
                };
                let Some(delay) = delay else {
                    break permit;
                };
                drop(permit);
                crate::time::sleep_full(delay).await;
            };
            let mut progress = None;
            // The HTTP connection owns the body after dispatch. Stop its
            // multipart sources on all exits, before publishing terminal progress.
            let stop_body;
            let builder = if files.is_empty() {
                stop_body = None;
                self.inner
                    .http
                    .post(url)
                    .header("Content-Type", "application/json")
                    .body(params)
            } else {
                let mut form = params::multipart_form(params, &files)?;
                let progress = progress.insert(crate::transfer::upload::Batch::new(
                    self.upload_progress.as_ref(),
                    self.inner.bot,
                    crate::receipt::Protocol::BotApi,
                    self.upload_operation,
                ));
                let body_cancel = self.cancel.child_token();
                stop_body = Some(body_cancel.clone().drop_guard());
                for file in files {
                    before_send()?;
                    let part = file
                        .part(&mut file_budget, progress, method, &body_cancel)
                        .await?;
                    form.add_upload(part)?;
                }
                let (content_type, content_length, body) = form.finish()?;
                self.inner
                    .http
                    .post(url)
                    .header(reqwest::header::CONTENT_TYPE, content_type)
                    .header(reqwest::header::CONTENT_LENGTH, content_length)
                    .body(body)
            };
            let request = builder
                .header(reqwest::header::ACCEPT_ENCODING, "identity")
                .build()
                .map_err(|_| ApiError::Invalid("HTTP request construction failed".into()))?;
            before_send()?;
            sent = true;
            let mut response = self.inner.http.execute(request).await.map_err(|error| {
                let not_sent = error.is_connect();
                let reason = self.clean(error.without_url().to_string());
                if not_sent {
                    ApiError::NotSent(reason)
                } else {
                    ApiError::Uncertain(reason)
                }
            })?;
            let status_code = response.status();
            let bound = self.inner.config.max_response_bytes;
            let success = status_code == StatusCode::OK;
            if !success && !status_code.is_client_error() && !status_code.is_server_error() {
                return Err(ApiError::InvalidResponse(
                    "unexpected HTTP status for a Bot API response",
                ));
            }
            let method_bound = if success {
                command_menu::success_response_limit(method)
                    .or_else(|| administration::success_response_limit(method))
                    .or_else(|| stars::success_response_limit(method))
                    .or_else(|| game::success_response_limit(method))
                    .or_else(|| gift::success_response_limit(method))
                    .or_else(|| album::success_response_limit(method))
                    .or_else(|| download::success_response_limit(method))
                    .or_else(|| profile_account::success_response_limit(method))
                    .or_else(|| profile_bot::success_response_limit(method))
                    .or_else(|| profile_photo::success_response_limit(method))
                    .or_else(|| profile_audio::success_response_limit(method))
                    .or_else(|| profile_theme::success_response_limit(method))
                    .or_else(|| sticker::success_response_limit(method))
                    .filter(|&cap| cap <= bound)
            } else {
                None
            };
            *response_body = read_response_body(
                &mut response,
                method_bound.unwrap_or(bound),
                &self.cancel,
                deadline,
            )
            .await
            .map_err(|error| match error {
                ApiError::ResponseTooLarge { limit } if method_bound.is_some() => {
                    ApiError::MethodResponseTooLarge { limit }
                }
                other => other,
            })?;
            let envelope_error = |incomplete| {
                if incomplete {
                    ApiError::Uncertain("Bot API envelope ended prematurely".into())
                } else if status_code.is_server_error()
                    || matches!(
                        status_code,
                        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS
                    )
                {
                    ApiError::Uncertain(
                        "transient HTTP status without a usable Bot API envelope".into(),
                    )
                } else {
                    ApiError::InvalidResponse("response is not a valid Bot API envelope")
                }
            };
            // Validate strings hidden in ignored fields as well. Passing the
            // checked text to decoders avoids repeating UTF-8 checks per field.
            let text = std::str::from_utf8(response_body)
                .map_err(|error| envelope_error(error.error_len().is_none()))?;
            let HttpObject(status): HttpObject<WireStatus<'_>> =
                serde_json::from_str(text).map_err(|error| envelope_error(error.is_eof()))?;
            if status.ok != success {
                return Err(ApiError::InvalidResponse(
                    "HTTP status disagrees with Bot API outcome",
                ));
            }
            if (status.ok && (status.error_code.is_some() || status.parameters.is_some()))
                || (!status.ok && status.result.is_some())
            {
                return Err(ApiError::InvalidResponse(
                    "Bot API envelope contains conflicting success and rejection evidence",
                ));
            }
            if !status.ok {
                let code = status
                    .error_code
                    .filter(|&code| code == u64::from(status_code.as_u16()))
                    .ok_or(ApiError::InvalidResponse(
                        "Bot API rejection code is missing or differs from HTTP status",
                    ))?;
                let parameters = status.parameters.map(|value| value.0).unwrap_or_default();
                // Record the cooldown before another request can pass admission.
                let retry_at = parameters
                    .retry_delay(code)
                    .map_or_else(Deadline::default, |delay| rate.defer(rate_key, delay));
                return Err(ApiError::Rejected {
                    code,
                    description: self.clean(
                        status
                            .description
                            .as_ref()
                            .map_or("unspecified API error", |text| text.0.as_ref()),
                    ),
                    parameters,
                    retry_at,
                    cooldown_error: None,
                });
            }
            let result = status
                .result
                .ok_or(ApiError::InvalidResponse("Bot API success lacks a result"))?;
            let output = decode(text, result)?;
            drop(stop_body);
            if let Some(progress) = progress {
                progress.succeeded();
            }
            Ok(output)
        };
        let mut error = {
            // End the borrow of `sent` before classifying an interrupted attempt.
            let outcome = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => Err("request cancelled"),
                result = before_deadline(deadline, work) =>
                    result.ok_or("request deadline elapsed"),
            };
            match outcome {
                Ok(Ok(output)) => return Ok(output),
                Ok(Err(error)) => error,
                Err(reason) if sent => ApiError::Uncertain(reason.into()),
                Err(reason) => ApiError::NotSent(reason.into()),
            }
        };
        if let ApiError::Rejected {
            retry_at,
            cooldown_error,
            ..
        } = &mut error
            && *retry_at != Deadline::default()
        {
            // Upload progress has already ended. Preserve the known rejection
            // even if publishing its cooldown fails or is interrupted.
            *cooldown_error = rate
                .publish_before(rate_key, &self.cancel, Some(deadline))
                .await
                .err()
                .map(|error| error.admission_reason("Bot API request"));
        }
        Err(error)
    }
}

#[async_trait]
impl AsyncTelegramApi for Client {
    type Error = ApiError;
    async fn request<Params, Output>(
        &self,
        method: &str,
        params: Option<Params>,
    ) -> Result<Output, ApiError>
    where
        Params: Serialize + fmt::Debug + Send,
        Output: DeserializeOwned,
    {
        let encoded = match params {
            Some(params) => self.encode(&params)?,
            None => b"{}".to_vec(),
        };
        self.perform(method, encoded, vec![]).await
    }
    async fn request_with_form_data<Params, Output>(
        &self,
        method: &str,
        params: Params,
        files: Vec<(&str, PathBuf)>,
    ) -> Result<Output, ApiError>
    where
        Params: Serialize + fmt::Debug + Send,
        Output: DeserializeOwned,
    {
        upload::FileBudget::check_count(files.len(), self.inner.config.max_files)?;
        self.perform(
            method,
            self.encode(&params)?,
            files
                .into_iter()
                .map(|(field, path)| {
                    let mut upload = Upload::file(field, path);
                    upload.sdk_file = true;
                    upload
                })
                .collect(),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parsed_retry_deadline_does_not_change_rejection_evidence() {
        let retry_at = Deadline::from_millis(1);
        let rejected = |code, retry_at, retry_after| ApiError::Rejected {
            code,
            description: "rejected".into(),
            parameters: ResponseParameters {
                retry_after,
                ..Default::default()
            },
            retry_at,
            cooldown_error: None,
        };
        let limited = rejected(429, retry_at, Some(30));
        assert_eq!(
            limited.transport_error(),
            TransportError::FloodWait(retry_at)
        );
        assert!(matches!(
            limited.batch_transport_error(),
            TransportError::Uncertain(_)
        ));
        assert!(matches!(
            rejected(503, retry_at, Some(30)).transport_error(),
            TransportError::Uncertain(_)
        ));
        assert!(matches!(
            rejected(429, Deadline::default(), None).transport_error(),
            TransportError::Retryable(_)
        ));
    }
}
