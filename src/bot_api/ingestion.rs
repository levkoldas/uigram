//! Durable polling and framework-neutral webhook admission.
use std::{fmt, sync::Arc, time::Duration};

use bytes::Bytes;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{SeqAccess, Visitor},
};
use serde_json::value::RawValue;
use subtle::ConstantTimeEq;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    ApiError, Client,
    updates::{KNOWN_UPDATES, Normalizer, UpdateError, UpdateView},
};
use crate::{
    codec::RejectExtra,
    event::{Envelope, ScopeError, ScopeResolver},
    inbox::{Admission, validate_submission},
    model::{BotId, Scope, UserId},
    rate::Deadline,
    runtime::{
        Ingress,
        scope::{ResolveScopeError, resolve_scope},
    },
    store::{
        LeaseTiming, LeaseToken, PendingPollRoute, PollPosition, PollingCheckpoint, Repository,
        StorageBudget, StoreError,
    },
    time::{Clock, before_deadline, sleep_full, sleep_until},
    transport::TransportError,
};

const CURSOR_MAX_AGE_MS: u64 = 24 * 60 * 60 * 1000;
const MAX_POLL_BATCH: u32 = 100;
const STORAGE_TIMEOUT: &str = "polling storage operation timed out";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub offset: Option<i64>,
    /// When the stored offset last advanced or was cleared; not a health timestamp.
    pub committed_at_ms: u64,
}

fn valid_until(start: u64, now: u64) -> Option<u64> {
    let end = start.checked_add(CURSOR_MAX_AGE_MS)?;
    (start..end).contains(&now).then_some(end)
}

#[derive(Debug, Clone)]
pub struct PollConfig {
    pub batch_size: u32,
    pub timeout_seconds: u32,
    /// None preserves Telegram's previous filter. The default requests every
    /// currently known update type, including opt-in membership/reaction updates.
    pub allowed_updates: Option<Vec<String>>,
    /// Must be at least 30 ms and yield a lease expiry representable in epoch milliseconds.
    pub lease_duration: Duration,
    pub storage_timeout: Duration,
    pub empty_delay: Duration,
}
impl Default for PollConfig {
    fn default() -> Self {
        Self {
            batch_size: MAX_POLL_BATCH,
            timeout_seconds: 30,
            allowed_updates: Some(KNOWN_UPDATES.iter().map(|s| (*s).into()).collect()),
            lease_duration: Duration::from_secs(60),
            storage_timeout: Duration::from_secs(10),
            empty_delay: Duration::from_millis(100),
        }
    }
}

// The SDK's AllowedUpdate enum cannot express names added by Telegram after
// release. Borrow the exact application filter without mapping it through JSON.
#[derive(Debug, Serialize)]
struct PollRequest<'a> {
    limit: u32,
    timeout: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    offset: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    allowed_updates: Option<&'a [String]>,
}

struct PollUpdate<'a> {
    bytes: &'a [u8],
    view: UpdateView<'a>,
}

impl<'a> PollUpdate<'a> {
    fn parse(
        raw: &'a RawValue,
        max_bytes: usize,
        min_id: Option<i64>,
    ) -> Result<Self, UpdateError> {
        let text = raw.get();
        if text.len() > max_bytes {
            return Err(UpdateError::TooLarge);
        }
        let view = UpdateView::parse_text(text)?;
        if min_id.is_some_and(|min| view.id() < min) {
            return Err(UpdateError::Invalid(
                "poll response IDs are duplicated, unordered or older than its requested offset"
                    .into(),
            ));
        }
        Ok(Self {
            bytes: text.as_bytes(),
            view,
        })
    }
}

fn decode_poll_updates(
    text: &str,
    limit: u32,
    max_bytes: usize,
    offset: Option<i64>,
) -> Result<Vec<PollUpdate<'_>>, UpdateError> {
    struct RowsVisitor<'a> {
        limit: u32,
        max_bytes: usize,
        offset: Option<i64>,
        excess: &'a mut bool,
    }

    impl<'de> Visitor<'de> for RowsVisitor<'_> {
        type Value = Result<Vec<PollUpdate<'de>>, UpdateError>;

        fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
            out.write_str("an array of Bot API updates")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut updates = Vec::new();
            let mut min_id = self.offset;
            let mut first_error = None;
            for index in 0..=self.limit {
                if index == self.limit {
                    // The HTTP envelope already checked the tail's JSON framing.
                    // Reject excess cardinality without scanning it again.
                    let _ = seq.next_element_seed(RejectExtra(Some(self.excess)))?;
                    break;
                }
                let Some(raw) = seq.next_element::<&RawValue>()? else {
                    break;
                };
                // Keep inspecting cardinality after an outer envelope error.
                if first_error.is_none() {
                    match PollUpdate::parse(raw, self.max_bytes, min_id) {
                        Ok(update) => {
                            min_id = Some(update.view.id() + 1);
                            updates.push(update);
                        }
                        Err(error) => first_error = Some(error),
                    }
                }
            }
            Ok(first_error.map_or(Ok(updates), Err))
        }
    }

    // The HTTP envelope has already established that this result is complete
    // JSON. A wrong result shape is a protocol error, not a transient read.
    let invalid = || UpdateError::Invalid("invalid poll response array".into());
    let mut excess = false;
    let mut deserializer = serde_json::Deserializer::from_str(text);
    let updates = deserializer
        .deserialize_seq(RowsVisitor {
            limit,
            max_bytes,
            offset,
            excess: &mut excess,
        })
        .map_err(|_| {
            if excess {
                UpdateError::Invalid("poll response exceeded requested batch size".into())
            } else {
                invalid()
            }
        })?;
    deserializer.end().map_err(|_| invalid())?;
    updates
}

async fn timed_storage<T, F>(
    timeout: Duration,
    operation: impl FnOnce(StorageBudget) -> F,
) -> Result<T, StoreError>
where
    F: Future<Output = Result<T, StoreError>>,
{
    StorageBudget::run(timeout, STORAGE_TIMEOUT, operation).await
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PollReport {
    pub accepted: usize,
    pub duplicates: usize,
    pub next_offset: Option<i64>,
}

enum Retry {
    Cooldown,
    Wait(Deadline),
    Transient,
    Server,
}

impl Retry {
    fn for_error(error: &UpdateError) -> Option<Self> {
        match error {
            UpdateError::Api(ApiError::Rejected { retry_at, .. })
                if *retry_at != Deadline::default() =>
            {
                Some(Self::Cooldown)
            }
            UpdateError::Scope(ScopeError::Transport(TransportError::FloodWait(deadline))) => {
                Some(Self::Wait(*deadline))
            }
            UpdateError::Store(
                StoreError::Unavailable(_)
                | StoreError::Conflict
                | StoreError::Busy { .. }
                | StoreError::LeaseLost
                | StoreError::Capacity
                | StoreError::RecordCapacity,
            )
            | UpdateError::Api(
                ApiError::NotSent(_)
                | ApiError::Uncertain(_)
                | ApiError::Rejected {
                    code: 408 | 429, ..
                },
            )
            | UpdateError::Scope(
                ScopeError::TimedOut | ScopeError::Transport(TransportError::Retryable(_)),
            ) => Some(Self::Transient),
            UpdateError::Api(ApiError::Rejected {
                code: 500..=599, ..
            }) => Some(Self::Server),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub struct Poller {
    client: Client,
    ingress: Ingress,
    normalizer: Normalizer,
    resolver: Option<Arc<dyn ScopeResolver>>,
    config: PollConfig,
    clock: Clock,
    repository: Repository,
    control: Scope,
}

impl Poller {
    pub fn new(
        client: Client,
        ingress: Ingress,
        normalizer: Normalizer,
        config: PollConfig,
    ) -> Result<Self, UpdateError> {
        if client.bot() != normalizer.bot() {
            return Err(UpdateError::Invalid(
                "client and normalizer bot identities differ".into(),
            ));
        }
        let now = Instant::now();
        if !(1..=MAX_POLL_BATCH).contains(&config.batch_size)
            || Duration::from_secs(config.timeout_seconds.into())
                >= client.inner.config.request_timeout
            || config.lease_duration < Duration::from_millis(30)
            || config.storage_timeout.is_zero()
            || config.empty_delay.is_zero()
            || now.checked_add(config.storage_timeout).is_none()
            || now.checked_add(config.empty_delay).is_none()
            || config.allowed_updates.as_ref().is_some_and(|kinds| {
                kinds.len() > 128 || kinds.iter().any(|kind| kind.is_empty() || kind.len() > 128)
            })
        {
            return Err(UpdateError::Invalid(
                "invalid polling bounds/deadlines or HTTP timeout too short".into(),
            ));
        }
        if config.lease_duration.as_millis() > u128::from(u64::MAX) {
            return Err(UpdateError::Invalid(
                "polling lease duration is too large".into(),
            ));
        }
        let clock = Clock::new();
        if clock.deadline_after_wide(config.lease_duration) > u128::from(u64::MAX) {
            return Err(UpdateError::Invalid(
                "polling lease deadline overflow".into(),
            ));
        }
        if now.checked_add(config.lease_duration / 3).is_none() {
            return Err(UpdateError::Invalid(
                "polling lease heartbeat exceeds the timer range".into(),
            ));
        }
        let control = Scope {
            owner: None,
            viewport: "bot-api:polling".into(),
            ..Scope::private(client.bot(), UserId(client.bot().0))
        };
        let repository = ingress.repository().clone();
        Ok(Self {
            client,
            ingress,
            normalizer,
            resolver: None,
            config,
            clock,
            repository,
            control,
        })
    }
    pub fn with_scope_resolver(mut self, resolver: Arc<dyn ScopeResolver>) -> Self {
        self.resolver = Some(resolver);
        self
    }
    pub fn control_scope(&self) -> &Scope {
        &self.control
    }
    pub async fn cursor(&self) -> Result<Cursor, UpdateError> {
        let (_, state) = timed_storage(self.config.storage_timeout, |_| {
            self.repository.load(&self.control)
        })
        .await?;
        let checkpoint = state.polling.unwrap_or_default();
        checkpoint.validate(self.client.bot())?;
        Ok(Cursor {
            offset: checkpoint.position.map(|position| position.offset),
            committed_at_ms: checkpoint.committed_at_ms,
        })
    }

    /// One bounded batch. Reject malformed outer envelopes before any admission.
    /// After that check, an offset advances only through the durably accepted prefix.
    pub async fn poll_once(&self, cancel: &CancellationToken) -> Result<PollReport, UpdateError> {
        if cancel.is_cancelled() {
            return Err(UpdateError::Cancelled);
        }
        if self.request_deadline_reached() {
            return Err(request_deadline_elapsed());
        }
        let ttl = self.config.lease_duration;
        let storage_timeout = self.config.storage_timeout;
        let claim_budget = StorageBudget::new(storage_timeout, STORAGE_TIMEOUT)?;
        let (_, mut record) = claim_budget
            .acknowledge(self.repository.claim_state_using(
                &self.control,
                Uuid::new_v4(),
                LeaseTiming {
                    clock: &self.clock,
                    ttl,
                },
                (
                    Some(claim_budget),
                    Some((cancel, || UpdateError::Cancelled)),
                    self.client.request_deadline.map(|deadline| {
                        (deadline, request_deadline_elapsed as fn() -> UpdateError)
                    }),
                ),
            ))
            .await?;
        let grant = record.control.lease.expect("acknowledged polling lease");
        let revision = record.control.state_revision;
        let checkpoint = if cancel.is_cancelled() {
            Err(UpdateError::Cancelled)
        } else if self.request_deadline_reached() {
            Err(request_deadline_elapsed())
        } else {
            // Even a late acknowledgement supplies the token for release.
            claim_budget
                .check()
                .map_err(UpdateError::from)
                .and_then(|()| {
                    let checkpoint = record.state.polling.take().unwrap_or_default();
                    checkpoint.validate(self.client.bot())?;
                    Ok(checkpoint)
                })
        };
        drop(record);
        let result = match checkpoint {
            Ok(checkpoint) => {
                let work_cancel = cancel.child_token();
                let stop_heartbeat = CancellationToken::new();
                // Keep the large work future in one slot instead of moving
                // it through the join machinery and its polling closure.
                let mut owned =
                    std::pin::pin!(self.owned(grant.token, revision, checkpoint, &work_cancel));
                let (heartbeat, result) = tokio::join!(
                    // Check the last acknowledged expiry before resuming
                    // HTTP admission or processing on a wake for both.
                    biased;
                    async {
                        let result = self
                            .repository
                            .maintain_lease(
                                &self.control,
                                grant,
                                &self.clock,
                                ttl,
                                storage_timeout,
                                &stop_heartbeat,
                            )
                            .await;
                        if result.is_err() {
                            work_cancel.cancel();
                        }
                        result
                    },
                    async {
                        let result = owned.as_mut().await;
                        // Keep renewing through the last checkpoint even
                        // if the caller has requested cancellation.
                        stop_heartbeat.cancel();
                        result
                    }
                );
                heartbeat.map_err(UpdateError::from).and(result)
            }
            Err(error) => Err(error),
        };
        let release = timed_storage(storage_timeout, |budget| {
            self.repository
                .release_with(&self.control, grant.token, Some(budget))
        })
        .await
        .map_err(UpdateError::from);
        match (result, release) {
            (Ok(report), Ok(())) => Ok(report),
            (Ok(_) | Err(UpdateError::Cancelled), Err(error)) => Err(error),
            (Err(error), Err(release))
                if Retry::for_error(&error).is_some() && Retry::for_error(&release).is_none() =>
            {
                // A retryable poll failure must not hide a terminal release failure.
                Err(release)
            }
            (Err(error), _) => Err(error),
        }
    }

    async fn owned(
        &self,
        lease: LeaseToken,
        mut revision: u64,
        mut checkpoint: PollingCheckpoint,
        cancel: &CancellationToken,
    ) -> Result<PollReport, UpdateError> {
        // Telegram expires queued updates within 24 hours and may randomize IDs
        // after a week. Do not acknowledge lower IDs with an expired offset or
        // one whose age cannot be established after a clock rollback.
        let mut client = self.client.with_cancellation(cancel.clone());
        let now = self.clock.now();
        let route_position = checkpoint.route.as_ref().and_then(|route| {
            // The route belongs to the first row not yet checkpointed.
            // This offset may acknowledge its durable prefix, not the row.
            valid_until(route.received_at_ms, now).map(|end| (route.id, end))
        });
        let request_position = if checkpoint.route.is_some() {
            // The route supersedes the prefix, even when it has aged out.
            // The prefix may belong to an older sequence of Telegram IDs.
            route_position
        } else {
            checkpoint.position.and_then(|position| {
                valid_until(position.received_at_ms, now).map(|end| (position.offset, end))
            })
        };
        if let Some((_, expires)) = request_position {
            // A once-valid offset can expire while queued on cooldown.
            let deadline = self.clock.instant_at_ms(expires).ok_or_else(|| {
                UpdateError::Invalid("polling cursor expiry exceeds the timer range".into())
            })?;
            client.limit_deadline(deadline);
        }
        let offset = request_position.map(|(offset, _)| offset);
        let params = PollRequest {
            limit: self.config.batch_size,
            timeout: self.config.timeout_seconds,
            offset,
            allowed_updates: self.config.allowed_updates.as_deref(),
        };
        let mut body = Bytes::new();
        let response = client
            .request_raw_result_in("getUpdates", &params, &mut body)
            .await;
        // The client may already have a definite rejection when cancellation
        // interrupts cooldown publication. Do not turn it into a clean stop.
        if cancel.is_cancelled()
            && matches!(
                response,
                Ok(_) | Err(ApiError::NotSent(_) | ApiError::Uncertain(_))
            )
        {
            return Err(UpdateError::Cancelled);
        }
        let result = response?;
        let received_at_ms = self.clock.now();
        // Validate every outer envelope before admitting any update. Payloads
        // remain opaque here: typed normalization still advances a durable prefix.
        let updates = decode_poll_updates(
            result,
            self.config.batch_size,
            self.normalizer.max_bytes(),
            offset,
        )?;
        let empty = updates.is_empty();
        let mut report = PollReport::default();
        for PollUpdate { bytes, view } in updates {
            if cancel.is_cancelled() {
                return Err(UpdateError::Cancelled);
            }
            let id = view.id();
            let route = checkpoint
                .route
                .take()
                .filter(|_| route_position.is_some_and(|(pending, _)| pending == id));
            // Allocate only this exact row. A resolver or stored event must
            // not pin the full batch through its raw evidence.
            let observed_at = route.as_ref().map_or(received_at_ms, |r| r.received_at_ms);
            let mut envelope = self
                .normalizer
                .normalize_view(view, observed_at, || Bytes::copy_from_slice(bytes))?;
            if let Some(route) = route {
                envelope.scope = route.scope;
            } else if let Some(resolver) = self.resolver.as_deref() {
                envelope = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(UpdateError::Cancelled),
                    result = resolve(envelope, Some(resolver), self.client.bot(), self.config.storage_timeout) => result?,
                };
                validate_submission(&envelope)?;
                if cancel.is_cancelled() {
                    return Err(UpdateError::Cancelled);
                }
                checkpoint.route = Some(PendingPollRoute {
                    id,
                    received_at_ms,
                    scope: envelope.scope.clone(),
                });
                // Do not submit until the route write is acknowledged. A lost
                // acknowledgement may leave the binding for the next holder.
                revision = self.save_checkpoint(lease, revision, &checkpoint).await?;
            }
            let admission = {
                let budget = StorageBudget::new(self.config.storage_timeout, STORAGE_TIMEOUT)?;
                let submit =
                    std::pin::pin!(self.ingress.submit_before(envelope, Some(budget), |_| {}));
                let result = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(UpdateError::Cancelled),
                    result = submit => result?,
                };
                budget.check()?;
                result
            };
            match admission {
                Admission::Accepted => report.accepted += 1,
                Admission::Duplicate => report.duplicates += 1,
            }
            checkpoint.position = Some(PollPosition {
                offset: id + 1,
                received_at_ms: observed_at,
            });
            checkpoint.committed_at_ms = self.clock.now();
            checkpoint.route = None;
            // Once admission is acknowledged, finish its fenced checkpoint
            // even if cancellation arrives before the next row.
            revision = self.save_checkpoint(lease, revision, &checkpoint).await?;
        }
        if empty && (checkpoint.position.is_some() || checkpoint.route.is_some()) {
            if cancel.is_cancelled() {
                return Err(UpdateError::Cancelled);
            }
            // An authenticated empty response retires any offset or undelivered
            // route, including one omitted from the request because of age.
            checkpoint.position = None;
            checkpoint.committed_at_ms = self.clock.now();
            checkpoint.route = None;
            self.save_checkpoint(lease, revision, &checkpoint).await?;
        }
        if cancel.is_cancelled() {
            return Err(UpdateError::Cancelled);
        }
        report.next_offset = checkpoint.position.map(|position| position.offset);
        Ok(report)
    }

    async fn save_checkpoint(
        &self,
        lease: LeaseToken,
        revision: u64,
        checkpoint: &PollingCheckpoint,
    ) -> Result<u64, UpdateError> {
        let budget = StorageBudget::new(self.config.storage_timeout, STORAGE_TIMEOUT)?;
        Ok(self
            .repository
            .save_polling_checkpoint(
                &self.control,
                lease,
                revision,
                checkpoint.clone(),
                &self.clock,
                budget,
            )
            .await?)
    }

    /// Supervised by the caller. Retries only safe getUpdates/persistence work;
    /// permanent configuration/schema errors return to the application.
    /// Cancellation interrupts further work but does not hide a failure already
    /// observed while checkpointing or releasing the polling lease.
    pub async fn run(&self, cancel: &CancellationToken) -> Result<(), UpdateError> {
        let mut failures = 0u32;
        let request_deadline = self.wait_request_deadline();
        tokio::pin!(request_deadline);
        loop {
            if cancel.is_cancelled() {
                return Ok(());
            }
            let delay = match self.poll_once(cancel).await {
                Ok(report) => {
                    failures = 0;
                    if report.accepted + report.duplicates == 0 {
                        self.config.empty_delay
                    } else {
                        Duration::ZERO
                    }
                }
                Err(error) if cancel.is_cancelled() => {
                    return match error {
                        UpdateError::Cancelled => Ok(()),
                        other => Err(other),
                    };
                }
                // The client deadline stops another attempt, not checkpointing
                // or releasing the current lease. Keep the completed result's
                // error if it arrives after the request window has closed.
                Err(error) if self.request_deadline_reached() => return Err(error),
                Err(error) => match Retry::for_error(&error) {
                    Some(Retry::Cooldown) => {
                        // poll_once has already released the lease (or failed
                        // with a retryable release error) before waiting here.
                        let cooldown = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Ok(()),
                            _ = &mut request_deadline => return Err(request_deadline_elapsed()),
                            result = self.client.inner.rate.wait_before(
                                crate::rate::Key::Polling(self.client.bot()),
                                cancel,
                                self.client.request_deadline,
                            ) => result,
                        };
                        match cooldown {
                            Ok(()) => Duration::ZERO,
                            Err(crate::rate::Error::Cancelled) => return Ok(()),
                            Err(error) if error.is_retryable() => {
                                failures = failures.saturating_add(1);
                                Duration::from_millis(100u64.saturating_mul(1 << failures.min(8)))
                            }
                            Err(error) => return Err(ApiError::cooldown_admission(error).into()),
                        }
                    }
                    Some(Retry::Wait(deadline)) => deadline.remaining(self.clock.now_nanos()),
                    Some(Retry::Transient) => {
                        failures = failures.saturating_add(1);
                        Duration::from_millis(100u64.saturating_mul(1 << failures.min(8)))
                    }
                    Some(Retry::Server) => {
                        failures = failures.saturating_add(1);
                        Duration::from_secs(1 << failures.min(5))
                    }
                    None => return Err(error),
                },
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                _ = &mut request_deadline => return Err(request_deadline_elapsed()),
                _ = sleep_full(delay) => {},
            }
        }
    }

    fn request_deadline_reached(&self) -> bool {
        self.client
            .request_deadline
            .is_some_and(|end| Instant::now() >= end)
    }

    async fn wait_request_deadline(&self) {
        if let Some(deadline) = self.client.request_deadline {
            sleep_until(deadline).await;
        } else {
            std::future::pending().await
        }
    }
}

fn request_deadline_elapsed() -> UpdateError {
    ApiError::NotSent("no further poll can start after the client request deadline".into()).into()
}

#[derive(Clone)]
pub struct Webhook {
    secret: Arc<[u8]>,
    ingress: Ingress,
    normalizer: Normalizer,
    resolver: Option<Arc<dyn ScopeResolver>>,
    clock: Clock,
    resolver_timeout: Duration,
}
impl Webhook {
    pub fn new(
        secret: String,
        ingress: Ingress,
        normalizer: Normalizer,
    ) -> Result<Self, UpdateError> {
        if secret.is_empty()
            || secret.len() > 256
            || !secret
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        {
            return Err(UpdateError::Invalid(
                "webhook secret must be 1..256 ASCII letters/digits/underscore/hyphen".into(),
            ));
        }
        Ok(Self {
            secret: secret.into_bytes().into(),
            ingress,
            normalizer,
            resolver: None,
            clock: Clock::new(),
            resolver_timeout: Duration::from_secs(10),
        })
    }
    pub fn with_scope_resolver(mut self, resolver: Arc<dyn ScopeResolver>) -> Self {
        self.resolver = Some(resolver);
        self
    }

    pub fn with_resolver_timeout(mut self, duration: Duration) -> Result<Self, UpdateError> {
        if duration.is_zero() || tokio::time::Instant::now().checked_add(duration).is_none() {
            return Err(UpdateError::Invalid("invalid resolver timeout".into()));
        }
        self.resolver_timeout = duration;
        Ok(self)
    }

    /// The HTTP host must also bound its request body before collecting Bytes.
    /// Return a success HTTP status only after this method returns Ok.
    pub async fn accept(
        &self,
        secret_header: Option<&str>,
        body: Bytes,
    ) -> Result<Admission, UpdateError> {
        let provided = secret_header.ok_or(UpdateError::Unauthorized)?;
        if !bool::from(self.secret.as_ref().ct_eq(provided.as_bytes())) {
            return Err(UpdateError::Unauthorized);
        }
        let envelope = self.normalizer.normalize(body, self.clock.now())?;
        let envelope = resolve(
            envelope,
            self.resolver.as_deref(),
            self.normalizer.bot(),
            self.resolver_timeout,
        )
        .await?;
        Ok(self.ingress.submit(envelope).await?)
    }

    /// Suggested status for an HTTP host. Accepted/duplicate updates use 200.
    pub fn error_status(error: &UpdateError) -> u16 {
        match error {
            UpdateError::Unauthorized => 401,
            UpdateError::TooLarge | UpdateError::Store(StoreError::InboxEventTooLarge { .. }) => {
                413
            }
            UpdateError::Invalid(_) => 400,
            _ => 503,
        }
    }
}

async fn resolve(
    envelope: Envelope,
    resolver: Option<&dyn ScopeResolver>,
    bot: BotId,
    timeout: Duration,
) -> Result<Envelope, UpdateError> {
    let work = resolve_scope(envelope, resolver, bot);
    let resolved = if resolver.is_some() {
        let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
            UpdateError::Invalid("scope resolution deadline is out of range".into())
        })?;
        let result = before_deadline(deadline, work)
            .await
            .ok_or(ScopeError::TimedOut)?;
        // Tokio cannot interrupt a resolver that finishes in the same poll.
        // Keep definite resolver errors, especially the original flood wait.
        if result.is_ok() && Instant::now() >= deadline {
            return Err(ScopeError::TimedOut.into());
        }
        result
    } else {
        work.await
    };
    resolved.map_err(|error| match error {
        ResolveScopeError::Resolver(error) => error.into(),
        ResolveScopeError::WrongBot => {
            UpdateError::Invalid("scope resolver cannot change bot identity".into())
        }
    })
}
