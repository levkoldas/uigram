//! Shared durable dispatch claims, bounded receipts and explicit outcome resolution.
use crate::{
    model::{BotId, Scope, Target},
    rate::{Deadline, RateController},
    receipt::Protocol,
    store::{
        OperationId, PayloadSizeError, RecordChange, Repository, StateRow, StorageBudget, Store,
        StoreError, state_payload_size, write_state,
    },
    time::{Clock, DispatchInterrupted, before_deadline, dispatch_before},
    transport::TransportError,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
fn uncertain() -> TransportError {
    TransportError::Uncertain("operation response is incomplete, invalid or mismatched".into())
}

fn deadline(timeout: Duration) -> Result<Instant, StoreError> {
    Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| StoreError::Invalid("durable operation deadline is out of range".into()))
}

pub(crate) struct ClaimAdmission<'a> {
    rate: &'a RateController,
    bot: BotId,
    cancel: &'a CancellationToken,
    cutoff: Instant,
}

pub(crate) enum AdmissionError {
    Cancelled,
    Deferred(Deadline),
    Rate(crate::rate::Error),
    TimedOut,
}

impl<'a> ClaimAdmission<'a> {
    pub(crate) fn new(
        rate: &'a RateController,
        bot: BotId,
        cancel: &'a CancellationToken,
        cutoff: Instant,
    ) -> Self {
        Self {
            rate,
            bot,
            cancel,
            cutoff,
        }
    }

    pub(crate) fn check_cancelled(&self) -> Result<(), AdmissionError> {
        if self.cancel.is_cancelled() {
            return Err(AdmissionError::Cancelled);
        }
        Ok(())
    }

    pub(crate) async fn check(&self) -> Result<(), AdmissionError> {
        let retry_at = self
            .rate
            .admission_deadline(self.bot, self.cancel, Some(self.cutoff))
            .await
            .map_err(|error| match error {
                crate::rate::Error::Cancelled => AdmissionError::Cancelled,
                other => AdmissionError::Rate(other),
            })?;
        self.check_cancelled()?;
        if let Some(retry_at) = retry_at {
            return Err(AdmissionError::Deferred(retry_at));
        }
        if Instant::now() >= self.cutoff {
            return Err(AdmissionError::TimedOut);
        }
        Ok(())
    }
}

/// Check bounded wire identities without allocating or changing their order.
/// Call after validating the batch size against N.
pub(crate) fn distinct_ids<const N: usize>(ids: impl ExactSizeIterator<Item = i64>) -> bool {
    if ids.len() < 2 {
        return true;
    }
    let mut scratch = [0; N];
    let used = &mut scratch[..ids.len()];
    for (slot, id) in used.iter_mut().zip(ids) {
        *slot = id;
    }
    used.sort_unstable();
    !used.array_windows::<2>().any(|[a, b]| a == b)
}

/// Bound retained rejection evidence independently of the operation's lifetime.
pub const MAX_PREPARATION_RENEWALS: usize = 8;

/// A built-in durable operation. The journal's supported command types are sealed.
pub trait Command:
    sealed::JournalSlot
    + Clone
    + std::fmt::Debug
    + PartialEq
    + Serialize
    + DeserializeOwned
    + Send
    + Sync
    + 'static
{
    type Outcome: Outcome<Command = Self>;
    const PREFIX: &'static str;
    const VIEWPORT: &'static str;
    /// Bound for receipt fields excluding the repeated command. Includes JSON expansion.
    const RECEIPT_OVERHEAD: usize;
    /// Reserve this command's worst-case receipt before dispatch. Defaults to the
    /// domain bound; heterogeneous domains may choose a tighter per-action bound.
    fn receipt_overhead(&self) -> usize {
        Self::RECEIPT_OVERHEAD
    }
    fn id(&self) -> OperationId;
    fn bot(&self) -> BotId;
    fn protocol(&self) -> Protocol;
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError>;
    /// Validate current eligibility at a Unix timestamp in seconds. The journal
    /// advances its epoch monotonically for the lifetime of this instance.
    fn validate_at(&self, now: u64) -> Result<(), TransportError>;
    /// Validate eligibility with millisecond precision when the domain needs it.
    /// Existing seconds-based domains retain the same timestamp conversion.
    fn validate_at_ms(&self, now: u64) -> Result<(), TransportError> {
        self.validate_at(now / 1000)
    }
    /// Recheck time-sensitive eligibility after an acknowledged claim. The
    /// validator must return a definite non-dispatch error on failure.
    const RECHECK_DEADLINE_AFTER_CLAIM: bool = false;
    /// Opt in only for a prepared command whose definite expiry proves that its
    /// submission was not applied. Ordinary commands cannot change preparation.
    fn can_renew_preparation(&self) -> bool {
        false
    }
    /// Preserve all authorized intent while replacing the rejected preparation.
    /// Must reject the same remote preparation identity, including older ones.
    fn permits_preparation_replacement(&self, _replacement: &Self) -> bool {
        false
    }
}
pub trait Outcome:
    Clone + std::fmt::Debug + PartialEq + Serialize + DeserializeOwned + Send + Sync + 'static
{
    type Command: Command<Outcome = Self>;
    fn command(&self) -> &Self::Command;
    fn validate(&self) -> Result<(), TransportError>;
    /// Domains with an attempt-bound review receipt must preserve that fence
    /// during dispatch, explicit resolution and restored-record validation.
    fn validate_attempt(&self, _attempt: OperationId) -> Result<(), TransportError> {
        Ok(())
    }
    fn complete(&self) -> bool;
    /// Positive evidence that prevents resolving the whole attempt as `NotSent`.
    /// An acknowledged verification challenge qualifies even if it does not
    /// confirm settlement or delivery.
    fn has_deliveries(&self) -> bool;
    /// A resolved outcome must retain every confirmed positive and negative fact.
    fn preserves(&self, partial: &Self) -> bool;
}
/// One dispatch attempt. Except for `Uncertain` and `NotModified`, an error
/// must establish that the command did not take effect.
#[async_trait::async_trait]
pub trait Transport<C: Command>: Send + Sync {
    fn bot(&self) -> BotId;
    fn protocol(&self) -> Protocol;
    async fn execute(
        &self,
        command: &C,
        cancel: &CancellationToken,
    ) -> Result<C::Outcome, TransportError>;
}

#[derive(Debug, thiserror::Error)]
pub enum Error<R: Outcome> {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Rate(#[from] crate::rate::Error),
    #[error("durable operation journal access or admission cancelled")]
    Cancelled,
    #[error("command ID already belongs to different durable operation intent")]
    Conflict,
    #[error("durable operation attempt {0:?} is in flight; quiesce before resolution")]
    InFlight(OperationId),
    #[error("durable operation preparation expired in attempt {0:?}")]
    PreparationExpired(OperationId),
    #[error("durable operation preparation renewal limit reached")]
    PreparationRenewalLimit,
    #[error("durable operation attempt {attempt:?} needs explicit resolution")]
    Uncertain {
        attempt: OperationId,
        partial: Option<Box<R>>,
    },
    /// An active cooldown prevents a claim. A fresh command may not exist in
    /// the journal yet.
    #[error("durable operation command is deferred until {0:?}")]
    Deferred(Deadline),
    #[error(
        "durable operation flood deadline {retry_at:?} is journaled but shared publication failed: {source}"
    )]
    CooldownNotPublished {
        retry_at: Deadline,
        source: crate::rate::Error,
    },
    /// The RPC outcome is returned as evidence. Inspect/resolve; never resend.
    #[error("durable operation attempt {attempt:?} outcome could not be persisted: {source}")]
    OutcomeNotStored {
        attempt: OperationId,
        outcome: Box<Result<R, TransportError>>,
        source: StoreError,
    },
}

impl<R: Outcome> From<AdmissionError> for Error<R> {
    fn from(error: AdmissionError) -> Self {
        match error {
            AdmissionError::Cancelled => Self::Cancelled,
            AdmissionError::Deferred(retry_at) => Self::Deferred(retry_at),
            AdmissionError::Rate(error) => Self::Rate(error),
            AdmissionError::TimedOut => Self::Transport(TransportError::Retryable(
                "durable operation admission timed out before claim".into(),
            )),
        }
    }
}
#[derive(Debug, Clone)]
pub struct Config {
    /// Includes intent and the raw response, measured as compact JSON. No automatic eviction.
    pub max_bytes: usize,
    /// Bound for each journal storage operation, including completion.
    pub io_timeout: Duration,
    /// Separate budgets for the pre-claim cooldown check and for dispatch.
    /// Read-only preparation shares one such budget with cooldown admission.
    pub request_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            max_bytes: 8 * 1024 * 1024,
            io_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(30),
        }
    }
}
#[derive(Clone, PartialEq, Eq, Deserialize)]
pub enum Status<R> {
    Ready {
        retry_at: Deadline,
    },
    /// Definite non-dispatch waiting on local admission, never a shared cooldown.
    Throttled {
        retry_at: Deadline,
    },
    InFlight,
    /// A definite rejection is durable. Only a fenced preparation replacement
    /// may make this command dispatchable again; elapsed time cannot do so.
    PreparationExpired,
    Uncertain {
        partial: Option<Box<R>>,
    },
    Confirmed {
        outcome: Box<R>,
    },
    /// A broadcast recipient's definite refusal. Replaying the same command
    /// returns the saved refusal instead of starting another attempt.
    Forbidden {
        reason: String,
    },
}

impl<R: std::fmt::Debug> std::fmt::Debug for Status<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ready { retry_at } => {
                f.debug_struct("Ready").field("retry_at", retry_at).finish()
            }
            Self::Throttled { retry_at } => f
                .debug_struct("Throttled")
                .field("retry_at", retry_at)
                .finish(),
            Self::InFlight => f.write_str("InFlight"),
            Self::PreparationExpired => f.write_str("PreparationExpired"),
            Self::Uncertain { partial } => f
                .debug_struct("Uncertain")
                .field("partial", partial)
                .finish(),
            Self::Confirmed { outcome } => f
                .debug_struct("Confirmed")
                .field("outcome", outcome)
                .finish(),
            Self::Forbidden { .. } => f.debug_struct("Forbidden").finish_non_exhaustive(),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(bound = "", deny_unknown_fields)]
pub struct Snapshot<C: Command> {
    pub command: C,
    /// Fences completion/resolution of one attempt. Command ID remains stable.
    /// A replacement awaiting its first claim still shows the rejected attempt.
    pub attempt: OperationId,
    pub attempts: u32,
    pub status: Status<C::Outcome>,
    /// Exact rejected preparations and their dispatch fences, oldest first.
    pub preparation_rejections: Vec<PreparationRejection<C>>,
}
impl<C: Command + Eq> Eq for Snapshot<C> where C::Outcome: Eq {}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound = "", deny_unknown_fields)]
pub struct PreparationRejection<C: Command> {
    pub command: C,
    pub attempt: OperationId,
    pub attempts: u32,
}

// One write representation for claims, settlement and owned snapshots.
#[derive(Serialize)]
#[serde(rename = "Status")]
enum StatusRef<'a, R> {
    Ready { retry_at: Deadline },
    Throttled { retry_at: Deadline },
    InFlight,
    PreparationExpired,
    Uncertain { partial: Option<&'a R> },
    Confirmed { outcome: &'a R },
    Forbidden { reason: &'a str },
}

impl<R: Clone> StatusRef<'_, R> {
    fn to_owned_status(&self) -> Status<R> {
        match *self {
            Self::Ready { retry_at } => Status::Ready { retry_at },
            Self::Throttled { retry_at } => Status::Throttled { retry_at },
            Self::InFlight => Status::InFlight,
            Self::PreparationExpired => Status::PreparationExpired,
            Self::Uncertain { partial } => Status::Uncertain {
                partial: partial.map(|outcome| Box::new(outcome.clone())),
            },
            Self::Confirmed { outcome } => Status::Confirmed {
                outcome: Box::new(outcome.clone()),
            },
            Self::Forbidden { reason } => Status::Forbidden {
                reason: reason.to_owned(),
            },
        }
    }
}

impl<R> Status<R> {
    fn as_ref(&self) -> StatusRef<'_, R> {
        match self {
            Self::Ready { retry_at } => StatusRef::Ready {
                retry_at: *retry_at,
            },
            Self::Throttled { retry_at } => StatusRef::Throttled {
                retry_at: *retry_at,
            },
            Self::InFlight => StatusRef::InFlight,
            Self::PreparationExpired => StatusRef::PreparationExpired,
            Self::Uncertain { partial } => StatusRef::Uncertain {
                partial: partial.as_deref(),
            },
            Self::Confirmed { outcome } => StatusRef::Confirmed { outcome },
            Self::Forbidden { reason } => StatusRef::Forbidden { reason },
        }
    }
}

impl<R: Serialize> Serialize for Status<R> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.as_ref().serialize(serializer)
    }
}

#[derive(Serialize)]
#[serde(rename = "Snapshot", bound = "")]
struct SnapshotRef<'a, C: Command> {
    command: &'a C,
    attempt: OperationId,
    attempts: u32,
    status: &'a StatusRef<'a, C::Outcome>,
    preparation_rejections: &'a [PreparationRejection<C>],
}

impl<C: Command> Snapshot<C> {
    fn with_status<'a>(&'a self, status: &'a StatusRef<'a, C::Outcome>) -> SnapshotRef<'a, C> {
        SnapshotRef {
            command: &self.command,
            attempt: self.attempt,
            attempts: self.attempts,
            status,
            preparation_rejections: &self.preparation_rejections,
        }
    }
}

impl<C: Command> Serialize for Snapshot<C> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.with_status(&self.status.as_ref())
            .serialize(serializer)
    }
}

macro_rules! journal_records {
    ($($variant:ident: $command:ty),+ $(,)?) => {
        #[derive(Clone, PartialEq, Serialize, Deserialize)]
        pub enum JournalRecord {
            $($variant(Snapshot<$command>)),+
        }

        $(
            impl JournalSlot for $command {
                const TAG: &'static str = stringify!($variant);

                fn extract(entry: JournalRecord) -> Option<Snapshot<Self>> {
                    match entry {
                        JournalRecord::$variant(snapshot) => Some(snapshot),
                        _ => None,
                    }
                }

                fn wrap(snapshot: Snapshot<Self>) -> JournalRecord {
                    JournalRecord::$variant(snapshot)
                }

                fn snapshot_mut(entry: &mut JournalRecord) -> Option<&mut Snapshot<Self>> {
                    match entry {
                        JournalRecord::$variant(snapshot) => Some(snapshot),
                        _ => None,
                    }
                }
            }
        )+
    };
}

mod sealed {
    use super::{Command, Snapshot};
    use serde::{Deserialize, Serialize};

    pub trait JournalSlot: Sized {
        const TAG: &'static str;
        fn extract(entry: JournalRecord) -> Option<Snapshot<Self>>
        where
            Self: Command;
        fn wrap(snapshot: Snapshot<Self>) -> JournalRecord
        where
            Self: Command;
        fn snapshot_mut(entry: &mut JournalRecord) -> Option<&mut Snapshot<Self>>
        where
            Self: Command;
    }

    journal_records! {
        AdministrationAction: crate::administration::action::Command,
        AlbumDelivery: crate::album::Command,
        BotProfile: crate::profile::bot::Command,
        BusinessControl: crate::business::control::Command,
        BusinessPhoto: crate::business::photo::Command,
        CallbackReply: crate::callback_reply::Command,
        CommandMenu: crate::command_menu::Command,
        ForumTopic: crate::forum::Command,
        Forwarding: crate::forwarding::Command,
        GameScore: crate::game::SetScore,
        GameText: crate::game::text::Command,
        GiftControl: crate::gift::control::Command,
        InlinePrepared: crate::inline::prepared::Command,
        InvoiceSend: crate::invoice::Command,
        JoinDecision: crate::administration::join_batch::Command,
        ManagedBot: crate::managed::Command,
        MiniAppResponse: crate::mini_app::Command,
        PaymentSubmission: crate::payment::Command,
        ProfileEmojiStatus: crate::profile::emoji_status::Command,
        StarsTransfer: crate::stars::transfer::Command,
        StickerOperation: crate::sticker::Command,
        StoryOperation: crate::story::Command,
        SuggestedPost: crate::suggested_post::Command,
        Verification: crate::verification::Command,
        WidgetControl: crate::widget::control::Command,
    }
}

pub(crate) use sealed::JournalRecord;

impl std::fmt::Debug for JournalRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JournalRecord").finish_non_exhaustive()
    }
}

// A borrowed view of the tagged journal record for admission sizing only.
struct EntrySize<'a, C: Command>(SnapshotRef<'a, C>);

impl<C: Command> Serialize for EntrySize<'_, C> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut entry = serializer.serialize_map(Some(1))?;
        entry.serialize_entry(C::TAG, &self.0)?;
        entry.end()
    }
}

// Retain the same nesting allowance even though the typed slot no longer
// sits inside an application data map. Entry and Snapshot wrap the status.
const ENTRY_PARENT_DEPTH: u8 = 3;
const STATUS_PARENT_DEPTH: u8 = ENTRY_PARENT_DEPTH + 2;

struct LoadedEntry<C: Command> {
    row: StateRow,
    snapshot: Snapshot<C>,
}

struct Attempt<C: Command> {
    id: OperationId,
    attempts: u32,
    preparation_rejections: Vec<PreparationRejection<C>>,
}

struct Acquired<C: Command> {
    row: StateRow,
    entry_base_bytes: usize,
    attempt: Attempt<C>,
}

enum Confirmation<C: Command> {
    Existing(Snapshot<C>),
    Settled(Attempt<C>, C::Outcome),
}

#[derive(Clone, Copy)]
enum ForbiddenPolicy {
    Retry,
    Retain,
}

enum Claim<C: Command> {
    // Keep the claimed state off the async frame across transport I/O.
    Acquired(Box<Acquired<C>>),
    Existing(Snapshot<C>, u64),
}

/// Requires quiescing the original dispatch and external authoritative evidence.
/// Elapsed time, cancellation and missing responses are not proof of non-delivery.
#[derive(Debug, Clone)]
pub enum Resolution<R> {
    Confirmed(Box<R>),
    NotSent,
}
pub struct Journal<C: Command> {
    marker: std::marker::PhantomData<fn() -> C>,
    repository: Repository,
    config: Config,
    rate: Arc<RateController>,
    clock: Clock,
}
impl<C: Command> Journal<C> {
    pub fn new(store: Arc<dyn Store>, config: Config) -> Result<Self, Error<C::Outcome>> {
        if config.max_bytes == 0
            || config.max_bytes > 16 * 1024 * 1024
            || [config.io_timeout, config.request_timeout]
                .into_iter()
                .any(|d| d.is_zero() || tokio::time::Instant::now().checked_add(d).is_none())
        {
            return Err(invalid("invalid durable operation journal bounds").into());
        }
        let rate = RateController::persistent(store.clone()).with_io_timeout(config.io_timeout)?;
        Ok(Self {
            marker: std::marker::PhantomData,
            repository: Repository::new(store),
            config,
            rate: Arc::new(rate),
            clock: Clock::new(),
        })
    }
    pub fn rate_controller(&self) -> &Arc<RateController> {
        &self.rate
    }
    /// Prepare a command without dispatching it. A successful read is usable
    /// only within the budget shared with cooldown admission.
    pub(crate) async fn read_preparation(
        &self,
        bot: BotId,
        cancel: &CancellationToken,
        name: &'static str,
        read: impl AsyncFnOnce(&CancellationToken) -> Result<C, TransportError>,
    ) -> Result<C, Error<C::Outcome>> {
        let cutoff = deadline(self.config.request_timeout)?;
        let timed_out = || {
            Error::Transport(TransportError::Retryable(format!(
                "{name} deadline elapsed"
            )))
        };
        let check = || {
            if cancel.is_cancelled() {
                Err(Error::Cancelled)
            } else if Instant::now() >= cutoff {
                Err(timed_out())
            } else {
                Ok(())
            }
        };
        let child = cancel.child_token();
        let _guard = child.drop_guard_ref();
        let result = tokio::select! { biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            result = before_deadline(cutoff, async {
                self.rate.wait_before(bot, &child, Some(cutoff)).await.map_err(|error| match error {
                    crate::rate::Error::Cancelled => Error::Cancelled,
                    other => Error::Rate(other),
                })?;
                check()?;
                read(&child).await.map_err(Error::Transport)
            }) => result.ok_or_else(timed_out)?,
        };
        child.cancel();
        if let Err(Error::Transport(TransportError::FloodWait(retry_at))) = &result {
            self.rate.restore(bot, *retry_at);
            // Preserve the definite rejection; a failed publication stays dirty.
            let _ = self.rate.publish_before(bot, cancel, Some(cutoff)).await;
        }
        let command = result?;
        check()?;
        Ok(command)
    }
    /// Keyed only by bot + command ID. Retargeting or switching protocol cannot
    /// obtain an independent dispatch claim for the same command.
    pub fn partition(command: &C) -> Result<Scope, TransportError> {
        command.validate(command.bot(), command.protocol())?;
        Self::partition_id(command.bot(), command.id())
    }
    pub(crate) fn partition_id(bot: BotId, id: OperationId) -> Result<Scope, TransportError> {
        if bot.0 <= 0 || id.0.is_nil() {
            return Err(invalid("invalid durable operation identity"));
        }
        Ok(Scope {
            bot,
            target: Target::Inline {
                id: format!("{}{}", C::PREFIX, id.0),
            },
            owner: None,
            viewport: C::VIEWPORT.into(),
        })
    }
    fn corrupt_entry() -> StoreError {
        StoreError::Corrupt("invalid durable operation journal identity or receipt".into())
    }

    fn extract_snapshot(row: &mut StateRow) -> Result<Snapshot<C>, StoreError> {
        row.state
            .operation
            .take()
            .and_then(|entry| C::extract(*entry))
            .ok_or_else(Self::corrupt_entry)
    }

    fn snapshot_mut(row: &mut StateRow) -> Result<&mut Snapshot<C>, StoreError> {
        row.state
            .operation
            .as_deref_mut()
            .and_then(C::snapshot_mut)
            .ok_or_else(Self::corrupt_entry)
    }

    // Move the command and any retained receipt out of the loaded state.
    pub(crate) fn take_snapshot(
        &self,
        row: &mut StateRow,
        bot: BotId,
        id: OperationId,
    ) -> Result<Snapshot<C>, StoreError> {
        let snapshot = Self::extract_snapshot(row)?;
        self.validate_snapshot(&snapshot, bot, id)?;
        Ok(snapshot)
    }

    fn validate_snapshot(
        &self,
        snapshot: &Snapshot<C>,
        bot: BotId,
        id: OperationId,
    ) -> Result<usize, StoreError> {
        let corrupt = Self::corrupt_entry;
        let entry_bytes = Self::entry_size(
            snapshot.with_status(&snapshot.status.as_ref()),
            self.config.max_bytes,
        )
        .map_err(|_| corrupt())?;
        if snapshot.attempts == 0
            || snapshot.attempt.0.is_nil()
            || snapshot.command.bot() != bot
            || snapshot.command.id() != id
            || snapshot
                .command
                .validate(snapshot.command.bot(), snapshot.command.protocol())
                .is_err()
        {
            return Err(corrupt());
        }
        self.validate_preparations(snapshot)
            .map_err(|_| corrupt())?;
        let receipt = match &snapshot.status {
            Status::Confirmed { outcome } => {
                if !outcome.complete() {
                    return Err(corrupt());
                }
                Some(outcome)
            }
            Status::Uncertain {
                partial: Some(outcome),
            } => {
                if outcome.complete() {
                    return Err(corrupt());
                }
                Some(outcome)
            }
            Status::Forbidden { reason }
                if reason
                    .chars()
                    .nth(crate::broadcast::MAX_FAILURE_REASON_CHARS)
                    .is_some() =>
            {
                return Err(corrupt());
            }
            _ => None,
        };
        if receipt.is_some_and(|outcome| {
            *outcome.command() != snapshot.command
                || outcome.validate().is_err()
                || outcome.validate_attempt(snapshot.attempt).is_err()
        }) {
            return Err(corrupt());
        }
        Ok(entry_bytes)
    }
    fn payload_size(value: &impl Serialize, limit: usize, depth: u8) -> Result<usize, StoreError> {
        state_payload_size(value, limit, depth).map_err(|error| match error {
            PayloadSizeError::TooLarge => StoreError::Capacity,
            PayloadSizeError::TooDeep => {
                StoreError::Invalid("durable operation journal exceeds record nesting limit".into())
            }
            PayloadSizeError::Encoding => {
                StoreError::Invalid("durable operation journal entry cannot be encoded".into())
            }
        })
    }

    fn entry_size(snapshot: SnapshotRef<'_, C>, limit: usize) -> Result<usize, StoreError> {
        Self::payload_size(&EntrySize(snapshot), limit, ENTRY_PARENT_DEPTH)
    }

    fn in_flight_base_size(entry_bytes: usize) -> Result<usize, StoreError> {
        let status_bytes = Self::payload_size(
            &StatusRef::<C::Outcome>::InFlight,
            entry_bytes,
            STATUS_PARENT_DEPTH,
        )?;
        Ok(entry_bytes - status_bytes)
    }

    // Space for the duplicated command and worst-case receipt is reserved
    // against the complete InFlight entry, including rejected preparations.
    fn claim_limit(&self, command: &C) -> Result<usize, StoreError> {
        let available = self
            .config
            .max_bytes
            .checked_sub(command.receipt_overhead())
            .ok_or(StoreError::Capacity)?;
        let intent = Self::payload_size(command, available, 0)?;
        Ok(available - intent)
    }
    fn validate_preparations(&self, snapshot: &Snapshot<C>) -> Result<(), StoreError> {
        let invalid =
            || StoreError::Corrupt("invalid operation preparation rejection chain".into());
        let history = &snapshot.preparation_rejections;
        if history.len() > MAX_PREPARATION_RENEWALS
            || (!history.is_empty() || matches!(snapshot.status, Status::PreparationExpired))
                && !snapshot.command.can_renew_preparation()
        {
            return Err(invalid());
        }
        for (index, rejected) in history.iter().enumerate() {
            if rejected.attempt.0.is_nil()
                || rejected.attempts == 0
                || rejected.attempts > snapshot.attempts
                || rejected.command.id() != snapshot.command.id()
                || rejected.command.bot() != snapshot.command.bot()
                || rejected.command.protocol() != snapshot.command.protocol()
                || !rejected.command.can_renew_preparation()
                || rejected
                    .command
                    .validate(rejected.command.bot(), rejected.command.protocol())
                    .is_err()
                || !rejected
                    .command
                    .permits_preparation_replacement(&snapshot.command)
                || history[..index].iter().any(|previous| {
                    previous.attempt == rejected.attempt
                        || previous.attempts >= rejected.attempts
                        || !previous
                            .command
                            .permits_preparation_replacement(&rejected.command)
                })
                || (rejected.attempt == snapshot.attempt)
                    != (rejected.attempts == snapshot.attempts)
                || rejected.attempts == snapshot.attempts
                    && (index + 1 != history.len()
                        || !matches!(snapshot.status, Status::Ready { retry_at } if retry_at == Deadline::default()))
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    pub async fn inspect(
        &self,
        command: &C,
        cancel: &CancellationToken,
    ) -> Result<Option<Snapshot<C>>, Error<C::Outcome>> {
        command.validate(command.bot(), command.protocol())?;
        let snapshot = self.inspect_id(command.bot(), command.id(), cancel).await?;
        if snapshot.as_ref().is_some_and(|s| s.command != *command) {
            return Err(Error::Conflict);
        }
        Ok(snapshot)
    }

    /// Recover the original command and receipt without regenerating remote
    /// preparation data. The complete stored identity and outcome are validated.
    pub async fn inspect_id(
        &self,
        bot: BotId,
        id: OperationId,
        cancel: &CancellationToken,
    ) -> Result<Option<Snapshot<C>>, Error<C::Outcome>> {
        let partition = Self::partition_id(bot, id)?;
        self.inspect_partition(&partition, id, cancel)
            .await
            .map(|entry| entry.map(|entry| entry.snapshot))
    }

    async fn inspect_partition(
        &self,
        partition: &Scope,
        id: OperationId,
        cancel: &CancellationToken,
    ) -> Result<Option<LoadedEntry<C>>, Error<C::Outcome>> {
        StorageBudget::new(
            self.config.io_timeout,
            "durable operation inspection timed out",
        )?
        .read_cancellable(self.load_entry(partition, id), cancel, || Error::Cancelled)
        .await
    }
    async fn load_entry(
        &self,
        partition: &Scope,
        id: OperationId,
    ) -> Result<Option<LoadedEntry<C>>, StoreError> {
        self.repository
            .backend()
            .load_state(partition)
            .await?
            .map(|mut row| {
                let snapshot = self.take_snapshot(&mut row, partition.bot, id)?;
                Ok(LoadedEntry { row, snapshot })
            })
            .transpose()
    }
    /// Check retry eligibility without taking ownership of a reusable snapshot.
    /// A false result leaves a retained outcome to return.
    async fn can_retry_existing(
        &self,
        snapshot: &Snapshot<C>,
        command: &C,
        now_ms: u64,
        cancel: &CancellationToken,
    ) -> Result<bool, Error<C::Outcome>> {
        if snapshot.command != *command {
            return Err(Error::Conflict);
        }
        let retry_at = match &snapshot.status {
            Status::InFlight => return Err(Error::InFlight(snapshot.attempt)),
            Status::PreparationExpired => return Err(Error::PreparationExpired(snapshot.attempt)),
            Status::Uncertain { .. } | Status::Confirmed { .. } | Status::Forbidden { .. } => {
                return Ok(false);
            }
            Status::Ready { retry_at } | Status::Throttled { retry_at } => *retry_at,
        };
        if retry_at.as_millis() > u128::from(now_ms) {
            if matches!(snapshot.status, Status::Ready { .. }) {
                // The process may have stopped after journaling the flood
                // rejection but before publishing it for the rest of the bot.
                self.rate.restore(command.bot(), retry_at);
                self.rate
                    .publish(command.bot(), cancel)
                    .await
                    .map_err(|source| match source {
                        crate::rate::Error::Cancelled => Error::Cancelled,
                        source => Error::CooldownNotPublished { retry_at, source },
                    })?;
            }
            Err(Error::Deferred(retry_at))
        } else {
            Ok(true)
        }
    }
    fn existing_confirmation(snapshot: Snapshot<C>) -> Result<Confirmation<C>, Error<C::Outcome>> {
        match snapshot.status {
            Status::Confirmed { .. } => Ok(Confirmation::Existing(snapshot)),
            Status::Uncertain { partial } => Err(Error::Uncertain {
                attempt: snapshot.attempt,
                partial,
            }),
            Status::Forbidden { reason } => Err(TransportError::Forbidden(reason).into()),
            _ => Err(Error::Conflict),
        }
    }
    async fn claim(
        &self,
        partition: &Scope,
        command: &C,
        admission: &ClaimAdmission<'_>,
        initial: Option<LoadedEntry<C>>,
        budget: StorageBudget,
    ) -> Result<Claim<C>, Error<C::Outcome>> {
        let attempt = OperationId::default();
        let mut initial = Some(initial);
        let mut entry_limit = None;
        for _ in 0..64 {
            admission.check_cancelled()?;
            let candidate = initial.take();
            let speculative = candidate.is_some();
            let loaded = match candidate {
                Some(initial) => initial,
                None => {
                    budget.check()?;
                    let loaded = tokio::select! { biased;
                        _ = admission.cancel.cancelled() => return Err(Error::Cancelled),
                        loaded = self.load_entry(partition, command.id()) => loaded?,
                    };
                    admission.check_cancelled()?;
                    loaded
                }
            };
            let (expected, mut next, previous) = match loaded {
                Some(LoadedEntry { row, snapshot }) => {
                    // The first load already matched the command and verified
                    // retry eligibility on this journal's monotonic clock.
                    if !speculative {
                        let now_ms = self.clock.now();
                        if snapshot.command != *command
                            || !matches!(snapshot.status, Status::Ready { retry_at } | Status::Throttled { retry_at } if retry_at.as_millis() <= u128::from(now_ms))
                        {
                            return Ok(Claim::Existing(snapshot, now_ms));
                        }
                    }
                    (Some(row.control), row, Some(snapshot))
                }
                None => (None, StateRow::default(), None),
            };
            // An unsuccessful proposal no longer owns its admission decision.
            // Check again only when the fresh state permits a new claim.
            if !speculative {
                // Keep the retry-only cooldown future out of the claim frame.
                Box::pin(admission.check()).await?;
                command.validate_at_ms(self.clock.now().max(Clock::new().now()))?;
            }
            let proposal = (|| -> Result<_, StoreError> {
                // The claim must leave one version for its outcome.
                next.control.version = match expected.map(|control| control.version) {
                    Some(version) if version >= u64::MAX - 1 => {
                        return Err(StoreError::Invalid(
                            "durable operation journal version overflow".into(),
                        ));
                    }
                    Some(version) => version + 1,
                    None => 0,
                };
                let (attempts, preparation_rejections) = match previous {
                    Some(snapshot) => {
                        // The loaded chain's history is already validated.
                        // Recheck only its relationship to the next claim.
                        if snapshot.attempt == attempt
                            || snapshot
                                .preparation_rejections
                                .iter()
                                .any(|rejected| rejected.attempt == attempt)
                        {
                            return Err(StoreError::Invalid(
                                "durable operation attempt ID collision".into(),
                            ));
                        }
                        if !snapshot.preparation_rejections.is_empty()
                            && (!command.can_renew_preparation()
                                || snapshot.preparation_rejections.iter().any(|rejected| {
                                    !rejected.command.permits_preparation_replacement(command)
                                }))
                        {
                            return Err(StoreError::Corrupt(
                                "invalid operation preparation rejection chain".into(),
                            ));
                        }
                        let attempts = snapshot.attempts.checked_add(1).ok_or_else(|| {
                            StoreError::Invalid("durable operation attempts overflow".into())
                        })?;
                        (attempts, snapshot.preparation_rejections)
                    }
                    None => (1, Vec::new()),
                };
                // Reserve the repeated command and receipt before allocating the
                // claim body. Only the snapshot can change between CAS proposals.
                let limit = if let Some(limit) = entry_limit {
                    limit
                } else {
                    let limit = self.claim_limit(command)?;
                    entry_limit = Some(limit);
                    limit
                };
                let snapshot = SnapshotRef {
                    command,
                    attempt,
                    attempts,
                    status: &StatusRef::InFlight,
                    preparation_rejections: &preparation_rejections,
                };
                let entry_base_bytes =
                    Self::in_flight_base_size(Self::entry_size(snapshot, limit)?)?;
                next.state.operation = Some(Box::new(C::wrap(Snapshot {
                    command: command.clone(),
                    attempt,
                    attempts,
                    status: Status::InFlight,
                    preparation_rejections: preparation_rejections.clone(),
                })));
                Ok((
                    Attempt {
                        id: attempt,
                        attempts,
                        preparation_rejections,
                    },
                    entry_base_bytes,
                ))
            })();
            let (metadata, entry_base_bytes) = match proposal {
                Err(_) if speculative => continue, // A stale record cannot establish a rejection.
                result => result?,
            };
            admission.check_cancelled()?;
            budget.check()?;
            if write_state(
                self.repository.backend().as_ref(),
                partition,
                expected,
                &mut next,
                None,
            )
            .await?
            {
                return Ok(Claim::Acquired(Box::new(Acquired {
                    row: next,
                    entry_base_bytes,
                    attempt: metadata,
                })));
            }
            admission.check_cancelled()?;
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }

    async fn dispatch<T: Transport<C> + ?Sized>(
        &self,
        transport: &T,
        command: &C,
        cancel: &CancellationToken,
    ) -> Result<C::Outcome, TransportError> {
        if cancel.is_cancelled() {
            return Err(TransportError::Retryable(
                "durable operation cancelled before dispatch".into(),
            ));
        }
        if C::RECHECK_DEADLINE_AFTER_CLAIM {
            command.validate_at_ms(self.clock.now().max(Clock::new().now()))?;
        }
        let deadline = deadline(self.config.request_timeout)
            .map_err(|_| invalid("durable operation dispatch deadline is out of range"))?;
        match dispatch_before(deadline, cancel, async |child| {
            transport.execute(command, child).await
        })
        .await
        {
            Ok(outcome) => outcome,
            Err(DispatchInterrupted::Before(reason)) => Err(TransportError::Retryable(format!(
                "durable operation {reason} before dispatch"
            ))),
            Err(DispatchInterrupted::During(reason)) => Err(TransportError::Uncertain(format!(
                "durable operation {reason} during dispatch"
            ))),
        }
    }
    /// One dispatch per atomic claim. A dropped future leaves InFlight. There is
    /// no lease expiry or automatic retry of ambiguous/partially confirmed sends.
    /// A known cooldown returns [`Error::Deferred`] instead of sleeping.
    pub async fn execute<T: Transport<C> + ?Sized>(
        &self,
        transport: &T,
        command: &C,
        cancel: &CancellationToken,
    ) -> Result<C::Outcome, Error<C::Outcome>> {
        self.execute_with_policy(transport, command, cancel, ForbiddenPolicy::Retry)
            .await
    }

    /// Broadcast progress commits separately from the recipient journal.
    /// Retain definite refusals for the same command so that a failed progress
    /// checkpoint cannot turn a refused recipient into a fresh dispatch.
    pub(crate) async fn execute_retaining_forbidden<T: Transport<C> + ?Sized>(
        &self,
        transport: &T,
        command: &C,
        cancel: &CancellationToken,
    ) -> Result<C::Outcome, Error<C::Outcome>> {
        self.execute_with_policy(transport, command, cancel, ForbiddenPolicy::Retain)
            .await
    }

    async fn execute_with_policy<T: Transport<C> + ?Sized>(
        &self,
        transport: &T,
        command: &C,
        cancel: &CancellationToken,
        forbidden: ForbiddenPolicy,
    ) -> Result<C::Outcome, Error<C::Outcome>> {
        let (confirmation, _) = self
            .execute_confirming(transport, command, cancel, forbidden)
            .await?;
        match confirmation {
            Confirmation::Existing(Snapshot {
                status: Status::Confirmed { outcome },
                ..
            }) => Ok(*outcome),
            Confirmation::Existing(_) => unreachable!("only confirmed snapshots are returned"),
            Confirmation::Settled(_, outcome) => Ok(outcome),
        }
    }

    /// The work flag is false only for an item already confirmed at the first
    /// load. A claim race after observing unfinished work still uses a step.
    pub(crate) async fn execute_step<T: Transport<C> + ?Sized>(
        &self,
        transport: &T,
        command: &C,
        cancel: &CancellationToken,
    ) -> Result<(Snapshot<C>, bool), Error<C::Outcome>> {
        let (confirmation, worked) = self
            .execute_confirming(transport, command, cancel, ForbiddenPolicy::Retry)
            .await?;
        let snapshot = match confirmation {
            Confirmation::Existing(snapshot) => snapshot,
            Confirmation::Settled(attempt, outcome) => Snapshot {
                command: command.clone(),
                attempt: attempt.id,
                attempts: attempt.attempts,
                status: Status::Confirmed {
                    outcome: Box::new(outcome),
                },
                preparation_rejections: attempt.preparation_rejections,
            },
        };
        Ok((snapshot, worked))
    }

    async fn execute_confirming<T: Transport<C> + ?Sized>(
        &self,
        transport: &T,
        command: &C,
        cancel: &CancellationToken,
        forbidden: ForbiddenPolicy,
    ) -> Result<(Confirmation<C>, bool), Error<C::Outcome>> {
        let bot = command.bot();
        let protocol = command.protocol();
        let transport_bot = transport.bot();
        let transport_protocol = transport.protocol();
        command.validate(transport_bot, transport_protocol)?;
        if (transport_bot, transport_protocol) != (bot, protocol) {
            return Err(invalid("durable operation transport identity does not match").into());
        }
        let id = command.id();
        let partition = Self::partition_id(bot, id)?;
        let initial = match self.inspect_partition(&partition, id, cancel).await? {
            Some(entry)
                if !self
                    .can_retry_existing(&entry.snapshot, command, self.clock.now(), cancel)
                    .await? =>
            {
                return Self::existing_confirmation(entry.snapshot).map(|value| (value, false));
            }
            initial => initial,
        };
        let admission = ClaimAdmission::new(
            &self.rate,
            bot,
            cancel,
            deadline(self.config.request_timeout)?,
        );
        admission.check().await?;
        command.validate_at_ms(self.clock.now().max(Clock::new().now()))?;
        let budget =
            StorageBudget::new(self.config.io_timeout, "durable operation claim timed out")?;
        // Cancellation stops a new write, not acknowledgement of a submitted
        // claim. A timely acknowledgement lets pre-dispatch cancellation
        // settle the known non-dispatch; a late claim still cannot dispatch.
        let claim = budget
            .wait(self.claim(&partition, command, &admission, initial, budget))
            .await?;
        let claimed = match claim {
            // Only an on-time CAS acknowledgement authorizes dispatch.
            Claim::Acquired(claimed) => claimed,
            Claim::Existing(snapshot, now_ms) => {
                // The observed deadline may have elapsed since the failed
                // claim. Classify it using the sample that rejected the claim.
                self.can_retry_existing(&snapshot, command, now_ms, cancel)
                    .await?;
                return Self::existing_confirmation(snapshot).map(|value| (value, true));
            }
        };
        let attempt = claimed.attempt.id;
        let mut outcome = self.dispatch(transport, command, cancel).await;
        if let Ok(receipt) = &outcome
            && (receipt.command() != command
                || receipt.validate().is_err()
                || receipt.validate_attempt(attempt).is_err())
        {
            outcome = Err(uncertain());
        }
        if matches!(outcome, Err(TransportError::NotModified)) {
            outcome = Err(uncertain());
        }
        if matches!(forbidden, ForbiddenPolicy::Retain)
            && let Err(TransportError::Forbidden(reason)) = &mut outcome
        {
            let max_chars = crate::broadcast::MAX_FAILURE_REASON_CHARS;
            if let Some((end, _)) = reason.char_indices().nth(max_chars) {
                reason.truncate(end);
            }
            reason.shrink_to(max_chars * char::MAX.len_utf8());
        }
        let complete = outcome.as_ref().is_ok_and(Outcome::complete);
        let status = match &outcome {
            Ok(receipt) if complete => StatusRef::Confirmed { outcome: receipt },
            Ok(receipt) => StatusRef::Uncertain {
                partial: Some(receipt),
            },
            Err(TransportError::Uncertain(_)) => StatusRef::Uncertain { partial: None },
            Err(TransportError::PaymentFormExpired) if command.can_renew_preparation() => {
                StatusRef::PreparationExpired
            }
            Err(TransportError::FloodWait(retry_at)) => {
                self.rate.restore(command.bot(), *retry_at);
                StatusRef::Ready {
                    retry_at: *retry_at,
                }
            }
            Err(TransportError::QuotaWait(retry_at)) => StatusRef::Throttled {
                retry_at: *retry_at,
            },
            Err(TransportError::Forbidden(reason))
                if matches!(forbidden, ForbiddenPolicy::Retain) =>
            {
                StatusRef::Forbidden { reason }
            }
            Err(_) => StatusRef::Ready {
                retry_at: Deadline::default(),
            },
        };
        let stored = async {
            let budget = StorageBudget::new(
                self.config.io_timeout,
                "durable operation outcome write timed out",
            )?;
            // Settle against the acknowledged claim version first. A CAS
            // miss forces a fresh read and a match of the acknowledged attempt.
            let Acquired {
                row,
                entry_base_bytes,
                attempt: acknowledged,
            } = *claimed;
            let mut first = true;
            self.repository
                .transact_state_before::<_, StoreError>(
                    &partition,
                    Some(row),
                    budget,
                    None,
                    |row| {
                        let current = Self::snapshot_mut(row)?;
                        let base_bytes = if std::mem::take(&mut first) {
                            entry_base_bytes
                        } else {
                            let entry_bytes = self.validate_snapshot(current, bot, id)?;
                            if current.command != *command
                                || current.attempt != attempt
                                || current.attempts != acknowledged.attempts
                                || current.status != Status::InFlight
                                || current.preparation_rejections
                                    != acknowledged.preparation_rejections
                            {
                                return Err(StoreError::Conflict);
                            }
                            Self::in_flight_base_size(entry_bytes)?
                        };
                        // Preserve the stored command and history even on a CAS retry.
                        Self::payload_size(
                            &status,
                            self.config.max_bytes - base_bytes,
                            STATUS_PARENT_DEPTH,
                        )?;
                        current.status = status.to_owned_status();
                        Ok(RecordChange::Write(()))
                    },
                )
                .await?;
            budget.check()?;
            Ok(acknowledged)
        }
        .await;
        let publication = if matches!(outcome, Err(TransportError::FloodWait(_))) {
            self.rate
                .publish(command.bot(), &CancellationToken::new())
                .await
        } else {
            Ok(())
        };
        let current = match stored {
            Ok(current) => current,
            Err(source) => {
                return Err(Error::OutcomeNotStored {
                    attempt,
                    outcome: Box::new(outcome),
                    source,
                });
            }
        };
        if let Err(source) = publication
            && let StatusRef::Ready { retry_at } = status
        {
            return Err(Error::CooldownNotPublished { retry_at, source });
        }
        match outcome {
            Ok(receipt) if complete => Ok((Confirmation::Settled(current, receipt), true)),
            Ok(receipt) => Err(Error::Uncertain {
                attempt,
                partial: Some(Box::new(receipt)),
            }),
            Err(TransportError::Uncertain(_)) => Err(Error::Uncertain {
                attempt,
                partial: None,
            }),
            Err(TransportError::PaymentFormExpired) if command.can_renew_preparation() => {
                Err(Error::PreparationExpired(attempt))
            }
            Err(error) => Err(error.into()),
        }
    }
    /// Install read-only replacement preparation only after this exact failed
    /// dispatch has a durable expiry rejection. A losing preparer cannot replace
    /// another worker's chosen form or completion. No remote mutation occurs here.
    pub(crate) async fn replace_expired_preparation(
        &self,
        previous: &C,
        attempt: OperationId,
        replacement: &C,
        cancel: &CancellationToken,
    ) -> Result<Snapshot<C>, Error<C::Outcome>> {
        previous.validate(previous.bot(), previous.protocol())?;
        replacement.validate(previous.bot(), previous.protocol())?;
        if !previous.can_renew_preparation()
            || !replacement.can_renew_preparation()
            || previous.id() != replacement.id()
            || previous.bot() != replacement.bot()
            || previous.protocol() != replacement.protocol()
            || !previous.permits_preparation_replacement(replacement)
        {
            return Err(Error::Conflict);
        }
        let partition = Self::partition_id(previous.bot(), previous.id())?;
        let work = |budget: StorageBudget| {
            let decide = move |row: &mut StateRow| -> Result<_, Error<C::Outcome>> {
                let version = row.control.version;
                let current = Self::snapshot_mut(row)?;
                self.validate_snapshot(current, partition.bot, previous.id())?;
                if current.command != *previous
                    || current.attempt != attempt
                    || current.status != Status::PreparationExpired
                {
                    return Err(StoreError::Conflict.into());
                }
                if current.preparation_rejections.len() >= MAX_PREPARATION_RENEWALS {
                    return Err(StoreError::Capacity.into());
                }
                if !current.command.permits_preparation_replacement(replacement)
                    || current.preparation_rejections.iter().any(|rejected| {
                        !rejected
                            .command
                            .permits_preparation_replacement(replacement)
                    })
                {
                    return Err(StoreError::Invalid(
                        "replacement conflicts with a previously rejected preparation".into(),
                    )
                    .into());
                }
                // Reserve versions for replacement, its next claim, and settlement.
                if version > u64::MAX - 3 {
                    return Err(StoreError::Invalid(
                        "durable operation journal version overflow".into(),
                    )
                    .into());
                }
                // The loaded chain was already checked. Only its relation to
                // the replacement is new; the expired fence is the last link.
                let claim_limit = self.claim_limit(replacement)?;
                let next_attempts = current.attempts.checked_add(1).ok_or_else(|| {
                    StoreError::Invalid("durable operation attempts overflow".into())
                })?;
                current.preparation_rejections.push(PreparationRejection {
                    command: std::mem::replace(&mut current.command, replacement.clone()),
                    attempt: current.attempt,
                    attempts: current.attempts,
                });
                // The new preparation must fit its next attempt and receipt.
                // Measuring that attempt does not grant dispatch authority.
                Self::entry_size(
                    SnapshotRef {
                        attempts: next_attempts,
                        ..current.with_status(&StatusRef::InFlight)
                    },
                    claim_limit,
                )?;
                current.status = Status::Ready {
                    retry_at: Deadline::default(),
                };
                Self::entry_size(
                    current.with_status(&current.status.as_ref()),
                    self.config.max_bytes,
                )?;
                Ok(RecordChange::Write(()))
            };
            self.repository
                .transact_state_before::<_, Error<C::Outcome>>(
                    &partition,
                    None,
                    budget,
                    Some((cancel, || Error::Cancelled)),
                    decide,
                )
        };
        // The repository checks cancellation before writes, but preserves the
        // bounded acknowledgement of a CAS that has already been submitted.
        match StorageBudget::run(
            self.config.io_timeout,
            "durable operation preparation replacement timed out",
            work,
        )
        .await
        {
            Err(Error::Store(StoreError::Conflict)) => Err(Error::Conflict),
            Ok(((), mut row)) => Ok(Self::extract_snapshot(&mut row)?),
            Err(error) => Err(error),
        }
    }
    /// Resolve the exact attempt only after its dispatch is quiescent. A partial
    /// delivery cannot be resolved as NotSent or replaced with conflicting IDs.
    /// Repeating an identical resolution for the same attempt does not write.
    /// Cancellation stops a new write, not one already sent to storage.
    pub async fn resolve(
        &self,
        command: &C,
        attempt: OperationId,
        resolution: Resolution<C::Outcome>,
        cancel: &CancellationToken,
    ) -> Result<Snapshot<C>, Error<C::Outcome>> {
        let partition = Self::partition(command)?;
        if let Resolution::Confirmed(outcome) = &resolution {
            outcome.validate()?;
            outcome.validate_attempt(attempt)?;
            if !outcome.complete() || outcome.command() != command {
                return Err(Error::Conflict);
            }
        }
        let work = |budget: StorageBudget| {
            let resolution = &resolution;
            let decide = move |row: &mut StateRow| -> Result<_, Error<C::Outcome>> {
                let current = Self::snapshot_mut(row)?;
                self.validate_snapshot(current, partition.bot, command.id())?;
                if current.command != *command
                    || current.attempt != attempt
                    || current
                        .preparation_rejections
                        .last()
                        .is_some_and(|rejected| rejected.attempt == attempt)
                {
                    return Err(StoreError::Conflict.into());
                }
                let already_resolved = match (&current.status, resolution) {
                    (Status::Confirmed { outcome: stored }, Resolution::Confirmed(reviewed)) => {
                        stored == reviewed
                    }
                    (Status::Ready { retry_at }, Resolution::NotSent) => {
                        *retry_at == Deadline::default()
                    }
                    _ => false,
                };
                if already_resolved {
                    return Ok(RecordChange::ReadOnly(()));
                }
                if !matches!(current.status, Status::InFlight | Status::Uncertain { .. }) {
                    return Err(StoreError::Conflict.into());
                }
                if let Status::Uncertain {
                    partial: Some(partial),
                } = &current.status
                {
                    match resolution {
                        Resolution::NotSent if partial.has_deliveries() => {
                            return Err(StoreError::Conflict.into());
                        }
                        Resolution::Confirmed(outcome) if !outcome.preserves(partial) => {
                            return Err(StoreError::Conflict.into());
                        }
                        _ => {}
                    }
                }
                // Measure without copying the reviewed evidence into a rejected proposal.
                let status = match resolution {
                    Resolution::Confirmed(outcome) => StatusRef::Confirmed {
                        outcome: outcome.as_ref(),
                    },
                    Resolution::NotSent => StatusRef::Ready {
                        retry_at: Deadline::default(),
                    },
                };
                Self::entry_size(current.with_status(&status), self.config.max_bytes)?;
                current.status = status.to_owned_status();
                Ok(RecordChange::Write(()))
            };
            self.repository
                .transact_state_before::<_, Error<C::Outcome>>(
                    &partition,
                    None,
                    budget,
                    Some((cancel, || Error::Cancelled)),
                    decide,
                )
        };
        let ((), mut row) = StorageBudget::run(
            self.config.io_timeout,
            "durable operation resolution timed out",
            work,
        )
        .await?;
        Ok(Self::extract_snapshot(&mut row)?)
    }
}

#[cfg(all(test, feature = "redb"))]
mod tests {
    use super::*;
    use crate::{
        event::RawFormat,
        model::Peer,
        store::{Record, RedbStore, State},
        transport::RawResponse,
        verification,
    };

    #[tokio::test]
    async fn resolved_operation_recovers_exact_wire_evidence_after_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("operations");
        let store = Arc::new(RedbStore::open(&path).unwrap());
        let command = verification::Command {
            id: OperationId::default(),
            bot: BotId(10),
            protocol: Protocol::BotApi,
            peer: Peer::User(20),
            action: verification::Action::Remove,
        };
        let attempt = OperationId::default();
        let record = Record {
            state: State {
                operation: Some(Box::new(JournalRecord::Verification(Snapshot {
                    command: command.clone(),
                    attempt,
                    attempts: 1,
                    status: Status::InFlight,
                    preparation_rejections: Vec::new(),
                }))),
                ..State::default()
            },
            ..Record::default()
        };
        let scope = verification::Journal::partition(&command).unwrap();
        assert!(
            store
                .compare_exchange(&scope, None, &record, None)
                .await
                .unwrap()
        );
        let wire = b"{\n  \"result\": true, \"ok\": true\n}\n";
        let reviewed = verification::Outcome {
            command: command.clone(),
            raw: RawResponse {
                format: RawFormat::BotApi,
                bytes: bytes::Bytes::from_static(wire),
            },
        };
        let cancel = CancellationToken::new();
        {
            let journal = verification::Journal::new(store, Config::default()).unwrap();
            journal
                .resolve(
                    &command,
                    attempt,
                    Resolution::Confirmed(Box::new(reviewed)),
                    &cancel,
                )
                .await
                .unwrap();
        }
        let journal = verification::Journal::new(
            Arc::new(RedbStore::open(&path).unwrap()),
            Config::default(),
        )
        .unwrap();
        let snapshot = journal.inspect(&command, &cancel).await.unwrap().unwrap();
        assert_eq!(snapshot.attempt, attempt);
        assert!(
            matches!(snapshot.status, Status::Confirmed { outcome } if outcome.raw.bytes.as_ref() == wire)
        );
    }
}
