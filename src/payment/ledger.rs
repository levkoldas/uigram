//! Durable records for application fulfillment and payment review.

use super::Payment;
use crate::{
    business,
    event::{Envelope, Event, RawFormat},
    model::{BotId, Peer, Scope, Target, UserId},
    rate::Deadline,
    receipt::Protocol,
    stars::{Query, Transaction},
    store::{
        OperationId, PayloadSizeError, State, StateRow, Store, StoreError, WriteDeadline,
        binary_payload_size, validate_nested_state_data_value, write_state,
    },
    time::{Clock, DispatchInterrupted, before_deadline, dispatch_before},
};
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

mod consistency;
pub mod history;
pub mod review;

const PREFIX: &str = "payment-ledger:";
const VIEWPORT: &str = "payment-ledger";
pub const MAX_ACTION_BYTES: usize = 65536;
pub const MAX_RECEIPT_BYTES: usize = 65536;

macro_rules! redacted {
    ($($ty:ty),+ $(,)?) => {$(
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($ty), "([redacted])"))
            }
        }
    )+};
}
pub(super) use redacted;

/// Ordinary charges share an identity across transports. Business connection IDs
/// retain their protocol namespace; no cross-protocol alias is inferred.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Key {
    pub bot: BotId,
    pub business: Option<business::Id>,
    pub charge: String,
}
impl Key {
    pub fn validate(&self) -> Result<(), Error> {
        self.identity().validate()
    }
    pub fn from_envelope(envelope: &Envelope) -> Result<Self, Error> {
        let identity = ChargeIdentity::from_envelope(envelope)?;
        identity.validate()?;
        Ok(identity.into_owned())
    }
    fn identity(&self) -> ChargeIdentity<'_> {
        ChargeIdentity {
            bot: self.bot,
            business: self
                .business
                .as_ref()
                .map(|id| (id.protocol(), id.as_str())),
            charge: &self.charge,
        }
    }
    pub fn partition(&self) -> Result<Scope, Error> {
        Ok(self.identity().route()?.scope)
    }
    /// Stable external idempotency key. It is independent of the attempt token.
    pub fn operation(&self, phase: Phase) -> Result<OperationId, Error> {
        let identity = self.identity();
        identity.validate()?;
        Ok(phase.operation(&identity.digest()))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ChargeIdentity<'a> {
    bot: BotId,
    business: Option<(Protocol, &'a str)>,
    charge: &'a str,
}

struct ChargeRoute<'a> {
    identity: ChargeIdentity<'a>,
    digest: [u8; 32],
    scope: Scope,
}

impl<'a> ChargeIdentity<'a> {
    fn validate(self) -> Result<(), Error> {
        if self.bot.0 <= 0 || !super::text(self.charge, false) {
            return Err(Error::Invalid);
        }
        if let Some((_, id)) = self.business {
            business::Id::validate_value(id).map_err(|_| Error::Invalid)?;
        }
        Ok(())
    }

    fn digest(self) -> [u8; 32] {
        fn field(h: &mut Sha256, bytes: &[u8]) {
            h.update((bytes.len() as u64).to_be_bytes());
            h.update(bytes);
        }
        let mut h = Sha256::new();
        h.update(b"uigram:payment-ledger:key\0");
        h.update(self.bot.0.to_be_bytes());
        if let Some((protocol, id)) = self.business {
            h.update([match protocol {
                Protocol::Native => 1,
                Protocol::BotApi => 2,
            }]);
            field(&mut h, id.as_bytes());
        } else {
            h.update([0]);
        }
        field(&mut h, self.charge.as_bytes());
        h.finalize().into()
    }

    fn route(self) -> Result<ChargeRoute<'a>, Error> {
        self.validate()?;
        let digest = self.digest();
        let scope = Scope {
            bot: self.bot,
            target: Target::Inline {
                id: crate::codec::prefixed_hex(PREFIX, &digest),
            },
            owner: None,
            viewport: VIEWPORT.into(),
        };
        Ok(ChargeRoute {
            identity: self,
            digest,
            scope,
        })
    }

    fn partition_digest(scope: &Scope) -> Option<&str> {
        match &scope.target {
            Target::Inline { id } if scope.owner.is_none() && scope.viewport == VIEWPORT => {
                id.strip_prefix(PREFIX)
            }
            _ => None,
        }
    }

    fn matches_partition(self, scope: &Scope) -> bool {
        self.bot == scope.bot
            && Self::partition_digest(scope)
                .is_some_and(|hex| crate::codec::matches_hex(hex, &self.digest()))
    }

    fn from_envelope(envelope: &'a Envelope) -> Result<Self, Error> {
        envelope.validate_scope().map_err(|_| Error::Invalid)?;
        if !super::text(&envelope.id.0, false) || envelope.actor.is_some_and(|v| v.0 <= 0) {
            return Err(Error::Invalid);
        }
        let Event::Payment {
            id,
            sender,
            payment,
            outgoing,
            ..
        } = &envelope.event
        else {
            return Err(Error::Invalid);
        };
        if id.0 <= 0
            || sender.is_some_and(|v| v.bare_id() <= 0)
            || matches!(payment.as_ref(), Payment::Received(_)) && *outgoing
        {
            return Err(Error::Invalid);
        }
        if let (Some(actor), Some(sender)) = (envelope.actor, sender)
            && *sender != Peer::User(actor.0)
        {
            return Err(Error::Invalid);
        }
        payment.validate().map_err(|_| Error::Invalid)?;
        let Target::Chat {
            business_connection,
            ..
        } = &envelope.scope.target
        else {
            return Err(Error::Invalid);
        };
        let business = match business_connection.as_deref() {
            None => None,
            Some(id) => Some((
                // Scope validation binds message metadata to this event and
                // checks its agreement with any retained wire format.
                match envelope.raw.as_ref().map(|raw| &raw.format) {
                    Some(RawFormat::Mtproto { layer: 1.. }) => Protocol::Native,
                    Some(RawFormat::BotApi) => Protocol::BotApi,
                    Some(RawFormat::Mtproto { layer: 0 }) => return Err(Error::Invalid),
                    None => {
                        envelope
                            .message_metadata
                            .as_deref()
                            .ok_or(Error::Invalid)?
                            .protocol
                    }
                },
                id,
            )),
        };
        let charge = match payment.as_ref() {
            Payment::Received(v) => &v.charge.telegram,
            Payment::Refunded(v) => &v.charge.telegram,
        };
        Ok(Self {
            bot: envelope.scope.bot,
            business,
            charge,
        })
    }

    fn into_owned(self) -> Key {
        Key {
            bot: self.bot,
            business: self.business.map(|(protocol, id)| match protocol {
                Protocol::Native => business::Id::Mtproto(id.to_owned()),
                Protocol::BotApi => business::Id::BotApi(id.to_owned()),
            }),
            charge: self.charge.to_owned(),
        }
    }
}

/// Product authorized by the application.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Product {
    Invoice,
    PaidMedia,
}

/// Application-checked purchase identity. Additional order/provider/recurring
/// policy must be checked against the retained observations before approval.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Expected {
    pub product: Product,
    pub payer: UserId,
    pub currency: String,
    pub total_amount: i64,
    pub payload: Bytes,
}
impl Expected {
    fn validate(&self) -> Result<(), Error> {
        if self.payer.0 <= 0
            || self.product == Product::PaidMedia
                && (self.currency != "XTR"
                    || self.total_amount <= 0
                    || self.payload.len() > 128
                    || std::str::from_utf8(&self.payload).is_err())
        {
            return Err(Error::Invalid);
        }
        super::money(&self.currency, self.total_amount).map_err(|_| Error::Invalid)?;
        super::payload(&self.payload).map_err(|_| Error::Invalid)
    }
    fn matches(&self, envelope: &Envelope) -> bool {
        self.product == Product::Invoice
            && matches!(&envelope.event,
            Event::Payment { sender: Some(Peer::User(payer)), payment, .. }
            if matches!(payment.as_ref(), Payment::Received(v)
                if self.payer.0 == *payer && self.currency == v.currency
                && self.total_amount == v.total_amount && self.payload == v.payload))
    }
}

#[derive(Clone, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Action {
    pub kind: String,
    #[serde(deserialize_with = "crate::codec::json_value::deserialize")]
    pub data: serde_json::Value,
}
impl PartialEq for Action {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind && crate::codec::json_values_equal(&self.data, &other.data)
    }
}
impl Action {
    fn validate(&self) -> Result<(), Error> {
        if self.kind.is_empty() || self.kind.len() > 128 || self.kind.chars().any(char::is_control)
        {
            return Err(Error::Invalid);
        }
        // Preserve the nesting headroom reserved for the durable action.
        validate_nested_state_data_value(&self.data, 4).map_err(|_| Error::Invalid)?;
        binary_payload_size(self, MAX_ACTION_BYTES)
            .map(drop)
            .map_err(Error::from)
    }
}

/// Immutable application intent. A refund observed before a grant is claimed
/// suppresses it; a refund after a confirmed grant schedules compensation.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Approval {
    pub expected: Expected,
    pub grant: Action,
    pub revoke: Action,
}
impl Approval {
    fn validate(&self) -> Result<(), Error> {
        self.expected.validate()?;
        self.grant.validate()?;
        self.revoke.validate()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Grant,
    Revoke,
}
impl Phase {
    fn operation(self, charge_digest: &[u8; 32]) -> OperationId {
        let mut h = Sha256::new();
        h.update(b"uigram:payment-ledger:effect\0");
        h.update(charge_digest);
        h.update([match self {
            Self::Grant => 0,
            Self::Revoke => 1,
        }]);
        let digest = h.finalize();
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&digest[..16]);
        OperationId(uuid::Uuid::from_bytes(bytes))
    }
}

#[derive(Clone, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub operation: OperationId,
    /// Application/provider acknowledgement reference, not a Telegram invoice ID.
    pub reference: String,
    #[serde(deserialize_with = "crate::codec::json_value::deserialize")]
    pub data: serde_json::Value,
}
impl PartialEq for Receipt {
    fn eq(&self, other: &Self) -> bool {
        self.operation == other.operation
            && self.reference == other.reference
            && crate::codec::json_values_equal(&self.data, &other.data)
    }
}
impl Receipt {
    fn validate(&self, operation: OperationId) -> Result<(), Error> {
        if self.operation != operation || !super::text(&self.reference, false) {
            return Err(Error::Invalid);
        }
        // Preserve the nesting headroom reserved for the durable receipt.
        validate_nested_state_data_value(&self.data, 5).map_err(|_| Error::Invalid)?;
        binary_payload_size(self, MAX_RECEIPT_BYTES)
            .map(drop)
            .map_err(Error::from)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
    Ready {
        retry_at: Deadline,
    },
    InFlight,
    Uncertain,
    /// Shared by settlement proposals and in-memory snapshots without copying the receipt.
    Applied(Arc<Receipt>),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attempt {
    pub token: OperationId,
    pub count: u32,
    pub status: Status,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub key: Key,
    /// Domain revision, preserved by archives independently of backend CAS versions.
    pub revision: u64,
    /// Original admission time and raw evidence are never replaced by duplicates.
    pub observations: Vec<Envelope>,
    /// Admitted Stars transaction evidence, never fabricated service envelopes.
    pub history: Vec<history::Evidence>,
    pub reviews: Vec<review::Record>,
    /// Contradictory evidence is retained and prevents further automatic effects.
    pub held: bool,
    pub approval: Option<Approval>,
    pub grant: Option<Attempt>,
    pub revoke: Option<Attempt>,
}

/// An attempt that still needs a definite outcome. A hold does not cancel it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pending {
    InFlight { phase: Phase, attempt: OperationId },
    Uncertain { phase: Phase, attempt: OperationId },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Progress {
    AwaitingApproval,
    Held {
        pending: Option<Pending>,
    },
    Ready {
        phase: Phase,
        retry_at: Deadline,
    },
    Pending(Pending),
    Granted,
    /// Refund observed before a confirmed grant; no compensation is necessary.
    Refunded,
    /// Explicit application rejection before a confirmed grant.
    Rejected,
    Reversed,
}
impl Snapshot {
    fn empty(key: Key) -> Self {
        Self {
            key,
            revision: 0,
            observations: Vec::new(),
            history: Vec::new(),
            reviews: Vec::new(),
            held: false,
            approval: None,
            grant: None,
            revoke: None,
        }
    }

    pub fn accepted_observations(&self) -> impl Iterator<Item = &Envelope> {
        self.observations
            .iter()
            .enumerate()
            .filter(|(i, _)| review::use_observation(&self.reviews, *i))
            .map(|(_, e)| e)
    }
    pub fn accepted_history(&self) -> impl Iterator<Item = &history::Evidence> {
        self.history
            .iter()
            .enumerate()
            .filter(|(i, _)| review::use_history(&self.reviews, *i))
            .map(|(_, e)| e)
    }
    pub fn rejected(&self) -> bool {
        self.reviews
            .last()
            .is_some_and(|r| r.command.outcome == review::Outcome::RejectPurchase)
    }
    fn compensation_required(&self) -> bool {
        self.rejected() || self.refunded()
    }
    fn compensation_conflict(&self) -> bool {
        // A definite non-application may stay dormant after a review removes
        // the trigger. An unresolved or applied effect must remain visible.
        self.revoke.as_ref().is_some_and(|attempt| {
            !matches!(attempt.status, Status::Ready { .. }) && !self.compensation_required()
        })
    }
    fn matches(&self, expected: &Expected) -> bool {
        self.accepted_observations().any(|e| expected.matches(e))
            || self.accepted_history().any(|e| e.matches(expected))
    }
    fn conflicting(&self) -> bool {
        consistency::conflicts(self)
    }
    /// Whether accepted evidence includes a confirmed refund. Excluded original
    /// refund rows remain available in `observations` and `history` for audit.
    pub fn refunded(&self) -> bool {
        self.accepted_history().any(history::Evidence::refunded)
            || self.accepted_observations().any(|o| {
                matches!(&o.event,
            Event::Payment { payment, .. } if matches!(payment.as_ref(), Payment::Refunded(_)))
            })
    }
    fn pending(&self) -> Option<Pending> {
        [Phase::Grant, Phase::Revoke].into_iter().find_map(|phase| {
            let attempt = self.attempt(phase)?;
            match attempt.status {
                Status::InFlight => Some(Pending::InFlight {
                    phase,
                    attempt: attempt.token,
                }),
                Status::Uncertain => Some(Pending::Uncertain {
                    phase,
                    attempt: attempt.token,
                }),
                Status::Ready { .. } | Status::Applied(_) => None,
            }
        })
    }

    pub fn progress(&self) -> Progress {
        let pending = self.pending();
        if self.held {
            return Progress::Held { pending };
        }
        if let Some(pending) = pending {
            return Progress::Pending(pending);
        }
        let granted = matches!(
            &self.grant,
            Some(Attempt {
                status: Status::Applied(_),
                ..
            })
        );
        if !granted && self.compensation_required() {
            return if self.rejected() {
                Progress::Rejected
            } else {
                Progress::Refunded
            };
        }
        if self.approval.is_none() {
            return Progress::AwaitingApproval;
        }
        let phase = if granted {
            if !self.compensation_required() {
                return Progress::Granted;
            }
            Phase::Revoke
        } else {
            Phase::Grant
        };
        match self.attempt(phase) {
            None => Progress::Ready {
                phase,
                retry_at: Deadline::default(),
            },
            Some(attempt) => match &attempt.status {
                Status::Ready { retry_at } => Progress::Ready {
                    phase,
                    retry_at: *retry_at,
                },
                Status::InFlight | Status::Uncertain => {
                    unreachable!("pending attempt already projected")
                }
                Status::Applied(_) => Progress::Reversed,
            },
        }
    }
    fn attempt(&self, phase: Phase) -> Option<&Attempt> {
        match phase {
            Phase::Grant => self.grant.as_ref(),
            Phase::Revoke => self.revoke.as_ref(),
        }
    }
    fn attempt_mut(&mut self, phase: Phase) -> &mut Option<Attempt> {
        match phase {
            Phase::Grant => &mut self.grant,
            Phase::Revoke => &mut self.revoke,
        }
    }
}

/// Borrowed application/provider input from the acknowledged claim. The
/// grant receipt is supplied when compensating.
#[derive(Clone, Copy)]
pub struct Delivery<'a> {
    pub key: &'a Key,
    pub phase: Phase,
    pub operation: OperationId,
    pub attempt: OperationId,
    pub action: &'a Action,
    pub expected: &'a Expected,
    pub grant_receipt: Option<&'a Receipt>,
    pub observations: &'a [Envelope],
    pub history: &'a [history::Evidence],
    pub reviews: &'a [review::Record],
}
impl Delivery<'_> {
    pub fn accepted_observations(&self) -> impl Iterator<Item = &Envelope> {
        self.observations
            .iter()
            .enumerate()
            .filter(|(i, _)| review::use_observation(self.reviews, *i))
            .map(|(_, e)| e)
    }
    pub fn accepted_history(&self) -> impl Iterator<Item = &history::Evidence> {
        self.history
            .iter()
            .enumerate()
            .filter(|(i, _)| review::use_history(self.reviews, *i))
            .map(|(_, e)| e)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    /// Provider guarantees the effect was not applied. Elapsed time is insufficient.
    NotApplied {
        retry_after: Duration,
    },
    Uncertain,
}
pub type Outcome = Result<Receipt, Failure>;
#[async_trait]
pub trait Fulfillment: Send + Sync {
    /// Use `operation` for external idempotency, `attempt` only for fencing.
    /// Cancellation is cooperative and does not establish non-delivery.
    async fn execute(&self, delivery: &Delivery<'_>, cancel: &CancellationToken) -> Outcome;
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolution {
    Applied(Receipt),
    NotApplied { retry_at: Deadline },
}

#[derive(Debug, Clone)]
pub struct Config {
    pub max_observations: usize,
    /// Compact encoded snapshot bytes, including reserve for future receipts.
    pub max_bytes: usize,
    pub io_timeout: Duration,
    pub request_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            max_observations: 64,
            max_bytes: 8 * 1024 * 1024,
            io_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(30),
        }
    }
}
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid payment ledger identity, evidence, intent or receipt")]
    Invalid,
    #[error("payment ledger resource bound exceeded")]
    Capacity,
    #[error("payment charge has not been observed")]
    Missing,
    #[error("payment ledger intent or attempt conflict")]
    Conflict,
    #[error("contradictory payment evidence requires review")]
    Held,
    #[error("payment ledger operation cancelled")]
    Cancelled,
    #[error("payment ledger storage deadline expired")]
    IoTimeout,
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("fulfillment outcome could not be durably acknowledged; inspect before resolving")]
    OutcomeNotStored {
        key: Box<Key>,
        phase: Phase,
        attempt: OperationId,
        /// Exact proposed state, including the original absolute retry deadline.
        status: Box<Status>,
        source: Box<Error>,
    },
}
redacted!(
    Key,
    Expected,
    Action,
    Approval,
    Receipt,
    Snapshot,
    Delivery<'_>
);

impl From<PayloadSizeError> for Error {
    fn from(error: PayloadSizeError) -> Self {
        match error {
            PayloadSizeError::TooLarge => Self::Capacity,
            PayloadSizeError::TooDeep | PayloadSizeError::Encoding => Self::Invalid,
        }
    }
}

#[derive(Clone)]
pub struct Ledger {
    store: Arc<dyn Store>,
    config: Config,
    clock: Clock,
}

/// Charge identity and progress at the time it was scanned. Use [`Ledger::inspect`]
/// to read full evidence and attempt receipts before reviewing or resolving a charge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Summary {
    pub key: Key,
    pub revision: u64,
    pub progress: Progress,
}

#[derive(Debug, Clone)]
pub struct Page {
    pub entries: Vec<Summary>,
    /// Opaque backend cursor. A page can be empty while this is Some.
    pub next: Option<String>,
}

enum MissingCharge {
    Create,
    Reject,
}

enum Change<T> {
    Keep(T),
    Write(T),
}

impl Ledger {
    pub fn new(store: Arc<dyn Store>, config: Config) -> Result<Self, Error> {
        if !(1..=1024).contains(&config.max_observations)
            || !(256 * 1024..=16 * 1024 * 1024).contains(&config.max_bytes)
            || [config.io_timeout, config.request_timeout]
                .iter()
                .any(|v| v.is_zero() || tokio::time::Instant::now().checked_add(*v).is_none())
        {
            return Err(Error::Invalid);
        }
        Ok(Self {
            store,
            config,
            clock: Clock::new(),
        })
    }
    fn validate(&self, snapshot: &Snapshot) -> Result<(), Error> {
        snapshot.key.validate()?;
        let observations = snapshot
            .observations
            .len()
            .saturating_add(snapshot.history.len());
        if observations == 0 || observations > self.config.max_observations {
            return Err(Error::Invalid);
        }
        review::validate(snapshot)?;
        let identity = snapshot.key.identity();
        for observation in &snapshot.observations {
            if ChargeIdentity::from_envelope(observation)? != identity {
                return Err(Error::Invalid);
            }
        }
        for evidence in &snapshot.history {
            super::validate_history_archive_data(evidence.transaction(), 2)
                .map_err(|_| Error::Invalid)?;
            evidence.validate()?;
            if evidence.identity() != identity {
                return Err(Error::Invalid);
            }
        }
        if let Some(approval) = &snapshot.approval {
            approval.validate()?;
            let supported = if snapshot.rejected() {
                // Rejection may exclude the original approval evidence.
                snapshot
                    .observations
                    .iter()
                    .any(|o| approval.expected.matches(o))
                    || snapshot
                        .history
                        .iter()
                        .any(|e| e.matches(&approval.expected))
            } else {
                snapshot.matches(&approval.expected)
            };
            if !supported {
                return Err(Error::Invalid);
            }
        } else if snapshot.grant.is_some() || snapshot.revoke.is_some() {
            return Err(Error::Invalid);
        }
        // The first observation creates revision zero. Every later append,
        // review, approval and attempt transition consumes a revision.
        let mut minimum_revision = (observations - 1 + snapshot.reviews.len()) as u64
            + u64::from(snapshot.approval.is_some());
        let mut possible_resolutions = 0;
        let mut digest = None;
        for phase in [Phase::Grant, Phase::Revoke] {
            if let Some(attempt) = snapshot.attempt(phase) {
                if attempt.count == 0 || attempt.token.0.is_nil() {
                    return Err(Error::Invalid);
                }
                let count = u64::from(attempt.count);
                minimum_revision +=
                    2 * count - u64::from(matches!(attempt.status, Status::InFlight));
                // Each completed attempt may have taken one extra transition
                // from uncertainty to a definite outcome. The live attempt
                // cannot already have consumed that transition.
                possible_resolutions += count
                    - u64::from(matches!(
                        attempt.status,
                        Status::InFlight | Status::Uncertain
                    ));
                if let Status::Applied(receipt) = &attempt.status {
                    let digest = digest.get_or_insert_with(|| identity.digest());
                    receipt.validate(phase.operation(digest))?;
                }
            }
        }
        if !(minimum_revision..=minimum_revision + possible_resolutions)
            .contains(&snapshot.revision)
            || snapshot.compensation_conflict()
            || snapshot.revoke.is_some()
                && !matches!(
                    &snapshot.grant,
                    Some(Attempt {
                        status: Status::Applied(_),
                        ..
                    })
                )
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }
    fn corrupt_record() -> Error {
        StoreError::Corrupt("invalid payment ledger record".into()).into()
    }

    fn take_snapshot(
        &self,
        state: &mut State,
        matches: impl FnOnce(ChargeIdentity<'_>) -> bool,
    ) -> Result<Box<Snapshot>, Error> {
        let snapshot = state
            .payment_ledger
            .take()
            .ok_or_else(Self::corrupt_record)?;
        self.check_stored_snapshot(&snapshot, matches)?;
        Ok(snapshot)
    }

    fn check_stored_snapshot(
        &self,
        snapshot: &Snapshot,
        matches: impl FnOnce(ChargeIdentity<'_>) -> bool,
    ) -> Result<(), Error> {
        if !matches(snapshot.key.identity())
            || binary_payload_size(snapshot, self.config.max_bytes).is_err()
            || self.validate(snapshot).is_err()
            || !snapshot.held && snapshot.conflicting()
        {
            return Err(Self::corrupt_record());
        }
        Ok(())
    }

    fn into_snapshot(row: StateRow) -> Snapshot {
        *row.state.payment_ledger.expect("acknowledged ledger row")
    }

    fn check_proposal(&self, snapshot: &Snapshot) -> Result<(), Error> {
        // The stored snapshot was checked on load; each mutation validates
        // its new input and the invariants it can change.
        // Every mutation reserves room for both future bounded receipts, including
        // evidence arriving while dispatch is in flight. Never evict charge history.
        let reserve = [Phase::Grant, Phase::Revoke]
            .iter()
            .filter(|p| {
                !matches!(
                    snapshot.attempt(**p),
                    Some(Attempt {
                        status: Status::Applied(_),
                        ..
                    })
                )
            })
            .count()
            * (MAX_RECEIPT_BYTES + 2048);
        binary_payload_size(snapshot, self.config.max_bytes - reserve)
            .map(drop)
            .map_err(Error::from)
    }
    fn io_deadline(&self, cutoff: Option<Instant>) -> Result<Instant, Error> {
        let deadline = Instant::now()
            .checked_add(self.config.io_timeout)
            .ok_or(Error::Invalid)?;
        Ok(cutoff.map_or(deadline, |cutoff| deadline.min(cutoff)))
    }

    fn check_deadline(deadline: Instant) -> Result<(), Error> {
        if Instant::now() >= deadline {
            Err(Error::IoTimeout)
        } else {
            Ok(())
        }
    }

    fn check_start(cancel: &CancellationToken, deadline: Instant) -> Result<(), Error> {
        if cancel.is_cancelled() {
            Err(Error::Cancelled)
        } else {
            Self::check_deadline(deadline)
        }
    }

    async fn read<T>(
        cancel: &CancellationToken,
        deadline: Instant,
        work: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        let work = std::pin::pin!(work);
        let value = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            result = before_deadline(deadline, work) =>
                result.ok_or(Error::IoTimeout)??,
        };
        Self::check_start(cancel, deadline)?;
        Ok(value)
    }
    async fn update<T>(
        &self,
        key: ChargeIdentity<'_>,
        missing: MissingCharge,
        cancel: &CancellationToken,
        cutoff: Option<Instant>,
        change: impl FnMut(&mut Snapshot) -> Result<Change<T>, Error>,
    ) -> Result<(Snapshot, T), Error> {
        let route = key.route()?;
        let (row, result) = self
            .update_row(&route, missing, cancel, cutoff, None, change)
            .await?;
        Ok((Self::into_snapshot(row), result))
    }

    async fn update_row<T>(
        &self,
        route: &ChargeRoute<'_>,
        missing: MissingCharge,
        cancel: &CancellationToken,
        cutoff: Option<Instant>,
        mut prepared: Option<StateRow>,
        mut change: impl FnMut(&mut Snapshot) -> Result<Change<T>, Error>,
    ) -> Result<(StateRow, T), Error> {
        let deadline = self.io_deadline(cutoff)?;
        for _ in 0..64 {
            let candidate = prepared.take();
            let speculative = candidate.is_some();
            let old = match candidate {
                Some(row) => {
                    Self::check_start(cancel, deadline)?;
                    Some(row)
                }
                None => {
                    Self::read(cancel, deadline, async {
                        Ok(self.store.load_state(&route.scope).await?)
                    })
                    .await?
                }
            };
            let expected = old.as_ref().map(|row| row.control);
            let mut next = old.unwrap_or_default();
            let proposal = (|| {
                let snapshot = if expected.is_some() {
                    let snapshot = next
                        .state
                        .payment_ledger
                        .as_deref_mut()
                        .ok_or_else(Self::corrupt_record)?;
                    if !speculative {
                        self.check_stored_snapshot(snapshot, |identity| {
                            identity == route.identity
                        })?;
                    }
                    snapshot
                } else if matches!(missing, MissingCharge::Create) {
                    next.state
                        .payment_ledger
                        .insert(Box::new(Snapshot::empty(route.identity.into_owned())))
                } else {
                    return Err(Error::Missing);
                };
                let result = match change(snapshot)? {
                    Change::Keep(result) if expected.is_some() => return Ok(Change::Keep(result)),
                    Change::Keep(_) => return Err(Error::Missing),
                    Change::Write(result) => result,
                };
                if let Some(control) = expected {
                    // The ledger revision is bounded by the validated counts
                    // of evidence, reviews and u32 attempts. The backend CAS
                    // version is independent and can exhaust its range.
                    snapshot.revision += 1;
                    next.control.version = control.version.checked_add(1).ok_or(Error::Capacity)?;
                }
                // Leave room to settle the attempt and, if uncertain, resolve it.
                let reserved = match snapshot.pending() {
                    Some(Pending::InFlight { .. }) => 2,
                    Some(Pending::Uncertain { .. }) => 1,
                    None => 0,
                };
                next.control
                    .version
                    .checked_add(reserved)
                    .ok_or(Error::Capacity)?;
                self.check_proposal(snapshot)?;
                Ok(Change::Write(result))
            })();
            let result = match proposal {
                // An acknowledged claim can be stale by settlement time.
                // Only a successful CAS makes a speculative decision authoritative.
                Ok(Change::Keep(_)) | Err(_) if speculative => continue,
                Ok(Change::Keep(result)) => {
                    Self::check_start(cancel, deadline)?;
                    return Ok((next, result));
                }
                Ok(Change::Write(result)) => result,
                Err(error) => return Err(error),
            };
            Self::check_start(cancel, deadline)?;
            // Keep acknowledgements independent of cancellation after
            // dispatch, but require the backend to enforce the same cutoff.
            let written = before_deadline(
                deadline,
                write_state(
                    self.store.as_ref(),
                    &route.scope,
                    expected,
                    &mut next,
                    Some(WriteDeadline::proposal(&self.clock, deadline)),
                ),
            )
            .await
            .ok_or(Error::IoTimeout)?;
            match written {
                // The cutoff governs admission and retries, not a definitive
                // acknowledgement returned by the poll that crossed it.
                Ok(true) => return Ok((next, result)),
                // Both replies guarantee no write. Reload and replan without
                // repeating any provider call.
                Ok(false) | Err(StoreError::Conflict) => {}
                Err(StoreError::ProposalExpired) => return Err(Error::IoTimeout),
                Err(error) => return Err(error.into()),
            }
            Self::check_deadline(deadline)?;
            drop(next);
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }
    pub async fn inspect(
        &self,
        key: &Key,
        cancel: &CancellationToken,
    ) -> Result<Option<Snapshot>, Error> {
        let route = key.identity().route()?;
        Self::read(cancel, self.io_deadline(None)?, async {
            self.store
                .load_state(&route.scope)
                .await?
                .map(|mut record| {
                    self.take_snapshot(&mut record.state, |identity| identity == route.identity)
                        .map(|snapshot| *snapshot)
                })
                .transpose()
        })
        .await
    }
    /// Admit only payment/refund service evidence. A contradiction is persisted
    /// as a held snapshot, rather than discarded as a transient error.
    pub async fn observe(
        &self,
        envelope: &Envelope,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, Error> {
        let key = ChargeIdentity::from_envelope(envelope)?;
        let (snapshot, ()) = self
            .update(key, MissingCharge::Create, cancel, None, |s| {
                if s.observations
                    .iter()
                    .any(|o| consistency::same_service(o, envelope))
                {
                    return Ok(Change::Keep(()));
                }
                if s.observations.len().saturating_add(s.history.len())
                    >= self.config.max_observations
                {
                    return Err(Error::Capacity);
                }
                // Decoding already checked all previously accepted pairs.
                // Appending never changes a previous review's dispositions.
                s.held = s.held || consistency::conflicts_with_service(s, envelope);
                s.observations.push(envelope.clone());
                Ok(Change::Write(()))
            })
            .await?;
        Ok(snapshot)
    }
    /// Reconcile an explicitly selected history transaction into its charge.
    /// Unknown/unsupported evidence is retained on hold, not treated as payment.
    /// This never creates an approval or dispatches an application effect.
    pub async fn observe_stars(
        &self,
        evidence: &history::Evidence,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, Error> {
        evidence.validate()?;
        // The history array and evidence object enclose the transaction.
        super::validate_history_archive_data(evidence.transaction(), 2)
            .map_err(|_| Error::Invalid)?;
        self.observe_stars_before(
            evidence.query(),
            evidence.transaction(),
            evidence.admitted_at_ms(),
            cancel,
            None,
        )
        .await
    }

    // The caller checked the evidence, including raw bytes and archive depth.
    pub(super) async fn observe_stars_before(
        &self,
        query: &Query,
        row: &Transaction,
        admitted_at_ms: u64,
        cancel: &CancellationToken,
        cutoff: Option<Instant>,
    ) -> Result<Snapshot, Error> {
        let key = history::Evidence::row_identity(query, row);
        let (snapshot, ()) = self
            .update(key, MissingCharge::Create, cancel, cutoff, |s| {
                let consistency::HistoryAdmission::Append { held } =
                    consistency::history_admission(s, row)
                else {
                    return Ok(Change::Keep(()));
                };
                if s.observations.len().saturating_add(s.history.len())
                    >= self.config.max_observations
                {
                    return Err(Error::Capacity);
                }
                s.held = held;
                s.history
                    .push(history::Evidence::from_row(query, row, admitted_at_ms));
                Ok(Change::Write(()))
            })
            .await?;
        Ok(snapshot)
    }
    /// Apply an application-authorized, revision-fenced review. Every original
    /// observation and prior decision remains retained. No effect is dispatched.
    pub async fn adjudicate(
        &self,
        command: &review::Command,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, Error> {
        command.validate()?;
        let recorded_at_ms = self.clock.now();
        self.update(
            command.key.identity(),
            MissingCharge::Reject,
            cancel,
            None,
            |s| {
                if let Some(existing) = s.reviews.iter().find(|r| r.command.id == command.id) {
                    return if existing.command == *command {
                        Ok(Change::Keep(()))
                    } else {
                        Err(Error::Conflict)
                    };
                }
                if s.revision != command.expected_revision
                    || s.observations.len() != command.observations.len()
                    || s.history.len() != command.history.len()
                {
                    return Err(Error::Conflict);
                }
                if s.reviews.len() >= review::MAX_REVIEWS {
                    return Err(Error::Capacity);
                }
                s.reviews.push(review::Record {
                    command: command.clone(),
                    recorded_at_ms,
                });
                if s.conflicting() {
                    return Err(Error::Held);
                }
                if !s.rejected() && s.approval.as_ref().is_some_and(|a| !s.matches(&a.expected))
                    || s.compensation_conflict()
                {
                    return Err(Error::Conflict);
                }
                s.held = false;
                Ok(Change::Write(()))
            },
        )
        .await
        .map(|(snapshot, ())| snapshot)
    }
    /// Authorize fulfillment against the inspected domain revision. An exact
    /// replay of an already stored approval does not require a fresh revision.
    pub async fn approve(
        &self,
        key: &Key,
        expected_revision: u64,
        approval: &Approval,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, Error> {
        approval.validate()?;
        let (snapshot, ()) = self
            .update(key.identity(), MissingCharge::Reject, cancel, None, |s| {
                if let Some(existing) = &s.approval {
                    return if existing == approval {
                        Ok(Change::Keep(()))
                    } else {
                        Err(Error::Conflict)
                    };
                }
                if s.held {
                    return Err(Error::Held);
                }
                if s.revision != expected_revision || s.rejected() || !s.matches(&approval.expected)
                {
                    return Err(Error::Conflict);
                }
                s.approval = Some(approval.clone());
                Ok(Change::Write(()))
            })
            .await?;
        Ok(snapshot)
    }
    /// Execute at most one grant or compensation. Inspect `progress()` on return;
    /// a successful ledger call does not imply that delivery was applied.
    pub async fn drive(
        &self,
        key: &Key,
        provider: &(impl Fulfillment + ?Sized),
        cancel: &CancellationToken,
    ) -> Result<Snapshot, Error> {
        let route = key.identity().route()?;
        let mut token = None;
        let (claimed, claim) = self
            .update_row(&route, MissingCharge::Reject, cancel, None, None, |s| {
                let Progress::Ready { phase, retry_at } = s.progress() else {
                    return Ok(Change::Keep(None));
                };
                if retry_at != Deadline::default()
                    && retry_at.as_millis() > u128::from(self.clock.now())
                {
                    return Ok(Change::Keep(None));
                }
                let count = s
                    .attempt(phase)
                    .map_or(Ok(1), |a| a.count.checked_add(1).ok_or(Error::Capacity))?;
                let token = *token.get_or_insert_with(OperationId::default);
                *s.attempt_mut(phase) = Some(Attempt {
                    token,
                    count,
                    status: Status::InFlight,
                });
                Ok(Change::Write(Some((phase, token))))
            })
            .await?;
        let Some((phase, token)) = claim else {
            return Ok(Self::into_snapshot(claimed));
        };
        let snapshot = claimed
            .state
            .payment_ledger
            .as_deref()
            .expect("acknowledged claim");
        let approval = snapshot
            .approval
            .as_ref()
            .expect("ready charge has approval");
        let delivery = Delivery {
            key: &snapshot.key,
            phase,
            operation: phase.operation(&route.digest),
            attempt: token,
            action: match phase {
                Phase::Grant => &approval.grant,
                Phase::Revoke => &approval.revoke,
            },
            expected: &approval.expected,
            grant_receipt: match &snapshot.grant {
                Some(Attempt {
                    status: Status::Applied(receipt),
                    ..
                }) => Some(receipt.as_ref()),
                _ => None,
            },
            observations: &snapshot.observations,
            history: &snapshot.history,
            reviews: &snapshot.reviews,
        };
        let deadline = tokio::time::Instant::now().checked_add(self.config.request_timeout);
        let result = match deadline {
            Some(deadline) => {
                dispatch_before(deadline, cancel, async |child| {
                    provider.execute(&delivery, child).await
                })
                .await
            }
            None => Err(DispatchInterrupted::Before("invalid deadline")),
        };
        let status = match result {
            Ok(Ok(receipt)) if receipt.validate(delivery.operation).is_ok() => {
                Status::Applied(Arc::new(receipt))
            }
            Ok(Err(Failure::NotApplied { retry_after })) => Status::Ready {
                retry_at: Deadline::from_millis(self.clock.deadline_after_wide(retry_after)),
            },
            Err(DispatchInterrupted::Before(_)) => Status::Ready {
                retry_at: Deadline::from_millis(self.clock.deadline_after_wide(Duration::ZERO)),
            },
            Ok(_) | Err(DispatchInterrupted::During(_)) => Status::Uncertain,
        };
        // Cancellation after dispatch must not cancel the final evidence write.
        let stored = self
            .update_row(
                &route,
                MissingCharge::Reject,
                &CancellationToken::new(),
                None,
                Some(claimed),
                |s| {
                    let current = s.attempt_mut(phase).as_mut().ok_or(Error::Conflict)?;
                    if current.token != token {
                        return Err(Error::Conflict);
                    }
                    // Recovery may have recorded the same outcome after the
                    // provider stopped but before this worker's CAS landed.
                    if current.status == status {
                        return Ok(Change::Keep(()));
                    }
                    if !matches!(current.status, Status::InFlight) {
                        return Err(Error::Conflict);
                    }
                    current.status = status.clone();
                    Ok(Change::Write(()))
                },
            )
            .await;
        match stored {
            Ok(_) if deadline.is_none() => Err(Error::Invalid),
            Ok((row, ())) => Ok(Self::into_snapshot(row)),
            Err(source) => Err(Error::OutcomeNotStored {
                key: Box::new(key.clone()),
                phase,
                attempt: token,
                status: Box::new(status),
                source: Box::new(source),
            }),
        }
    }
    /// Resolve only after the original provider worker is quiescent, using
    /// authoritative external evidence. Timeouts alone do not justify NotApplied.
    pub async fn resolve(
        &self,
        key: &Key,
        phase: Phase,
        attempt: OperationId,
        resolution: Resolution,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, Error> {
        let route = key.identity().route()?;
        let status = match resolution {
            Resolution::Applied(receipt) => {
                receipt.validate(phase.operation(&route.digest))?;
                Status::Applied(Arc::new(receipt))
            }
            Resolution::NotApplied { retry_at } => Status::Ready { retry_at },
        };
        let (row, ()) = self
            .update_row(&route, MissingCharge::Reject, cancel, None, None, |s| {
                let current = s.attempt_mut(phase).as_mut().ok_or(Error::Conflict)?;
                if current.token != attempt {
                    return Err(Error::Conflict);
                }
                if current.status == status {
                    return Ok(Change::Keep(()));
                }
                if !matches!(current.status, Status::InFlight | Status::Uncertain) {
                    return Err(Error::Conflict);
                }
                current.status = status.clone();
                Ok(Change::Write(()))
            })
            .await?;
        Ok(Self::into_snapshot(row))
    }
    /// Discover charge summaries in bounded batches. Evidence is validated
    /// and then discarded, not retained in the page. Unrelated or no longer
    /// present keys consume page capacity but are not returned.
    pub async fn scan(
        &self,
        bot: BotId,
        after: Option<&str>,
        limit: usize,
        cancel: &CancellationToken,
    ) -> Result<Page, Error> {
        if bot.0 <= 0 {
            return Err(Error::Invalid);
        }
        let deadline = self.io_deadline(None)?;
        Self::read(cancel, deadline, async {
            let (entries, next) = super::scan_states(
                &*self.store,
                after,
                limit,
                || Self::check_start(cancel, deadline),
                |scope| scope.bot == bot && ChargeIdentity::partition_digest(scope).is_some(),
                |scope, mut record| {
                    let snapshot = self.take_snapshot(&mut record.state, |identity| {
                        identity.matches_partition(scope)
                    })?;
                    let progress = snapshot.progress();
                    let Snapshot { key, revision, .. } = *snapshot;
                    Ok(Summary {
                        key,
                        revision,
                        progress,
                    })
                },
            )
            .await?;
            Ok(Page { entries, next })
        })
        .await
    }
}
