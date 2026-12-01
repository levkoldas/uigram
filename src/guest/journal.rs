//! Atomic, per-query dispatch claims and durable guest message receipts.
use super::{Posted, Query, Sent, Transport, invalid, posting_error};
use crate::{
    inline::ResultItem,
    model::{Scope, Target},
    operation::{AdmissionError, ClaimAdmission},
    rate::{Deadline, RateController},
    receipt::{MAX_INLINE_ID_BYTES, MAX_NATIVE_INLINE_ID_ENCODED, Protocol},
    store::{
        OperationId, PayloadSizeError, RecordChange, Repository, StateRow, StorageBudget, Store,
        StoreError, state_payload_size, write_state,
    },
    time::{Clock, DispatchInterrupted, dispatch_before},
    transport::TransportError,
};
use serde::{Deserialize, Serialize};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

// Allow the largest confirmed identity for the selected protocol. Both
// cooldown statuses contain only a decimal u128 deadline and are smaller.
fn confirmed_growth(protocol: Protocol) -> usize {
    let payload = match protocol {
        Protocol::Native => MAX_NATIVE_INLINE_ID_ENCODED,
        Protocol::BotApi => 6 * MAX_INLINE_ID_BYTES, // a JSON control escape is six bytes
    };
    br#"{"Confirmed":{"sent":{"inline_message_id":""}}}"#.len()
        + protocol.inline_prefix().len()
        + payload
        - br#""InFlight""#.len()
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Rate(#[from] crate::rate::Error),
    #[error("guest journal access or admission cancelled")]
    Cancelled,
    #[error("guest answer conflicts with previously recorded context or content")]
    Conflict,
    #[error("guest operation {0:?} is in flight; quiesce it before explicit resolution")]
    InFlight(OperationId),
    #[error("guest operation {0:?} has an uncertain outcome; explicit resolution is required")]
    Uncertain(OperationId),
    /// An active cooldown prevents a claim. A fresh answer may not exist in
    /// the journal yet.
    #[error("guest answer cannot be retried before {0:?}")]
    Deferred(Deadline),
    #[error(
        "guest flood deadline {retry_at:?} is journaled but shared publication failed: {source}"
    )]
    CooldownNotPublished {
        retry_at: Deadline,
        source: crate::rate::Error,
    },
    /// The RPC outcome is available to the caller, but its durable write was not
    /// acknowledged. Inspect or resolve the original operation; do not resend.
    #[error("guest operation {operation:?} outcome could not be persisted: {source}")]
    OutcomeNotStored {
        operation: OperationId,
        outcome: Box<Result<Sent, TransportError>>,
        source: StoreError,
    },
}

impl From<AdmissionError> for Error {
    fn from(error: AdmissionError) -> Self {
        match error {
            AdmissionError::Cancelled => Self::Cancelled,
            AdmissionError::Deferred(retry_at) => Self::Deferred(retry_at),
            AdmissionError::Rate(error) => Self::Rate(error),
            AdmissionError::TimedOut => Self::Transport(TransportError::Retryable(
                "guest answer admission timed out before claim".into(),
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    /// Bound per query, including its result and receipt. Records are not evicted.
    pub max_bytes: usize,
    /// Bound for each journal storage operation, including completion.
    pub io_timeout: Duration,
    /// Separate budgets for the pre-claim cooldown check and for dispatch.
    pub request_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            max_bytes: 1024 * 1024,
            io_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
    Ready { retry_at: Deadline },
    Throttled { retry_at: Deadline },
    InFlight,
    Uncertain,
    Confirmed { sent: Sent },
}

#[derive(Clone, Copy)]
enum StatusRef<'a> {
    Ready { retry_at: Deadline },
    Throttled { retry_at: Deadline },
    Uncertain,
    Confirmed { sent: &'a Sent },
}

impl StatusRef<'_> {
    fn into_owned(self) -> Status {
        match self {
            Self::Ready { retry_at } => Status::Ready { retry_at },
            Self::Throttled { retry_at } => Status::Throttled { retry_at },
            Self::Uncertain => Status::Uncertain,
            Self::Confirmed { sent } => Status::Confirmed { sent: sent.clone() },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub query: Query,
    pub result: ResultItem,
    pub operation: OperationId,
    pub attempts: u32,
    pub status: Status,
}
impl Snapshot {
    pub fn posted(&self) -> Option<Posted> {
        let Status::Confirmed { sent } = &self.status else {
            return None;
        };
        Some(Posted {
            query: self.query.clone(),
            result: self.result.clone(),
            sent: sent.clone(),
        })
    }

    fn into_posted(self) -> Result<Posted, Error> {
        let Status::Confirmed { sent } = self.status else {
            return Err(Error::Conflict);
        };
        Ok(Posted {
            query: self.query,
            result: self.result,
            sent,
        })
    }
}

#[derive(Serialize)]
struct SnapshotRef<'a> {
    query: &'a Query,
    result: &'a ResultItem,
    operation: OperationId,
    attempts: u32,
    status: &'a Status,
}

// Keep the journal byte bound independent of the record codec.
#[derive(Serialize)]
struct SnapshotSize<'a, S> {
    snapshot: &'a S,
}

/// Administrative resolution with external evidence. NotSent is safe only after
/// all original dispatches are quiescent AND authoritative evidence proves that
/// nothing was posted. Timeout, cancellation and elapsed time are not such proof.
#[derive(Debug, Clone)]
pub enum Resolution {
    Posted(Sent),
    NotSent,
}

enum Claim {
    // Keep the state row off the async frame while awaiting the answer.
    Acquired(Box<StateRow>, OperationId, u32),
    Existing(Box<Snapshot>, u128),
}

pub struct Journal {
    repository: Repository,
    config: Config,
    rate: Arc<RateController>,
    clock: Clock,
}
impl Journal {
    pub fn new(store: Arc<dyn Store>, config: Config) -> Result<Self, Error> {
        if config.max_bytes == 0
            || config.max_bytes > 16 * 1024 * 1024
            || [config.io_timeout, config.request_timeout]
                .into_iter()
                .any(|d| d.is_zero() || tokio::time::Instant::now().checked_add(d).is_none())
        {
            return Err(invalid("invalid guest journal bounds").into());
        }
        let rate = RateController::persistent(store.clone()).with_io_timeout(config.io_timeout)?;
        Ok(Self {
            repository: Repository::new(store),
            config,
            rate: Arc::new(rate),
            clock: Clock::new(),
        })
    }

    /// Share this with engines and native domain operations for bot-wide cooldowns.
    pub fn rate_controller(&self) -> &Arc<RateController> {
        &self.rate
    }

    /// Reserved partition, keyed only by bot, protocol and query ID. Changing a
    /// viewport, owner, peer or topic cannot create a second dispatch claim.
    pub fn partition(query: &Query) -> Result<Scope, TransportError> {
        query.validate()?;
        let Target::Guest { id, .. } = &query.scope.target else {
            unreachable!("validated guest query")
        };
        Ok(Scope {
            bot: query.scope.bot,
            target: Target::Inline {
                id: format!("uigram:guest:{id}"),
            },
            owner: None,
            viewport: "__uigram_guest_answer".into(),
        })
    }

    fn missing_snapshot() -> StoreError {
        StoreError::Corrupt("guest journal marker is missing".into())
    }

    fn validate_snapshot(&self, snapshot: &Snapshot, query: &Query) -> Result<(), StoreError> {
        Self::check_entry_size(snapshot, self.config.max_bytes)
            .map_err(|_| StoreError::Corrupt("invalid guest journal entry size or depth".into()))?;
        if snapshot.attempts == 0
            || snapshot.operation.0.is_nil()
            || snapshot.query.validate().is_err()
            || snapshot.query.scope.bot != query.scope.bot
            || snapshot.query.id != query.id
            || snapshot
                .result
                .validate_definition(snapshot.query.scope.bot)
                .is_err()
            || snapshot
                .result
                .validate_widget_protocol(snapshot.query.protocol())
                .is_err()
            || matches!(&snapshot.status, Status::Confirmed { sent } if sent.validate_for(&snapshot.query).is_err())
        {
            return Err(StoreError::Corrupt(
                "invalid guest journal identity or receipt".into(),
            ));
        }
        Ok(())
    }

    fn check_entry_size(snapshot: &impl Serialize, limit: usize) -> Result<(), StoreError> {
        state_payload_size(&SnapshotSize { snapshot }, limit, 3)
            .map(|_| ())
            .map_err(|error| match error {
                PayloadSizeError::TooLarge => StoreError::Capacity,
                PayloadSizeError::TooDeep | PayloadSizeError::Encoding => {
                    StoreError::Invalid("guest journal entry cannot be encoded".into())
                }
            })
    }

    fn request_deadline(&self) -> Result<Instant, TransportError> {
        Instant::now()
            .checked_add(self.config.request_timeout)
            .ok_or_else(|| invalid("guest answer deadline is out of range"))
    }

    async fn io<T, E, F>(
        &self,
        cancel: &CancellationToken,
        timeout_reason: &'static str,
        work: impl FnOnce(StorageBudget) -> F,
    ) -> Result<T, Error>
    where
        E: From<StoreError> + Into<Error>,
        F: Future<Output = Result<T, E>>,
    {
        tokio::select! { biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            result = StorageBudget::run(self.config.io_timeout, timeout_reason, work) => {
                result.map_err(Into::into)
            }
        }
    }

    pub async fn inspect(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Option<Snapshot>, Error> {
        let partition = Self::partition(query)?;
        let snapshot = self
            .inspect_partition(&partition, query, cancel)
            .await?
            .map(|record| *record.state.guest.expect("validated guest record"));
        if snapshot.as_ref().is_some_and(|s| s.query != *query) {
            return Err(Error::Conflict);
        }
        Ok(snapshot)
    }

    async fn inspect_partition(
        &self,
        partition: &Scope,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Option<StateRow>, Error> {
        self.io(cancel, "guest journal inspection timed out", |_| {
            self.load_entry(partition, query)
        })
        .await
    }

    async fn load_entry(
        &self,
        partition: &Scope,
        query: &Query,
    ) -> Result<Option<StateRow>, StoreError> {
        self.repository
            .backend()
            .load_state(partition)
            .await?
            .map(|record| {
                let snapshot = record
                    .state
                    .guest
                    .as_deref()
                    .ok_or_else(Self::missing_snapshot)?;
                self.validate_snapshot(snapshot, query)?;
                Ok(record)
            })
            .transpose()
    }

    async fn ready_to_claim(
        &self,
        snapshot: &Snapshot,
        query: &Query,
        result: &ResultItem,
        now_ms: u128,
        cancel: &CancellationToken,
    ) -> Result<bool, Error> {
        if snapshot.query != *query
            || (!matches!(
                snapshot.status,
                Status::Ready { .. } | Status::Throttled { .. }
            ) && !snapshot.result.same_intent(result)?)
        {
            return Err(Error::Conflict);
        }
        match snapshot.status {
            Status::InFlight => Err(Error::InFlight(snapshot.operation)),
            Status::Uncertain => Err(Error::Uncertain(snapshot.operation)),
            Status::Confirmed { .. } => Ok(false),
            Status::Ready { retry_at } | Status::Throttled { retry_at } => {
                if retry_at.as_millis() <= now_ms {
                    return Ok(true);
                }
                if matches!(snapshot.status, Status::Ready { .. }) {
                    // A prior process may have journaled the flood rejection
                    // without publishing it for other requests using this bot.
                    self.rate.restore(query.scope.bot, retry_at);
                    self.rate.publish(query.scope.bot, cancel).await.map_err(
                        |source| match source {
                            crate::rate::Error::Cancelled => Error::Cancelled,
                            source => Error::CooldownNotPublished { retry_at, source },
                        },
                    )?;
                }
                Err(Error::Deferred(retry_at))
            }
        }
    }

    async fn claim(
        &self,
        partition: &Scope,
        query: &Query,
        result: &ResultItem,
        admission: &ClaimAdmission<'_>,
        initial: Option<StateRow>,
        budget: StorageBudget,
    ) -> Result<Claim, Error> {
        let operation = OperationId::default();
        // The inspection read supplies a candidate (including absence), not
        // dispatch authority. Only its successful version CAS can grant that.
        let mut initial = Some(initial);
        for _ in 0..64 {
            let candidate = initial.take();
            let speculative = candidate.is_some();
            let loaded = match candidate {
                Some(initial) => initial,
                None => {
                    budget.check()?;
                    self.load_entry(partition, query).await?
                }
            };
            let now_ms = u128::from(self.clock.now());
            let (expected, mut next, attempts) = match loaded {
                Some(record) => {
                    let snapshot = record
                        .state
                        .guest
                        .as_deref()
                        .expect("validated guest record");
                    if snapshot.query != *query
                        || !matches!(snapshot.status, Status::Ready { retry_at } | Status::Throttled { retry_at }
                            if retry_at.as_millis() <= now_ms)
                    {
                        if speculative {
                            continue;
                        }
                        return Ok(Claim::Existing(
                            record.state.guest.expect("validated guest record"),
                            now_ms,
                        ));
                    }
                    let attempts = snapshot.attempts;
                    (Some(record.control), record, attempts)
                }
                None => (None, StateRow::default(), 0),
            };
            if !speculative {
                // Keep the retry-only cooldown future out of the claim frame.
                Box::pin(admission.check()).await?;
            }
            let proposal = (|| {
                let attempts = attempts
                    .checked_add(1)
                    .ok_or_else(|| StoreError::Invalid("guest attempts overflow".into()))?;
                let snapshot = SnapshotRef {
                    query,
                    result,
                    operation,
                    attempts,
                    status: &Status::InFlight,
                };
                let limit = self
                    .config
                    .max_bytes
                    .checked_sub(confirmed_growth(query.protocol()))
                    .ok_or(StoreError::Capacity)?;
                next.control.version = expected
                    .map(|control| {
                        control.version.checked_add(1).ok_or_else(|| {
                            StoreError::Invalid("guest journal version overflow".into())
                        })
                    })
                    .transpose()?
                    .unwrap_or(0);
                Self::check_entry_size(&snapshot, limit)?;
                next.state.guest = Some(Box::new(Snapshot {
                    query: query.clone(),
                    result: result.clone(),
                    operation,
                    attempts,
                    status: Status::InFlight,
                }));
                Ok::<_, StoreError>(attempts)
            })();
            let attempts = match proposal {
                Err(_) if speculative => continue,
                result => result?,
            };
            budget.check()?;
            admission.check_cancelled()?;
            if write_state(
                self.repository.backend().as_ref(),
                partition,
                expected,
                &mut next,
                None,
            )
            .await?
            {
                return Ok(Claim::Acquired(Box::new(next), operation, attempts));
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }

    /// Dispatch at most once per claim. Confirmed repeated calls return the stored
    /// receipt. Only definite rejection permits a later attempt or changed content.
    /// A dropped future leaves InFlight; no lease expiry authorizes replay.
    /// A known cooldown returns [`Error::Deferred`] instead of sleeping.
    pub async fn answer(
        &self,
        transport: &dyn Transport,
        query: &Query,
        result: &ResultItem,
        cancel: &CancellationToken,
    ) -> Result<Posted, Error> {
        if transport.bot() != query.scope.bot {
            return Err(invalid("guest transport belongs to another bot").into());
        }
        if transport.protocol() != query.protocol() {
            return Err(invalid("guest transport belongs to another protocol").into());
        }
        let partition = Self::partition(query)?;
        let initial = self.inspect_partition(&partition, query, cancel).await?;
        if let Some(record) = initial.as_ref()
            && !self
                .ready_to_claim(
                    record
                        .state
                        .guest
                        .as_deref()
                        .expect("validated guest record"),
                    query,
                    result,
                    u128::from(self.clock.now()),
                    cancel,
                )
                .await?
        {
            let snapshot = initial
                .expect("existing guest record")
                .state
                .guest
                .expect("validated guest record");
            return (*snapshot).into_posted();
        }
        result.validate(query.scope.bot)?;
        result.validate_widget_protocol(query.protocol())?;
        let admission = ClaimAdmission::new(
            &self.rate,
            query.scope.bot,
            cancel,
            self.request_deadline()?,
        );
        admission.check().await?;

        let (claimed_record, operation, attempts) = match self
            .io(cancel, "guest journal claim timed out", |budget| {
                self.claim(&partition, query, result, &admission, initial, budget)
            })
            .await?
        {
            Claim::Acquired(record, operation, attempts) => (record, operation, attempts),
            Claim::Existing(snapshot, now_ms) => {
                self.ready_to_claim(&snapshot, query, result, now_ms, cancel)
                    .await?;
                return snapshot.into_posted();
            }
        };

        let outcome = match self.request_deadline() {
            Err(error) => Err(error),
            Ok(deadline) => match dispatch_before(deadline, cancel, async |child| {
                transport.answer(query, result, child).await
            })
            .await
            {
                Ok(outcome) => outcome,
                Err(DispatchInterrupted::Before(reason)) => Err(TransportError::Retryable(
                    format!("guest answer {reason} before dispatch"),
                )),
                Err(DispatchInterrupted::During(reason)) => Err(TransportError::Uncertain(
                    format!("guest answer {reason} during dispatch"),
                )),
            },
        };
        let outcome = outcome
            .and_then(|sent| {
                sent.validate_for(query)?;
                Ok(sent)
            })
            .map_err(posting_error);
        let status = match &outcome {
            Ok(sent) => StatusRef::Confirmed { sent },
            Err(TransportError::Uncertain(_)) => StatusRef::Uncertain,
            Err(TransportError::FloodWait(retry_at)) => {
                self.rate.restore(query.scope.bot, *retry_at);
                StatusRef::Ready {
                    retry_at: *retry_at,
                }
            }
            Err(TransportError::QuotaWait(retry_at)) => StatusRef::Throttled {
                retry_at: *retry_at,
            },
            Err(_) => StatusRef::Ready {
                retry_at: Deadline::default(),
            },
        };
        // Completion persistence is bounded but independent of caller cancellation.
        let stored = async {
            let budget =
                StorageBudget::new(self.config.io_timeout, "guest outcome write timed out")?;
            // The first proposal owns the exact acknowledged claim. A CAS
            // miss requires rechecking all identity on the fresh record.
            let mut acknowledged = true;
            self.repository
                .transact_state_before::<_, StoreError>(
                    &partition,
                    Some(*claimed_record),
                    budget,
                    None,
                    |record| {
                        let current = record
                            .state
                            .guest
                            .as_deref_mut()
                            .ok_or_else(Self::missing_snapshot)?;
                        let acknowledged = std::mem::take(&mut acknowledged);
                        if !acknowledged {
                            self.validate_snapshot(current, query)?;
                            if current.operation != operation
                                || current.attempts != attempts
                                || current.status != Status::InFlight
                                || current.query != *query
                                || !current
                                    .result
                                    .same_intent(result)
                                    .map_err(|error| StoreError::Invalid(error.to_string()))?
                            {
                                return Err(StoreError::Conflict);
                            }
                        }
                        current.status = status.into_owned();
                        // The acknowledged claim already reserved room for
                        // this status. A reloaded record may have changed.
                        if !acknowledged {
                            Self::check_entry_size(current, self.config.max_bytes)?;
                        }
                        Ok(RecordChange::Write(()))
                    },
                )
                .await?;
            budget.check()
        }
        .await;
        let publication = if matches!(outcome, Err(TransportError::FloodWait(_))) {
            // The query deadline is already journaled. Failed publication stays
            // dirty locally, and another journal restores it before any retry.
            self.rate
                .publish(query.scope.bot, &CancellationToken::new())
                .await
        } else {
            Ok(())
        };
        if let Err(source) = stored {
            return Err(Error::OutcomeNotStored {
                operation,
                outcome: Box::new(outcome),
                source,
            });
        }
        if let Err(source) = publication
            && let StatusRef::Ready { retry_at } = status
        {
            return Err(Error::CooldownNotPublished { retry_at, source });
        }
        match outcome {
            Ok(sent) => Ok(Posted {
                query: query.clone(),
                result: result.clone(),
                sent,
            }),
            Err(TransportError::Uncertain(_)) => Err(Error::Uncertain(operation)),
            Err(error) => Err(error.into()),
        }
    }

    /// Resolve only a matching InFlight/Uncertain operation after quiescing its
    /// dispatch. Repeating an identical resolution for the same operation does not write.
    pub async fn resolve(
        &self,
        query: &Query,
        operation: OperationId,
        resolution: Resolution,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, Error> {
        let partition = Self::partition(query)?;
        if let Resolution::Posted(sent) = &resolution {
            sent.validate_for(query)?;
        }
        let partition = &partition;
        let resolution = &resolution;
        let work = |budget: StorageBudget| async move {
            let ((), row) = self
                .repository
                .transact_state_before(
                    partition,
                    None,
                    budget,
                    Some((cancel, || Error::Cancelled)),
                    |row| {
                        let current = row
                            .state
                            .guest
                            .as_deref_mut()
                            .ok_or_else(Self::missing_snapshot)?;
                        self.validate_snapshot(current, query)?;
                        if current.query != *query || current.operation != operation {
                            return Err(StoreError::Conflict.into());
                        }
                        let already_resolved = match (&current.status, resolution) {
                            (Status::Confirmed { sent: stored }, Resolution::Posted(reviewed)) => {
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
                        if !matches!(current.status, Status::InFlight | Status::Uncertain) {
                            return Err(StoreError::Conflict.into());
                        }
                        current.status = match resolution {
                            Resolution::Posted(sent) => Status::Confirmed { sent: sent.clone() },
                            Resolution::NotSent => Status::Ready {
                                retry_at: Deadline::default(),
                            },
                        };
                        Self::check_entry_size(current, self.config.max_bytes)?;
                        Ok(RecordChange::Write(()))
                    },
                )
                .await?;
            Ok::<_, Error>(*row.state.guest.expect("validated guest record"))
        };
        self.io(cancel, "guest journal resolution timed out", work)
            .await
    }
}
