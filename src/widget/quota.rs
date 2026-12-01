//! Atomic admission pacing for edits addressed by shared-widget ID.
//!
//! Built-in transports use one controller by default. Share a controller between
//! clients, or use [`Controller::persistent`] with the same store namespace in
//! every worker. This does not replace server FloodWait handling or message-send
//! quotas. Protocol-specific IDs cannot be correlated across APIs automatically.
//!
//! Admission consumes a slot even when the subsequent request fails or is dropped.
//! It is never a delivery receipt, a retry authorization, or a future reservation.
//! Distributed workers require synchronized clocks. Network/DB latency and clock
//! skew can still cause a server flood rejection; Telegram remains authoritative.
use std::{collections::BTreeMap, fmt, sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{sync::Mutex, time::Instant};
use tokio_util::sync::CancellationToken;

use super::Id;
use crate::{
    model::{BotId, Peer, Scope, Target},
    quota::{DurableDebts, LocalDebts, MAX_ACTIVE, debt_entries},
    rate::Deadline,
    store::{StateRow, Store, StoreError, WriteDeadline, write_state},
    time::{Clock, MAX_SLEEP, before_deadline},
};

const INTERVAL: Duration = Duration::from_secs(1);
const NANOS_PER_MILLI: u128 = 1_000_000;
const MAX_DEADLINE_MS: u128 =
    (Duration::MAX.as_nanos() + INTERVAL.as_nanos()).div_ceil(NANOS_PER_MILLI);
const IO_TIMEOUT: &str = "widget quota storage IO timed out";

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("widget quota admission cancelled")]
    Cancelled,
    #[error("invalid widget quota identity or configuration")]
    Invalid,
}
#[cfg(any(feature = "telegram", feature = "bot-api"))]
impl Error {
    pub(crate) fn is_permanent(&self) -> bool {
        matches!(
            self,
            Self::Invalid | Self::Store(StoreError::Corrupt(_) | StoreError::Invalid(_))
        )
    }
}

/// Bounded widget debt per bot, with expired keys removed on admission.
/// The default is local to this controller; clone its Arc to share local limits.
pub struct Controller {
    backend: Backend,
    clock: Clock,
    io_timeout: Duration,
    capacity: usize,
}

enum Backend {
    Local(Mutex<LocalDebts<[u8; 32]>>),
    Persistent(Arc<dyn Store>),
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Ledger {
    #[serde(
        serialize_with = "debt_entries::serialize",
        deserialize_with = "decode_deadlines"
    )]
    deadlines_ms: DurableDebts<[u8; 32]>,
}

impl fmt::Debug for Ledger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ledger")
            .field("bucket_count", &self.deadlines_ms.rows().len())
            .finish()
    }
}

impl Default for Controller {
    fn default() -> Self {
        Self::new(Backend::Local(Mutex::new(LocalDebts::default())))
    }
}

/// Reserved system scope; never render or route application events here.
pub fn coordination_scope(bot: BotId) -> Scope {
    Scope {
        bot,
        target: Target::Chat {
            peer: Peer::User(bot.0),
            thread: None,
            business_connection: None,
            direct_topic: None,
            native_topic: None,
        },
        owner: None,
        viewport: "uigram:widget-quota".into(),
    }
}

fn widget_digest(widget: &Id) -> [u8; 32] {
    let mut hash = Sha256::new();
    match widget {
        Id::Native(id) => {
            hash.update(b"native:");
            hash.update(id.to_le_bytes());
        }
        Id::BotApi(id) => {
            hash.update(b"http:");
            hash.update(id.as_bytes());
        }
    }
    hash.finalize().into()
}

fn deadline_ms(now: u128) -> u128 {
    (now + INTERVAL.as_nanos()).div_ceil(NANOS_PER_MILLI)
}

fn corrupt() -> StoreError {
    StoreError::Corrupt("invalid shared-widget quota record".into())
}

fn decode_deadlines<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<DurableDebts<[u8; 32]>, D::Error> {
    let entries = debt_entries::deserialize(deserializer)?;
    if entries
        .rows()
        .iter()
        .any(|&(_, deadline)| deadline > MAX_DEADLINE_MS)
    {
        return Err(serde::de::Error::custom(corrupt()));
    }
    Ok(entries)
}

impl Controller {
    fn new(backend: Backend) -> Self {
        Self {
            backend,
            clock: Clock::new(),
            io_timeout: Duration::from_secs(10),
            capacity: MAX_ACTIVE,
        }
    }

    /// All workers must share the backend namespace. MemoryStore coordinates its
    /// shared instance only; PostgreSQL/Redis support independent processes.
    pub fn persistent(store: Arc<dyn Store>) -> Self {
        Self::new(Backend::Persistent(store))
    }

    /// Bound concurrent, unexpired identities per bot (1..=4096). A full record
    /// fails closed; it never evicts an active key to admit a different widget.
    pub fn with_capacity(mut self, capacity: usize) -> Result<Self, Error> {
        if !(1..=MAX_ACTIVE).contains(&capacity) {
            return Err(Error::Invalid);
        }
        self.capacity = capacity;
        Ok(self)
    }

    pub fn with_io_timeout(mut self, timeout: Duration) -> Result<Self, Error> {
        if timeout.is_zero() || Instant::now().checked_add(timeout).is_none() {
            return Err(Error::Invalid);
        }
        self.io_timeout = timeout;
        Ok(self)
    }

    /// Atomically consume a slot if available. `None` admits exactly one call;
    /// An absolute retry deadline consumes nothing and requires another check.
    /// Call immediately before dispatch, after other admission gates. Never use
    /// a previous admission to authorize a retry or retain it for later work.
    /// Cancellation or timeout after starting the atomic update may still consume a slot.
    pub async fn try_acquire(
        &self,
        bot: BotId,
        widget: &Id,
        cancel: &CancellationToken,
    ) -> Result<Option<Deadline>, Error> {
        self.try_acquire_before(bot, widget, cancel, None).await
    }

    pub(crate) async fn try_acquire_before(
        &self,
        bot: BotId,
        widget: &Id,
        cancel: &CancellationToken,
        deadline: Option<Instant>,
    ) -> Result<Option<Deadline>, Error> {
        if bot.0 <= 0 || widget.validate().is_err() {
            return Err(Error::Invalid);
        }
        let cutoff = Instant::now()
            .checked_add(self.io_timeout)
            .ok_or(Error::Invalid)?;
        let cutoff = deadline.map_or(cutoff, |deadline| cutoff.min(deadline));
        let expired = || StoreError::Unavailable(IO_TIMEOUT.into());
        let check = || {
            if cancel.is_cancelled() {
                Err(Error::Cancelled)
            } else if Instant::now() >= cutoff {
                Err(expired().into())
            } else {
                Ok(())
            }
        };
        let work = async {
            let digest = widget_digest(widget);
            let store = match &self.backend {
                Backend::Local(debts) => {
                    let mut debts = debts.lock().await;
                    check()?;
                    let now = self.clock.now_nanos();
                    let now_ms = now / NANOS_PER_MILLI;
                    let previous = debts.deadlines(bot);
                    let deadline = previous.and_then(|deadlines| deadlines.get(&digest).copied());
                    if let Some(deadline) = deadline
                        && deadline > now_ms
                    {
                        return Ok(Some(Deadline::from_millis(deadline)));
                    }
                    let occupied =
                        previous.map_or(0, BTreeMap::len) + usize::from(deadline.is_none());
                    debts.make_room(bot, now_ms, occupied, self.capacity, |key| key == digest)?;
                    check()?;
                    debts.charge(bot, [(digest, deadline_ms(now))]);
                    return Ok(None);
                }
                Backend::Persistent(store) => store,
            };
            let scope = coordination_scope(bot);
            for _ in 0..64 {
                let old = store.load_state(&scope).await?;
                check()?;
                let expected = old.as_ref().map(|r| r.control);
                let mut next = match old {
                    Some(record) => record,
                    None => {
                        let mut record = StateRow::default();
                        record.state.widget_quota = Some(Arc::default());
                        record
                    }
                };
                let quota = next.state.widget_quota.as_mut().ok_or_else(corrupt)?;
                let now = self.clock.now_nanos();
                let now_ms = now / NANOS_PER_MILLI;
                let selected = quota.deadlines_ms.get(&digest);
                if let Some(retry_at) = selected.filter(|&at| at > now_ms) {
                    return Ok(Some(Deadline::from_millis(retry_at)));
                }
                quota.deadlines_ms.check_room(
                    now_ms,
                    self.capacity,
                    1,
                    usize::from(selected.is_none()),
                    |key| key == &digest,
                )?;
                let entries = &mut Arc::make_mut(quota).deadlines_ms;
                entries.prune(now_ms);
                entries.insert(digest, deadline_ms(now));
                next.control.version = expected
                    .map(|control| {
                        control.version.checked_add(1).ok_or_else(|| {
                            StoreError::Invalid("widget quota CAS version overflow".into())
                        })
                    })
                    .transpose()?
                    .unwrap_or(0);
                check()?;
                let deadline = WriteDeadline::proposal(&self.clock, cutoff);
                let written =
                    write_state(store.as_ref(), &scope, expected, &mut next, Some(deadline))
                        .await
                        .map_err(|error| {
                            if error == StoreError::ProposalExpired {
                                expired()
                            } else {
                                error
                            }
                        })?;
                if written {
                    return Ok(None);
                }
                tokio::task::yield_now().await;
            }
            Err(Error::Store(StoreError::Conflict))
        };
        let admission = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            result = before_deadline(cutoff, work) => result.ok_or_else(expired)??,
        };
        // Keep any committed slot, but do not authorize dispatch after interruption.
        check()?;
        Ok(admission)
    }

    pub(crate) fn remaining(&self, retry_at: Deadline) -> Duration {
        retry_at.remaining(self.clock.now_nanos())
    }

    /// Convenience admission for custom transports. Built-in transports already
    /// enforce this and release their concurrency permits during quota sleeps.
    pub async fn acquire(
        &self,
        bot: BotId,
        widget: &Id,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        while let Some(retry_at) = self.try_acquire(bot, widget, cancel).await? {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(Error::Cancelled),
                _ = tokio::time::sleep(self.remaining(retry_at).min(MAX_SLEEP)) => {},
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn widget_denials_keep_the_original_deadline_until_readmission() {
        let bot = BotId(1);
        let widget = Id::Native(42);
        let cancel = CancellationToken::new();
        for quota in [
            Controller::default(),
            Controller::persistent(Arc::new(crate::store::MemoryStore::default())),
        ] {
            let quota = quota.with_capacity(1).unwrap();
            let retry_at = Deadline::from_millis(deadline_ms(quota.clock.now_nanos()));
            assert_eq!(
                quota.try_acquire(bot, &widget, &cancel).await.unwrap(),
                None
            );
            assert_eq!(
                quota.try_acquire(bot, &widget, &cancel).await.unwrap(),
                Some(retry_at)
            );
            tokio::time::advance(Duration::from_micros(333_777)).await;
            assert_eq!(
                quota.try_acquire(bot, &widget, &cancel).await.unwrap(),
                Some(retry_at)
            );
            quota.acquire(bot, &widget, &cancel).await.unwrap();
            assert!(quota.clock.now_nanos() >= retry_at.as_millis() * NANOS_PER_MILLI);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn widget_capacity_reclaims_expired_slots_without_losing_live_debt() {
        let bot = BotId(1);
        let first = Id::Native(41);
        let second = Id::Native(42);
        let third = Id::Native(43);
        let cancel = CancellationToken::new();
        for quota in [
            Controller::default(),
            Controller::persistent(Arc::new(crate::store::MemoryStore::default())),
        ] {
            let quota = quota.with_capacity(2).unwrap();
            assert_eq!(quota.try_acquire(bot, &first, &cancel).await, Ok(None));
            tokio::time::advance(Duration::from_millis(500)).await;
            assert_eq!(quota.try_acquire(bot, &second, &cancel).await, Ok(None));
            assert_eq!(
                quota.try_acquire(bot, &third, &cancel).await,
                Err(Error::Store(StoreError::Capacity))
            );
            tokio::time::advance(Duration::from_millis(501)).await;
            assert_eq!(quota.try_acquire(bot, &third, &cancel).await, Ok(None));
            assert!(
                quota
                    .try_acquire(bot, &second, &cancel)
                    .await
                    .unwrap()
                    .is_some()
            );
            assert_eq!(
                quota.try_acquire(bot, &first, &cancel).await,
                Err(Error::Store(StoreError::Capacity))
            );
        }
    }

    #[test]
    fn widget_ledger_preserves_wide_deadline_and_digest() {
        let ledger = Ledger {
            deadlines_ms: [([0xa5; 32], MAX_DEADLINE_MS)].into_iter().collect(),
        };
        let bytes = serde_json::to_vec(&ledger).unwrap();
        assert_eq!(serde_json::from_slice::<Ledger>(&bytes).unwrap(), ledger);
        #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
        {
            let mut bytes = Vec::new();
            crate::codec::binary::append(&ledger, &mut bytes, 128).unwrap();
            assert_eq!(
                crate::codec::binary::decode::<Ledger>(&bytes).unwrap(),
                ledger
            );
        }
    }

    #[test]
    fn widget_ledger_rejects_a_deadline_beyond_the_clock_horizon() {
        let ledger = Ledger {
            deadlines_ms: [([0xa5; 32], MAX_DEADLINE_MS + 1)].into_iter().collect(),
        };
        assert!(serde_json::from_slice::<Ledger>(&serde_json::to_vec(&ledger).unwrap()).is_err());
    }
}
