//! Monotonic per-bot cooldowns, optionally coordinated through the state store.
//!
//! A persistent controller reads the shared deadline before admission and writes
//! extensions with atomic CAS. This is a conservative bot-wide pause, not a quota
//! scheduler. Requests already admitted cannot be revoked by a later flood wait.
use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    model::{BotId, Peer, Scope, Target},
    store::{Repository, State, StateRow, Store, StoreError, write_state},
    time::{Clock, DispatchInterrupted, before_deadline, dispatch_before, sleep_full},
    transport::TransportError,
};

const NANOS_PER_MILLI: u128 = 1_000_000;
const IO_TIMEOUT: &str = "cooldown storage IO timed out";
const RECLAIM_BATCH: usize = 64;

/// Polling has its own cooldown so an outbound flood cannot prevent receipt of
/// recipient Stop commands. Other calls use the conservative bot-wide lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Key {
    Requests(BotId),
    Polling(BotId),
}
impl Key {
    fn bot(self) -> BotId {
        match self {
            Self::Requests(bot) | Self::Polling(bot) => bot,
        }
    }

    fn validate(self) -> Result<(), Error> {
        if self.bot().0 > 0 {
            Ok(())
        } else {
            Err(Error::Invalid)
        }
    }
}
impl From<BotId> for Key {
    fn from(bot: BotId) -> Self {
        Self::Requests(bot)
    }
}

/// Full-width absolute epoch milliseconds, including Telegram retry deadlines.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Deadline(u128);

impl Deadline {
    pub fn from_millis(value: u128) -> Self {
        Self(value)
    }

    /// Capture an absolute deadline at the observation of a relative wait.
    pub fn after(delay: Duration) -> Self {
        Self(Clock::new().deadline_after_wide(delay))
    }

    pub fn as_millis(self) -> u128 {
        self.0
    }

    fn parse(text: &str) -> Result<Self, &'static str> {
        if text.is_empty() || text.len() > 39 || !text.bytes().all(|b| b.is_ascii_digit()) {
            return Err("invalid cooldown deadline");
        }
        text.parse()
            .map(Self)
            .map_err(|_| "cooldown deadline overflow")
    }
    pub(crate) fn remaining(self, now_nanos: u128) -> Duration {
        remaining_nanos(self.as_nanos(), now_nanos)
    }

    fn as_nanos(self) -> u128 {
        self.0.saturating_mul(NANOS_PER_MILLI)
    }
}

impl Serialize for Deadline {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            serializer.collect_str(&self.0)
        } else if let Ok(milliseconds) = u64::try_from(self.0) {
            serializer.serialize_u64(milliseconds)
        } else {
            serializer.serialize_bytes(&self.0.to_be_bytes())
        }
    }
}
impl<'de> Deserialize<'de> for Deadline {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct DeadlineVisitor {
            human_readable: bool,
        }

        impl serde::de::Visitor<'_> for DeadlineVisitor {
            type Value = Deadline;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a decimal deadline for JSON or an unsigned deadline in binary")
            }

            fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<Deadline, E> {
                if self.human_readable {
                    Deadline::parse(text).map_err(E::custom)
                } else {
                    Err(E::invalid_type(serde::de::Unexpected::Str(text), &self))
                }
            }
            fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Deadline, E> {
                Ok(Deadline(u128::from(value)))
            }

            fn visit_bytes<E: serde::de::Error>(self, bytes: &[u8]) -> Result<Deadline, E> {
                let value = bytes
                    .try_into()
                    .ok()
                    .map(u128::from_be_bytes)
                    .filter(|&value| value > u128::from(u64::MAX))
                    .ok_or_else(|| E::invalid_value(serde::de::Unexpected::Bytes(bytes), &self))?;
                Ok(Deadline(value))
            }
        }

        let human_readable = deserializer.is_human_readable();
        let visitor = DeadlineVisitor { human_readable };
        if human_readable {
            deserializer.deserialize_str(visitor)
        } else {
            deserializer.deserialize_any(visitor)
        }
    }
}

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("cooldown wait cancelled")]
    Cancelled,
    #[error("invalid cooldown configuration or bot identity")]
    Invalid,
}

impl Error {
    pub(crate) fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Cancelled
                | Self::Store(
                    StoreError::Unavailable(_)
                        | StoreError::Conflict
                        | StoreError::Busy { .. }
                        | StoreError::LeaseLost
                        | StoreError::Capacity
                        | StoreError::RecordCapacity
                )
        )
    }

    pub(crate) fn admission_reason(&self, operation: &str) -> String {
        match self {
            Self::Cancelled => format!("{operation} cancelled"),
            Self::Invalid => format!("{operation} cooldown is invalid"),
            Self::Store(error) => format!("{operation} cooldown storage: {}", error.code()),
        }
    }

    pub(crate) fn transport_error(&self, operation: &str) -> TransportError {
        let reason = self.admission_reason(operation);
        if self.is_retryable() {
            TransportError::Retryable(reason)
        } else {
            TransportError::Invalid(reason)
        }
    }
}

pub struct RateController {
    deadlines: Mutex<Cooldowns>,
    store: Option<Repository>,
    clock: Clock,
    io_timeout: Duration,
}

#[derive(Default)]
struct Cooldowns {
    entries: BTreeMap<Key, Cooldown>,
    // Use the rounded deadline for expiry, including unpublished extensions.
    expirations: BTreeSet<(Deadline, Key)>,
    evictions: Evictions,
}

impl Cooldowns {
    fn active_entry(&mut self, bot: Key, now: u128, persistent: bool) -> Option<&mut Cooldown> {
        let Entry::Occupied(entry) = self.entries.entry(bot) else {
            return None;
        };
        let until = entry.get().until_ms;
        let rounded = until.as_nanos();
        if rounded > now {
            return Some(entry.into_mut());
        }
        self.expirations.remove(&(until, bot));
        if persistent {
            self.evictions.record(bot, rounded);
        }
        entry.remove();
        None
    }

    fn remember(&mut self, bot: Key, new: Cooldown, now: u128, persistent: bool) {
        if let Some(entry) = self.entries.get_mut(&bot) {
            entry.until_nanos = entry.until_nanos.max(new.until_nanos);
            if new.until_ms > entry.until_ms {
                self.expirations.remove(&(entry.until_ms, bot));
                self.expirations.insert((new.until_ms, bot));
                entry.until_ms = new.until_ms;
                entry.dirty = new.dirty;
            } else if !new.dirty && new.until_ms == entry.until_ms {
                entry.dirty = false;
            }
            return;
        }
        // Only a new key grows the map. Reclaim a bounded expired prefix
        // so a backlog from idle bots cannot stall other cooldown checks.
        let floor = Deadline(now / NANOS_PER_MILLI);
        for _ in 0..RECLAIM_BATCH {
            let Some(&(until, key)) = self.expirations.first().filter(|entry| entry.0 <= floor)
            else {
                break;
            };
            self.expirations.pop_first();
            self.entries.remove(&key);
            if persistent {
                self.evictions.record(key, until.as_nanos());
            }
        }
        let until = new.until_ms;
        self.expirations.insert((until, bot));
        self.entries.insert(bot, new);
    }

    fn observe_shared(&mut self, bot: Key, until_ms: Deadline, now: u128) {
        let until_nanos = until_ms.as_nanos();
        if until_nanos > now {
            // A concurrent lookup may have captured an earlier snapshot.
            // Cache only live evidence, without marking it for publication.
            self.remember(
                bot,
                Cooldown {
                    until_nanos,
                    until_ms,
                    dirty: false,
                },
                now,
                true,
            );
        }
    }
}

/// Keep a short exact history for store reads that outlive a removed entry.
/// Only overwritten deadlines require a conservative cross-lane fence.
#[derive(Default)]
struct Evictions {
    latest_expiry: u128,
    forgotten_through: u128,
    recent: [Option<(Key, u128)>; 4],
    next: usize,
}

impl Evictions {
    fn record(&mut self, key: Key, until: u128) {
        if until <= self.forgotten_through {
            return;
        }
        self.latest_expiry = self.latest_expiry.max(until);
        if let Some((_, overwritten)) = self.recent[self.next].replace((key, until)) {
            self.forgotten_through = self.forgotten_through.max(overwritten);
        }
        self.next = (self.next + 1) % self.recent.len();
    }

    fn may_have_expired_after(&self, key: Key, start: u128) -> bool {
        start < self.latest_expiry
            && (start < self.forgotten_through
                || self
                    .recent
                    .iter()
                    .flatten()
                    .any(|&(evicted_key, expiry)| start < expiry && key == evicted_key))
    }
}

struct Cooldown {
    until_nanos: u128,
    until_ms: Deadline,
    dirty: bool,
}

fn remaining_nanos(until: u128, now: u128) -> Duration {
    let nanos = until.saturating_sub(now);
    match u64::try_from(nanos / 1_000_000_000) {
        Ok(secs) => Duration::new(secs, (nanos % 1_000_000_000) as u32),
        Err(_) => Duration::MAX,
    }
}

impl Default for RateController {
    fn default() -> Self {
        Self {
            deadlines: Mutex::new(Cooldowns::default()),
            store: None,
            clock: Clock::new(),
            io_timeout: Duration::from_secs(10),
        }
    }
}

/// Reserved system scope. It has no inbox events or rendered messages. Share the
/// same backend namespace across all workers using a bot; do not render here.
pub fn coordination_scope(key: impl Into<Key>) -> Scope {
    let key = key.into();
    let bot = key.bot();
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
        viewport: match key {
            Key::Requests(_) => "uigram:cooldown",
            Key::Polling(_) => "uigram:cooldown:updates",
        }
        .into(),
    }
}

fn stored_deadline(state: &State) -> Result<Deadline, StoreError> {
    state
        .shared_cooldown
        .ok_or_else(|| StoreError::Corrupt("shared cooldown is missing".into()))
}

fn io_timeout() -> StoreError {
    StoreError::Unavailable(IO_TIMEOUT.into())
}

fn check_io(cancel: &CancellationToken, cutoff: Option<Instant>) -> Result<(), Error> {
    if cancel.is_cancelled() {
        Err(Error::Cancelled)
    } else if cutoff.is_some_and(|cutoff| Instant::now() >= cutoff) {
        Err(io_timeout().into())
    } else {
        Ok(())
    }
}

impl RateController {
    /// Independent instances/processes coordinate through backend CAS. MemoryStore
    /// coordinates only its shared instance; PostgreSQL/Redis support processes.
    pub fn persistent(store: Arc<dyn Store>) -> Self {
        Self {
            store: Some(Repository::new(store)),
            ..Self::default()
        }
    }

    pub(crate) fn has_shared_store(&self) -> bool {
        self.store.is_some()
    }

    /// Bound one shared admission check or publication, including retries.
    /// This does not include time spent sleeping on a cooldown.
    pub fn with_io_timeout(mut self, timeout: Duration) -> Result<Self, Error> {
        if timeout.is_zero() || Instant::now().checked_add(timeout).is_none() {
            return Err(Error::Invalid);
        }
        self.io_timeout = timeout;
        Ok(self)
    }

    /// Immediately extend the local deadline and mark it for publication.
    /// Call `publish` before acknowledging a flood response to the caller.
    /// `wait` also retries pending publication; a failed write never authorizes IO.
    /// Returns this response's absolute deadline, even when an older response
    /// already requires a longer wait. A zero delay does not extend the lane.
    pub fn defer(&self, bot: impl Into<Key>, delay: Duration) -> Deadline {
        let now = self.clock.now_nanos();
        if delay.is_zero() {
            return Deadline(now / NANOS_PER_MILLI);
        }
        let until_nanos = now + delay.as_nanos();
        let until_ms = Deadline(until_nanos.div_ceil(NANOS_PER_MILLI));
        self.remember(bot.into(), until_nanos, until_ms, now);
        until_ms
    }

    /// Restore a journaled absolute deadline without starting its duration again.
    pub fn restore(&self, bot: impl Into<Key>, until: Deadline) {
        let until_nanos = until.as_nanos();
        let now = self.clock.now_nanos();
        if until_nanos > now {
            self.remember(bot.into(), until_nanos, until, now);
        }
    }

    fn remember(&self, bot: Key, until_nanos: u128, until_ms: Deadline, now: u128) {
        let persistent = self.store.is_some();
        self.deadlines
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remember(
                bot,
                Cooldown {
                    until_nanos,
                    until_ms,
                    dirty: persistent,
                },
                now,
                persistent,
            )
    }

    fn pending_publication(&self, bot: Key) -> Option<Deadline> {
        self.deadlines
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active_entry(bot, self.clock.now_nanos(), true)
            .filter(|entry| entry.dirty)
            .map(|entry| entry.until_ms)
    }

    /// Publish the newest live extension visible when proposing the atomic
    /// max-write. An extension arriving during the write stays dirty unless
    /// the acknowledged deadline covers it. Failures leave it dirty for retry.
    /// An unacknowledged CAS may have committed; retrying the maximum is safe.
    /// Without a shared store the extension is already visible after `defer`.
    pub async fn publish(
        &self,
        bot: impl Into<Key>,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        self.publish_before(bot, cancel, None).await
    }

    pub(crate) async fn publish_before(
        &self,
        bot: impl Into<Key>,
        cancel: &CancellationToken,
        deadline: Option<Instant>,
    ) -> Result<(), Error> {
        let bot = bot.into();
        bot.validate()?;
        let Some(store) = &self.store else {
            return Ok(());
        };
        check_io(cancel, deadline)?;
        let cutoff = self.shared_cutoff(deadline)?;
        if self.pending_publication(bot).is_none() {
            return check_io(cancel, Some(cutoff));
        }
        let (shared, _) = self
            .synchronize(store, bot, &coordination_scope(bot), cutoff, cancel)
            .await?;
        let mut deadlines = self
            .deadlines
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        check_io(cancel, Some(cutoff))?;
        let now = self.clock.now_nanos();
        deadlines.active_entry(bot, now, true);
        deadlines.observe_shared(bot, shared, now);
        Ok(())
    }

    fn shared_cutoff(&self, deadline: Option<Instant>) -> Result<Instant, Error> {
        let cutoff = Instant::now()
            .checked_add(self.io_timeout)
            .ok_or(Error::Invalid)?;
        Ok(deadline.map_or(cutoff, |deadline| cutoff.min(deadline)))
    }

    async fn synchronize(
        &self,
        store: &Repository,
        bot: Key,
        scope: &Scope,
        cutoff: Instant,
        cancel: &CancellationToken,
    ) -> Result<(Deadline, u128), Error> {
        let check = || check_io(cancel, Some(cutoff));
        check()?;

        let work = async {
            for _ in 0..64 {
                let checked_at = self.clock.now_nanos();
                let (previous, proposal) = store
                    .read_state_projected(scope, |current| {
                        check()?;
                        let previous = current
                            .as_ref()
                            .map(|(_, state)| stored_deadline(state))
                            .transpose()?
                            .unwrap_or_default();
                        // Re-sample after the read, including on CAS retries.
                        // Coalesce extensions received while storage was pending.
                        let proposal = self
                            .pending_publication(bot)
                            .filter(|&wanted| wanted > previous)
                            .map(|wanted| {
                                let (expected, state) = current.map_or_else(
                                    || (None, State::default()),
                                    |(control, state)| (Some(control), state.into_owned()),
                                );
                                (wanted, expected, state)
                            });
                        Ok::<_, Error>((previous, proposal))
                    })
                    .await??;
                let Some((wanted, expected, mut state)) = proposal else {
                    return Ok((previous, checked_at));
                };
                state.shared_cooldown = Some(wanted);
                let mut control = expected.unwrap_or_default();
                if expected.is_some() {
                    control.version = control.version.checked_add(1).ok_or_else(|| {
                        StoreError::Invalid("cooldown CAS version overflow".into())
                    })?;
                }
                let mut next = StateRow { control, state };
                check()?;
                if write_state(store.backend().as_ref(), scope, expected, &mut next, None).await? {
                    return Ok((wanted, checked_at));
                }
                tokio::task::yield_now().await;
            }
            Err(Error::Store(StoreError::Conflict))
        };
        let shared = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            result = before_deadline(cutoff, work) => result.ok_or_else(io_timeout)??,
        };
        // Cancellation can occur during the poll that acknowledges a CAS.
        check()?;
        // The timestamp belongs to the decisive lookup, not a discarded
        // snapshot from before a failed CAS.
        Ok(shared)
    }

    /// Wait without shortening a flood duration. Every admission checks persistent
    /// state; an outage, corrupt record or failed publication fails closed.
    /// Extended deadlines are re-read when an earlier deadline expires, avoiding
    /// continuous polling while a known long wait is already in force.
    pub async fn wait(&self, bot: impl Into<Key>, cancel: &CancellationToken) -> Result<(), Error> {
        self.wait_before(bot, cancel, None).await
    }

    // Limit both shared coordination and sleeps without admitting early.
    pub(crate) async fn wait_before(
        &self,
        bot: impl Into<Key>,
        cancel: &CancellationToken,
        deadline: Option<Instant>,
    ) -> Result<(), Error> {
        let bot = bot.into();
        loop {
            let delay = self.admission_delay(bot, cancel, deadline).await?;
            if delay.is_zero() {
                return Ok(());
            }
            let delay = deadline.map_or(delay, |deadline| {
                delay.min(deadline.saturating_duration_since(Instant::now()))
            });
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(Error::Cancelled),
                _ = sleep_full(delay) => {},
            }
        }
    }

    /// Check admission without sleeping, so a caller can release its permit
    /// before waiting and recheck after reacquiring it.
    pub(crate) async fn admission_delay(
        &self,
        bot: impl Into<Key>,
        cancel: &CancellationToken,
        deadline: Option<Instant>,
    ) -> Result<Duration, Error> {
        self.admission(bot.into(), cancel, deadline)
            .await
            .map(|(_, remaining)| remaining)
    }

    /// Read the winning absolute deadline without re-anchoring it on a
    /// different clock or restarting the wait.
    pub(crate) async fn admission_deadline(
        &self,
        bot: BotId,
        cancel: &CancellationToken,
        cutoff: Option<Instant>,
    ) -> Result<Option<Deadline>, Error> {
        self.admission(bot.into(), cancel, cutoff)
            .await
            .map(|(deadline, remaining)| (!remaining.is_zero()).then_some(deadline))
    }

    async fn admission(
        &self,
        bot: Key,
        cancel: &CancellationToken,
        deadline: Option<Instant>,
    ) -> Result<(Deadline, Duration), Error> {
        bot.validate()?;
        check_io(cancel, deadline)?;
        let shared_check = if let Some(store) = &self.store {
            Some((
                store,
                coordination_scope(bot),
                self.shared_cutoff(deadline)?,
            ))
        } else {
            None
        };
        let cutoff = shared_check
            .as_ref()
            .map(|(_, _, cutoff)| *cutoff)
            .or(deadline);
        loop {
            let (shared, checked_at) = if let Some((store, scope, cutoff)) = &shared_check {
                // Publishing can also supply this pass's shared deadline.
                let (shared, checked_at) =
                    self.synchronize(store, bot, scope, *cutoff, cancel).await?;
                (shared, Some(checked_at))
            } else {
                (Deadline::default(), None)
            };
            let admission = 'reconcile: {
                let mut deadlines = self
                    .deadlines
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let now = self.clock.now_nanos();
                let mut until = shared.as_nanos();
                let mut deadline = shared;
                let persistent = checked_at.is_some();
                if let Some(current) = deadlines.active_entry(bot, now, persistent) {
                    if current.dirty && current.until_ms > shared {
                        break 'reconcile None;
                    }
                    // The shared read can predate a concurrent local publication.
                    // In persistent mode that publication's rounded deadline still
                    // fences admission, even after the exact local duration expires.
                    until = until.max(if persistent {
                        current.until_ms.as_nanos()
                    } else {
                        current.until_nanos
                    });
                    deadline = deadline.max(current.until_ms);
                }
                if persistent {
                    deadlines.observe_shared(bot, shared, now);
                }
                if checked_at.is_some_and(|start| {
                    until <= now
                        && (start < until || deadlines.evictions.may_have_expired_after(bot, start))
                }) {
                    // A deadline elapsed during IO. Re-read before admitting on
                    // an older snapshot, even if another call reclaimed its entry.
                    break 'reconcile None;
                }
                Some((deadline, remaining_nanos(until, now)))
            };
            check_io(cancel, cutoff)?;
            if let Some(admission) = admission {
                return Ok(admission);
            }
            tokio::task::yield_now().await;
        }
    }

    /// Read under one deadline shared by cooldown admission, the RPC, and
    /// best-effort publication of any definite server flood response.
    pub(crate) async fn read_with_cooldown<T>(
        &self,
        bot: BotId,
        timeout: Duration,
        cancel: &CancellationToken,
        name: &'static str,
        read: impl AsyncFnOnce(&CancellationToken) -> Result<T, TransportError>,
    ) -> Result<T, TransportError> {
        let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
            TransportError::Invalid(format!("{name} deadline exceeds the timer range"))
        })?;
        let cancelled = || TransportError::Retryable(format!("{name} cancelled"));
        let result = dispatch_before(deadline, cancel, async |child| {
            self.wait_before(bot, child, Some(deadline))
                .await
                .map_err(|error| error.transport_error(name))?;
            // Admission and the first RPC poll can run on the same wake.
            if child.is_cancelled() {
                return Err(cancelled());
            }
            if Instant::now() >= deadline {
                return Err(TransportError::Retryable(format!("{name} timed out")));
            }
            read(child).await
        })
        .await
        .map_err(
            |(DispatchInterrupted::Before(reason) | DispatchInterrupted::During(reason))| {
                TransportError::Retryable(format!("{name} {reason}"))
            },
        )?;
        if let Err(TransportError::FloodWait(retry_at)) = &result {
            self.restore(bot, *retry_at);
            // A failed write stays dirty for a later admission to republish.
            // Do not replace the known Telegram rejection or extend the read budget.
            let _ = self.publish_before(bot, cancel, Some(deadline)).await;
        } else if result.is_ok() {
            // A finishing poll can consume the remaining budget or observe
            // cancellation itself. Do not expose the snapshot in either case.
            if cancel.is_cancelled() {
                return Err(cancelled());
            }
            if Instant::now() >= deadline {
                return Err(TransportError::Retryable(format!("{name} timed out")));
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::Deadline;
    use crate::codec::binary;

    #[test]
    fn deadline_roundtrips_entire_range_without_binary_decimal_strings() {
        let mut bytes = Vec::new();
        for (millis, len) in [
            (0, 1),
            (u128::from(u64::MAX), 9),
            (u128::from(u64::MAX) + 1, 18),
            (u128::MAX, 18),
        ] {
            let deadline = Deadline::from_millis(millis);
            bytes.clear();
            assert_eq!(binary::append(&deadline, &mut bytes, len).unwrap(), len);
            assert_eq!(binary::decode::<Deadline>(&bytes).unwrap(), deadline);
            let json = serde_json::to_string(&deadline).unwrap();
            assert_eq!(serde_json::from_str::<Deadline>(&json).unwrap(), deadline);
        }
        bytes.clear();
        binary::append("0", &mut bytes, 2).unwrap();
        assert!(binary::decode::<Deadline>(&bytes).is_err());
    }
}
