//! Optional, atomic outbound admission across transports and workers.
//!
//! Limits describe application policy, not a promise about Telegram accounting.
//! Each successful admission consumes capacity even if dispatch later fails.
//! Waiting never reserves capacity, proves delivery, or authorizes a resend.
//! Share a backend namespace and policy across workers with synchronized clocks.
use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    fmt,
    sync::Arc,
    time::Duration,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{sync::Mutex, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::{
    model::{BotId, Peer, Scope, Target},
    rate::Deadline,
    store::{StateRow, Store, StoreError, WriteDeadline, write_state},
    time::{Clock, MAX_SLEEP, before_deadline},
    transport::TransportError,
};

pub(super) const MAX_ACTIVE: usize = 4096;
const MAX_UNITS: u32 = 1_000_000;
const RECLAIM_BATCH: usize = 64;
const NANOS_PER_MILLI: u128 = 1_000_000;
const IO_TIMEOUT: &str = "outbound quota storage IO timed out";

/// GCRA emission interval and burst capacity. Fractional milliseconds round up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limit {
    interval_ms: u64,
    burst: u32,
}
impl Limit {
    pub fn new(interval: Duration, burst: u32) -> Result<Self, Error> {
        let interval_ms = interval.as_nanos().div_ceil(NANOS_PER_MILLI);
        let value = Self {
            interval_ms: interval_ms.try_into().map_err(|_| Error::Invalid)?,
            burst,
        };
        value.validate()?;
        Ok(value)
    }
    fn validate(self) -> Result<(), Error> {
        if self.interval_ms == 0 || !(1..=MAX_UNITS).contains(&self.burst) {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    fn interval_nanos(self) -> u128 {
        u128::from(self.interval_ms) * NANOS_PER_MILLI
    }

    fn allowance(self) -> u128 {
        u128::from(self.burst) * self.interval_nanos()
    }
}

/// Request accounting admits a complete batch as one request. Message accounting
/// charges its item count; every selected bucket must have enough burst capacity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Count {
    Requests,
    Messages,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub global: Option<Limit>,
    pub peer: Option<Limit>,
    /// Applies to basic groups, all channels (including supergroups), and aliases.
    /// The peer ID alone cannot distinguish a supergroup from a broadcast channel.
    pub group: Option<Limit>,
    pub count: Count,
    /// Include message content/keyboard edits in the same buckets as sends.
    pub edits: bool,
}
impl Policy {
    fn validate(&self) -> Result<(), Error> {
        if self.global.is_none() && self.peer.is_none() && self.group.is_none() {
            return Err(Error::Invalid);
        }
        for limit in [self.global, self.peer, self.group].into_iter().flatten() {
            limit.validate()?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Destination {
    Peer(Peer),
    /// An HTTP @username has its own case-insensitive key. Resolve to numeric
    /// peers before sending to coordinate aliases with native/numeric traffic.
    Username(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// None for callback-only sends and opaque inline edits: global limit only.
    pub destination: Option<Destination>,
    pub business_connection: Option<String>,
    pub messages: u32,
    pub edit: bool,
}
impl Request {
    fn validate(&self) -> Result<(), Error> {
        if !(1..=MAX_UNITS).contains(&self.messages)
            || self
                .business_connection
                .as_ref()
                .is_some_and(|v| v.is_empty() || v.len() > 4096)
        {
            return Err(Error::Invalid);
        }
        match &self.destination {
            Some(Destination::Peer(peer)) if peer.bare_id() <= 0 => Err(Error::Invalid),
            Some(Destination::Username(v))
                if !v.starts_with('@')
                    || !(2..=128).contains(&v.len())
                    || !v[1..]
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_') =>
            {
                Err(Error::Invalid)
            }
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("outbound quota admission cancelled")]
    Cancelled,
    #[error("invalid outbound quota identity or policy")]
    Invalid,
    #[error("atomic batch exceeds outbound quota burst capacity")]
    BatchTooLarge,
    #[error("atomic request exceeds outbound quota bucket capacity")]
    TooManyBuckets,
    #[error("outbound quota policy differs from active workers")]
    PolicyMismatch,
}
impl Error {
    pub(crate) fn permanent_reason(&self) -> Option<&'static str> {
        match self {
            Self::Invalid => Some("invalid outbound quota identity or policy"),
            Self::BatchTooLarge => Some("atomic batch exceeds outbound quota burst capacity"),
            Self::TooManyBuckets => Some("atomic request exceeds outbound quota bucket capacity"),
            Self::Store(StoreError::Corrupt(_) | StoreError::Invalid(_)) => {
                Some("invalid outbound quota storage state")
            }
            _ => None,
        }
    }

    pub fn transport_error(&self) -> TransportError {
        if let Some(reason) = self.permanent_reason() {
            TransportError::Invalid(reason.into())
        } else {
            TransportError::Retryable("outbound quota coordination failed".into())
        }
    }
}

pub struct Controller {
    backend: Backend,
    policy: Policy,
    clock: Clock,
    capacity: usize,
    io_timeout: Duration,
}

enum Backend {
    Local(Mutex<LocalDebts<BucketKey>>),
    Persistent(Arc<dyn Store>),
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum BucketKey {
    Global,
    Peer([u8; 32]),
    Group([u8; 32]),
}

impl debt_entries::Key for BucketKey {
    fn write(self, bytes: &mut [u8]) -> usize {
        let (tag, digest) = match self {
            Self::Global => {
                bytes[0] = 0;
                return 1;
            }
            Self::Peer(digest) => (1, digest),
            Self::Group(digest) => (2, digest),
        };
        bytes[0] = tag;
        1 + debt_entries::Key::write(digest, &mut bytes[1..])
    }

    fn take(bytes: &mut &[u8]) -> Option<Self> {
        let (&tag, rest) = bytes.split_first()?;
        *bytes = rest;
        match tag {
            0 => Some(Self::Global),
            1 => Some(Self::Peer(<[u8; 32] as debt_entries::Key>::take(bytes)?)),
            2 => Some(Self::Group(<[u8; 32] as debt_entries::Key>::take(bytes)?)),
            _ => None,
        }
    }
}

#[derive(Clone, PartialEq, Serialize)]
pub(crate) struct Ledger {
    policy: Policy,
    #[serde(serialize_with = "debt_entries::serialize")]
    debt_nanos: DurableDebts<BucketKey>,
}

impl<'de> Deserialize<'de> for Ledger {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Encoded {
            policy: Policy,
            #[serde(deserialize_with = "debt_entries::deserialize")]
            debt_nanos: DurableDebts<BucketKey>,
        }

        let Encoded { policy, debt_nanos } = Encoded::deserialize(deserializer)?;
        policy.validate().map_err(serde::de::Error::custom)?;
        let bounds = DebtBounds::new(&policy);
        if debt_nanos
            .rows()
            .iter()
            .any(|(key, debt)| !bounds.contains(key, *debt))
        {
            return Err(serde::de::Error::custom(corrupt()));
        }
        Ok(Self { policy, debt_nanos })
    }
}

impl Ledger {
    fn empty(policy: &Policy) -> Self {
        Self {
            policy: policy.clone(),
            debt_nanos: DurableDebts::default(),
        }
    }
}

impl fmt::Debug for Ledger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ledger")
            .field("policy", &self.policy)
            .field("bucket_count", &self.debt_nanos.rows().len())
            .finish()
    }
}

pub(super) mod debt_entries {
    use std::{fmt, marker::PhantomData};

    use base64::{Engine as _, display::Base64Display, engine::general_purpose::URL_SAFE_NO_PAD};

    use serde::{
        Deserialize, Deserializer, Serialize, Serializer,
        de::{Error as _, SeqAccess, Visitor},
        ser::SerializeSeq,
    };

    use super::{DurableDebts, MAX_ACTIVE};

    const MAX_ROW_BYTES: usize = 1 + 32 + 16;
    const MAX_ROW_TEXT: usize = (MAX_ROW_BYTES * 4).div_ceil(3);

    pub(crate) trait Key: Copy + Ord {
        fn write(self, bytes: &mut [u8]) -> usize;
        fn take(bytes: &mut &[u8]) -> Option<Self>;
    }

    impl Key for [u8; 32] {
        fn write(self, bytes: &mut [u8]) -> usize {
            bytes[..self.len()].copy_from_slice(&self);
            self.len()
        }

        fn take(bytes: &mut &[u8]) -> Option<Self> {
            let (digest, rest) = bytes.split_first_chunk::<32>()?;
            *bytes = rest;
            Some(*digest)
        }
    }

    // A key prefix followed by big-endian debt. Ordinary debt takes eight
    // bytes; only values outside u64 use sixteen. Both codecs carry the
    // same row bytes, without a scratch allocation or per-octet framing.
    struct Row<K>(K, u128);

    impl<K: Key> Serialize for Row<K> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut row = [0; MAX_ROW_BYTES];
            let start = self.0.write(&mut row);
            let len = if let Ok(debt) = u64::try_from(self.1) {
                row[start..start + 8].copy_from_slice(&debt.to_be_bytes());
                start + 8
            } else {
                row[start..start + 16].copy_from_slice(&self.1.to_be_bytes());
                start + 16
            };
            if serializer.is_human_readable() {
                serializer.collect_str(&Base64Display::new(&row[..len], &URL_SAFE_NO_PAD))
            } else {
                serializer.serialize_bytes(&row[..len])
            }
        }
    }

    impl<K: Key> Row<K> {
        fn from_bytes<E: serde::de::Error>(mut bytes: &[u8]) -> Result<Self, E> {
            let key = K::take(&mut bytes).ok_or_else(|| E::custom("invalid quota bucket key"))?;
            let debt = if let Ok(narrow) = <[u8; 8]>::try_from(bytes) {
                u128::from(u64::from_be_bytes(narrow))
            } else if let Ok(wide) = <[u8; 16]>::try_from(bytes) {
                let debt = u128::from_be_bytes(wide);
                if debt <= u128::from(u64::MAX) {
                    return Err(E::custom("non-canonical quota debt width"));
                }
                debt
            } else {
                return Err(E::custom("invalid quota debt width"));
            };
            Ok(Self(key, debt))
        }
    }

    impl<'de, K: Key> Deserialize<'de> for Row<K> {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct DecodeRow<K>(PhantomData<K>, bool);
            impl<K: Key> Visitor<'_> for DecodeRow<K> {
                type Value = Row<K>;

                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("a compact quota bucket")
                }

                fn visit_bytes<E: serde::de::Error>(self, bytes: &[u8]) -> Result<Row<K>, E> {
                    if self.1 {
                        return Err(E::custom("expected a text quota bucket"));
                    }
                    Row::from_bytes(bytes)
                }

                fn visit_str<E: serde::de::Error>(self, encoded: &str) -> Result<Row<K>, E> {
                    if !self.1 {
                        return Err(E::custom("expected a binary quota bucket"));
                    }
                    if encoded.len() > MAX_ROW_TEXT {
                        return Err(E::custom("quota bucket exceeds its size bound"));
                    }
                    let mut row = [0; MAX_ROW_BYTES];
                    let len = URL_SAFE_NO_PAD
                        .decode_slice(encoded, &mut row)
                        .map_err(|_| E::custom("invalid quota bucket encoding"))?;
                    Row::from_bytes(&row[..len])
                }
            }
            if deserializer.is_human_readable() {
                deserializer.deserialize_str(DecodeRow(PhantomData, true))
            } else {
                deserializer.deserialize_bytes(DecodeRow(PhantomData, false))
            }
        }
    }

    pub(crate) fn serialize<K: Key, S: Serializer>(
        debts: &DurableDebts<K>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let rows = debts.rows();
        let mut seq = serializer.serialize_seq(Some(rows.len()))?;
        for &(key, debt) in rows {
            seq.serialize_element(&Row(key, debt))?;
        }
        seq.end()
    }

    pub(crate) fn deserialize<'de, K: Key, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<DurableDebts<K>, D::Error> {
        struct Entries<K>(PhantomData<K>);

        impl<'de, K: Key> Visitor<'de> for Entries<K> {
            type Value = DurableDebts<K>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "at most {MAX_ACTIVE} distinct quota buckets")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let count = seq.size_hint().unwrap_or(0);
                if count > MAX_ACTIVE {
                    return Err(A::Error::custom("quota ledger exceeds its bucket bound"));
                }
                let mut debts = DurableDebts {
                    rows: Vec::with_capacity(count),
                    sweep_at: None,
                };
                while debts.rows.len() < MAX_ACTIVE {
                    let Some(Row(key, debt)) = seq.next_element()? else {
                        return Ok(debts);
                    };
                    if debts.rows.last().is_some_and(|(last, _)| key <= *last) {
                        return Err(A::Error::custom(
                            "quota bucket keys must be strictly increasing",
                        ));
                    }
                    debts.track_expiry(debt);
                    debts.rows.push((key, debt));
                }
                seq.next_element_seed(crate::codec::RejectExtra(None))?;
                Ok(debts)
            }
        }

        deserializer.deserialize_seq(Entries(PhantomData))
    }
}

/// Sorted durable rows: load and clone are linear, and each admission only
/// changes up to three keys. Updating the oldest may leave an early expiry
/// hint, never a late one.
#[derive(Clone)]
pub(crate) struct DurableDebts<K> {
    rows: Vec<(K, u128)>,
    sweep_at: Option<u128>,
}

impl<K> Default for DurableDebts<K> {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            sweep_at: None,
        }
    }
}

impl<K: PartialEq> PartialEq for DurableDebts<K> {
    fn eq(&self, other: &Self) -> bool {
        self.rows == other.rows
    }
}

#[cfg(test)]
impl<K: Ord> FromIterator<(K, u128)> for DurableDebts<K> {
    fn from_iter<I: IntoIterator<Item = (K, u128)>>(iter: I) -> Self {
        let mut debts = Self::default();
        for (key, deadline) in iter {
            debts.insert(key, deadline);
        }
        debts
    }
}

impl<K: Ord> DurableDebts<K> {
    pub(crate) fn rows(&self) -> &[(K, u128)] {
        &self.rows
    }

    fn search(&self, key: &K) -> Result<usize, usize> {
        self.rows.binary_search_by(|(stored, _)| stored.cmp(key))
    }

    pub(crate) fn get(&self, key: &K) -> Option<u128> {
        Some(self.rows[self.search(key).ok()?].1)
    }

    fn track_expiry(&mut self, deadline: u128) {
        self.sweep_at = Some(self.sweep_at.map_or(deadline, |old| old.min(deadline)));
    }

    pub(crate) fn insert(&mut self, key: K, deadline: u128) {
        self.track_expiry(deadline);
        match self.search(&key) {
            Ok(index) => self.rows[index].1 = deadline,
            Err(index) => self.rows.insert(index, (key, deadline)),
        }
    }

    pub(crate) fn check_room(
        &self,
        now: u128,
        capacity: usize,
        selected: usize,
        missing: usize,
        is_selected: impl Fn(&K) -> bool,
    ) -> Result<(), StoreError> {
        if self.rows.len() + missing <= capacity {
            return Ok(());
        }
        // Selected buckets will be charged even if their old debt expired.
        // Once they are reserved, only live, unselected entries count.
        if self.sweep_at.is_none_or(|at| at > now)
            || self
                .rows
                .iter()
                .filter(|(key, deadline)| *deadline > now && !is_selected(key))
                .nth(capacity - selected)
                .is_some()
        {
            return Err(StoreError::Capacity);
        }
        Ok(())
    }

    pub(crate) fn prune(&mut self, now: u128) {
        if self.sweep_at.is_some_and(|at| at <= now) {
            let mut earliest = None;
            self.rows.retain(|&(_, deadline)| {
                if deadline <= now {
                    return false;
                }
                earliest = Some(earliest.map_or(deadline, |old: u128| old.min(deadline)));
                true
            });
            self.sweep_at = earliest;
        }
    }
}

/// Debt stays partitioned by bot, but expiration is global to this controller.
/// All deadlines and samples in one index must use the same clock units.
pub(super) struct LocalDebts<K> {
    bots: BTreeMap<BotId, BotDebts<K>>,
    // One entry per nonempty bot, at that bot's earliest expiry.
    expirations: BTreeSet<(u128, BotId)>,
}

impl<K> Default for LocalDebts<K> {
    fn default() -> Self {
        Self {
            bots: BTreeMap::new(),
            expirations: BTreeSet::new(),
        }
    }
}

struct BotDebts<K> {
    deadlines: BTreeMap<K, u128>,
    expirations: BTreeSet<(u128, K)>,
}

impl<K> Default for BotDebts<K> {
    fn default() -> Self {
        Self {
            deadlines: BTreeMap::new(),
            expirations: BTreeSet::new(),
        }
    }
}

impl<K: Copy + Ord> BotDebts<K> {
    fn earliest(&self) -> Option<u128> {
        self.expirations.first().map(|&(deadline, _)| deadline)
    }

    fn reclaim_one(&mut self, now: u128) -> Option<K> {
        if self.earliest()? > now {
            return None;
        }
        Some(self.remove_earliest())
    }

    fn remove_earliest(&mut self) -> K {
        let (deadline, key) = self.expirations.pop_first().expect("nonempty expiry index");
        let removed = self.deadlines.remove(&key);
        debug_assert_eq!(removed, Some(deadline));
        key
    }
}

impl<K: Copy + Ord> LocalDebts<K> {
    pub(super) fn deadlines(&self, bot: BotId) -> Option<&BTreeMap<K, u128>> {
        self.bots.get(&bot).map(|debts| &debts.deadlines)
    }

    fn update_expiry(
        index: &mut BTreeSet<(u128, BotId)>,
        bot: BotId,
        old: Option<u128>,
        next: Option<u128>,
    ) {
        if old == next {
            return;
        }
        if let Some(deadline) = old {
            index.remove(&(deadline, bot));
        }
        if let Some(deadline) = next {
            index.insert((deadline, bot));
        }
    }

    fn reclaim_batch(&mut self, now: u128) {
        let mut remaining = RECLAIM_BATCH;
        while remaining != 0 {
            let Some(&(_, bot)) = self.expirations.first().filter(|row| row.0 <= now) else {
                return;
            };
            self.expirations.pop_first();
            let Entry::Occupied(mut partition) = self.bots.entry(bot) else {
                unreachable!("expiry index refers to an existing bot");
            };
            let debts = partition.get_mut();
            debts.remove_earliest();
            remaining -= 1;
            let mut next = debts.earliest();
            if remaining != 0 && next.is_some_and(|next| next <= now) {
                // Keep the partition out of the shared index while it still
                // precedes the next bot. Ties retain the bot-ID ordering.
                let cutoff = self.expirations.first().map_or(now, |&(next, other)| {
                    now.min(next.saturating_sub(u128::from(other < bot)))
                });
                while remaining != 0 && next.is_some_and(|next| next <= cutoff) {
                    debts.remove_earliest();
                    remaining -= 1;
                    next = debts.earliest();
                }
            }
            if let Some(next) = next {
                self.expirations.insert((next, bot));
            } else {
                partition.remove();
            }
        }
    }

    /// Capacity counts stored keys plus the selected keys not already stored.
    /// Expiry on another bot never delays this decision.
    pub(super) fn make_room(
        &mut self,
        bot: BotId,
        now: u128,
        mut occupied: usize,
        capacity: usize,
        mut is_selected: impl FnMut(K) -> bool,
    ) -> Result<(), StoreError> {
        if occupied > capacity
            && let Entry::Occupied(mut partition) = self.bots.entry(bot)
        {
            let debts = partition.get_mut();
            let old = debts.earliest();
            while occupied > capacity {
                let Some(key) = debts.reclaim_one(now) else {
                    break;
                };
                // An expired selected bucket still needs a slot when charged.
                if !is_selected(key) {
                    occupied -= 1;
                }
            }
            let next = debts.earliest();
            Self::update_expiry(&mut self.expirations, bot, old, next);
            if next.is_none() {
                partition.remove();
            }
        }
        // Continue retiring idle bots without draining the whole index.
        // Removing a selected expired bucket trades a stored key for a
        // missing one, so cleanup cannot invalidate the capacity decision.
        self.reclaim_batch(now);
        if occupied <= capacity {
            Ok(())
        } else {
            Err(StoreError::Capacity)
        }
    }

    pub(super) fn charge(&mut self, bot: BotId, debts: impl IntoIterator<Item = (K, u128)>) {
        let mut debts = debts.into_iter();
        let Some(first) = debts.next() else {
            return;
        };
        let partition = self.bots.entry(bot).or_default();
        let old = partition.earliest();
        for (key, deadline) in std::iter::once(first).chain(debts) {
            if let Some(previous) = partition.deadlines.insert(key, deadline) {
                partition.expirations.remove(&(previous, key));
            }
            partition.expirations.insert((deadline, key));
        }
        Self::update_expiry(&mut self.expirations, bot, old, partition.earliest());
    }
}

/// Reserved coordination scope, not an application viewport.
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
        viewport: "uigram:outbound-quota".into(),
    }
}

fn peer_digest(request: &Request, destination: &Destination) -> [u8; 32] {
    let mut hash = Sha256::new();
    match destination {
        Destination::Peer(peer) => {
            hash.update([match peer {
                Peer::User(_) => 0,
                Peer::Group(_) => 1,
                Peer::Channel(_) => 2,
            }]);
            hash.update(peer.bare_id().to_le_bytes());
        }
        Destination::Username(v) => {
            hash.update([3]);
            let mut lowercase = [0; 128];
            let lowercase = &mut lowercase[..v.len()];
            for (target, source) in lowercase.iter_mut().zip(v.bytes()) {
                *target = source.to_ascii_lowercase();
            }
            hash.update(lowercase);
        }
    }
    if let Some(id) = &request.business_connection {
        hash.update([0xff]);
        hash.update(id.as_bytes());
    }
    hash.finalize().into()
}

fn corrupt() -> StoreError {
    StoreError::Corrupt("invalid outbound quota record".into())
}

struct Bucket {
    key: BucketKey,
    cost: u128,
    allowance: u128,
}

fn selected_debts(
    mut lookup: impl FnMut(&BucketKey) -> Option<u128>,
    buckets: &[Option<Bucket>; 3],
) -> [Option<u128>; 3] {
    buckets
        .each_ref()
        .map(|bucket| lookup(&bucket.as_ref()?.key))
}

fn advance(
    now: u128,
    buckets: &[Option<Bucket>; 3],
    deadlines: &mut [Option<u128>; 3],
) -> (Option<Deadline>, usize) {
    let mut missing = 0;
    let mut eligible = now;
    for (deadline, bucket) in deadlines.iter_mut().zip(buckets) {
        let Some(bucket) = bucket else {
            continue;
        };
        missing += usize::from(deadline.is_none());
        // Valid debt is bounded by the clock range plus one burst.
        // Even adding one more burst at the largest limit fits u128.
        let advanced = deadline.unwrap_or(now).max(now) + bucket.cost;
        *deadline = Some(advanced);
        eligible = eligible.max(advanced.saturating_sub(bucket.allowance));
    }
    let retry_at =
        (eligible > now).then(|| Deadline::from_millis(eligible.div_ceil(NANOS_PER_MILLI)));
    (retry_at, missing)
}

impl LocalDebts<BucketKey> {
    fn admit(
        &mut self,
        bot: BotId,
        now: u128,
        buckets: &[Option<Bucket>; 3],
        capacity: usize,
        check: impl FnOnce() -> Result<(), Error>,
    ) -> Result<Option<Deadline>, Error> {
        let previous = self.deadlines(bot);
        let mut deadlines = selected_debts(|key| previous?.get(key).copied(), buckets);
        let (retry_at, missing) = advance(now, buckets, &mut deadlines);
        if retry_at.is_some() {
            return Ok(retry_at);
        }
        self.make_room(
            bot,
            now,
            previous.map_or(0, BTreeMap::len) + missing,
            capacity,
            |key| buckets.iter().flatten().any(|bucket| bucket.key == key),
        )?;
        check()?;
        let charges = deadlines
            .into_iter()
            .zip(buckets)
            .filter_map(|(deadline, bucket)| Some((bucket.as_ref()?.key, deadline?)));
        self.charge(bot, charges);
        Ok(None)
    }
}

struct DebtBounds {
    global: Option<u128>,
    peer: Option<u128>,
    group: Option<u128>,
}

impl DebtBounds {
    fn new(policy: &Policy) -> Self {
        let limit_deadline = |limit: Limit| Duration::MAX.as_nanos() + limit.allowance();
        Self {
            global: policy.global.map(limit_deadline),
            peer: policy.peer.map(limit_deadline),
            group: policy.group.map(limit_deadline),
        }
    }

    fn contains(&self, key: &BucketKey, deadline: u128) -> bool {
        let bound = match key {
            BucketKey::Global => self.global,
            BucketKey::Peer(_) => self.peer,
            BucketKey::Group(_) => self.group,
        };
        bound.is_some_and(|bound| deadline <= bound)
    }
}

impl Controller {
    pub fn new(policy: Policy) -> Result<Self, Error> {
        policy.validate()?;
        Ok(Self::with_backend(
            policy,
            Backend::Local(Mutex::new(LocalDebts::default())),
        ))
    }
    pub fn persistent(policy: Policy, store: Arc<dyn Store>) -> Result<Self, Error> {
        policy.validate()?;
        Ok(Self::with_backend(policy, Backend::Persistent(store)))
    }

    fn with_backend(policy: Policy, backend: Backend) -> Self {
        Self {
            backend,
            policy,
            clock: Clock::new(),
            capacity: MAX_ACTIVE,
            io_timeout: Duration::from_secs(10),
        }
    }
    /// Bound active bucket keys per bot. Active keys are never evicted.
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
    /// Admit all selected buckets atomically, or return the absolute retry
    /// deadline without consuming any of them. Recheck admission at that time.
    /// Eligibility rounds up to whole milliseconds. Oversized batches are
    /// rejected rather than split or partially charged.
    /// Cancellation or timeout after starting a CAS may still consume capacity.
    pub async fn try_acquire(
        &self,
        bot: BotId,
        request: &Request,
        cancel: &CancellationToken,
    ) -> Result<Option<Deadline>, Error> {
        self.try_acquire_before(bot, request, cancel, None).await
    }

    pub(crate) async fn try_acquire_before(
        &self,
        bot: BotId,
        request: &Request,
        cancel: &CancellationToken,
        deadline: Option<Instant>,
    ) -> Result<Option<Deadline>, Error> {
        if bot.0 <= 0 {
            return Err(Error::Invalid);
        }
        request.validate()?;
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let units = match self.policy.count {
            Count::Requests => 1,
            Count::Messages => request.messages,
        };
        let destination = request.destination.as_ref();
        let [global, peer, group] = if request.edit && !self.policy.edits {
            [None, None, None]
        } else {
            [
                self.policy.global,
                self.policy.peer.filter(|_| destination.is_some()),
                self.policy.group.filter(|_| {
                    destination
                        .is_some_and(|value| !matches!(value, Destination::Peer(Peer::User(_))))
                }),
            ]
        };
        let mut selected_count = 0;
        for limit in [global, peer, group].into_iter().flatten() {
            if units > limit.burst {
                return Err(Error::BatchTooLarge);
            }
            selected_count += 1;
        }
        // Waiting cannot make an atomic request fit fewer bucket keys.
        if selected_count > self.capacity {
            return Err(Error::TooManyBuckets);
        }
        let started = Instant::now();
        let cutoff = started.checked_add(self.io_timeout).ok_or(Error::Invalid)?;
        let cutoff = deadline.map_or(cutoff, |deadline| cutoff.min(deadline));
        let expired = || StoreError::Unavailable(IO_TIMEOUT.into());
        if cutoff <= started {
            return Err(expired().into());
        }
        let unmetered = selected_count == 0;
        let bucket = |key, limit: Limit| Bucket {
            key,
            cost: u128::from(units) * limit.interval_nanos(),
            allowance: limit.allowance(),
        };
        let digest = destination
            .filter(|_| peer.is_some() || group.is_some())
            .map(|destination| peer_digest(request, destination));
        let buckets = [
            global.map(|limit| bucket(BucketKey::Global, limit)),
            digest
                .zip(peer)
                .map(|(digest, limit)| bucket(BucketKey::Peer(digest), limit)),
            digest
                .zip(group)
                .map(|(digest, limit)| bucket(BucketKey::Group(digest), limit)),
        ];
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
            let store = match &self.backend {
                Backend::Local(debts) => {
                    if unmetered {
                        return Ok(None);
                    }
                    let mut debts = debts.lock().await;
                    check()?;
                    return debts.admit(
                        bot,
                        self.clock.now_nanos(),
                        &buckets,
                        self.capacity,
                        check,
                    );
                }
                Backend::Persistent(store) => store,
            };
            let scope = coordination_scope(bot);
            for _ in 0..64 {
                let read_at = unmetered.then(|| self.clock.now_nanos());
                let old = store.load_state(&scope).await?;
                check()?;
                let expected = old.as_ref().map(|r| r.control);
                let mut next = match old {
                    Some(record) => record,
                    None if unmetered => return Ok(None),
                    None => {
                        let mut record = StateRow::default();
                        record.state.outbound_quota = Some(Arc::new(Ledger::empty(&self.policy)));
                        record
                    }
                };
                let quota = &mut next.state.outbound_quota;
                let ledger = quota.as_deref().ok_or_else(corrupt)?;
                let policy_matches = ledger.policy == self.policy;
                if policy_matches && unmetered {
                    return Ok(None);
                }
                let latest = (!policy_matches).then(|| {
                    ledger
                        .debt_nanos
                        .rows()
                        .iter()
                        .map(|&(_, debt)| debt)
                        .max()
                        .unwrap_or(0)
                });
                let now = self.clock.now_nanos();
                let mut deadlines = if let Some(latest) = latest {
                    if latest > now {
                        return Err(Error::PolicyMismatch);
                    }
                    if let Some(read_at) = read_at {
                        // The old policy's debt may have expired while the
                        // read was in flight. Confirm no worker renewed it.
                        if latest > read_at {
                            drop(next);
                            tokio::task::yield_now().await;
                            continue;
                        }
                        return Ok(None);
                    }
                    [None; 3]
                } else {
                    selected_debts(|key| ledger.debt_nanos.get(key), &buckets)
                };
                let (retry_at, missing) = advance(now, &buckets, &mut deadlines);
                if retry_at.is_some() {
                    return Ok(retry_at);
                }
                if policy_matches {
                    ledger.debt_nanos.check_room(
                        now,
                        self.capacity,
                        selected_count,
                        missing,
                        |key| buckets.iter().flatten().any(|bucket| bucket.key == *key),
                    )?;
                } else {
                    *quota = Some(Arc::new(Ledger::empty(&self.policy)));
                }
                let entries = &mut Arc::make_mut(quota.as_mut().expect("quota ledger")).debt_nanos;
                entries.prune(now);
                for (value, bucket) in deadlines.into_iter().zip(buckets.iter()) {
                    let (Some(value), Some(bucket)) = (value, bucket) else {
                        continue;
                    };
                    entries.insert(bucket.key, value);
                }
                next.control.version = expected
                    .map(|control| {
                        control.version.checked_add(1).ok_or_else(|| {
                            StoreError::Invalid("outbound quota CAS version overflow".into())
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
            Err(StoreError::Conflict.into())
        };
        let admission = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            result = before_deadline(cutoff, work) => result,
        };
        let admission = admission.transpose()?;
        // A CAS can commit in the same poll that cancels or exhausts this wait.
        // Keep its debt, but do not authorize dispatch.
        check()?;
        admission.ok_or_else(|| expired().into())
    }

    pub(crate) fn remaining(&self, retry_at: Deadline) -> Duration {
        retry_at.remaining(self.clock.now_nanos())
    }

    /// Cancellable admission for custom adapters. Do not hold a concurrency permit
    /// while sleeping; successful admission should immediately precede dispatch.
    pub async fn acquire(
        &self,
        bot: BotId,
        request: &Request,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        while let Some(retry_at) = self.try_acquire(bot, request, cancel).await? {
            tokio::select! { biased;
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
    async fn denied_buckets_return_the_same_absolute_eligibility_without_charging() {
        let policy = Policy {
            global: Some(Limit::new(Duration::from_secs(1), 1).unwrap()),
            peer: Some(Limit::new(Duration::from_secs(2), 1).unwrap()),
            group: None,
            count: Count::Requests,
            edits: false,
        };
        let request = Request {
            destination: Some(Destination::Peer(Peer::User(42))),
            business_connection: None,
            messages: 1,
            edit: false,
        };
        let bot = BotId(1);
        let cancel = CancellationToken::new();
        for quota in [
            Controller::new(policy.clone()).unwrap(),
            Controller::persistent(policy, Arc::new(crate::store::MemoryStore::default())).unwrap(),
        ] {
            let started = quota.clock.now_nanos();
            assert_eq!(
                quota.try_acquire(bot, &request, &cancel).await.unwrap(),
                None
            );
            let retry_at = Deadline::from_millis(
                (started + Duration::from_secs(2).as_nanos()).div_ceil(NANOS_PER_MILLI),
            );
            assert_eq!(
                quota.try_acquire(bot, &request, &cancel).await.unwrap(),
                Some(retry_at)
            );
            tokio::time::advance(Duration::from_micros(425_321)).await;
            assert_eq!(
                quota.try_acquire(bot, &request, &cancel).await.unwrap(),
                Some(retry_at)
            );
            let different_peer = Request {
                destination: Some(Destination::Peer(Peer::User(43))),
                ..request.clone()
            };
            let global_retry_at = Deadline::from_millis(
                (started + Duration::from_secs(1).as_nanos()).div_ceil(NANOS_PER_MILLI),
            );
            assert_eq!(
                quota
                    .try_acquire(bot, &different_peer, &cancel)
                    .await
                    .unwrap(),
                Some(global_retry_at)
            );
            quota.acquire(bot, &request, &cancel).await.unwrap();
            assert!(quota.clock.now_nanos() >= retry_at.as_millis() * NANOS_PER_MILLI);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn outbound_capacity_reserves_expired_selected_buckets_and_reclaims_unselected_ones() {
        let policy = Policy {
            global: Some(Limit::new(Duration::from_secs(1), 1).unwrap()),
            peer: Some(Limit::new(Duration::from_secs(4), 1).unwrap()),
            group: None,
            count: Count::Requests,
            edits: false,
        };
        let bot = BotId(1);
        let cancel = CancellationToken::new();
        let request = |id| Request {
            destination: Some(Destination::Peer(Peer::User(id))),
            business_connection: None,
            messages: 1,
            edit: false,
        };
        for quota in [
            Controller::new(policy.clone()).unwrap(),
            Controller::persistent(policy, Arc::new(crate::store::MemoryStore::default())).unwrap(),
        ] {
            let quota = quota.with_capacity(2).unwrap();
            assert_eq!(
                quota.try_acquire(bot, &request(41), &cancel).await,
                Ok(None)
            );
            tokio::time::advance(Duration::from_secs(1)).await;
            assert_eq!(
                quota.try_acquire(bot, &request(42), &cancel).await,
                Err(Error::Store(StoreError::Capacity))
            );
            tokio::time::advance(Duration::from_secs(3)).await;
            assert_eq!(
                quota.try_acquire(bot, &request(42), &cancel).await,
                Ok(None)
            );
            tokio::time::advance(Duration::from_secs(1)).await;
            assert_eq!(
                quota.try_acquire(bot, &request(41), &cancel).await,
                Err(Error::Store(StoreError::Capacity))
            );
        }
    }

    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn peer_and_group_debt_stay_distinct_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("quota");
        let policy = Policy {
            global: None,
            peer: Some(Limit::new(Duration::from_secs(60), 2).unwrap()),
            group: Some(Limit::new(Duration::from_secs(120), 1).unwrap()),
            count: Count::Messages,
            edits: true,
        };
        let group = Request {
            destination: Some(Destination::Peer(Peer::Group(19))),
            business_connection: None,
            messages: 1,
            edit: false,
        };
        let bot = BotId(1);
        let cancel = CancellationToken::new();
        let deadline = {
            let store = Arc::new(crate::store::RedbStore::open(&path).unwrap());
            let quota = Controller::persistent(policy.clone(), store).unwrap();
            assert_eq!(quota.try_acquire(bot, &group, &cancel).await.unwrap(), None);
            quota
                .try_acquire(bot, &group, &cancel)
                .await
                .unwrap()
                .unwrap()
        };
        let store = Arc::new(crate::store::RedbStore::open(&path).unwrap());
        let quota = Controller::persistent(policy, store).unwrap();
        assert_eq!(
            quota.try_acquire(bot, &group, &cancel).await.unwrap(),
            Some(deadline)
        );
        let user = Request {
            destination: Some(Destination::Peer(Peer::User(19))),
            messages: 2,
            ..group
        };
        assert_eq!(quota.try_acquire(bot, &user, &cancel).await.unwrap(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn policy_takeover_waits_for_old_debt_and_replaces_it() {
        let store = Arc::new(crate::store::MemoryStore::default());
        let policy = |interval| Policy {
            global: Some(Limit::new(interval, 1).unwrap()),
            peer: None,
            group: None,
            count: Count::Requests,
            edits: false,
        };
        let old = Controller::persistent(policy(Duration::from_secs(2)), store.clone()).unwrap();
        let new = Controller::persistent(policy(Duration::from_secs(4)), store).unwrap();
        let request = Request {
            destination: None,
            business_connection: None,
            messages: 1,
            edit: false,
        };
        let bot = BotId(1);
        let cancel = CancellationToken::new();
        assert_eq!(old.try_acquire(bot, &request, &cancel).await.unwrap(), None);
        assert_eq!(
            new.try_acquire(bot, &request, &cancel).await,
            Err(Error::PolicyMismatch)
        );
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(new.try_acquire(bot, &request, &cancel).await.unwrap(), None);
        assert_eq!(
            old.try_acquire(bot, &request, &cancel).await,
            Err(Error::PolicyMismatch)
        );
    }

    fn wide_ledger() -> Ledger {
        let limit = Limit::new(Duration::from_millis(u64::MAX), MAX_UNITS).unwrap();
        let debt = Duration::MAX.as_nanos() + limit.allowance();
        Ledger {
            policy: Policy {
                global: Some(limit),
                peer: Some(limit),
                group: None,
                count: Count::Requests,
                edits: false,
            },
            debt_nanos: [
                (BucketKey::Global, debt - 1),
                (BucketKey::Peer([0xa5; 32]), debt),
            ]
            .into_iter()
            .collect(),
        }
    }

    #[test]
    fn outbound_ledger_json_preserves_wide_debt_and_digest() {
        let ledger = wide_ledger();
        let bytes = serde_json::to_vec(&ledger).unwrap();
        assert_eq!(serde_json::from_slice::<Ledger>(&bytes).unwrap(), ledger);
    }

    #[test]
    fn outbound_ledger_rejects_a_debt_outside_its_own_bucket_class() {
        let mut ledger = wide_ledger();
        let long = ledger.policy.peer.unwrap();
        let short = Limit::new(Duration::from_secs(1), 1).unwrap();
        let debt = ledger.debt_nanos.get(&BucketKey::Peer([0xa5; 32])).unwrap();
        ledger.policy.peer = Some(short);
        ledger.policy.group = Some(long);
        assert!(serde_json::from_slice::<Ledger>(&serde_json::to_vec(&ledger).unwrap()).is_err());
        ledger.debt_nanos = [(BucketKey::Group([0xa5; 32]), debt)].into_iter().collect();
        assert_eq!(
            serde_json::from_slice::<Ledger>(&serde_json::to_vec(&ledger).unwrap()).unwrap(),
            ledger
        );
        ledger.policy.group = None;
        assert!(serde_json::from_slice::<Ledger>(&serde_json::to_vec(&ledger).unwrap()).is_err());
    }

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    #[test]
    fn outbound_ledger_messagepack_preserves_wide_debt_and_digest() {
        let mut ledger = wide_ledger();
        ledger
            .debt_nanos
            .insert(BucketKey::Peer([0x33; 32]), u128::from(u64::MAX));
        let mut bytes = Vec::new();
        crate::codec::binary::append(&ledger, &mut bytes, 1024).unwrap();
        assert_eq!(
            crate::codec::binary::decode::<Ledger>(&bytes).unwrap(),
            ledger
        );
    }

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    #[test]
    fn maximum_active_quota_ledger_fits_the_compact_binary_budget() {
        let ledger = peer_ledger(MAX_ACTIVE);
        let mut bytes = Vec::new();
        crate::codec::binary::append(&ledger, &mut bytes, 180_000).unwrap();
        assert_eq!(
            crate::codec::binary::decode::<Ledger>(&bytes).unwrap(),
            ledger
        );
    }

    fn peer_ledger(count: usize) -> Ledger {
        let mut ledger = Ledger::empty(&wide_ledger().policy);
        ledger.debt_nanos = (0..count)
            .map(|i| {
                let mut digest = [0xa5; 32];
                digest[..2].copy_from_slice(&(i as u16).to_be_bytes());
                (BucketKey::Peer(digest), 1_800_000_000_000_000_000)
            })
            .collect();
        ledger
    }

    #[test]
    fn outbound_ledger_rejects_duplicate_unsorted_and_excess_buckets() {
        let excessive = peer_ledger(MAX_ACTIVE + 1);
        assert!(
            serde_json::from_slice::<Ledger>(&serde_json::to_vec(&excessive).unwrap()).is_err()
        );
        let ledger = peer_ledger(MAX_ACTIVE);
        let bytes = serde_json::to_vec(&ledger).unwrap();
        assert_eq!(serde_json::from_slice::<Ledger>(&bytes).unwrap(), ledger);

        let mut reversed = serde_json::to_value(wide_ledger()).unwrap();
        reversed["debt_nanos"].as_array_mut().unwrap().reverse();
        assert!(serde_json::from_value::<Ledger>(reversed).is_err());

        let mut repeated = serde_json::to_value(wide_ledger()).unwrap();
        repeated["debt_nanos"][1] = repeated["debt_nanos"][0].clone();
        assert!(serde_json::from_value::<Ledger>(repeated).is_err());
    }

    #[test]
    fn outbound_ledger_rejects_invalid_tags_and_noncanonical_debt_widths() {
        use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

        let mut ledger = serde_json::to_value(wide_ledger()).unwrap();
        for row in [
            &[0; 17][..], // A small value in the wide representation.
            &[0; 8],      // Missing a byte of debt.
            &[3; 9],      // Unknown bucket class.
            &[1; 32],     // Truncated digest.
            &[0; 50],     // Larger than any complete row.
        ] {
            ledger["debt_nanos"][0] = URL_SAFE_NO_PAD.encode(row).into();
            assert!(serde_json::from_value::<Ledger>(ledger.clone()).is_err());
        }
        ledger["debt_nanos"][0] = serde_json::json!(["Global", vec![0; 16]]);
        assert!(serde_json::from_value::<Ledger>(ledger).is_err());
    }

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    #[test]
    fn binary_quota_ledger_rejects_archive_text_rows() {
        let archive = serde_json::to_value(wide_ledger()).unwrap();
        let mut bytes = Vec::new();
        crate::codec::binary::append(&archive, &mut bytes, 2048).unwrap();
        assert!(crate::codec::binary::decode::<Ledger>(&bytes).is_err());
    }
}
