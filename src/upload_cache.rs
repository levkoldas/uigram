//! Optional upload reuse. Cache persistence is supervised separately from delivery.
//! Losing this cache only causes another upload; it never loses authoritative assets.
use crate::{
    codec::binary,
    model::*,
    receipt::*,
    time::{Clock, before_deadline},
};
use bytes::Bytes;
use futures_util::{StreamExt, future::BoxFuture};
use object_store::{GetResult, ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry as MapEntry},
    ops::Bound::{Excluded, Unbounded},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard, Semaphore, SemaphorePermit};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const MAX_KEY_BYTES: usize = 256 * 1024;
const MAX_ENTRY: usize = 128 * 1024;
const CHECKSUM_BYTES: usize = 32;
const MAX_RECORD: usize = CHECKSUM_BYTES + MAX_ENTRY;
const MIN_WEIGHT: u32 = 1024;
// Moka's builder rejects TTLs longer than 1,000 365-day years.
const MAX_TTL: Duration = Duration::from_secs(1_000 * 365 * 24 * 3_600);
const IO_SLOTS: usize = 4;
#[derive(Debug, Clone)]
pub struct Config {
    pub memory_bytes: u64,
    pub ttl: Duration,
    pub max_pending: usize,
    /// Separate limits on keys coalescing uploads and keys observed by dispatches.
    pub max_inflight_keys: usize,
    pub flush_batch: usize,
    pub io_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            memory_bytes: 8 * 1024 * 1024,
            ttl: Duration::from_secs(30 * 86400),
            max_pending: 256,
            max_inflight_keys: 1024,
            flush_batch: 64,
            io_timeout: Duration::from_secs(3),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Key {
    bot: BotId,
    protocol: Protocol,
    digest: [u8; 32],
}

fn reference_identity(reference: &MediaReference) -> (BotId, MediaKind, i64) {
    (reference.bot, reference.kind, reference.id)
}

// Uploaded sticker overlays depend on the document identity, not on access
// credentials or the message used to refresh those credentials.
struct StickerIds<'a>(&'a [MediaReference]);

impl Serialize for StickerIds<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(reference_identity))
    }
}

struct Companion<'a>(Option<&'a MediaSource>);

impl Serialize for Companion<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            // Native photos pair with a document ID, not its current
            // credentials. Other sources retain their full identity.
            Some(MediaSource::Reference(reference)) => {
                reference_identity(reference).serialize(serializer)
            }
            source => source.serialize(serializer),
        }
    }
}

impl Key {
    pub(crate) fn new(
        scope: &Scope,
        protocol: Protocol,
        media: &Media,
        video: bool,
    ) -> Option<Self> {
        let business = business_connection(scope);
        // The companion is uploaded as its own video. Native conversion
        // takes video attributes; HTTP sends an independent MP4 file part.
        if video {
            let source = media.live_photo_video.as_ref()?;
            let native = (protocol == Protocol::Native).then_some(&media.options.native);
            let attributes = (media.duration_seconds, media.width, media.height, native);
            let digest = binary::digest(
                &("companion-video", business, source, attributes),
                MAX_KEY_BYTES,
            )
            .ok()?;
            return Some(Self {
                bot: scope.bot,
                protocol,
                digest,
            });
        }
        let file = (
            media.kind,
            &media.source,
            Companion(if protocol == Protocol::Native {
                media.live_photo_video.as_ref()
            } else {
                None
            }),
            &media.mime_type,
            media.filename.as_deref(),
            media.duration_seconds,
            media.width,
            media.height,
            media.performer.as_deref(),
            media.title.as_deref(),
        );
        let options = &media.options;
        let attributes = (
            &options.thumbnail,
            &options.native,
            options.supports_streaming,
            StickerIds(&options.attached_stickers),
        );
        // Borrow the attributes instead of cloning the model. Spoiler, cover
        // and playback offset are applied when sending, not when uploading.
        let digest = binary::digest(&("main", business, file, attributes), MAX_KEY_BYTES).ok()?;
        Some(Self {
            bot: scope.bot,
            protocol,
            digest,
        })
    }
    pub(crate) fn cover(scope: &Scope, protocol: Protocol, source: &MediaSource) -> Option<Self> {
        let digest = binary::digest(
            &("cover", business_connection(scope), source),
            MAX_KEY_BYTES,
        )
        .ok()?;
        Some(Self {
            bot: scope.bot,
            protocol,
            digest,
        })
    }
    fn path(&self, namespace: &str) -> object_store::path::Path {
        let protocol = match self.protocol {
            Protocol::Native => "native",
            Protocol::BotApi => "bot-api",
        };
        let mut digest = [0; 64];
        for (dst, byte) in digest.as_chunks_mut::<2>().0.iter_mut().zip(self.digest) {
            *dst = crate::codec::hex_pair(byte);
        }
        let digest = std::str::from_utf8(&digest).expect("hexadecimal ASCII digits");
        format!(
            "uigram/uploads/{namespace}/{}/{protocol}/{digest}.bin",
            self.bot.0
        )
        .into()
    }
}

fn business_connection(scope: &Scope) -> Option<&str> {
    match &scope.target {
        Target::Chat {
            business_connection,
            ..
        } => business_connection.as_deref(),
        _ => None,
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    key: Key,
    generation: Uuid,
    expires_ms: u64,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub(crate) media: Option<ReusableMedia>,
    #[serde(skip)]
    weight: u32,
}
fn encode(entry: &Entry) -> Option<Vec<u8>> {
    let mut bytes = Vec::with_capacity(entry.weight as usize);
    bytes.resize(CHECKSUM_BYTES, 0);
    binary::append(entry, &mut bytes, MAX_ENTRY).ok()?;
    let sha256: [u8; CHECKSUM_BYTES] = Sha256::digest(&bytes[CHECKSUM_BYTES..]).into();
    bytes[..CHECKSUM_BYTES].copy_from_slice(&sha256);
    Some(bytes)
}
fn decode(bytes: &[u8]) -> Option<Entry> {
    if !(CHECKSUM_BYTES + 1..=MAX_RECORD).contains(&bytes.len()) {
        return None;
    }
    let (checksum, body) = bytes.split_first_chunk::<CHECKSUM_BYTES>()?;
    let hash: [u8; CHECKSUM_BYTES] = Sha256::digest(body).into();
    if hash != *checksum {
        return None;
    }
    let mut entry: Entry = binary::decode(body).ok()?;
    entry.weight = (bytes.len() as u32).max(MIN_WEIGHT);
    Some(entry)
}

async fn read_record(result: GetResult, deadline: Instant) -> Result<Entry, ()> {
    if Instant::now() >= deadline {
        return Err(());
    }
    let size = result.meta.size;
    if !(CHECKSUM_BYTES as u64 + 1..=MAX_RECORD as u64).contains(&size) || result.range != (0..size)
    {
        return Err(());
    }
    let mut stream = match result.payload {
        #[cfg(not(target_arch = "wasm32"))]
        object_store::GetResultPayload::File(mut file, _) => {
            // Read the full advertised range plus one byte in one blocking
            // job. A bounded range read alone could accept an appended tail.
            let read = tokio::task::spawn_blocking(move || {
                use std::io::{Read, Seek};

                file.rewind().map_err(|_| ())?;
                let mut bytes = Vec::with_capacity(size as usize + 2);
                file.take(size + 1)
                    .read_to_end(&mut bytes)
                    .map_err(|_| ())?;
                if bytes.len() as u64 != size || Instant::now() >= deadline {
                    return Err(());
                }
                decode(&bytes).ok_or(())
            });
            return tokio_util::task::AbortOnDropHandle::new(read)
                .await
                .map_err(|_| ())?;
        }
        object_store::GetResultPayload::Stream(stream) => stream,
    };
    let size = size as usize;
    let mut remaining = size;
    let mut first = Bytes::new();
    let mut joined = None::<Vec<u8>>;
    loop {
        if Instant::now() >= deadline {
            return Err(());
        }
        let Some(chunk) = stream.next().await else {
            break;
        };
        // StreamReader can poll past ready empty chunks without yielding at all.
        tokio::task::consume_budget().await;
        let chunk = chunk.map_err(|_| ())?;
        if chunk.is_empty() {
            continue;
        }
        remaining = remaining.checked_sub(chunk.len()).ok_or(())?;
        if first.is_empty() && joined.is_none() {
            first = chunk;
            continue;
        }
        // Do not reserve the full advertised size even if a truncated body
        // has several fragments. A complete body grows at most geometrically.
        let buffer = joined.get_or_insert_with(Vec::new);
        crate::codec::reserve_buffer(buffer, size - remaining, size).map_err(|_| ())?;
        if !first.is_empty() {
            buffer.extend_from_slice(&std::mem::take(&mut first));
        }
        buffer.extend_from_slice(&chunk);
    }
    if remaining != 0 || Instant::now() >= deadline {
        return Err(());
    }
    decode(joined.as_deref().unwrap_or(&first)).ok_or(())
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub hits: u64,
    pub misses: u64,
    pub read_failures: u64,
    pub write_failures: u64,
    pub persistence_dropped: u64,
    pub coalescing_skipped: u64,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FlushReport {
    /// Keys whose current publication was written, excluding superseded writes.
    pub written: usize,
    pub failed: usize,
    pub pending: usize,
}

#[derive(Default)]
struct Pending {
    writes: BTreeMap<Key, Arc<Entry>>,
    // Dispatched writes remain admitted until their result is known.
    expirations: BTreeSet<(u64, Key)>,
    dispatched: BTreeMap<Key, Option<DispatchedWrite>>,
    // A registered reader holds an I/O permit until its slot is cleared.
    reads: [Option<ActiveRead>; IO_SLOTS],
    observed: BTreeMap<Key, ObservedKey>,
}

impl Pending {
    fn enqueue(&mut self, entry: &Arc<Entry>, capacity: usize, clock: &Clock) -> bool {
        if let Some(current) = self.writes.get_mut(&entry.key) {
            if current.expires_ms != entry.expires_ms && !self.dispatched.contains_key(&entry.key) {
                self.expirations
                    .remove(&(current.expires_ms, current.key.clone()));
                self.expirations
                    .insert((entry.expires_ms, entry.key.clone()));
            }
            *current = entry.clone();
            return true;
        }
        if self.writes.len() == capacity {
            let Some((expires, _)) = self.expirations.first() else {
                return false;
            };
            if *expires > clock.now() {
                return false;
            }
            // One publication needs only one slot, and never evicts live work.
            let (_, key) = self.expirations.pop_first().expect("expired queued write");
            self.writes.remove(&key);
        }
        self.expirations
            .insert((entry.expires_ms, entry.key.clone()));
        self.writes.insert(entry.key.clone(), entry.clone());
        true
    }

    fn live_write(&mut self, key: &Key, clock: &Clock) -> Option<Arc<Entry>> {
        let MapEntry::Occupied(slot) = self.writes.entry(key.clone()) else {
            return None;
        };
        let entry = slot.get();
        if entry.expires_ms > clock.now() {
            return Some(entry.clone());
        }
        let expires = entry.expires_ms;
        slot.remove();
        self.expirations.remove(&(expires, key.clone()));
        None
    }
}

struct DispatchedWrite {
    generation: Uuid,
    io: BoxFuture<'static, object_store::Result<object_store::PutResult>>,
}

struct WriteGuard<'a> {
    pending: &'a Mutex<Pending>,
    key: &'a Key,
    dispatched: Option<DispatchedWrite>,
}

impl WriteGuard<'_> {
    async fn settle(&mut self) -> Option<Result<(), ()>> {
        let write = self.dispatched.as_mut().expect("active upload cache write");
        let result = write.io.as_mut().await;
        let generation = self
            .dispatched
            .take()
            .expect("settled upload cache write")
            .generation;
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        pending.dispatched.remove(self.key);
        let entry = pending
            .writes
            .get(self.key)
            .expect("dispatched upload cache write");
        let current = entry.generation == generation;
        if current && result.is_ok() {
            pending.writes.remove(self.key);
        } else {
            let expires = entry.expires_ms;
            pending.expirations.insert((expires, self.key.clone()));
        }
        current.then(|| result.map(|_| ()).map_err(|_| ()))
    }
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        if let Some(write) = self.dispatched.take() {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            *pending
                .dispatched
                .get_mut(self.key)
                .expect("dispatched upload cache write") = Some(write);
        }
    }
}

struct ObservedKey {
    users: usize,
    current: Option<Arc<Entry>>,
    // Share a definite backend miss (absent or expired) only among active users.
    missing: bool,
}

/// A dispatch's cache generation, pinned independently of cache eviction.
pub(crate) struct UploadUse<'a> {
    cache: &'a UploadCache,
    key: Key,
    entry: Option<Arc<Entry>>,
    hit: bool,
}

impl UploadUse<'_> {
    pub(crate) fn media(&self) -> Option<&ReusableMedia> {
        if self.hit {
            self.entry.as_deref().and_then(|entry| entry.media.as_ref())
        } else {
            None
        }
    }

    fn generation(&self) -> Option<Uuid> {
        self.entry.as_ref().map(|entry| entry.generation)
    }

    fn is_current(&self, pending: &Pending) -> bool {
        pending.observed[&self.key]
            .current
            .as_ref()
            .map(|entry| entry.generation)
            == self.generation()
    }

    pub(crate) fn invalidate(&self) {
        if !self.hit {
            return;
        }
        let entry = self.entry.as_ref().expect("cache hit");
        let pending = self.cache.pending.lock().unwrap_or_else(|e| e.into_inner());
        if self.is_current(&pending) {
            self.cache.publish_locked(
                Arc::new(Entry {
                    key: self.key.clone(),
                    generation: Uuid::new_v4(),
                    expires_ms: entry.expires_ms,
                    media: None,
                    weight: MIN_WEIGHT,
                }),
                pending,
            );
        }
    }

    /// Synchronous: no cancellation point after confirmed Telegram delivery.
    pub(crate) fn remember(&self, kind: MediaKind, media: &ReusableMedia) {
        if self.media() == Some(media)
            || !media.is_reusable_by(self.key.bot)
            || media.protocol() != self.key.protocol
            || media.kind() != kind
        {
            return;
        }
        let mut entry = Entry {
            key: self.key.clone(),
            generation: Uuid::new_v4(),
            expires_ms: self.cache.clock.deadline_after(self.cache.config.ttl),
            media: Some(media.clone()),
            weight: MIN_WEIGHT,
        };
        let Ok(size) = binary::serialized_size(&entry, MAX_ENTRY) else {
            return;
        };
        entry.weight = ((size + CHECKSUM_BYTES) as u32).max(MIN_WEIGHT);
        let pending = self.cache.pending.lock().unwrap_or_else(|e| e.into_inner());
        if self.is_current(&pending) {
            self.cache.publish_locked(Arc::new(entry), pending);
        }
    }
}

impl Drop for UploadUse<'_> {
    fn drop(&mut self) {
        let mut pending = self.cache.pending.lock().unwrap_or_else(|e| e.into_inner());
        let MapEntry::Occupied(mut slot) = pending.observed.entry(self.key.clone()) else {
            unreachable!("an upload use owns an observation");
        };
        slot.get_mut().users -= 1;
        if slot.get().users == 0 {
            slot.remove();
        }
    }
}

fn usable(entry: &Entry, kind: MediaKind, now: u64) -> bool {
    entry.expires_ms > now
        && entry
            .media
            .as_ref()
            .is_some_and(|media| media.kind() == kind)
}

#[derive(Clone)]
enum ReadPublication {
    Entry(Arc<Entry>),
    Missing,
}

impl ReadPublication {
    fn entry(self) -> Option<Arc<Entry>> {
        match self {
            Self::Entry(entry) => Some(entry),
            Self::Missing => None,
        }
    }
}

struct ActiveRead {
    key: Key,
    publication: Option<ReadPublication>,
}

struct ReadGuard<'a> {
    pending: &'a Mutex<Pending>,
    slot: Option<usize>,
    _permit: SemaphorePermit<'a>,
}

impl ReadGuard<'_> {
    fn finish(mut self, pending: &mut Pending) -> Option<ReadPublication> {
        let slot = self.slot.take().expect("active upload cache read");
        pending.reads[slot]
            .take()
            .expect("registered upload cache read")
            .publication
    }
}

impl Drop for ReadGuard<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.slot {
            self.pending.lock().unwrap_or_else(|e| e.into_inner()).reads[slot] = None;
        }
    }
}

struct InflightKey {
    lock: Arc<AsyncMutex<()>>,
    users: usize,
}

type Inflight = Mutex<BTreeMap<Key, InflightKey>>;

pub(crate) struct UploadTurn<'a> {
    registry: &'a Inflight,
    key: Key,
    held: Option<OwnedMutexGuard<()>>,
}

impl Drop for UploadTurn<'_> {
    fn drop(&mut self) {
        // Keep the key registered until its Tokio lock has been released.
        drop(self.held.take());
        let mut registry = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        let MapEntry::Occupied(mut slot) = registry.entry(self.key.clone()) else {
            unreachable!("an upload turn owns an in-flight registration");
        };
        slot.get_mut().users -= 1;
        if slot.get().users == 0 {
            slot.remove();
        }
    }
}

pub struct UploadCache {
    config: Config,
    clock: Clock,
    memory: moka::sync::Cache<Key, Arc<Entry>>,
    backend: Option<(String, Arc<dyn ObjectStore>)>,
    pending: Mutex<Pending>,
    inflight: Inflight,
    flush_after: AsyncMutex<Option<Key>>,
    io_slots: Semaphore,
    read_publications: [Notify; IO_SLOTS],
    queued_publications: Notify,
    counters: [AtomicU64; 6],
}
impl Default for UploadCache {
    fn default() -> Self {
        Self::new(Config::default()).expect("valid defaults")
    }
}
impl UploadCache {
    pub fn new(config: Config) -> Result<Self, &'static str> {
        if config.memory_bytes == 0
            || config.ttl.is_zero()
            || config.max_pending == 0
            || config.max_inflight_keys == 0
            || config.flush_batch == 0
            || config.io_timeout.is_zero()
        {
            return Err("upload cache bounds must be nonzero");
        }
        if config.ttl > MAX_TTL || Instant::now().checked_add(config.io_timeout).is_none() {
            return Err("upload cache TTL or IO timeout exceeds the supported range");
        }
        Ok(Self {
            memory: moka::sync::Cache::builder()
                .max_capacity(config.memory_bytes)
                .weigher(|_: &Key, v: &Arc<Entry>| v.weight)
                .time_to_live(config.ttl)
                .build(),
            config,
            clock: Clock::new(),
            backend: None,
            pending: Mutex::new(Pending::default()),
            inflight: Mutex::new(BTreeMap::new()),
            flush_after: AsyncMutex::new(None),
            io_slots: Semaphore::new(IO_SLOTS),
            read_publications: std::array::from_fn(|_| Notify::new()),
            queued_publications: Notify::new(),
            counters: std::array::from_fn(|_| AtomicU64::new(0)),
        })
    }
    /// Configure optional metadata persistence. Call `run` or `flush` explicitly.
    pub fn with_store(
        mut self,
        namespace: impl Into<String>,
        store: Arc<dyn ObjectStore>,
    ) -> Result<Self, &'static str> {
        let namespace = namespace.into();
        crate::asset::validate_namespace(&namespace)?;
        self.backend = Some((namespace, store));
        Ok(self)
    }
    pub fn stats(&self) -> Stats {
        let v = self.counters.each_ref().map(|v| v.load(Ordering::Relaxed));
        Stats {
            hits: v[0],
            misses: v[1],
            read_failures: v[2],
            write_failures: v[3],
            persistence_dropped: v[4],
            coalescing_skipped: v[5],
        }
    }
    fn count(&self, index: usize) {
        self.counters[index].fetch_add(1, Ordering::Relaxed);
    }

    fn io_deadline(&self) -> Option<Instant> {
        Instant::now().checked_add(self.config.io_timeout)
    }

    fn live_memory(&self, key: &Key, now: u64) -> Option<Arc<Entry>> {
        self.memory.get(key).filter(|entry| entry.expires_ms > now)
    }

    fn local_entry(&self, key: &Key, pending: &Pending, now: u64) -> Option<ReadPublication> {
        // An observed generation can outlive both its memory slot and its
        // pending write. It remains the local authority for this key.
        if let Some(observed) = pending.observed.get(key) {
            if let Some(entry) = &observed.current {
                return Some(ReadPublication::Entry(entry.clone()));
            }
            if observed.missing {
                return Some(ReadPublication::Missing);
            }
        }
        self.live_cached(key, &pending.writes, now)
            .map(ReadPublication::Entry)
    }

    fn live_cached(
        &self,
        key: &Key,
        writes: &BTreeMap<Key, Arc<Entry>>,
        now: u64,
    ) -> Option<Arc<Entry>> {
        self.live_memory(key, now).or_else(|| {
            writes
                .get(key)
                .filter(|entry| entry.expires_ms > now)
                .cloned()
        })
    }

    pub(crate) async fn get(&self, key: &Key, kind: MediaKind) -> Option<Arc<Entry>> {
        let memory = self.memory.get(key);
        let now = self.clock.now();
        let (entry, now) = match (memory.filter(|entry| entry.expires_ms > now), &self.backend) {
            (None, Some((namespace, store))) => {
                let entry = self
                    .get_persisted(key, kind, namespace, store.as_ref())
                    .await;
                (entry, self.clock.now())
            }
            (None, None) => {
                let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                let now = self.clock.now();
                let entry = self
                    .local_entry(key, &pending, now)
                    .and_then(ReadPublication::entry);
                (entry, now)
            }
            (entry, _) => (entry, now),
        };
        let entry = entry.filter(|entry| usable(entry, kind, now));
        self.count(usize::from(entry.is_none()));
        entry
    }

    pub(crate) async fn observe(&self, key: &Key, kind: MediaKind) -> Option<UploadUse<'_>> {
        let (entry, load) = {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            let Pending {
                writes, observed, ..
            } = &mut *pending;
            let has_space = observed.len() < self.config.max_inflight_keys;
            match observed.entry(key.clone()) {
                MapEntry::Occupied(slot) => {
                    let observed = slot.into_mut();
                    observed.users += 1;
                    let load = observed.current.is_none() && !observed.missing;
                    (observed.current.clone(), load)
                }
                MapEntry::Vacant(slot) if has_space => {
                    let current = self.live_cached(key, writes, self.clock.now());
                    slot.insert(ObservedKey {
                        users: 1,
                        current: current.clone(),
                        missing: false,
                    });
                    let load = current.is_none();
                    (current, load)
                }
                MapEntry::Vacant(_) => return None,
            }
        };
        // Register before awaiting the read so cancellation releases the
        // observation and racing publications remain visible after eviction.
        let mut observed = UploadUse {
            cache: self,
            key: key.clone(),
            entry,
            hit: false,
        };
        if load && let Some((namespace, store)) = &self.backend {
            let _ = self
                .get_persisted(key, kind, namespace, store.as_ref())
                .await;
            let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            observed.entry.clone_from(&pending.observed[key].current);
        }
        observed.hit = observed
            .entry
            .as_ref()
            .is_some_and(|entry| usable(entry, kind, self.clock.now()));
        self.count(usize::from(!observed.hit));
        Some(observed)
    }

    async fn get_persisted(
        &self,
        key: &Key,
        kind: MediaKind,
        namespace: &str,
        store: &dyn ObjectStore,
    ) -> Option<Arc<Entry>> {
        let (deadline, immediate, queued) = {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(publication) = self.local_entry(key, &pending, self.clock.now()) {
                return publication.entry();
            }
            let Some(deadline) = self.io_deadline() else {
                self.count(2);
                return None;
            };
            // Pair local lookup and read registration with the publication
            // lock, without a second local probe when admission is immediate.
            let reading = self
                .io_slots
                .try_acquire()
                .ok()
                .map(|permit| self.register_read(key, &mut pending, permit));
            let queued = reading
                .is_none()
                .then(|| self.queued_publications.notified());
            (deadline, reading, queued)
        };
        let (reading, published) = if let Some(reading) = immediate {
            reading
        } else {
            let mut acquire = std::pin::pin!(self.io_slots.acquire());
            let mut changed = std::pin::pin!(queued.expect("queued cache read"));
            let permit = before_deadline(deadline, async {
                loop {
                    tokio::select! {
                        biased;
                        permit = &mut acquire => break Ok(permit.ok()),
                        _ = &mut changed => {}
                    }
                    // Listen before checking local state; keep the same
                    // semaphore request and its queue position on every wake.
                    changed.set(self.queued_publications.notified());
                    {
                        let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(publication) = self.local_entry(key, &pending, self.clock.now())
                        {
                            break Err(publication);
                        }
                    }
                    tokio::task::consume_budget().await;
                }
            })
            .await;
            let permit = match permit {
                Some(Err(publication)) => return publication.entry(),
                Some(Ok(permit)) => permit,
                None => None,
            };
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(publication) = self.local_entry(key, &pending, self.clock.now()) {
                return publication.entry();
            }
            let Some(permit) = permit.filter(|_| Instant::now() < deadline) else {
                self.count(2);
                return None;
            };
            self.register_read(key, &mut pending, permit)
        };
        let read = async {
            let path = key.path(namespace);
            if Instant::now() >= deadline {
                return Err(());
            }
            let result = match store.get(&path).await {
                Ok(value) => value,
                Err(object_store::Error::NotFound { .. }) => return Ok(None),
                Err(_) => return Err(()),
            };
            if result.meta.location != path {
                return Err(());
            }
            let entry = read_record(result, deadline).await?;
            if entry.key != *key
                || entry.media.as_ref().is_some_and(|media| {
                    media.protocol() != key.protocol
                        || media.kind() != kind
                        || !media.is_reusable_by(key.bot)
                })
            {
                return Err(());
            }
            Ok(Some(entry))
        };
        let fetched = before_deadline(deadline, async {
            tokio::select! {
                biased;
                _ = published => Ok(None),
                result = read => result,
            }
        })
        .await;
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        // A racing local winner can already have left memory. A definite
        // miss shared by active observers likewise supersedes this snapshot.
        if let Some(publication) = reading.finish(&mut pending) {
            return publication.entry();
        }
        let now = self.clock.now();
        let fetched = match fetched {
            Some(Ok(value)) if Instant::now() < deadline => Some(value),
            _ => {
                self.count(2);
                None
            }
        };
        if let Some(publication) = self.local_entry(key, &pending, now) {
            return publication.entry();
        }
        let Some(entry) = fetched?.filter(|entry| entry.expires_ms > now) else {
            if let Some(observed) = pending.observed.get_mut(key) {
                observed.missing = true;
                self.publish_to_readers(key, ReadPublication::Missing, pending);
            }
            return None;
        };
        let entry = Arc::new(entry);
        self.install_local(&entry, pending);
        Some(entry)
    }

    fn register_read<'a>(
        &'a self,
        key: &Key,
        pending: &mut Pending,
        permit: SemaphorePermit<'a>,
    ) -> (ReadGuard<'a>, impl Future<Output = ()> + use<'a>) {
        let (index, slot) = pending
            .reads
            .iter_mut()
            .enumerate()
            .find(|(_, slot)| slot.is_none())
            .expect("an upload cache I/O permit reserves a read slot");
        *slot = Some(ActiveRead {
            key: key.clone(),
            publication: None,
        });
        let guard = ReadGuard {
            pending: &self.pending,
            slot: Some(index),
            _permit: permit,
        };
        let signal = &self.read_publications[index];
        // Subscribe before releasing `pending`, even if the future has not
        // been polled by the time a writer publishes.
        let mut notified = signal.notified();
        let published = async move {
            loop {
                notified.await;
                notified = signal.notified();
                let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                // Waking outside the lock can notify a slot since reused by
                // another key. Only this read's publication ends its wait.
                if pending.reads[index]
                    .as_ref()
                    .is_some_and(|read| read.publication.is_some())
                {
                    break;
                }
            }
        };
        (guard, published)
    }

    fn install_local(&self, entry: &Arc<Entry>, mut pending: std::sync::MutexGuard<'_, Pending>) {
        if let Some(observed) = pending.observed.get_mut(&entry.key) {
            observed.current = Some(entry.clone());
            observed.missing = false;
        }
        self.memory.insert(entry.key.clone(), entry.clone());
        if self.backend.is_some() {
            // Share hydration without queuing a write back to the backend.
            self.publish_to_readers(&entry.key, ReadPublication::Entry(entry.clone()), pending);
        }
    }

    fn publish_to_readers(
        &self,
        key: &Key,
        publication: ReadPublication,
        mut pending: std::sync::MutexGuard<'_, Pending>,
    ) {
        let mut published = [false; IO_SLOTS];
        for (read, published) in pending.reads.iter_mut().zip(&mut published) {
            if let Some(read) = read
                && read.key == *key
            {
                read.publication = Some(publication.clone());
                *published = true;
            }
        }
        drop(pending);
        for (signal, published) in self.read_publications.iter().zip(published) {
            if published {
                signal.notify_waiters();
            }
        }
        // Readers queued for an I/O permit do not have a slot yet.
        self.queued_publications.notify_waiters();
    }

    fn publish_locked(&self, entry: Arc<Entry>, mut pending: std::sync::MutexGuard<'_, Pending>) {
        if self.backend.is_some() && !pending.enqueue(&entry, self.config.max_pending, &self.clock)
        {
            self.count(4);
        }
        self.install_local(&entry, pending);
    }

    fn has_reusable_entry(&self, key: &Key, now: u64) -> bool {
        if let Some(entry) = self.live_memory(key, now) {
            return entry.media.is_some();
        }
        let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        self.local_entry(key, &pending, now)
            .and_then(ReadPublication::entry)
            .is_some_and(|entry| entry.expires_ms > now && entry.media.is_some())
    }

    pub(crate) async fn coalesce(
        &self,
        keys: impl IntoIterator<Item = Key>,
    ) -> Vec<UploadTurn<'_>> {
        let (single, sorted) = {
            let now = self.clock.now();
            let mut keys = keys
                .into_iter()
                .filter(|key| !self.has_reusable_entry(key, now));
            let Some(first) = keys.next() else {
                return Vec::new();
            };
            if let Some(second) = keys.next() {
                let mut sorted: Vec<_> = [first, second].into_iter().chain(keys).collect();
                sorted.sort_unstable();
                sorted.dedup();
                (None, sorted)
            } else {
                (Some(first), Vec::new())
            }
        };
        let capacity =
            (usize::from(single.is_some()) + sorted.len()).min(self.config.max_inflight_keys);
        let mut turns = Vec::new();
        for key in single.into_iter().chain(sorted) {
            let lock = {
                let mut registry = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
                let has_space = registry.len() < self.config.max_inflight_keys;
                let slot = match registry.entry(key.clone()) {
                    MapEntry::Occupied(slot) => slot.into_mut(),
                    MapEntry::Vacant(slot) if has_space => slot.insert(InflightKey {
                        lock: Arc::new(AsyncMutex::new(())),
                        users: 0,
                    }),
                    MapEntry::Vacant(_) => {
                        self.count(5);
                        continue;
                    }
                };
                slot.users += 1;
                slot.lock.clone()
            };
            let mut turn = UploadTurn {
                registry: &self.inflight,
                key,
                held: None,
            };
            // Don't drop the registration if another caller publishes while
            // this one is waiting: it may still need a turn through fallback.
            turn.held = Some(lock.lock_owned().await);
            if turns.is_empty() {
                turns.reserve_exact(capacity);
            }
            turns.push(turn);
        }
        turns
    }

    async fn write_pending(
        &self,
        key: &Key,
        namespace: &str,
        store: &Arc<dyn ObjectStore>,
        deadline: Instant,
    ) -> Result<bool, ()> {
        let _slot = self.io_slots.acquire().await.map_err(|_| ())?;
        let (parked, entry) = {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            let parked = pending.dispatched.get_mut(key).and_then(Option::take);
            let entry = if parked.is_none() {
                pending.live_write(key, &self.clock)
            } else {
                None
            };
            (parked, entry)
        };
        // Resume exactly the operation that had been dispatched. Dropping
        // its future could leave a write running after a replacement.
        let mut write = WriteGuard {
            pending: &self.pending,
            key,
            dispatched: parked,
        };
        let entry = if write.dispatched.is_some() {
            if let Some(result) = write.settle().await {
                return result.map(|_| true);
            }
            // A superseded, parked write has settled. Use the remaining
            // time to persist its replacement in this pass.
            self.pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .live_write(key, &self.clock)
        } else {
            entry
        };
        let Some(entry) = entry else {
            return Ok(false);
        };
        let bytes = encode(&entry).ok_or(())?;
        let path = key.path(namespace);
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            // Do not dispatch a generation superseded during encoding.
            if entry.expires_ms <= self.clock.now()
                || pending
                    .writes
                    .get(key)
                    .is_none_or(|current| current.generation != entry.generation)
            {
                return Ok(false);
            }
            if Instant::now() >= deadline {
                return Err(());
            }
            pending.expirations.remove(&(entry.expires_ms, key.clone()));
            pending.dispatched.insert(key.clone(), None);
        }
        let store = store.clone();
        write.dispatched = Some(DispatchedWrite {
            generation: entry.generation,
            io: Box::pin(async move { store.put(&path, bytes.into()).await }),
        });
        drop(entry);
        write
            .settle()
            .await
            .transpose()
            .map(|result| result.is_some())
    }

    /// Flush at most one configured batch, rotating past failed keys.
    /// At most three distinct keys are written concurrently, refilling a slot
    /// as soon as it frees up and leaving one shared I/O slot for readers.
    /// Live failed writes remain queued. Cancellation or timeout parks dispatched
    /// writes for a later flush; no replacement for that key dispatches first.
    pub async fn flush(&self, cancel: &CancellationToken) -> FlushReport {
        self.flush_at_most(cancel, self.config.flush_batch, None)
            .await
            .0
    }

    async fn flush_at_most(
        &self,
        cancel: &CancellationToken,
        limit: usize,
        stop: Option<Instant>,
    ) -> (FlushReport, usize) {
        let mut report = FlushReport::default();
        let Some((namespace, store)) = &self.backend else {
            return (report, 0);
        };
        let mut after = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                report.pending = self.pending_count();
                return (report, 0);
            },
            guard = self.flush_after.lock() => guard,
        };
        // Snapshot the rotation order, not the publication. A later key may
        // be replaced or expire while an earlier write is pending.
        let batch = {
            let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            let writes = &pending.writes;
            let start = after.as_ref().map_or(Unbounded, Excluded);
            let mut batch = Vec::with_capacity(writes.len().min(limit));
            batch.extend(
                writes
                    .range::<Key, _>((start, Unbounded))
                    .map(|(key, _)| key.clone())
                    .take(limit),
            );
            if let Some(after) = after.as_ref()
                && batch.len() < limit
            {
                let remaining = limit - batch.len();
                batch.extend(
                    writes
                        .range(..=after)
                        .map(|(key, _)| key.clone())
                        .take(remaining),
                );
            }
            batch
        };
        if batch.is_empty() {
            report.pending = self.pending_count();
            return (report, 0);
        }
        let write = async |item: Option<(usize, Key)>| {
            let (index, key) = item?;
            if stop.is_some_and(|deadline| Instant::now() >= deadline) {
                return None;
            }
            let write = async {
                let deadline = self.io_deadline().ok_or(())?;
                let deadline = stop.map_or(deadline, |stop| deadline.min(stop));
                before_deadline(
                    deadline,
                    self.write_pending(&key, namespace, store, deadline),
                )
                .await
                .ok_or(())?
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => None,
                result = write => Some((index, key, result)),
            }
        };
        let mut visited = 0;
        let mut last_visited = None;
        let mut batch = batch.into_iter().enumerate();
        // Keep three stack-pinned writes. Refilling only the slot that finished
        // avoids waiting for a slow key before starting more independent writes.
        let mut writes = [
            std::pin::pin!(write(batch.next())),
            std::pin::pin!(write(batch.next())),
            std::pin::pin!(write(batch.next())),
        ];
        let mut active = [true; 3];
        loop {
            let [first, second, third] = &mut writes;
            let (slot, result) = tokio::select! {
                result = first.as_mut(), if active[0] => (0, result),
                result = second.as_mut(), if active[1] => (1, result),
                result = third.as_mut(), if active[2] => (2, result),
                else => break,
            };
            let Some((index, key, result)) = result else {
                active[slot] = false;
                continue;
            };
            visited += 1;
            match result {
                Ok(true) => report.written += 1,
                Ok(false) => {}
                Err(()) => {
                    report.failed += 1;
                    self.count(3);
                }
            }
            // Advance in snapshot order even when writes finish out of order.
            if last_visited.is_none_or(|last| index > last) {
                last_visited = Some(index);
                *after = Some(key);
            }
            writes[slot].set(write(batch.next()));
        }
        report.pending = self.pending_count();
        (report, visited)
    }

    fn pending_count(&self) -> usize {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .writes
            .len()
    }
    /// Application-supervised worker; spawning and joining it is the caller's responsibility.
    pub async fn run(&self, cancel: &CancellationToken) {
        if self.backend.is_none() {
            cancel.cancelled().await;
            return;
        }
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! { biased; _ = cancel.cancelled() => break, _ = interval.tick() => { self.flush(cancel).await; } }
        }
        let mut remaining = self.pending_count();
        if remaining == 0 {
            return;
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        let final_pass = async {
            let cancel = CancellationToken::new();
            while remaining > 0 {
                let (report, visited) = self
                    .flush_at_most(
                        &cancel,
                        remaining.min(self.config.flush_batch),
                        Some(deadline),
                    )
                    .await;
                if visited == 0 || report.pending == 0 {
                    break;
                }
                remaining -= visited;
            }
        };
        let timed_out =
            before_deadline(deadline, final_pass).await.is_none() || Instant::now() >= deadline;
        let pending = self.pending_count();
        if pending != 0 {
            tracing::warn!(
                pending,
                timed_out,
                "upload cache stopped with unflushed metadata"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::local::LocalFileSystem;

    #[test]
    fn frame_round_trips_optional_native_media_and_rejects_trailing_values() {
        let bot = BotId(7);
        let media = ReusableMedia::Native(MediaReference {
            bot,
            kind: MediaKind::Photo,
            id: 42,
            access_hash: -12,
            file_reference: Bytes::from_static(b"\0\xff\x80"),
            dc_id: 4,
            photo_size: Some("x".into()),
            origin: Some((Peer::User(9), MessageId(5))),
        });
        let mut entry = Entry {
            key: Key {
                bot,
                protocol: Protocol::Native,
                digest: [42; 32],
            },
            generation: Uuid::nil(),
            expires_ms: 1_234,
            media: Some(media.clone()),
            weight: MIN_WEIGHT,
        };
        let mut frame = encode(&entry).unwrap();
        let decoded = decode(&frame).unwrap();
        assert_eq!(decoded.key, entry.key);
        assert_eq!(decoded.generation, entry.generation);
        assert_eq!(decoded.expires_ms, entry.expires_ms);
        assert_eq!(decoded.media, Some(media));

        // Recompute the checksum so only validation of the MessagePack body
        // can reject this otherwise valid frame.
        frame.push(0xc0);
        let checksum: [u8; CHECKSUM_BYTES] = Sha256::digest(&frame[CHECKSUM_BYTES..]).into();
        frame[..CHECKSUM_BYTES].copy_from_slice(&checksum);
        assert!(decode(&frame).is_none());

        entry.media = None;
        assert_eq!(decode(&encode(&entry).unwrap()).unwrap().media, None);
    }

    #[tokio::test]
    async fn fresh_cache_reuses_persisted_upload_but_not_corrupt_record() {
        let directory = tempfile::tempdir().unwrap();
        let open = || {
            let store = Arc::new(LocalFileSystem::new_with_prefix(directory.path()).unwrap());
            UploadCache::default().with_store("test", store).unwrap()
        };
        let bot = BotId(7);
        let kind = MediaKind::Photo;
        let key = Key::cover(
            &Scope::private(bot, UserId(9)),
            Protocol::BotApi,
            &MediaSource::Bytes {
                data: Bytes::from_static(b"upload payload"),
                filename: "cover.jpg".into(),
            },
        )
        .unwrap();
        let reusable = ReusableMedia::BotApi(BotApiFile {
            bot,
            kind,
            file_id: "saved-cover".into(),
            file_unique_id: Some("cover-id".into()),
        });

        let cache = open();
        let first = cache.observe(&key, kind).await.unwrap();
        assert!(first.media().is_none());
        first.remember(kind, &reusable);
        drop(first);
        let flushed = cache.flush(&CancellationToken::new()).await;
        assert_eq!(flushed.written, 1);
        drop(cache);

        let reopened = open();
        let hit = reopened.observe(&key, kind).await.unwrap();
        assert_eq!(hit.media(), Some(&reusable));

        let path = directory.path().join(key.path("test").as_ref());
        let mut frame = tokio::fs::read(&path).await.unwrap();
        frame[0] ^= 1;
        tokio::fs::write(&path, frame).await.unwrap();
        let cold = open();
        assert!(cold.observe(&key, kind).await.unwrap().media().is_none());
        assert_eq!(cold.stats().read_failures, 1);
    }
}
