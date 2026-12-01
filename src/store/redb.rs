use std::{
    borrow::Cow,
    cmp::Ordering,
    fs::{self, OpenOptions},
    io::ErrorKind,
    ops::Bound,
    path::Path,
    sync::{Arc, Weak},
};

use ::redb::{
    AccessGuard, Cursor, Database, Key, Range, ReadOnlyTable, ReadTransaction, ReadableDatabase,
    ReadableTable, ReadableTableMetadata, TableDefinition, TableHandle, TypeName, Value,
    WriteTransaction, backends::FileBackend,
};
use async_trait::async_trait;
use smallvec::SmallVec;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tokio_util::task::AbortOnDropHandle;

use super::{
    parts::{self, Part},
    *,
};

type Definition = TableDefinition<'static, &'static str, &'static [u8]>;
type ControlBytes = &'static [u8; CONTROL_BYTES];
const CONTROL: TableDefinition<&str, ControlBytes> = TableDefinition::new("uigram_scope");
const STATE: Definition = TableDefinition::new("uigram_state");
const INBOX: Definition = TableDefinition::new("uigram_queue_scope");
const QUEUE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("uigram_queue_entry");
const HANDOFF: Definition = TableDefinition::new("uigram_handoff");
const CONTROL_KEYS: TableDefinition<ReadKey<'_>, ControlBytes> =
    TableDefinition::new("uigram_scope");
const READY_AT: TableDefinition<&str, u64> = TableDefinition::new("uigram_ready_at");
const READY_AT_KEYS: TableDefinition<ReadKey<'_>, u64> = TableDefinition::new("uigram_ready_at");
// A raw byte key gives even a truncated entry a total order. Decode the
// prefix after the B-tree lookup, where malformed entries can return errors.
const READY: TableDefinition<&[u8], ()> = TableDefinition::new("uigram_ready");

// Use redb's existing string key representation, but validate stored UTF-8
// ourselves: redb's `&str` decoder unwraps it. Only use this view for reads.
#[derive(Debug)]
struct ReadKey<'a>(&'a [u8]);

impl<'a> ReadKey<'a> {
    fn checked(self) -> Result<ScopeKeyRef<'a>, StoreError> {
        if self.0.len() > MAX_SCOPE_KEY_BYTES {
            return Err(StoreError::Corrupt(
                "stored redb scope key is too large".into(),
            ));
        }
        Ok(ScopeKeyRef::Raw(self.0))
    }
}

impl Value for ReadKey<'_> {
    type SelfType<'a>
        = ReadKey<'a>
    where
        Self: 'a;
    type AsBytes<'a>
        = &'a [u8]
    where
        Self: 'a;

    fn fixed_width() -> Option<usize> {
        <&str as Value>::fixed_width()
    }

    fn from_bytes<'a>(data: &'a [u8]) -> Self::SelfType<'a>
    where
        Self: 'a,
    {
        ReadKey(data)
    }

    fn as_bytes<'a, 'b: 'a>(value: &'a Self::SelfType<'b>) -> Self::AsBytes<'a>
    where
        Self: 'b,
    {
        value.0
    }

    fn type_name() -> TypeName {
        <&str as Value>::type_name()
    }
}

impl Key for ReadKey<'_> {
    fn compare(left: &[u8], right: &[u8]) -> Ordering {
        <&str as Key>::compare(left, right)
    }

    fn separator<'a>(left: &'a [u8], right: &'a [u8]) -> Cow<'a, [u8]> {
        <&str as Key>::separator(left, right)
    }
}

// Keep reusable buffers bounded even when an operation encounters a huge row.
const MAX_RETAINED_BUFFER_CAPACITY: usize = 1024 * 1024;
// Bounds from redb 5's Table::insert, applied before growing the buffer.
const MAX_VALUE_BYTES: usize = 3 * 1024 * 1024 * 1024;
const MAX_PAIR_BYTES: usize = MAX_VALUE_BYTES + 768 * 1024 * 1024;
// Leave space for the longest index or ordered queue key suffix.
const MAX_SCOPE_KEY_BYTES: usize = (if MAX_VALUE_BYTES < isize::MAX as usize {
    MAX_VALUE_BYTES
} else {
    isize::MAX as usize
}) - (1 + size_of::<u64>());
// Bound packed request keys and projected record bodies (including duplicate
// output slots) independently. Singletons can read any legal record.
const MAX_BATCH_BYTES: u64 = 128 * 1024 * 1024;
const CONTROL_BYTES: usize = parts::DIGEST_LEN + parts::CONTROL_FIELDS + 4 * size_of::<u32>();
const CONTROL_TAG: u8 = 4;

// Persist lengths with the CAS control so projected writes can enforce the
// aggregate limit without reading unchanged fragments.
#[derive(Clone, Copy, PartialEq, Eq)]
struct StoredControl {
    control: RecordControl,
    lengths: [usize; 3],
    queue_bytes: usize,
}

impl StoredControl {
    fn encode(self, key: &str) -> [u8; CONTROL_BYTES] {
        let mut bytes = [0; CONTROL_BYTES];
        let (check, body) = bytes.split_at_mut(parts::DIGEST_LEN);
        let (control, lengths) = body.split_at_mut(parts::CONTROL_FIELDS);
        self.control
            .encode_fields(control.try_into().expect("fixed control width"));
        let (lengths, _) = lengths.as_chunks_mut::<{ size_of::<u32>() }>();
        for (out, length) in lengths
            .iter_mut()
            .zip(self.lengths.into_iter().chain([self.queue_bytes]))
        {
            // Every fragment is bounded by MAX_VALUE_BYTES, which fits u32.
            *out = (length as u32).to_le_bytes();
        }
        check.copy_from_slice(&parts::digest(key, CONTROL_TAG, body));
        bytes
    }

    fn decode(key: &str, bytes: &[u8; CONTROL_BYTES]) -> Result<Self, StoreError> {
        let body = parts::checked_body(key, CONTROL_TAG, bytes)?;
        let (control, lengths) = body.split_at(parts::CONTROL_FIELDS);
        let (lengths, _) = lengths.as_chunks::<{ size_of::<u32>() }>();
        let queue_bytes = u32::from_le_bytes(lengths[3]) as usize;
        let lengths = std::array::from_fn(|index| u32::from_le_bytes(lengths[index]) as usize);
        let mut remaining = record_limit(key.len())
            .checked_sub(queue_bytes)
            .ok_or_else(inconsistent_parts)?;
        for length in lengths {
            if length <= parts::DIGEST_LEN {
                return Err(inconsistent_parts());
            }
            remaining = remaining
                .checked_sub(length)
                .ok_or_else(inconsistent_parts)?;
        }
        Ok(Self {
            control: RecordControl::decode_fields(
                control.try_into().expect("fixed control width"),
            )?,
            lengths,
            queue_bytes,
        })
    }

    fn projected_lengths(self) -> [usize; 3] {
        let [state, metadata, handoff] = self.lengths;
        [state, metadata + self.queue_bytes, handoff]
    }

    fn replace_lengths(
        mut self,
        lengths: [Option<usize>; 3],
        limit: usize,
    ) -> Result<Self, StoreError> {
        for (stored, length) in self.lengths.iter_mut().zip(lengths) {
            if let Some(length) = length {
                *stored = length;
            }
        }
        self.lengths
            .into_iter()
            .try_fold(limit, usize::checked_sub)
            .and_then(|remaining| remaining.checked_sub(self.queue_bytes))
            .ok_or(StoreError::RecordCapacity)?;
        Ok(self)
    }
}

pub struct RedbStore {
    db: Arc<Database>,
    writer: Arc<AsyncMutex<Vec<u8>>>,
    clock: Clock,
}

enum Fragments<'a> {
    State(&'a State, Option<&'a Partition>),
    Inbox(&'a Partition),
    Handoff(&'a Metadata, &'a Metadata),
    HandoffInstall(&'a State, Option<&'a Partition>, &'a Metadata, &'a Metadata),
}

pub(super) struct CompletionPlan {
    key: String,
    expected: StoredControl,
    next: StoredControl,
    deadline: WriteDeadline,
    head_digest: [u8; parts::DIGEST_LEN],
    inbox_digest: [u8; parts::DIGEST_LEN],
    metadata: Vec<u8>,
}

struct SnapshotRead {
    caller: Weak<()>,
    budget: StorageBudget,
    snapshot_deadline: Option<WriteDeadline>,
}

impl SnapshotRead {
    async fn run<T: Send + 'static>(
        budget: StorageBudget,
        read: impl FnOnce(&mut Self) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let caller = Arc::new(());
        let mut attempt = Self {
            caller: Arc::downgrade(&caller),
            budget,
            snapshot_deadline: None,
        };
        // Tokio can abort a queued blocking task, but not one already running.
        // Dropping the waiter lets that worker release its read snapshot.
        let result = budget
            .wait(blocking(move || {
                attempt.check()?;
                let plan = read(&mut attempt)?;
                attempt.check()?;
                Ok(plan)
            }))
            .await;
        drop(caller);
        result
    }

    fn check(&self) -> Result<(), StoreError> {
        let now = Instant::now();
        if now >= self.budget.cutoff() {
            return Err(self.budget.timeout());
        }
        if self.caller.strong_count() == 0 {
            return Err(StoreError::Unavailable(
                "redb snapshot read was cancelled".into(),
            ));
        }
        if let Some(deadline) = self.snapshot_deadline {
            deadline.check_completion_snapshot(now)?;
        }
        Ok(())
    }
}

struct WriteAttempt<'a> {
    caller: Weak<()>,
    guards: WriteGuards,
    clock: &'a Clock,
    deadline: Option<WriteDeadline>,
}

impl WriteAttempt<'_> {
    fn check_caller(&self) -> Result<(), StoreError> {
        if self.caller.strong_count() == 0 {
            return Err(Self::abandoned());
        }
        Ok(())
    }

    fn check_staging(&self) -> Result<(), StoreError> {
        self.check_caller()?;
        self.guards.check_local(self.clock, self.deadline)
    }

    fn abandoned() -> StoreError {
        StoreError::Unavailable("redb write was cancelled before commit".into())
    }
}

impl RedbStore {
    async fn write(
        &self,
        writer: OwnedMutexGuard<Vec<u8>>,
        guards: WriteGuards,
        deadline: Option<WriteDeadline>,
        stage: impl FnOnce(&WriteTransaction, &WriteAttempt<'_>, &[u8]) -> Result<bool, StoreError>
        + Send
        + 'static,
    ) -> Result<bool, StoreError> {
        let db = self.db.clone();
        let clock = self.clock.clone();
        // Only the waiting future keeps a strong reference before commit.
        // Dropping it signals a blocking worker that Tokio could not abort.
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let result = blocking(move || {
            let attempt = WriteAttempt {
                caller: worker,
                guards,
                clock: &clock,
                deadline,
            };
            attempt.check_caller()?;
            let txn = db.begin_write().map_err(db_error)?;
            let staged = attempt
                .check_caller()
                .and_then(|()| stage(&txn, &attempt, &writer));
            let commit = match staged {
                Ok(true) => {
                    // Staging may consume the remaining lease or proposal.
                    guards.check_local(&clock, deadline).and_then(|()| {
                        // Upgrading is the commit boundary: if the caller dropped
                        // first, no mutation has been published. Once authorized,
                        // the durable commit cannot safely be interrupted.
                        attempt
                            .caller
                            .upgrade()
                            .map(Some)
                            .ok_or_else(WriteAttempt::abandoned)
                    })
                }
                Ok(false) => Ok(None),
                Err(error) => Err(error),
            };
            let result = match commit {
                // Immediate durability is required before the caller advances
                // an upstream checkpoint or dispatches a durable effect.
                Ok(Some(_permit)) => txn.commit().map_err(db_error).map(|()| true),
                other => {
                    txn.abort().map_err(db_error)?;
                    other.map(|_| false)
                }
            };
            // Serialize writers through commit or rollback, not just staging.
            drop(writer);
            result
        })
        .await;
        drop(caller);
        result
    }

    pub(super) async fn prepare_completion(
        &self,
        scope: &Scope,
        fence: EventFence,
        clock: &Clock,
        budget: StorageBudget,
        retention: ReceiptRetention,
    ) -> Result<((InboxControl, u64), CompletionPlan), StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let limit = record_limit(key.len());
        let scope = scope.clone();
        let clock = clock.clone();
        let db = self.db.clone();
        // Decoding metadata and checksumming the native queue do not take
        // redb's single writer slot. The commit matches this exact snapshot.
        SnapshotRead::run(budget, move |read| {
            let read_started_ms = clock.now();
            let txn = db.begin_read().map_err(db_error)?;
            let controls = txn.open_table(CONTROL).map_err(db_error)?;
            let mut stored = load_control(&controls, &key)?.ok_or(StoreError::LeaseLost)?;
            let expected = stored;
            let (deadline, now) =
                expected
                    .control
                    .inbox
                    .completion_deadline(fence, read_started_ms, &clock)?;
            read.snapshot_deadline = Some(deadline);
            ReadReady::open(&txn)?.check(&key, expected.control.ready_at_ms())?;
            let [state, inbox_len, handoff] = stored.lengths;
            read_fragment(&txn.open_table(STATE).map_err(db_error)?, &key, Some(state))?;
            read_fragment(
                &txn.open_table(HANDOFF).map_err(db_error)?,
                &key,
                Some(handoff),
            )?;
            read.check()?;
            let inboxes = txn.open_table(INBOX).map_err(db_error)?;
            let metadata =
                read_fragment(&inboxes, &key, Some(inbox_len))?.ok_or_else(inconsistent_parts)?;
            let queue = txn.open_table(QUEUE).map_err(db_error)?;
            let original = metadata.value();
            // Keep the first two page guards alive so settlement can borrow
            // payloads without copying, even as the range advances.
            let mut scan = QueueScan::new(&queue, &key, Some(stored))?;
            let (sequence, head) = scan.next()?.ok_or_else(inconsistent_parts)?;
            let successor = scan.next()?;
            let mut rows =
                parts::CompletionRows::new(&key, &scope, original, expected.control.inbox, || {
                    read.check()
                })?;
            let inbox_digest = *original.first_chunk().expect("validated inbox digest");
            read.check()?;
            let head = head.value();
            rows.push(sequence, head, || read.check())?;
            if let Some((sequence, body)) = &successor {
                rows.push(*sequence, body.value(), || read.check())?;
            }
            while let Some((sequence, body)) = scan.next()? {
                rows.verify_follower(sequence, body.value(), || read.check())?;
            }
            scan.finish()?;
            let head_digest = *head.first_chunk().expect("validated head digest");
            stored.queue_bytes -= head.len();
            let mut metadata = Vec::new();
            let inbox = rows.finish(
                now,
                retention,
                &mut metadata,
                limit - state - handoff - stored.queue_bytes,
                || read.check(),
            )?;
            stored.lengths[1] = metadata.len();
            stored.control.inbox = inbox;
            stored.control.version = advance_version(expected.control.version)?;
            Ok((
                (inbox, now),
                CompletionPlan {
                    key,
                    expected,
                    next: stored,
                    deadline,
                    head_digest,
                    inbox_digest,
                    metadata,
                },
            ))
        })
        .await
    }

    pub(super) async fn commit_completion(
        &self,
        completion: CompletionPlan,
    ) -> Result<bool, StoreError> {
        let CompletionPlan {
            key,
            expected,
            next,
            deadline,
            head_digest,
            inbox_digest,
            metadata,
        } = completion;
        let writer = self.writer.clone().lock_owned().await;
        let deadline = Some(deadline);
        let guards = WriteGuards::for_inbox(expected.control.inbox, next.control.inbox, deadline);
        self.write(writer, guards, deadline, move |txn, attempt, _| {
            let mut controls = txn.open_table(CONTROL).map_err(db_error)?;
            if load_control(&controls, &key)? != Some(expected) {
                return Ok(false);
            }
            // Every scope mutation publishes its new control atomically.
            // The matched version still owns the queue verified by the read
            // transaction; do not walk retained rows under the writer lock.
            let [state_len, inbox_len, handoff_len] = expected.lengths;
            for (definition, len) in [(STATE, state_len), (HANDOFF, handoff_len)] {
                read_fragment(
                    &txn.open_table(definition).map_err(db_error)?,
                    &key,
                    Some(len),
                )?;
            }
            set_ready_at(
                txn,
                &key,
                expected.control.ready_at_ms(),
                next.control.ready_at_ms(),
                || attempt.check_staging(),
            )?;
            let sequence = expected
                .control
                .inbox
                .head
                .expect("validated completion")
                .sequence;
            let mut queue = txn.open_table(QUEUE).map_err(db_error)?;
            let removed = queue
                .remove(QueueKey::new(&key).entry(sequence))
                .map_err(db_error)?;
            if !removed.is_some_and(|row| {
                let body = row.value();
                body.len() == expected.queue_bytes - next.queue_bytes
                    && body.starts_with(&head_digest)
            }) {
                return Err(inconsistent_parts());
            }
            let mut inboxes = txn.open_table(INBOX).map_err(db_error)?;
            let previous = inboxes
                .insert(key.as_str(), metadata.as_slice())
                .map_err(db_error)?;
            if !previous.is_some_and(|row| {
                let body = row.value();
                body.len() == inbox_len && body.starts_with(&inbox_digest)
            }) {
                return Err(inconsistent_parts());
            }
            controls
                .insert(key.as_str(), &next.encode(&key))
                .map_err(db_error)?;
            Ok(true)
        })
        .await
    }

    async fn probe_capacity(
        &self,
        key: String,
        expected: Option<RecordControl>,
        check_ready: bool,
        handoff_witness: Result<Option<Vec<u8>>, StoreError>,
    ) -> Result<bool, StoreError> {
        // The proposal could not fit before starting a transaction. Use one
        // read snapshot to distinguish a miss from an exact (possibly corrupt)
        // row; there is no commit for a lease deadline to guard.
        let db = self.db.clone();
        blocking(move || {
            let txn = db.begin_read().map_err(db_error)?;
            let controls = txn.open_table(CONTROL).map_err(db_error)?;
            let current = load_control(&controls, &key)?;
            if current.map(|stored| stored.control) != expected {
                return Ok(false);
            }
            if let Some(bytes) = handoff_witness? {
                let current = current.ok_or_else(inconsistent_parts)?;
                let handoffs = txn.open_table(HANDOFF).map_err(db_error)?;
                check_handoff_witness(&handoffs, &key, current.lengths[2], &bytes)?;
            }
            check_fragment_lengths(&key, current, |part| txn.open_table(part).map_err(db_error))?;
            verify_queue(
                &txn.open_table(QUEUE).map_err(db_error)?,
                &key,
                current,
                |_, _| Ok(()),
            )?;
            if check_ready {
                ReadReady::open(&txn)?
                    .check(&key, expected.and_then(|control| control.ready_at_ms()))?;
            }
            Err(StoreError::RecordCapacity)
        })
        .await
    }

    async fn compare_exchange_fragments(
        &self,
        key: String,
        expected: RecordControl,
        next: RecordControl,
        fragments: Fragments<'_>,
        deadline: Option<WriteDeadline>,
        limit: usize,
    ) -> Result<bool, StoreError> {
        let mut writer = self.writer.clone().lock_owned().await;
        writer.clear();
        let (state, inbox, handoff, prior_handoff, guards) = match fragments {
            Fragments::State(state, inbox) => (
                Some(state),
                inbox,
                None,
                None,
                WriteGuards::for_state(expected, next, deadline),
            ),
            Fragments::Inbox(inbox) => (
                None,
                Some(inbox),
                None,
                None,
                WriteGuards::for_inbox(expected.inbox, next.inbox, deadline),
            ),
            Fragments::Handoff(prior, handoff) => (
                None,
                None,
                Some(handoff),
                Some(prior),
                WriteGuards::for_full(Some(expected), next, deadline),
            ),
            Fragments::HandoffInstall(state, inbox, prior, handoff) => (
                Some(state),
                inbox,
                Some(handoff),
                Some(prior),
                WriteGuards::for_full(Some(expected), next, deadline),
            ),
        };
        let tracks_ready = inbox.is_some() || handoff.is_some();
        // The witness describes the previous row, not the proposed record.
        let witness = if let Some(prior) = prior_handoff {
            let mut bytes = Vec::new();
            match parts::encode(&key, Part::Handoff, prior, &mut bytes, limit) {
                Ok(()) => Some(bytes),
                Err(StoreError::RecordCapacity) => {
                    drop(writer);
                    drop(bytes);
                    return self
                        .probe_capacity(
                            key,
                            Some(expected),
                            tracks_ready,
                            Err(handoff_snapshot_error()),
                        )
                        .await;
                }
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        let encoded = (|| {
            if let Some(state) = state {
                parts::encode(&key, Part::State, state, &mut writer, limit)?;
            }
            let inbox_start = writer.len();
            if let Some(inbox) = inbox {
                parts::encode_inbox_metadata(&key, inbox, &mut writer, limit - inbox_start)?;
            }
            let handoff_start = writer.len();
            if let Some(handoff) = handoff {
                parts::encode(
                    &key,
                    Part::Handoff,
                    handoff,
                    &mut writer,
                    limit - handoff_start,
                )?;
            }
            Ok::<_, StoreError>([
                state.map(|_| 0..inbox_start),
                inbox.map(|_| inbox_start..handoff_start),
                handoff.map(|_| handoff_start..writer.len()),
            ])
        })();
        let oversized = (writer.capacity() > MAX_RETAINED_BUFFER_CAPACITY)
            .then(|| std::mem::take(&mut *writer));
        let ranges = match encoded {
            Ok(ranges) => ranges,
            Err(error) => {
                writer.clear();
                drop(writer);
                drop(oversized);
                return match error {
                    StoreError::RecordCapacity => {
                        self.probe_capacity(key, Some(expected), tracks_ready, Ok(witness))
                            .await
                    }
                    error => Err(error),
                };
            }
        };
        let queue = inbox.map(|inbox| inbox.queue.clone());
        self.write(writer, guards, deadline, move |txn, attempt, buffer| {
            let bytes = oversized.as_deref().unwrap_or(buffer);
            let mut control = txn.open_table(CONTROL).map_err(db_error)?;
            let Some(current) =
                load_control(&control, &key)?.filter(|stored| stored.control == expected)
            else {
                // A stale CAS must not evaluate the matched row's guards.
                return Ok(false);
            };
            if let Some(witness) = &witness {
                let handoffs = txn.open_table(HANDOFF).map_err(db_error)?;
                check_handoff_witness(&handoffs, &key, current.lengths[2], witness)?;
            }
            let fragments = ranges.map(|range| range.map(|range| &bytes[range]));
            let lengths = fragments.map(|part| part.map(<[u8]>::len));
            let replacement = (|| {
                let mut proposed = current;
                if queue.is_some() {
                    proposed.queue_bytes = 0;
                }
                let mut stored = proposed.replace_lengths(lengths, limit)?;
                if let Some(queue) = &queue {
                    let budget = limit - stored.lengths.into_iter().sum::<usize>();
                    stored.queue_bytes = write_queue(txn, &key, Some(current), queue, budget)?;
                }
                Ok(stored)
            })();
            let mut stored = match replacement {
                Ok(stored) => stored,
                Err(error @ StoreError::RecordCapacity) => {
                    check_fragment_lengths(&key, Some(current), |part| {
                        txn.open_table(part).map_err(db_error)
                    })?;
                    if tracks_ready {
                        let previous = expected.ready_at_ms();
                        set_ready_at(txn, &key, previous, previous, || Ok(()))?;
                    }
                    return Err(error);
                }
                Err(error) => return Err(error),
            };
            // Retained fragments must still exist at their recorded size.
            // Check lengths without decoding or rewriting the retained bodies.
            for (index, definition) in [STATE, INBOX, HANDOFF].into_iter().enumerate() {
                if lengths[index].is_none() {
                    let table = txn.open_table(definition).map_err(db_error)?;
                    read_fragment(&table, &key, Some(current.lengths[index]))?;
                }
            }
            stored.control = next;
            let control_bytes = stored.encode(&key);
            if tracks_ready {
                set_ready_at(
                    txn,
                    &key,
                    expected.ready_at_ms(),
                    next.ready_at_ms(),
                    || attempt.check_staging(),
                )?;
            } else {
                attempt.check_staging()?;
            }
            for (index, (definition, part)) in [STATE, INBOX, HANDOFF]
                .into_iter()
                .zip(fragments)
                .enumerate()
            {
                if let Some(part) = part {
                    let mut table = txn.open_table(definition).map_err(db_error)?;
                    let previous = table
                        .insert(key.as_str(), part)
                        .map_err(db_error)?
                        .ok_or_else(inconsistent_parts)?;
                    if previous.value().len() != current.lengths[index] {
                        return Err(inconsistent_parts());
                    }
                }
            }
            control
                .insert(key.as_str(), &control_bytes)
                .map_err(db_error)?;
            Ok(true)
        })
        .await
    }
}

fn unavailable(error: impl std::fmt::Display) -> StoreError {
    StoreError::Unavailable(error.to_string())
}

fn io_error(error: std::io::Error) -> StoreError {
    match error.kind() {
        ErrorKind::InvalidData | ErrorKind::UnexpectedEof => {
            StoreError::Corrupt("invalid redb database data".into())
        }
        ErrorKind::InvalidInput => StoreError::Invalid("invalid redb database path".into()),
        ErrorKind::PermissionDenied => StoreError::Invalid("redb permission denied".into()),
        ErrorKind::FileTooLarge | ErrorKind::StorageFull | ErrorKind::QuotaExceeded => {
            StoreError::Capacity
        }
        _ => unavailable(error),
    }
}

fn record_limit(key_len: usize) -> usize {
    MAX_VALUE_BYTES.min(MAX_PAIR_BYTES - key_len)
}

fn table_length_error() -> StoreError {
    StoreError::Corrupt("inconsistent redb record table length".into())
}

fn db_error(error: impl Into<::redb::Error>) -> StoreError {
    use ::redb::Error;

    match error.into() {
        Error::Corrupted(_) => StoreError::Corrupt("redb database is corrupted".into()),
        Error::Io(error) => io_error(error),
        Error::TableDoesNotExist(_) => {
            StoreError::Corrupt("existing redb database has no record table".into())
        }
        Error::TableTypeMismatch(_)
        | Error::TypeDefinitionChanged(_)
        | Error::TableIsMultimap(_) => StoreError::Corrupt("incompatible redb record table".into()),
        Error::UpgradeRequired(_) => {
            StoreError::Invalid("redb database format requires an upgrade".into())
        }
        Error::LockProtocolMismatch => {
            StoreError::Invalid("redb database lock protocol is incompatible".into())
        }
        Error::RepairAborted => StoreError::Invalid("redb database requires recovery".into()),
        Error::PreviousIo | Error::DatabaseClosed | Error::LockPoisoned(_) => {
            StoreError::Invalid("redb database must be reopened".into())
        }
        Error::ValueTooLarge(_) => {
            StoreError::Invalid("redb entry exceeds the storage limit".into())
        }
        error => unavailable(error),
    }
}

impl RedbStore {
    /// Create a store at a missing path or reopen an existing Uigram database.
    ///
    /// Existing files are never initialized as fresh stores or chmodded.
    /// New files are private to the owner on Unix. This may perform filesystem
    /// IO; call before entering latency-sensitive work. Use a trusted parent
    /// directory, as an existing database is reopened by path.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(path);
        let db = match file {
            Ok(file) => {
                let db = Database::builder()
                    .create_with_backend(FileBackend::new(file))
                    .map_err(db_error)?;
                let txn = db.begin_write().map_err(db_error)?;
                drop(txn.open_table(CONTROL).map_err(db_error)?);
                for table in [STATE, INBOX, HANDOFF] {
                    drop(txn.open_table(table).map_err(db_error)?);
                }
                drop(txn.open_table(QUEUE).map_err(db_error)?);
                drop(txn.open_table(READY_AT).map_err(db_error)?);
                drop(txn.open_table(READY).map_err(db_error)?);
                txn.commit().map_err(db_error)?;
                db
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                if !fs::metadata(path).map_err(io_error)?.is_file() {
                    return Err(StoreError::Invalid(
                        "redb store path does not refer to a regular file".into(),
                    ));
                }
                let db = Database::open(path).map_err(db_error)?;
                validate_existing(&db)?;
                db
            }
            Err(error) => return Err(io_error(error)),
        };
        Ok(Self {
            db: Arc::new(db),
            writer: Arc::new(AsyncMutex::new(Vec::new())),
            clock: Clock::new(),
        })
    }
}

fn validate_existing(db: &Database) -> Result<(), StoreError> {
    let txn = db.begin_read().map_err(db_error)?;
    visit_record_rows(&txn, false, |_, _| Ok(()))
}

pub(crate) fn visit_existing_records<E: From<StoreError>>(
    path: &Path,
    mut visit: impl FnMut(&str, &Record) -> Result<(), E>,
) -> Result<(), E> {
    // Pass redb the validated open descriptor, not a path it would reopen.
    let (file, _) = crate::local_file::open_regular_blocking(path).map_err(io_error)?;
    let db = Database::builder()
        // A one-pass inspection needs a small page working set, not redb's
        // 1 GiB default for long-lived database handles.
        .set_cache_size(4 * 1024 * 1024)
        .open_read_only_with_backend(FileBackend::new(file))
        .map_err(db_error)?;
    let txn = db.begin_read().map_err(db_error)?;
    visit_record_rows(&txn, true, |key, record| visit(key, &record))?;
    txn.close().map_err(db_error)?;
    db.close().map_err(db_error)?;
    Ok(())
}

fn visit_record_rows<E: From<StoreError>>(
    txn: &ReadTransaction,
    decode_all: bool,
    mut visit: impl FnMut(&str, Record) -> Result<(), E>,
) -> Result<(), E> {
    const START: Bound<ReadKey<'static>> = Bound::Unbounded;
    // Use the same byte view as the control table. Invalid fragment keys
    // must fail the join instead of reaching redb's UTF-8 decoder.
    let open_fragment = |definition: Definition| {
        txn.open_table(TableDefinition::<ReadKey<'static>, &[u8]>::new(
            definition.name(),
        ))
        .map_err(db_error)
    };
    let [state, inbox, handoff] = &[
        open_fragment(STATE)?,
        open_fragment(INBOX)?,
        open_fragment(HANDOFF)?,
    ];
    let records = txn.open_table(CONTROL_KEYS).map_err(db_error)?;
    let queue = txn.open_table(QUEUE).map_err(db_error)?;
    let mut entries = QueueWalk::new(&queue)?;
    let mut remaining = records.len().map_err(db_error)?;
    for table in [state, inbox, handoff] {
        if table.len().map_err(db_error)? != remaining {
            return Err(table_length_error().into());
        }
    }
    let mut ready = ReadReady::open(txn)?;
    let mut remaining_ready = ready.checked_len(remaining)?;
    if txn.list_tables().map_err(db_error)?.count() != 7
        || txn
            .list_multimap_tables()
            .map_err(db_error)?
            .next()
            .is_some()
    {
        return Err(StoreError::Corrupt("unexpected table in redb record database".into()).into());
    }

    // The root records its row count. Check it and the key order during the
    // same pass: valid record bytes alone cannot detect missing or misordered
    // rows in the tree. Retain the previous key guard rather than copying it.
    let mut previous: Option<AccessGuard<'_, ReadKey<'static>>> = None;
    let mut cursor = records.lower_bound(START).map_err(db_error)?;
    let mut indexed = ready.by_scope.lower_bound(START).map_err(db_error)?;
    let mut deadlines = DeadlineWalk::new(&ready.by_deadline, remaining_ready)?;
    let mut state = state.lower_bound(START).map_err(db_error)?;
    let mut inbox = inbox.lower_bound(START).map_err(db_error)?;
    let mut handoff = handoff.lower_bound(START).map_err(db_error)?;
    let mut sampled = false;
    while let Some((key_guard, bytes)) = cursor.next().map_err(db_error)? {
        remaining = remaining.checked_sub(1).ok_or_else(table_length_error)?;
        let key = key_guard.value().checked()?.as_str()?;
        if previous
            .take()
            .is_some_and(|previous| previous.value().0 >= key.as_bytes())
        {
            return Err(StoreError::Corrupt(
                "redb record table keys are not strictly increasing".into(),
            )
            .into());
        }
        let stored = StoredControl::decode(key, bytes.value())?;
        // The by-scope index has the same key order as the control table.
        // Walk them together instead of seeking for every ready scope.
        if let Some(at_ms) = stored.control.ready_at_ms() {
            remaining_ready = remaining_ready
                .checked_sub(1)
                .ok_or_else(table_length_error)?;
            let (indexed_key, deadline) = indexed
                .next()
                .map_err(db_error)?
                .ok_or_else(inconsistent_parts)?;
            if indexed_key.value().0 != key.as_bytes() || deadline.value() != at_ms {
                return Err(inconsistent_parts().into());
            }
            if !deadlines.matches_scope(key.as_bytes(), at_ms)? {
                check_deadline(&ready.by_deadline, &mut ready.member, at_ms, key.as_bytes())?;
            }
        }
        // The fragments have the same order, including idle scopes. A count
        // alone cannot distinguish a missing fragment from an orphan row.
        let [state_len, inbox_len, handoff_len] = stored.lengths;
        let fragments = [
            next_fragment(&mut state, key.as_bytes(), state_len)?,
            next_fragment(&mut inbox, key.as_bytes(), inbox_len)?,
            next_fragment(&mut handoff, key.as_bytes(), handoff_len)?,
        ];
        if decode_all || !sampled {
            let [state, metadata, handoff] = fragments.each_ref().map(AccessGuard::value);
            let scope = decode_scope_key(key)?;
            let mut inbox = parts::InboxRows::new(key, &scope, metadata, stored.control.inbox)?;
            entries.visit_scope(key.as_bytes(), stored, |sequence, value| {
                inbox.push(sequence, value)
            })?;
            let record = stored.control.restore(
                &scope,
                parts::decode(key, Part::State, state)?,
                inbox.finish()?,
                parts::decode(key, Part::Handoff, handoff)?,
            )?;
            visit(key, record)?;
            sampled = true;
        } else {
            validate_stored_scope_key(key)?;
            entries.visit_scope(key.as_bytes(), stored, |_, _| Ok(()))?;
        }
        previous = Some(key_guard);
    }
    if remaining != 0 || remaining_ready != 0 || indexed.next().map_err(db_error)?.is_some() {
        return Err(table_length_error().into());
    }
    entries.finish()?;
    deadlines.finish()?;
    for fragments in [&mut state, &mut inbox, &mut handoff] {
        if fragments.next().map_err(db_error)?.is_some() {
            return Err(table_length_error().into());
        }
    }
    Ok(())
}

// Prove that the deadline tree contains every expected member and has the
// same number of distinct rows. The scope walk is increasing, so a pending
// member with a greater scope key can still save a later point lookup.
struct DeadlineWalk<'a> {
    cursor: Cursor<'a, &'static [u8], ()>,
    pending: Option<(AccessGuard<'a, &'static [u8]>, u64)>,
    remaining: u64,
}

impl<'a> DeadlineWalk<'a> {
    fn new(
        table: &'a ReadOnlyTable<&'static [u8], ()>,
        remaining: u64,
    ) -> Result<Self, StoreError> {
        let mut walk = Self {
            cursor: table
                .lower_bound(Bound::<&[u8]>::Unbounded)
                .map_err(db_error)?,
            pending: None,
            remaining,
        };
        walk.advance()?;
        Ok(walk)
    }

    fn advance(&mut self) -> Result<(), StoreError> {
        let Some((next, _)) = self.cursor.next().map_err(db_error)? else {
            if self.remaining != 0 {
                return Err(table_length_error());
            }
            self.pending = None;
            return Ok(());
        };
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or_else(table_length_error)?;
        let packed = next.value();
        if self
            .pending
            .as_ref()
            .is_some_and(|(previous, _)| previous.value() >= packed)
        {
            return Err(StoreError::Corrupt(
                "redb ready index keys are not strictly increasing".into(),
            ));
        }
        let (at_ms, _) = read_ready_member(packed)?;
        self.pending = Some((next, at_ms));
        Ok(())
    }

    fn matches_scope(&mut self, key: &[u8], expected_at: u64) -> Result<bool, StoreError> {
        while let Some((member, at_ms)) = &self.pending {
            // advance() already checked the prefix and the presence of a key.
            match member.value()[DEADLINE_BYTES..].cmp(key) {
                Ordering::Less => self.advance()?,
                Ordering::Greater => return Ok(false),
                Ordering::Equal => {
                    if *at_ms != expected_at {
                        return Err(inconsistent_parts());
                    }
                    self.advance()?;
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    fn finish(mut self) -> Result<(), StoreError> {
        while self.pending.is_some() {
            self.advance()?;
        }
        Ok(())
    }
}

fn next_fragment<'a>(
    cursor: &mut Cursor<'a, ReadKey<'static>, &'static [u8]>,
    expected_key: &[u8],
    expected_len: usize,
) -> Result<AccessGuard<'a, &'static [u8]>, StoreError> {
    let (key, fragment) = cursor
        .next()
        .map_err(db_error)?
        .ok_or_else(inconsistent_parts)?;
    if key.value().0 != expected_key || fragment.value().len() != expected_len {
        return Err(inconsistent_parts());
    }
    Ok(fragment)
}

struct ReadParts {
    state: ReadOnlyTable<&'static str, &'static [u8]>,
    inbox: ReadOnlyTable<&'static str, &'static [u8]>,
    queue: QueueTable,
    handoff: ReadOnlyTable<&'static str, &'static [u8]>,
    ready: ReadReady,
}

struct ReadReady {
    by_scope: ReadOnlyTable<ReadKey<'static>, u64>,
    by_deadline: ReadOnlyTable<&'static [u8], ()>,
    member: ReadyMember,
}

impl ReadReady {
    fn open(txn: &ReadTransaction) -> Result<Self, StoreError> {
        Ok(Self {
            by_scope: txn.open_table(READY_AT_KEYS).map_err(db_error)?,
            by_deadline: txn.open_table(READY).map_err(db_error)?,
            member: ReadyMember::new(),
        })
    }

    fn checked_len(&self, scope_count: u64) -> Result<u64, StoreError> {
        // redb keeps row counts in the tree roots. No rows are read here.
        let count = self.by_scope.len().map_err(db_error)?;
        if count > scope_count || self.by_deadline.len().map_err(db_error)? != count {
            return Err(table_length_error());
        }
        Ok(count)
    }

    fn check_scope(&self, key: &str, expected: Option<u64>) -> Result<(), StoreError> {
        if self
            .by_scope
            .get(ReadKey(key.as_bytes()))
            .map_err(db_error)?
            .map(|row| row.value())
            != expected
        {
            return Err(inconsistent_parts());
        }
        Ok(())
    }

    fn check(&mut self, key: &str, expected: Option<u64>) -> Result<(), StoreError> {
        self.check_scope(key, expected)?;
        if let Some(at_ms) = expected {
            check_deadline(&self.by_deadline, &mut self.member, at_ms, key.as_bytes())?;
        }
        Ok(())
    }
}

type ReadyMember = SmallVec<[u8; 128]>;

fn check_deadline(
    table: &ReadOnlyTable<&'static [u8], ()>,
    scratch: &mut ReadyMember,
    at_ms: u64,
    scope: &[u8],
) -> Result<(), StoreError> {
    let len = DEADLINE_BYTES + scope.len();
    let temporary;
    let member = if len > MAX_RETAINED_BUFFER_CAPACITY {
        temporary = ready_member(at_ms, scope);
        temporary.as_slice()
    } else {
        scratch.clear();
        if scratch.spilled() {
            scratch.reserve(len);
        } else {
            scratch.reserve_exact(len);
        }
        append_ready_member(scratch, at_ms, scope);
        scratch.as_slice()
    };
    if table.get(member).map_err(db_error)?.is_none() {
        return Err(inconsistent_parts());
    }
    Ok(())
}

fn ready_member(at_ms: u64, scope: &[u8]) -> ReadyMember {
    let mut key = ReadyMember::with_capacity(DEADLINE_BYTES + scope.len());
    append_ready_member(&mut key, at_ms, scope);
    key
}

fn append_ready_member(key: &mut ReadyMember, at_ms: u64, scope: &[u8]) {
    key.extend_from_slice(&at_ms.to_be_bytes());
    key.extend_from_slice(scope);
}

fn read_ready_member(member: &[u8]) -> Result<(u64, &[u8]), StoreError> {
    let (at_ms, scope) = split_ready_member(member)
        .ok_or_else(|| StoreError::Corrupt("truncated redb ready index deadline".into()))?;
    if scope.is_empty() {
        return Err(StoreError::Corrupt(
            "redb ready index member has no scope key".into(),
        ));
    }
    Ok((at_ms, scope))
}

fn inconsistent_parts() -> StoreError {
    StoreError::Corrupt("incomplete redb scope fragments".into())
}

fn read_fragment<'a>(
    table: &'a impl ReadableTable<&'static str, &'static [u8]>,
    key: &str,
    expected_len: Option<usize>,
) -> Result<Option<AccessGuard<'a, &'static [u8]>>, StoreError> {
    let fragment = table.get(key).map_err(db_error)?;
    if fragment.as_ref().map(|guard| guard.value().len()) != expected_len {
        return Err(inconsistent_parts());
    }
    Ok(fragment)
}

fn check_handoff_witness(
    handoffs: &impl ReadableTable<&'static str, &'static [u8]>,
    key: &str,
    len: usize,
    witness: &[u8],
) -> Result<(), StoreError> {
    if !read_fragment(handoffs, key, Some(len))?.is_some_and(|row| row.value() == witness) {
        return Err(handoff_snapshot_error());
    }
    Ok(())
}

fn read_state(
    states: &ReadOnlyTable<&'static str, &'static [u8]>,
    key: &str,
    stored: Option<StoredControl>,
) -> Result<Option<StateRow>, StoreError> {
    let state = read_fragment(states, key, stored.map(|row| row.lengths[0]))?;
    if let (Some(stored), Some(state)) = (stored, state) {
        Ok(Some(stored.control.restore_state(parts::decode(
            key,
            Part::State,
            state.value(),
        )?)?))
    } else {
        Ok(None)
    }
}

fn check_fragment_lengths<T: ReadableTable<&'static str, &'static [u8]>>(
    key: &str,
    current: Option<StoredControl>,
    mut open: impl FnMut(Definition) -> Result<T, StoreError>,
) -> Result<(), StoreError> {
    for (index, part) in [STATE, INBOX, HANDOFF].into_iter().enumerate() {
        read_fragment(
            &open(part)?,
            key,
            current.map(|stored| stored.lengths[index]),
        )?;
    }
    Ok(())
}

type QueueTable = ReadOnlyTable<&'static [u8], &'static [u8]>;

type QueueGuard<'a> = AccessGuard<'a, &'static [u8]>;

/// Join the ordered queue table to the scope walk in linear time. Idle
/// scopes require no B-tree probes, and even unclaimed orphan keys are seen.
struct QueueWalk<'a> {
    cursor: Cursor<'a, &'static [u8], &'static [u8]>,
    pending: Option<(QueueGuard<'a>, QueueGuard<'a>)>,
    remaining: u64,
}

impl<'a> QueueWalk<'a> {
    fn new(queue: &'a QueueTable) -> Result<Self, StoreError> {
        let mut cursor = queue
            .lower_bound(Bound::<&[u8]>::Unbounded)
            .map_err(db_error)?;
        let pending = cursor.next().map_err(db_error)?;
        let remaining = queue.len().map_err(db_error)?;
        Ok(Self {
            cursor,
            pending,
            remaining,
        })
    }

    fn visit_scope(
        &mut self,
        scope: &[u8],
        stored: StoredControl,
        mut visit: impl FnMut(u64, &[u8]) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let mut shape = QueueShape::new(Some(stored));
        while let Some((key, body)) = &self.pending {
            let (owner, sequence) = key
                .value()
                .split_last_chunk::<9>()
                .ok_or_else(inconsistent_parts)?;
            let (separator, sequence) = sequence.split_first().expect("key suffix width");
            if *separator != 0 {
                return Err(inconsistent_parts());
            }
            match owner.cmp(scope) {
                Ordering::Less => return Err(inconsistent_parts()),
                Ordering::Greater => break,
                Ordering::Equal => {
                    let sequence = u64::from_be_bytes(sequence.try_into().expect("sequence width"));
                    let bytes = body.value();
                    shape.push(sequence, bytes.len())?;
                    visit(sequence, bytes)?;
                    self.remaining = self
                        .remaining
                        .checked_sub(1)
                        .ok_or_else(table_length_error)?;
                    self.pending = self.cursor.next().map_err(db_error)?;
                }
            }
        }
        shape.finish()
    }

    fn finish(self) -> Result<(), StoreError> {
        if self.remaining != 0 || self.pending.is_some() {
            return Err(table_length_error());
        }
        Ok(())
    }
}

/// Raw keys preserve unsigned FIFO order and let malformed keys fail
/// validation instead of panicking in a table's key decoder.
struct QueueKey {
    lower: SmallVec<[u8; 128]>,
    upper: SmallVec<[u8; 128]>,
}

impl QueueKey {
    fn new(scope: &str) -> Self {
        let mut lower = SmallVec::with_capacity(scope.len() + 1 + size_of::<u64>());
        lower.extend_from_slice(scope.as_bytes());
        lower.push(0);
        let mut upper = lower.clone();
        upper[scope.len()] = 1;
        Self { lower, upper }
    }

    fn bounds(&self) -> std::ops::Range<&[u8]> {
        let prefix = self.upper.len();
        &self.lower[..prefix]..self.upper.as_slice()
    }

    fn sequence(&self, key: &[u8]) -> Result<u64, StoreError> {
        let bytes = key
            .strip_prefix(self.bounds().start)
            .ok_or_else(inconsistent_parts)?;
        Ok(u64::from_be_bytes(
            bytes.try_into().map_err(|_| inconsistent_parts())?,
        ))
    }

    fn entry(&mut self, sequence: u64) -> &[u8] {
        self.lower.truncate(self.upper.len());
        self.lower.extend_from_slice(&sequence.to_be_bytes());
        &self.lower
    }
}

struct QueueShape {
    remaining: usize,
    head: Option<u64>,
    last: Option<u64>,
}

impl QueueShape {
    fn new(stored: Option<StoredControl>) -> Self {
        Self {
            remaining: stored.map_or(0, |row| row.queue_bytes),
            head: stored
                .and_then(|row| row.control.inbox.head)
                .map(|head| head.sequence),
            last: None,
        }
    }

    fn push(&mut self, sequence: u64, bytes: usize) -> Result<(), StoreError> {
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or_else(inconsistent_parts)?;
        if bytes <= parts::DIGEST_LEN
            || match self.last {
                Some(last) => sequence <= last,
                None => self.head != Some(sequence),
            }
        {
            return Err(inconsistent_parts());
        }
        self.last = Some(sequence);
        Ok(())
    }

    fn finish(self) -> Result<(), StoreError> {
        if self.remaining != 0 || self.last.is_some() != self.head.is_some() {
            return Err(inconsistent_parts());
        }
        Ok(())
    }
}

/// Walk one scope's rows while checking the key order and tracked byte count.
struct QueueScan<'a> {
    rows: Range<'a, &'static [u8], &'static [u8]>,
    key: QueueKey,
    shape: QueueShape,
}

impl<'a> QueueScan<'a> {
    fn new(
        queue: &'a impl ReadableTable<&'static [u8], &'static [u8]>,
        key: &str,
        stored: Option<StoredControl>,
    ) -> Result<Self, StoreError> {
        let key = QueueKey::new(key);
        let rows = queue.range(key.bounds()).map_err(db_error)?;
        Ok(Self {
            rows,
            key,
            shape: QueueShape::new(stored),
        })
    }

    fn next(&mut self) -> Result<Option<(u64, QueueGuard<'a>)>, StoreError> {
        let Some((id, body)) = self.rows.next().transpose().map_err(db_error)? else {
            return Ok(None);
        };
        let sequence = self.key.sequence(id.value())?;
        self.shape.push(sequence, body.value().len())?;
        Ok(Some((sequence, body)))
    }

    fn finish(self) -> Result<(), StoreError> {
        self.shape.finish()
    }
}

fn verify_queue(
    queue: &impl ReadableTable<&'static [u8], &'static [u8]>,
    key: &str,
    stored: Option<StoredControl>,
    mut visit: impl FnMut(u64, &[u8]) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let mut scan = QueueScan::new(queue, key, stored)?;
    while let Some((sequence, body)) = scan.next()? {
        visit(sequence, body.value())?;
    }
    scan.finish()
}

fn restore_inbox<'a>(
    queue: &QueueTable,
    key: &'a str,
    scope: &'a Scope,
    stored: StoredControl,
    metadata: &[u8],
) -> Result<parts::DecodedInbox<'a>, StoreError> {
    let mut inbox = parts::InboxRows::new(key, scope, metadata, stored.control.inbox)?;
    verify_queue(queue, key, Some(stored), |sequence, body| {
        inbox.push(sequence, body)
    })?;
    inbox.finish()
}

fn write_queue(
    txn: &WriteTransaction,
    key: &str,
    current: Option<StoredControl>,
    next: &std::collections::VecDeque<Entry>,
    limit: usize,
) -> Result<usize, StoreError> {
    let mut table = txn.open_table(QUEUE).map_err(db_error)?;
    let mut removals = SmallVec::<[u64; 1]>::new();
    let mut changes = SmallVec::<[(&Entry, bool); 1]>::new();
    let mut next = next.iter().peekable();
    let mut remaining = limit;
    let mut fits = true;
    verify_queue(&table, key, current, |sequence, old| {
        while let Some(entry) = next.next_if(|entry| entry.sequence < sequence) {
            changes.push((entry, false));
        }
        if let Some(entry) = next.next_if(|entry| entry.sequence == sequence) {
            if parts::queue_entry_witness(entry)
                .is_some_and(|(size, checksum)| size == old.len() && old.starts_with(checksum))
            {
                if let Some(bytes) = remaining.checked_sub(old.len()) {
                    remaining = bytes;
                } else {
                    fits = false;
                }
            } else {
                changes.push((entry, true));
            }
        } else {
            removals.push(sequence);
        }
        Ok(())
    })?;
    if !fits {
        return Err(StoreError::RecordCapacity);
    }

    let mut row = QueueKey::new(key);
    for sequence in removals {
        table.remove(row.entry(sequence)).map_err(db_error)?;
    }
    let mut bytes = Vec::new();
    for (entry, existing) in changes.into_iter().chain(next.map(|entry| (entry, false))) {
        bytes.clear();
        parts::encode_queue_entry(key, entry, &mut bytes, remaining)?;
        remaining -= bytes.len();
        let id = row.entry(entry.sequence);
        let unchanged = existing
            && table
                .get(id)
                .map_err(db_error)?
                .is_some_and(|old| old.value() == bytes);
        if !unchanged {
            table.insert(id, bytes.as_slice()).map_err(db_error)?;
        }
    }
    Ok(limit - remaining)
}

impl ReadParts {
    fn open(txn: &ReadTransaction) -> Result<Self, StoreError> {
        Ok(Self {
            state: txn.open_table(STATE).map_err(db_error)?,
            inbox: txn.open_table(INBOX).map_err(db_error)?,
            queue: txn.open_table(QUEUE).map_err(db_error)?,
            handoff: txn.open_table(HANDOFF).map_err(db_error)?,
            ready: ReadReady::open(txn)?,
        })
    }

    fn restore(
        &self,
        scope: &Scope,
        key: &str,
        stored: StoredControl,
    ) -> Result<Record, StoreError> {
        let [state_len, inbox_len, handoff_len] = stored.lengths;
        let state =
            read_fragment(&self.state, key, Some(state_len))?.ok_or_else(inconsistent_parts)?;
        let inbox =
            read_fragment(&self.inbox, key, Some(inbox_len))?.ok_or_else(inconsistent_parts)?;
        let handoff =
            read_fragment(&self.handoff, key, Some(handoff_len))?.ok_or_else(inconsistent_parts)?;
        restore_record(
            scope,
            key,
            stored,
            [state.value(), inbox.value(), handoff.value()],
            &self.queue,
        )
    }

    fn load(
        &mut self,
        stored: Option<StoredControl>,
        scope: &Scope,
        key: &str,
    ) -> Result<Option<Record>, StoreError> {
        self.ready
            .check(key, stored.and_then(|row| row.control.ready_at_ms()))?;
        match stored {
            Some(control) => Ok(Some(self.restore(scope, key, control)?)),
            None => {
                for table in [&self.state, &self.inbox, &self.handoff] {
                    if table.get(key).map_err(db_error)?.is_some() {
                        return Err(inconsistent_parts());
                    }
                }
                verify_queue(&self.queue, key, None, |_, _| Ok(()))?;
                Ok(None)
            }
        }
    }
}

fn restore_record(
    scope: &Scope,
    key: &str,
    stored: StoredControl,
    [state, inbox, handoff]: [&[u8]; 3],
    queue: &QueueTable,
) -> Result<Record, StoreError> {
    stored.control.restore(
        scope,
        parts::decode(key, Part::State, state)?,
        restore_inbox(queue, key, scope, stored, inbox)?,
        parts::decode(key, Part::Handoff, handoff)?,
    )
}

fn state_bytes([state, _, _]: [usize; 3]) -> usize {
    state
}

fn inbox_bytes([_, inbox, _]: [usize; 3]) -> usize {
    inbox
}

fn batch_controls(
    txn: &ReadTransaction,
    keys: &BatchKeys,
    count_bytes: impl Fn([usize; 3]) -> usize,
    limit: u64,
) -> Result<[Option<StoredControl>; MAX_LOAD_BATCH], StoreError> {
    let table = txn.open_table(CONTROL).map_err(db_error)?;
    let mut controls = [None; MAX_LOAD_BATCH];
    let mut bytes = 0;
    for group in keys.groups() {
        let stored = load_control(&table, group.key)?;
        if keys.len > 1
            && let Some(stored) = stored
        {
            let slots = u64::from(group.duplicates.count_ones() + 1);
            // StoredControl bounds a row's fragments; at most MAX_LOAD_BATCH
            // slots contribute, including duplicates.
            bytes += slots * count_bytes(stored.projected_lengths()) as u64;
        }
        controls[group.index] = stored;
    }
    if bytes > limit {
        let mut ready = ReadReady::open(txn)?;
        for group in keys.groups() {
            ready.check(
                group.key,
                controls[group.index].and_then(|row| row.control.ready_at_ms()),
            )?;
        }
        return Err(StoreError::BatchCapacity);
    }
    Ok(controls)
}

fn batch_states(
    txn: &ReadTransaction,
    keys: &BatchKeys,
    limit: u64,
) -> Result<Vec<Option<StateRow>>, StoreError> {
    let controls = batch_controls(txn, keys, state_bytes, limit)?;
    let mut rows = keys.empty_records();
    let states = txn.open_table(STATE).map_err(db_error)?;
    let mut ready = ReadReady::open(txn)?;
    for group in keys.groups() {
        let stored = controls[group.index];
        ready.check(group.key, stored.and_then(|row| row.control.ready_at_ms()))?;
        rows[group.index] = read_state(&states, group.key, stored)?;
    }
    Ok(rows)
}

fn set_ready_at(
    txn: &WriteTransaction,
    key: &str,
    previous: Option<u64>,
    ready_at: Option<u64>,
    check: impl FnOnce() -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let mut deadlines = txn.open_table(READY_AT).map_err(db_error)?;
    let indexed = deadlines.get(key).map_err(db_error)?.map(|row| row.value());
    if indexed != previous {
        return Err(inconsistent_parts());
    }
    let Some(at_ms) = previous.or(ready_at) else {
        return check();
    };
    let mut ready = txn.open_table(READY).map_err(db_error)?;
    let mut member = ready_member(at_ms, key.as_bytes());
    if ready_at == previous {
        if ready.get(member.as_slice()).map_err(db_error)?.is_none() {
            return Err(inconsistent_parts());
        }
        return check();
    }
    check()?;
    if previous.is_some() && ready.remove(member.as_slice()).map_err(db_error)?.is_none() {
        return Err(inconsistent_parts());
    }
    if let Some(next) = ready_at {
        if next != at_ms {
            member[..DEADLINE_BYTES].copy_from_slice(&next.to_be_bytes());
        }
        if ready
            .insert(member.as_slice(), ())
            .map_err(db_error)?
            .is_some()
        {
            return Err(inconsistent_parts());
        }
        deadlines.insert(key, next).map_err(db_error)?;
    } else {
        deadlines.remove(key).map_err(db_error)?;
    }
    Ok(())
}

fn load_control(
    table: &impl ReadableTable<&'static str, ControlBytes>,
    key: &str,
) -> Result<Option<StoredControl>, StoreError> {
    table
        .get(key)
        .map_err(db_error)?
        .map(|bytes| StoredControl::decode(key, bytes.value()))
        .transpose()
}

fn read_handoff(
    txn: &ReadTransaction,
    scope: &Scope,
    key: &str,
) -> Result<Option<(StoredControl, HandoffRow)>, StoreError> {
    let controls = txn.open_table(CONTROL).map_err(db_error)?;
    let handoffs = txn.open_table(HANDOFF).map_err(db_error)?;
    let stored = load_control(&controls, key)?;
    ReadReady::open(txn)?.check(key, stored.and_then(|row| row.control.ready_at_ms()))?;
    let handoff = read_fragment(&handoffs, key, stored.map(|row| row.lengths[2]))?;
    let (Some(stored), Some(handoff)) = (stored, handoff) else {
        return Ok(None);
    };
    let metadata = parts::decode(key, Part::Handoff, handoff.value())?;
    Ok(Some((
        stored,
        stored.control.restore_handoff(scope, metadata)?,
    )))
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
) -> Result<T, StoreError> {
    // Don't run abandoned requests still queued in Tokio's blocking pool.
    AbortOnDropHandle::new(tokio::task::spawn_blocking(work))
        .await
        .map_err(unavailable)?
}

#[async_trait]
impl Store for RedbStore {
    async fn load(&self, scope: &Scope) -> Result<Option<Record>, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let scope = scope.clone();
        let db = self.db.clone();
        blocking(move || {
            let txn = db.begin_read().map_err(db_error)?;
            let control = txn.open_table(CONTROL).map_err(db_error)?;
            ReadParts::open(&txn)?.load(load_control(&control, &key)?, &scope, &key)
        })
        .await
    }

    async fn load_if_changed(
        &self,
        scope: &Scope,
        known: Option<u64>,
    ) -> Result<RecordUpdate, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let scope = scope.clone();
        let db = self.db.clone();
        blocking(move || {
            let txn = db.begin_read().map_err(db_error)?;
            let control = txn.open_table(CONTROL).map_err(db_error)?;
            let stored = load_control(&control, &key)?;
            Ok(if stored.map(|stored| stored.control.version) == known {
                RecordUpdate::Unchanged
            } else {
                RecordUpdate::Changed(ReadParts::open(&txn)?.load(stored, &scope, &key)?)
            })
        })
        .await
    }

    async fn load_batch(&self, scopes: &[Scope]) -> Result<Vec<Option<Record>>, StoreError> {
        let keys = BatchKeys::with_limit(scopes, MAX_SCOPE_KEY_BYTES, MAX_BATCH_BYTES as usize)?;
        let scopes: Vec<_> = keys
            .groups()
            .map(|group| scopes[group.index].clone())
            .collect();
        let db = self.db.clone();
        blocking(move || {
            let records = {
                let txn = db.begin_read().map_err(db_error)?;
                let controls = batch_controls(
                    &txn,
                    &keys,
                    |parts| parts.into_iter().sum(),
                    MAX_BATCH_BYTES,
                )?;
                let mut records = keys.empty_records();
                let mut parts = ReadParts::open(&txn)?;
                for (group, scope) in keys.groups().zip(&scopes) {
                    records[group.index] = parts.load(controls[group.index], scope, group.key)?;
                }
                records
            };
            Ok(keys.finish(records))
        })
        .await
    }

    async fn load_states(&self, scopes: &[Scope]) -> Result<Vec<Option<StateRow>>, StoreError> {
        let keys = BatchKeys::with_limit(scopes, MAX_SCOPE_KEY_BYTES, MAX_BATCH_BYTES as usize)?;
        let db = self.db.clone();
        blocking(move || {
            let rows = {
                let txn = db.begin_read().map_err(db_error)?;
                batch_states(&txn, &keys, MAX_BATCH_BYTES)?
            };
            Ok(keys.finish(rows))
        })
        .await
    }

    async fn load_inboxes(&self, scopes: &[Scope]) -> Result<Vec<Option<InboxRow>>, StoreError> {
        let keys = BatchKeys::with_limit(scopes, MAX_SCOPE_KEY_BYTES, MAX_BATCH_BYTES as usize)?;
        let scopes: Vec<_> = keys
            .groups()
            .map(|group| scopes[group.index].clone())
            .collect();
        let db = self.db.clone();
        blocking(move || {
            let rows =
                {
                    let txn = db.begin_read().map_err(db_error)?;
                    let controls = batch_controls(&txn, &keys, inbox_bytes, MAX_BATCH_BYTES)?;
                    let mut rows = keys.empty_records();
                    let inboxes = txn.open_table(INBOX).map_err(db_error)?;
                    let queue = txn.open_table(QUEUE).map_err(db_error)?;
                    let mut ready = ReadReady::open(&txn)?;
                    for (group, scope) in keys.groups().zip(&scopes) {
                        let key = group.key;
                        let stored = controls[group.index];
                        ready.check(key, stored.and_then(|row| row.control.ready_at_ms()))?;
                        let inbox = read_fragment(&inboxes, key, stored.map(|row| row.lengths[1]))?;
                        if let (Some(stored), Some(inbox)) = (stored, inbox) {
                            rows[group.index] = Some(stored.control.restore_inbox(
                                restore_inbox(&queue, key, scope, stored, inbox.value())?,
                            )?);
                        } else {
                            verify_queue(&queue, key, None, |_, _| Ok(()))?;
                        }
                    }
                    rows
                };
            Ok(keys.finish(rows))
        })
        .await
    }

    async fn load_inbox_head(
        &self,
        scope: &Scope,
        now_ms: u64,
        max_attempts: Option<u32>,
        budget: StorageBudget,
    ) -> Result<Option<InboxHeadRow>, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let scope = scope.clone();
        let db = self.db.clone();
        SnapshotRead::run(budget, move |read| {
            let txn = db.begin_read().map_err(db_error)?;
            let controls = txn.open_table(CONTROL).map_err(db_error)?;
            let stored = load_control(&controls, &key)?;
            ReadReady::open(&txn)?.check(&key, stored.and_then(|row| row.control.ready_at_ms()))?;
            if let Some(stored) = stored
                && !stored.control.needs_claim_head(now_ms, max_attempts)
            {
                return Ok(Some(InboxHeadRow {
                    control: stored.control,
                    entry: None,
                }));
            }
            let inboxes = txn.open_table(INBOX).map_err(db_error)?;
            let metadata = read_fragment(&inboxes, &key, stored.map(|row| row.lengths[1]))?;
            let queue = txn.open_table(QUEUE).map_err(db_error)?;
            let mut scan = QueueScan::new(&queue, &key, stored)?;
            let head = scan.next()?;
            let mut count = usize::from(head.is_some());
            let mut last = head.as_ref().map(|(sequence, _)| *sequence);
            while let Some((sequence, _)) = scan.next()? {
                count += 1;
                last = Some(sequence);
                if count.is_multiple_of(64) {
                    read.check()?;
                }
            }
            scan.finish()?;
            let Some(stored) = stored else {
                return Ok(None);
            };
            let metadata = metadata.ok_or_else(inconsistent_parts)?;
            let metadata = metadata.value();
            parts::decode_inbox_head(
                &key,
                &scope,
                stored.control,
                (parts::inbox_claim_prefix(metadata)?, metadata.len()),
                (count, last),
                head.as_ref()
                    .map(|(sequence, value)| (*sequence, value.value())),
                &|| read.check(),
            )
            .map(Some)
        })
        .await
    }

    async fn load_retired_inbox(
        &self,
        scope: &Scope,
        handoff: OperationId,
    ) -> Result<(InboxRow, crate::lifecycle::handoff::Receipt), StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let scope = scope.clone();
        let db = self.db.clone();
        blocking(move || {
            let txn = db.begin_read().map_err(db_error)?;
            let control = txn.open_table(CONTROL).map_err(db_error)?;
            let stored = load_control(&control, &key)?;
            ReadReady::open(&txn)?.check(&key, stored.and_then(|row| row.control.ready_at_ms()))?;
            let inboxes = txn.open_table(INBOX).map_err(db_error)?;
            let handoffs = txn.open_table(HANDOFF).map_err(db_error)?;
            let inbox = read_fragment(&inboxes, &key, stored.map(|row| row.lengths[1]))?;
            let metadata = read_fragment(&handoffs, &key, stored.map(|row| row.lengths[2]))?;
            let (Some(stored), Some(inbox), Some(metadata)) = (stored, inbox, metadata) else {
                return Err(StoreError::Conflict);
            };
            let control = stored.control;
            let metadata = parts::decode(&key, Part::Handoff, metadata.value())?;
            control.restore_retired_inbox(&scope, handoff, metadata, || {
                let queue = txn.open_table(QUEUE).map_err(db_error)?;
                restore_inbox(&queue, &key, &scope, stored, inbox.value())
            })
        })
        .await
    }

    async fn compare_exchange_inbox(
        &self,
        scope: &Scope,
        expected: RecordControl,
        inbox: &Partition,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let control = validate_inbox_cas(scope, expected, inbox)?;
        let limit = record_limit(key.len());
        self.compare_exchange_fragments(
            key,
            expected,
            control,
            Fragments::Inbox(inbox),
            deadline,
            limit,
        )
        .await
    }

    async fn load_handoff(&self, scope: &Scope) -> Result<Option<HandoffRow>, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let scope = scope.clone();
        let db = self.db.clone();
        blocking(move || {
            let txn = db.begin_read().map_err(db_error)?;
            Ok(read_handoff(&txn, &scope, &key)?.map(|(_, row)| row))
        })
        .await
    }

    async fn load_handoff_destination(
        &self,
        scope: &Scope,
        revision: Option<u64>,
        additional_jobs: usize,
        now_ms: u64,
    ) -> Result<Option<HandoffDestinationRow>, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let scope = scope.clone();
        let db = self.db.clone();
        blocking(move || {
            let txn = db.begin_read().map_err(db_error)?;
            let Some((stored, row)) = read_handoff(&txn, &scope, &key)? else {
                return Ok(None);
            };
            let bodies = if stored.control.handoff_destination_loads_bodies(
                revision,
                additional_jobs,
                now_ms,
            ) {
                let states = txn.open_table(STATE).map_err(db_error)?;
                let state =
                    read_state(&states, &key, Some(stored))?.ok_or_else(inconsistent_parts)?;
                let inbox = if additional_jobs > 0 {
                    let inboxes = txn.open_table(INBOX).map_err(db_error)?;
                    let inbox = read_fragment(&inboxes, &key, Some(stored.lengths[1]))?
                        .ok_or_else(inconsistent_parts)?;
                    let queue = txn.open_table(QUEUE).map_err(db_error)?;
                    let inbox = restore_inbox(&queue, &key, &scope, stored, inbox.value())?;
                    Some(stored.control.restore_inbox(inbox)?.inbox)
                } else {
                    None
                };
                Some(HandoffDestinationBodies {
                    state: state.state,
                    inbox,
                })
            } else {
                None
            };
            Ok(Some(HandoffDestinationRow { row, bodies }))
        })
        .await
    }

    async fn compare_exchange_handoff(
        &self,
        scope: &Scope,
        expected: &HandoffRow,
        handoff: Metadata,
        deadline: Option<WriteDeadline>,
    ) -> Result<Option<RecordControl>, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let next = validate_handoff_cas(scope, expected, &handoff)?;
        let limit = record_limit(key.len());
        self.compare_exchange_fragments(
            key,
            expected.control,
            next,
            Fragments::Handoff(&expected.handoff, &handoff),
            deadline,
            limit,
        )
        .await
        .map(|written| written.then_some(next))
    }

    async fn compare_exchange_handoff_install(
        &self,
        scope: &Scope,
        expected: &HandoffRow,
        state: State,
        inbox: Option<Partition>,
        handoff: Metadata,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let next = validate_handoff_install(scope, expected, &state, inbox.as_ref(), &handoff)?;
        let limit = record_limit(key.len());
        self.compare_exchange_fragments(
            key,
            expected.control,
            next,
            Fragments::HandoffInstall(&state, inbox.as_ref(), &expected.handoff, &handoff),
            deadline,
            limit,
        )
        .await
    }

    async fn load_state(&self, scope: &Scope) -> Result<Option<StateRow>, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let db = self.db.clone();
        blocking(move || {
            let txn = db.begin_read().map_err(db_error)?;
            let controls = txn.open_table(CONTROL).map_err(db_error)?;
            let states = txn.open_table(STATE).map_err(db_error)?;
            read_state(&states, &key, load_control(&controls, &key)?)
        })
        .await
    }

    async fn compare_exchange_state(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: &StateRow,
        inbox: Option<&Partition>,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let control = validate_state_cas(scope, expected, next, inbox)?;
        let limit = record_limit(key.len());
        self.compare_exchange_fragments(
            key,
            expected,
            control,
            Fragments::State(&next.state, inbox),
            deadline,
            limit,
        )
        .await
    }

    async fn load_control(&self, scope: &Scope) -> Result<Option<RecordControl>, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let db = self.db.clone();
        blocking(move || {
            let txn = db.begin_read().map_err(db_error)?;
            let table = txn.open_table(CONTROL).map_err(db_error)?;
            Ok(load_control(&table, &key)?.map(|stored| stored.control))
        })
        .await
    }

    async fn compare_exchange_lease(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: RecordControl,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let mutation = validate_lease_cas(expected, next)?;
        let guards = WriteGuards::for_lease(mutation, expected, next, deadline);
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        // Wait asynchronously without occupying a blocking thread.
        let writer = self.writer.clone().lock_owned().await;
        self.write(writer, guards, deadline, move |txn, attempt, _| {
            let mut table = txn.open_table(CONTROL).map_err(db_error)?;
            if let Some(mut stored) =
                load_control(&table, &key)?.filter(|stored| stored.control == expected)
            {
                stored.control = next;
                let control_bytes = stored.encode(&key);
                if mutation == LeaseMutation::Inbox {
                    set_ready_at(
                        txn,
                        &key,
                        expected.ready_at_ms(),
                        next.ready_at_ms(),
                        || attempt.check_caller(),
                    )?;
                } else {
                    attempt.check_staging()?;
                }
                table
                    .insert(key.as_str(), &control_bytes)
                    .map_err(db_error)?;
                Ok(true)
            } else {
                Ok(false)
            }
        })
        .await
    }

    async fn compare_exchange(
        &self,
        scope: &Scope,
        expected: Option<RecordControl>,
        next: &Record,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let control = next.validated_control(scope)?;
        validate_cas(expected, control)?;
        let ready_at = control.ready_at_ms();
        let guards = WriteGuards::for_full(expected, control, deadline);
        let limit = record_limit(key.len());
        // Wait asynchronously instead of occupying a blocking thread or
        // retaining an encoded body while another write owns the transaction.
        let mut writer = self.writer.clone().lock_owned().await;
        writer.clear();
        let encoded = (|| {
            parts::encode(&key, Part::State, &next.state, &mut writer, limit)?;
            let state = writer.len();
            parts::encode_inbox_metadata(&key, &next.inbox, &mut writer, limit - state)?;
            let inbox = writer.len();
            parts::encode(
                &key,
                Part::Handoff,
                &next.handoff,
                &mut writer,
                limit - inbox,
            )?;
            Ok::<_, StoreError>((state, inbox))
        })();
        // Take oversized buffers out of the shared slot before spawning, so
        // they are freed even when the caller drops a queued blocking job.
        let oversized = (writer.capacity() > MAX_RETAINED_BUFFER_CAPACITY)
            .then(|| std::mem::take(&mut *writer));
        let (state_end, inbox_end) = match encoded {
            Ok(offsets) => offsets,
            Err(error) => {
                writer.clear();
                drop(writer);
                drop(oversized);
                return match error {
                    StoreError::RecordCapacity => {
                        self.probe_capacity(key, expected, true, Ok(None)).await
                    }
                    error => Err(error),
                };
            }
        };
        let queue = next.inbox.queue.clone();
        self.write(writer, guards, deadline, move |txn, attempt, buffer| {
            let mut table = txn.open_table(CONTROL).map_err(db_error)?;
            let current = load_control(&table, &key)?;
            let matched = current.map(|stored| stored.control) == expected;
            if matched {
                let previous_ready = expected.and_then(|control| control.ready_at_ms());
                let bytes = oversized.as_deref().unwrap_or(buffer);
                let (state, remaining) = bytes.split_at(state_end);
                let (inbox, handoff) = remaining.split_at(inbox_end - state_end);
                let fragments_to_write = if let Some(current) = current {
                    let handoffs = txn.open_table(HANDOFF).map_err(db_error)?;
                    let previous = read_fragment(&handoffs, &key, Some(current.lengths[2]))?
                        .ok_or_else(inconsistent_parts)?;
                    if previous.value() != handoff {
                        return Err(handoff_replacement_error());
                    }
                    2
                } else {
                    3
                };
                let queue_limit = limit - bytes.len();
                let queue_bytes = match write_queue(txn, &key, current, &queue, queue_limit) {
                    Ok(bytes) => bytes,
                    Err(error @ StoreError::RecordCapacity) => {
                        check_fragment_lengths(&key, current, |part| {
                            txn.open_table(part).map_err(db_error)
                        })?;
                        set_ready_at(txn, &key, previous_ready, previous_ready, || Ok(()))?;
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                };
                let stored = StoredControl {
                    control,
                    lengths: [state.len(), inbox.len(), handoff.len()],
                    queue_bytes,
                };
                let control_bytes = stored.encode(&key);
                set_ready_at(txn, &key, previous_ready, ready_at, || {
                    attempt.check_staging()
                })?;
                for (index, (definition, part)) in
                    [(STATE, state), (INBOX, inbox), (HANDOFF, handoff)]
                        .into_iter()
                        .take(fragments_to_write)
                        .enumerate()
                {
                    let mut part_table = txn.open_table(definition).map_err(db_error)?;
                    let previous = part_table
                        .insert(key.as_str(), part)
                        .map_err(db_error)?
                        .map(|guard| guard.value().len());
                    if previous != current.map(|stored| stored.lengths[index]) {
                        return Err(inconsistent_parts());
                    }
                }
                table
                    .insert(key.as_str(), &control_bytes)
                    .map_err(db_error)?;
            }
            Ok(matched)
        })
        .await
    }

    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Page, StoreError> {
        validate_page(limit)?;
        validate_scan_cursor(after, MAX_SCOPE_KEY_BYTES)?;
        let bounds = ScanBounds::new(after, limit);
        let db = self.db.clone();
        blocking(move || {
            let txn = db.begin_read().map_err(db_error)?;
            let table = txn.open_table(CONTROL_KEYS).map_err(db_error)?;
            // With no cursor, the root's row count determines the exact
            // page size without visiting another tree page.
            let expected = if bounds.after.is_none() {
                Some(table.len().map_err(db_error)?.min(limit as u64) as usize)
            } else {
                None
            };
            let start = bounds
                .after
                .as_deref()
                .map(|key| Bound::Excluded(ReadKey(key.as_bytes())))
                .unwrap_or(Bound::Unbounded);
            // Forward-only scan: redb's range would retain its own copy of
            // the lower bound past the initial seek.
            let mut cursor = table.lower_bound(start).map_err(db_error)?;
            let mut page = PageBuilder::new(
                bounds,
                expected.unwrap_or(0),
                |key: &AccessGuard<'_, ReadKey<'static>>| key.value().checked(),
            );
            for _ in 0..limit {
                let Some((key, _)) = cursor.next().map_err(db_error)? else {
                    break;
                };
                page.push(key)?;
            }
            let page = page.finish();
            if expected.is_some_and(|expected| expected != page.scopes().len()) {
                return Err(table_length_error());
            }
            Ok(page)
        })
        .await
    }

    async fn scan_ready(
        &self,
        after: Option<&ReadyCursor>,
        now_ms: u64,
        limit: usize,
    ) -> Result<ReadyPage, StoreError> {
        validate_page(limit)?;
        validate_scan_cursor(after.and_then(ReadyCursor::scope_key), MAX_SCOPE_KEY_BYTES)?;
        let after = after.cloned();
        let db = self.db.clone();
        blocking(move || {
            let txn = db.begin_read().map_err(db_error)?;
            let ready = ReadReady::open(&txn)?;
            let controls = txn.open_table(CONTROL).map_err(db_error)?;
            // A missing deadline row is otherwise invisible to the cursor
            // and could make discovery incorrectly report no pending work.
            let indexed = ready.checked_len(controls.len().map_err(db_error)?)?;
            let mut cursor = match &after {
                Some(after) => {
                    let scope = after.scope_key();
                    let member = ready_member(after.at_ms, scope.unwrap_or("").as_bytes());
                    let start = if scope.is_some() {
                        Bound::Excluded(member.as_slice())
                    } else {
                        Bound::Included(member.as_slice())
                    };
                    ready.by_deadline.lower_bound(start)
                }
                None => ready.by_deadline.lower_bound(Bound::<&[u8]>::Unbounded),
            }
            .map_err(db_error)?;
            let from_start = after.is_none();
            let mut page =
                ReadyPageBuilder::new(after, now_ms, limit, |key: &AccessGuard<'_, &[u8]>| {
                    let (at_ms, scope) = read_ready_member(key.value())?;
                    Ok((at_ms, ReadKey(scope).checked()?))
                })?;
            for seen in 0..limit as u64 {
                let Some((key, _)) = cursor.next().map_err(db_error)? else {
                    if from_start && seen != indexed {
                        return Err(table_length_error());
                    }
                    break;
                };
                if seen >= indexed {
                    return Err(table_length_error());
                }
                page.push(key, |_, at_ms, scope| {
                    ready.check_scope(scope, Some(at_ms))?;
                    let control = load_control(&controls, scope)?
                        .ok_or_else(inconsistent_parts)?
                        .control;
                    control.check_ready_at(Some(at_ms))?;
                    Ok(control.inbox)
                })?;
                if page.next_due_ms.is_some() {
                    break;
                }
            }
            Ok(page.finish())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        event::{Envelope, Event, EventId, RawFormat, RawUpdate},
        keyboard::{Button, Keyboard},
    };

    fn inline_query(scope: Scope) -> Envelope {
        Envelope {
            id: EventId("native:42".into()),
            scope,
            actor: None,
            actor_language_code: None,
            received_at_ms: 1,
            event: Event::InlineQuery {
                query_id: 42i64.into(),
                query: "Rust".into(),
                offset: String::new(),
                chat_type: None,
                location: None,
            },
            message_metadata: None,
            raw: None,
        }
    }

    #[tokio::test]
    async fn native_queue_loss_cannot_look_like_a_shorter_fifo_or_be_overwritten() {
        use crate::inbox::Inbox;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("store");
        let store = Arc::new(RedbStore::open(&path).unwrap());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let scope = Scope::private(BotId(1), UserId(2));
        let mut first = inline_query(scope.clone());
        first.event = Event::Internal {
            name: "first".into(),
            payload: serde_json::Value::Null.into(),
        };
        let mut second = first.clone();
        second.id = EventId("native:follower".into());
        inbox.ingest(first).await.unwrap();
        inbox.ingest(second).await.unwrap();
        let saved = store.load(&scope).await.unwrap().unwrap();
        let follower = saved.inbox.queue[1].sequence;

        let write = store.db.begin_write().unwrap();
        assert!(
            write
                .open_table(QUEUE)
                .unwrap()
                .remove(QueueKey::new(&scope.storage_key()).entry(follower))
                .unwrap()
                .is_some()
        );
        write.commit().unwrap();
        let (candidates, _) = inbox.discover(None, 2).await.unwrap();
        assert_eq!(candidates.first().map(|row| &row.scope), Some(&scope));
        assert!(matches!(
            inbox.claim(&scope, Duration::from_secs(1)).await,
            Err(StoreError::Corrupt(_)),
        ));
        assert!(matches!(
            inbox.inspect(&scope).await,
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            store
                .compare_exchange_inbox(&scope, saved.control(), &saved.inbox, None)
                .await,
            Err(StoreError::Corrupt(_)),
        ));
        drop(inbox);
        drop(store);
        assert!(matches!(RedbStore::open(path), Err(StoreError::Corrupt(_))));
    }

    #[tokio::test]
    async fn ordinary_completion_keeps_its_receipt_and_fifo_atomic_on_follower_corruption() {
        use crate::inbox::Inbox;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("store");
        let store = Arc::new(RedbStore::open(&path).unwrap());
        let inbox = Inbox::new(
            store.clone(),
            crate::inbox::InboxConfig {
                max_event_bytes: 512 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let scope = Scope::private(BotId(1), UserId(2));
        for id in ["first", "second", "third"] {
            let mut event = inline_query(scope.clone());
            event.id = EventId(id.into());
            if id == "third" {
                event.event = Event::Internal {
                    name: "large follower".into(),
                    payload: serde_json::Value::String("x".repeat(384 * 1024 + 5)).into(),
                };
            }
            inbox.ingest(event).await.unwrap();
        }
        let ttl = Duration::from_secs(5);
        let claim = inbox.claim(&scope, ttl).await.unwrap().unwrap();
        let expected = store.load_control(&scope).await.unwrap().unwrap();
        let mut keys = QueueKey::new(&scope.storage_key());
        let key = keys.entry(claim.entry.sequence + 2);
        let write = store.db.begin_write().unwrap();
        let saved = {
            let mut queue = write.open_table(QUEUE).unwrap();
            let saved = queue.get(key).unwrap().unwrap().value().to_vec();
            let mut damaged = saved.clone();
            *damaged.last_mut().unwrap() ^= 1;
            queue.insert(key, damaged.as_slice()).unwrap();
            saved
        };
        write.commit().unwrap();

        // The head read still works; the completion must check the checksum
        // of the more distant follower before writing anything.
        assert_eq!(
            store
                .load_inbox_head(&scope, u64::MAX, None, test_claim_budget())
                .await
                .unwrap()
                .unwrap()
                .entry
                .unwrap()
                .sequence,
            claim.entry.sequence,
        );
        assert!(matches!(
            inbox.complete(&claim).await,
            Err(StoreError::Corrupt(_))
        ));
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));

        let repair = store.db.begin_write().unwrap();
        repair
            .open_table(QUEUE)
            .unwrap()
            .insert(key, saved.as_slice())
            .unwrap();
        repair.commit().unwrap();
        inbox.complete(&claim).await.unwrap();
        drop(inbox);
        drop(store);

        let store = Arc::new(RedbStore::open(path).unwrap());
        let inbox = Inbox::new(store, Default::default()).unwrap();
        let record = inbox.inspect(&scope).await.unwrap();
        assert_eq!(record.receipts.back().unwrap().id.0, "first");
        assert_eq!(record.queue.len(), 2);
        assert_eq!(record.queue[0].envelope.id.0, "second");
        assert_eq!(record.queue[1].envelope.id.0, "third");
        assert!(record.lease.is_none());
        let next = inbox.claim(&scope, ttl).await.unwrap().unwrap();
        assert_eq!(next.entry.sequence, claim.entry.sequence + 1);
        assert_eq!(next.attempt, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn abandoned_or_expired_completion_reads_stop_inside_a_large_row() {
        use crate::inbox::Inbox;
        use tokio::sync::oneshot;

        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(directory.path().join("store")).unwrap());
        let inbox = Inbox::new(
            store.clone(),
            crate::inbox::InboxConfig {
                max_event_bytes: 512 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let scope = Scope::private(BotId(1), UserId(2));
        for id in ["first", "second", "third"] {
            let mut event = inline_query(scope.clone());
            event.id = EventId(id.into());
            event.event = Event::Internal {
                name: "large frame".into(),
                payload: serde_json::Value::String("x".repeat(384 * 1024 + 5)).into(),
            };
            inbox.ingest(event).await.unwrap();
        }
        let claim = inbox
            .claim(&scope, Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        let control = store.load_control(&scope).await.unwrap().unwrap();
        let (deadline, _) = control
            .inbox
            .completion_deadline(claim.fence(), store.clock.now(), &store.clock)
            .unwrap();

        // Gate the second hash chunk of the head, successor and follower.
        for (reason, stop_row) in [("budget", 0), ("cancelled", 1), ("lease", 2)] {
            let cutoff = if reason == "budget" {
                Instant::now() + Duration::from_millis(1)
            } else {
                Instant::now() + Duration::from_secs(30)
            };
            let budget = StorageBudget::until(cutoff, "test completion budget expired");
            let (entered, entered_rx) = oneshot::channel();
            let (resume, resume_rx) = oneshot::channel();
            let (released, released_rx) = oneshot::channel();
            let db = store.db.clone();
            let scope = scope.clone();
            let key = scope.storage_key();
            let mut waiter = Box::pin(SnapshotRead::run(budget, move |attempt| {
                attempt.snapshot_deadline = Some(deadline);
                let txn = db.begin_read().unwrap();
                let controls = txn.open_table(CONTROL).unwrap();
                let stored = load_control(&controls, &key).unwrap().unwrap();
                let queue = txn.open_table(QUEUE).unwrap();
                let inboxes = txn.open_table(INBOX).unwrap();
                let metadata = inboxes.get(key.as_str()).unwrap().unwrap();
                let mut scan = QueueScan::new(&queue, &key, Some(stored)).unwrap();
                let prefix = [scan.next().unwrap(), scan.next().unwrap()];
                let mut rows = parts::CompletionRows::new(
                    &key,
                    &scope,
                    metadata.value(),
                    stored.control.inbox,
                    || attempt.check(),
                )
                .unwrap();
                let mut started = Some((entered, resume_rx));
                let mut verified = 0;
                let mut check = |verified, chunks: &mut usize| {
                    *chunks += 1;
                    if verified == stop_row && *chunks == 2 {
                        let (entered, resume) = started.take().unwrap();
                        entered.send(()).unwrap();
                        resume.blocking_recv().unwrap();
                    }
                    attempt.check()
                };
                let result = (|| {
                    for (sequence, body) in prefix.iter().flatten() {
                        let mut chunks = 0;
                        rows.push(*sequence, body.value(), || check(verified, &mut chunks))?;
                        verified += 1;
                    }
                    while let Some((sequence, body)) = scan.next()? {
                        let mut chunks = 0;
                        rows.verify_follower(sequence, body.value(), || {
                            check(verified, &mut chunks)
                        })?;
                        verified += 1;
                    }
                    scan.finish()
                })();
                drop(rows);
                drop(prefix);
                drop(queue);
                drop(controls);
                drop(metadata);
                drop(inboxes);
                txn.close().unwrap();
                released.send((verified, result.clone())).unwrap();
                result
            }));
            tokio::select! {
                ready = entered_rx => ready.unwrap(),
                result = &mut waiter => panic!("completion read returned before checkpoint: {result:?}"),
            }
            let expected = match reason {
                "cancelled" => {
                    drop(waiter);
                    resume.send(()).unwrap();
                    StoreError::Unavailable("redb snapshot read was cancelled".into())
                }
                "budget" => {
                    tokio::time::advance(cutoff - Instant::now()).await;
                    let error = StoreError::Unavailable("test completion budget expired".into());
                    assert_eq!(waiter.await, Err(error.clone()));
                    resume.send(()).unwrap();
                    error
                }
                _ => {
                    // Renew while the old snapshot is still pinned. The scan
                    // must end with a retry, not incorrectly report lease loss.
                    inbox.renew(&claim, Duration::from_secs(20)).await.unwrap();
                    tokio::time::advance(deadline.local - Instant::now()).await;
                    resume.send(()).unwrap();
                    assert_eq!(waiter.await, Err(StoreError::Conflict));
                    StoreError::Conflict
                }
            };
            assert_eq!(released_rx.await.unwrap(), (stop_row, Err(expected)));
        }
        inbox.complete(&claim).await.unwrap();
        let record = inbox.inspect(&scope).await.unwrap();
        assert_eq!(record.receipts.back().unwrap().id.0, "first");
        assert_eq!(record.queue.front().unwrap().envelope.id.0, "second");
    }

    #[tokio::test]
    async fn ordinary_completion_rejects_a_stale_version_and_rolls_back_changed_witnesses() {
        use crate::inbox::{Inbox, InboxConfig};

        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(directory.path().join("store")).unwrap());
        let config = InboxConfig::default();
        let retention = ReceiptRetention::for_config(&config);
        let timeout = config.io_timeout;
        let inbox = Inbox::new(store.clone(), config).unwrap();
        let scope = Scope::private(BotId(1), UserId(2));
        for id in ["first", "second", "third"] {
            let mut event = inline_query(scope.clone());
            event.id = EventId(id.into());
            inbox.ingest(event).await.unwrap();
        }
        let claim = inbox
            .claim(&scope, Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        let prepare = async || {
            let budget = StorageBudget::new(timeout, "completion test expired").unwrap();
            store
                .prepare_completion(&scope, claim.fence(), &store.clock, budget, retention)
                .await
                .unwrap()
                .1
        };
        let stale = prepare().await;
        inbox.renew(&claim, Duration::from_secs(15)).await.unwrap();
        assert_eq!(store.commit_completion(stale).await, Ok(false));
        let expected = store.load_control(&scope).await.unwrap();

        let key = scope.storage_key();
        let flip_digest = |metadata: bool| {
            let txn = store.db.begin_write().unwrap();
            {
                let mut inboxes = txn.open_table(INBOX).unwrap();
                let mut queue = txn.open_table(QUEUE).unwrap();
                let mut queue_key = QueueKey::new(&key);
                let mut row = if metadata {
                    inboxes.get_mut(key.as_str()).unwrap().unwrap()
                } else {
                    queue
                        .get_mut(queue_key.entry(claim.entry.sequence))
                        .unwrap()
                        .unwrap()
                };
                let mut damaged = row.value().to_vec();
                damaged[0] ^= 1;
                row.insert(damaged.as_slice()).unwrap();
            }
            txn.commit().unwrap();
        };
        for metadata in [false, true] {
            let prepared = prepare().await;
            flip_digest(metadata);
            assert!(matches!(
                store.commit_completion(prepared).await,
                Err(StoreError::Corrupt(_))
            ));
            assert_eq!(store.load_control(&scope).await.unwrap(), expected);
            flip_digest(metadata);

            let current = inbox.inspect(&scope).await.unwrap();
            assert!(current.receipts.is_empty());
            assert!(
                current
                    .queue
                    .iter()
                    .map(|entry| entry.envelope.id.0.as_str())
                    .eq(["first", "second", "third"])
            );
        }

        inbox.complete(&claim).await.unwrap();
        let settled = inbox.inspect(&scope).await.unwrap();
        assert_eq!(settled.receipts.back().unwrap().id.0, "first");
        assert!(settled.lease.is_none());
        assert!(
            settled
                .queue
                .iter()
                .map(|entry| entry.envelope.id.0.as_str())
                .eq(["second", "third"])
        );
    }

    #[test]
    fn projected_replacement_counts_unchanged_fragments_against_capacity() {
        let stored = StoredControl {
            control: Record::default().control(),
            lengths: [64, 64, 64],
            queue_bytes: 0,
        };
        assert!(matches!(
            stored.replace_lengths([Some(81), None, None], 208),
            Err(StoreError::RecordCapacity)
        ));
        let updated = stored.replace_lengths([Some(80), None, None], 208).unwrap();
        assert_eq!(updated.lengths, [80, 64, 64]);
        assert!(matches!(
            updated.replace_lengths([None, Some(65), None], 208),
            Err(StoreError::RecordCapacity)
        ));
        // The state grows beyond the available space by itself, but the
        // shrinking inbox offsets that growth; the handoff still counts.
        let updated = stored
            .replace_lengths([Some(96), Some(48), None], 208)
            .unwrap();
        assert_eq!(updated.lengths, [96, 48, 64]);
        assert!(matches!(
            stored.replace_lengths([Some(96), Some(49), None], 208),
            Err(StoreError::RecordCapacity)
        ));
    }

    #[tokio::test]
    async fn control_only_reads_reject_impossible_but_checksummed_rows() {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(dir.path().join("store")).unwrap();
        let scope = Scope::private(BotId(1), UserId(1));
        assert_eq!(
            store
                .compare_exchange(&scope, None, &Record::default(), None)
                .await,
            Ok(true)
        );
        let key = scope.storage_key();
        let base = {
            let txn = store.db.begin_read().unwrap();
            let table = txn.open_table(CONTROL).unwrap();
            load_control(&table, &key).unwrap().unwrap()
        };
        let mut no_fence = base;
        no_fence.control.lease = Some(Lease {
            token: LeaseToken {
                owner: Uuid::new_v4(),
                fence: 0,
            },
            expires_at_ms: store.clock.now() + 60_000,
        });
        let mut no_expiry = no_fence;
        no_expiry.control.fence = 1;
        no_expiry.control.lease.as_mut().unwrap().token.fence = 1;
        no_expiry.control.lease.as_mut().unwrap().expires_at_ms = 0;
        let mut exhausted_head = base;
        exhausted_head.control.inbox.head = Some(InboxHead {
            sequence: u64::MAX,
            active: true,
            priority: Priority::Normal,
            attempts: 0,
        });
        let mut no_body = base;
        no_body.lengths[0] = parts::DIGEST_LEN;
        for invalid in [no_fence, no_expiry, exhausted_head, no_body] {
            let txn = store.db.begin_write().unwrap();
            txn.open_table(CONTROL)
                .unwrap()
                .insert(key.as_str(), &invalid.encode(&key))
                .unwrap();
            txn.commit().unwrap();
            assert!(matches!(
                store.load_control(&scope).await,
                Err(StoreError::Corrupt(_))
            ));
        }
    }

    #[tokio::test]
    async fn projected_capacity_validates_matched_fragment_lengths() {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(dir.path().join("store")).unwrap();
        let scope = Scope::private(BotId(1), UserId(1));
        let key = scope.storage_key();
        let record = Record::default();
        assert!(
            store
                .compare_exchange(&scope, None, &record, None)
                .await
                .unwrap()
        );
        let mut next = store.load_state(&scope).await.unwrap().unwrap();
        let expected = next.control;
        next.control.version += 1;
        next.control.state_revision += 1;
        let stale = RecordControl {
            state_revision: next.control.state_revision,
            ..expected
        };

        let txn = store.db.begin_read().unwrap();
        let control = txn.open_table(CONTROL).unwrap();
        let [state, inbox, handoff] = load_control(&control, &key).unwrap().unwrap().lengths;
        drop(control);
        drop(txn);

        let partition = Partition::default();
        let write = |expected, proposed_inbox, limit| {
            store.compare_exchange_fragments(
                key.clone(),
                expected,
                next.control,
                Fragments::State(&next.state, proposed_inbox),
                None,
                limit,
            )
        };
        // In both modes one limit rejects the local encoding and the other
        // rejects the aggregate including the retained fragments.
        let modes = [
            (None, [state - 1, state + inbox + handoff - 1]),
            (
                Some(&partition),
                [state + inbox - 1, state + inbox + handoff - 1],
            ),
        ];
        for (proposed_inbox, limits) in modes {
            for limit in limits {
                assert_eq!(write(stale, proposed_inbox, limit).await, Ok(false));
                assert_eq!(
                    write(expected, proposed_inbox, limit).await,
                    Err(StoreError::RecordCapacity)
                );
            }
        }

        let txn = store.db.begin_write().unwrap();
        txn.open_table(HANDOFF)
            .unwrap()
            .insert(key.as_str(), b"short".as_slice())
            .unwrap();
        txn.commit().unwrap();
        for (proposed_inbox, limits) in modes {
            for limit in limits {
                assert!(matches!(
                    write(expected, proposed_inbox, limit).await,
                    Err(StoreError::Corrupt(_))
                ));
            }
        }
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
    }

    #[tokio::test]
    async fn compound_state_cas_updates_readiness_and_retains_handoff() {
        use crate::{
            lifecycle::handoff::Receipt,
            model::{Peer, Target},
        };

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let chat = |peer| Scope {
            target: Target::Chat {
                peer,
                thread: None,
                business_connection: None,
                direct_topic: None,
                native_topic: None,
            },
            owner: None,
            ..Scope::private(BotId(1), UserId(1))
        };
        let scope = chat(Peer::Channel(2));
        let mut record = Record {
            state_revision: 1,
            ..Record::default()
        };
        record
            .handoff
            .record_install(&Receipt {
                id: OperationId::default(),
                source: chat(Peer::Group(1)),
                destination: scope.clone(),
                digest: [42; 32],
                installed_revision: 1,
            })
            .unwrap();
        assert_eq!(
            store.compare_exchange(&scope, None, &record, None).await,
            Ok(true)
        );
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        inbox.ingest(inline_query(scope.clone())).await.unwrap();
        let mut stored = store.load(&scope).await.unwrap().unwrap();
        let expected = stored.control();
        let old_due = expected.ready_at_ms().unwrap();
        let new_due = old_due + 1;
        stored.inbox.queue.front_mut().unwrap().not_before_ms = new_due;
        let mut next = StateRow {
            control: expected,
            state: stored.state,
        };
        next.control.version += 1;
        next.control.state_revision += 1;
        next.state.generation = 3;
        next.state
            .data
            .insert("rendered".into(), serde_json::Value::Bool(true));

        assert_eq!(
            store
                .compare_exchange_state(&scope, expected, &next, Some(&stored.inbox), None)
                .await,
            Ok(true)
        );
        let updated = store.load(&scope).await.unwrap().unwrap();
        assert_eq!(
            updated.control(),
            RecordControl {
                generation: next.state.generation,
                inbox: InboxControl::from(&stored.inbox),
                ..next.control
            }
        );
        assert_eq!(updated.state, next.state);
        let projected = store
            .load_inboxes(std::slice::from_ref(&scope))
            .await
            .unwrap();
        assert_eq!(
            projected[0].as_ref().unwrap().control.generation,
            next.state.generation
        );
        assert_eq!(updated.inbox.queue.front().unwrap().not_before_ms, new_due);
        assert_eq!(updated.handoff, record.handoff);
        assert!(
            store
                .scan_ready(None, old_due, 1)
                .await
                .unwrap()
                .into_parts()
                .0
                .is_empty()
        );
        assert_eq!(
            store
                .scan_ready(None, new_due, 1)
                .await
                .unwrap()
                .into_parts()
                .0,
            [scope]
        );
    }

    #[tokio::test]
    async fn full_capacity_distinguishes_absence_from_orphan_fragments() {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(dir.path().join("store")).unwrap();
        let scope = Scope::private(BotId(1), UserId(1));
        let key = scope.storage_key();
        let record = Record::default();
        assert_eq!(
            store
                .probe_capacity(key.clone(), None, true, Ok(None))
                .await,
            Err(StoreError::RecordCapacity)
        );
        assert_eq!(
            store
                .probe_capacity(key.clone(), Some(record.control()), true, Ok(None))
                .await,
            Ok(false)
        );

        assert!(
            store
                .compare_exchange(&scope, None, &record, None)
                .await
                .unwrap()
        );
        assert_eq!(
            store
                .probe_capacity(key.clone(), None, true, Ok(None))
                .await,
            Ok(false)
        );

        let txn = store.db.begin_write().unwrap();
        txn.open_table(CONTROL)
            .unwrap()
            .remove(key.as_str())
            .unwrap();
        txn.commit().unwrap();
        assert!(matches!(
            store.probe_capacity(key, None, true, Ok(None)).await,
            Err(StoreError::Corrupt(_))
        ));
    }

    fn handoff_plan() -> crate::lifecycle::handoff::Plan {
        use crate::{
            lifecycle::handoff::Plan,
            model::{Peer, Target},
            receipt::Protocol,
        };
        let chat = |peer| Scope {
            target: Target::Chat {
                peer,
                thread: None,
                business_connection: None,
                direct_topic: None,
                native_topic: None,
            },
            owner: None,
            ..Scope::private(BotId(1), UserId(1))
        };
        Plan {
            id: OperationId(Uuid::from_u128(1)),
            protocol: Protocol::BotApi,
            source: chat(Peer::Group(1)),
            destination: chat(Peer::Channel(2)),
            source_revision: 0,
            destination_revision: None,
            data_changes: Default::default(),
            workflow: None,
            jobs: Vec::new(),
        }
    }

    #[tokio::test]
    async fn inbox_projection_ignores_corrupt_handoff_but_retired_projection_requires_it() {
        use crate::lifecycle::handoff::{Journal, Status};
        use tokio_util::sync::CancellationToken;

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let plan = handoff_plan();
        let cancel = CancellationToken::new();
        let scope = &plan.source;
        let journal = Journal::new(store.clone(), Default::default()).unwrap();
        assert!(
            journal
                .inspect(scope, plan.id, &cancel)
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            store.load_retired_inbox(scope, plan.id).await,
            Err(StoreError::Conflict)
        ));
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        let event = inline_query(scope.clone());
        inbox.ingest(event.clone()).await.unwrap();
        assert!(
            journal
                .inspect(scope, plan.id, &cancel)
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            store.load_retired_inbox(scope, plan.id).await,
            Err(StoreError::Conflict)
        ));
        let receipt = journal.run(&plan, &cancel).await.unwrap();
        let (retired, proof) = store.load_retired_inbox(scope, plan.id).await.unwrap();
        assert!(proof == receipt);
        assert_eq!(*retired.inbox.queue[0].envelope, event);
        assert!(matches!(
            store
                .load_retired_inbox(scope, OperationId(Uuid::from_u128(2)))
                .await,
            Err(StoreError::Conflict)
        ));

        let key = scope.storage_key();
        let txn = store.db.begin_write().unwrap();
        let original_inbox = {
            let mut inboxes = txn.open_table(INBOX).unwrap();
            let original = inboxes.get(key.as_str()).unwrap().unwrap().value().to_vec();
            let mut corrupt = original.clone();
            corrupt[0] ^= 1;
            inboxes.insert(key.as_str(), corrupt.as_slice()).unwrap();
            original
        };
        txn.commit().unwrap();
        assert!(matches!(
            store.load(scope).await,
            Err(StoreError::Corrupt(_))
        ));
        assert_eq!(
            journal.inspect(scope, plan.id, &cancel).await.unwrap(),
            Some(Status::Complete(Arc::new(receipt.clone())))
        );
        assert!(matches!(
            store
                .load_retired_inbox(scope, OperationId(Uuid::from_u128(2)))
                .await,
            Err(StoreError::Conflict)
        ));
        assert!(matches!(
            store.load_retired_inbox(scope, plan.id).await,
            Err(StoreError::Corrupt(_))
        ));

        let txn = store.db.begin_write().unwrap();
        {
            txn.open_table(INBOX)
                .unwrap()
                .insert(key.as_str(), original_inbox.as_slice())
                .unwrap();
            let mut handoffs = txn.open_table(HANDOFF).unwrap();
            let mut bytes = handoffs
                .get(key.as_str())
                .unwrap()
                .unwrap()
                .value()
                .to_vec();
            bytes[0] ^= 1;
            handoffs.insert(key.as_str(), bytes.as_slice()).unwrap();
        }
        txn.commit().unwrap();

        let mut rows = store
            .load_inboxes(std::slice::from_ref(scope))
            .await
            .unwrap();
        let row = rows.pop().unwrap().unwrap();
        assert_eq!(row.control, retired.control);
        assert_eq!(*row.inbox.queue[0].envelope, event);
        assert!(matches!(
            store.load_retired_inbox(scope, plan.id).await,
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            journal.inspect(scope, plan.id, &cancel).await,
            Err(crate::lifecycle::handoff::Error::Store(
                StoreError::Corrupt(_)
            ))
        ));
    }

    #[tokio::test]
    async fn handoff_destination_only_checks_requested_bodies_at_the_expected_revision() {
        use crate::scheduler::{DEFAULT_JOBS_PER_SCOPE, Schedule};

        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(dir.path().join("store")).unwrap();
        let scope = handoff_plan().destination;
        let mut record = Record::default();
        for i in 0..=DEFAULT_JOBS_PER_SCOPE {
            let id = JobId(i.to_string());
            let schedule = Schedule::once_with_token(
                id.clone(),
                Uuid::from_u128(i as u128 + 1),
                "test".into(),
                serde_json::Value::Null,
                100,
            );
            record.inbox.jobs.insert(id, Job::scheduled(&schedule));
        }
        for (offset, count) in [DEFAULT_JOBS_PER_SCOPE + 1, DEFAULT_JOBS_PER_SCOPE]
            .into_iter()
            .enumerate()
        {
            let full_scope = Scope::private(BotId(1), UserId(offset as i64 + 1));
            let control = record.control();
            assert_eq!(control.inbox.job_count, count as u64);
            let revision = Some(control.state_revision);
            assert!(
                store
                    .compare_exchange(&full_scope, None, &record, None)
                    .await
                    .unwrap()
            );
            let row = store
                .load_handoff_destination(&full_scope, revision, 1, 0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.row.control, control);
            assert!(row.bodies.is_none());
            let row = store
                .load_handoff_destination(&full_scope, revision, 0, 0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.row.control, control);
            let bodies = row.bodies.unwrap();
            assert_eq!(bodies.state, record.state);
            assert!(bodies.inbox.is_none());
            record.inbox.jobs.pop_last().unwrap();
        }
        record.inbox.jobs.pop_last().unwrap();
        assert!(
            store
                .compare_exchange(&scope, None, &record, None)
                .await
                .unwrap()
        );
        let control = record.control();
        let revision = Some(control.state_revision);
        for additional_jobs in [1, 2] {
            let row = store
                .load_handoff_destination(&scope, revision, additional_jobs, 0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.row.control, control);
            let bodies = row.bodies.unwrap();
            assert_eq!(bodies.state, record.state);
            assert_eq!(bodies.inbox.unwrap().jobs, record.inbox.jobs);
        }

        let key = scope.storage_key();
        for (definition, state_damaged) in [(INBOX, false), (STATE, true)] {
            let txn = store.db.begin_write().unwrap();
            {
                let mut table = txn.open_table(definition).unwrap();
                let mut damaged = table.get(key.as_str()).unwrap().unwrap().value().to_vec();
                damaged[0] ^= 1;
                table.insert(key.as_str(), damaged.as_slice()).unwrap();
            }
            txn.commit().unwrap();

            assert!(matches!(
                store.load_handoff_destination(&scope, revision, 1, 0).await,
                Err(StoreError::Corrupt(_))
            ));
            let state_only = store.load_handoff_destination(&scope, revision, 0, 0).await;
            if state_damaged {
                assert!(matches!(state_only, Err(StoreError::Corrupt(_))));
            } else {
                let row = state_only.unwrap().unwrap();
                assert_eq!(row.row.control, control);
                assert!(row.bodies.unwrap().inbox.is_none());
            }

            for additional_jobs in [3, usize::MAX] {
                let row = store
                    .load_handoff_destination(&scope, revision, additional_jobs, 0)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(row.row.control, control);
                assert!(row.bodies.is_none());
            }
        }

        for revision in [None, Some(control.state_revision + 1)] {
            let row = store
                .load_handoff_destination(&scope, revision, 1, 0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.row.control, control);
            assert!(row.bodies.is_none());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn handoff_destination_checks_bodies_only_after_the_lease_expires() {
        for with_inbox_lease in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
            let scope = Scope::private(BotId(1), UserId(1));
            let ttl = Duration::from_secs(5);
            if with_inbox_lease {
                let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
                inbox.ingest(inline_query(scope.clone())).await.unwrap();
                inbox.claim(&scope, ttl).await.unwrap().unwrap();
            } else {
                Repository::new(store.clone())
                    .claim(&scope, Uuid::new_v4(), ttl)
                    .await
                    .unwrap();
            }
            let control = store.load_control(&scope).await.unwrap().unwrap();
            let expiry = if with_inbox_lease {
                control.inbox.lease.unwrap().expires_at_ms
            } else {
                control.lease.unwrap().expires_at_ms
            };
            let revision = Some(control.state_revision);
            let row = store
                .load_handoff_destination(&scope, revision, 1, expiry)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.row.control, control);
            assert!(row.bodies.unwrap().inbox.is_some());

            let key = scope.storage_key();
            let txn = store.db.begin_write().unwrap();
            {
                let mut table = txn.open_table(STATE).unwrap();
                let mut damaged = table.get(key.as_str()).unwrap().unwrap().value().to_vec();
                damaged[0] ^= 1;
                table.insert(key.as_str(), damaged.as_slice()).unwrap();
            }
            txn.commit().unwrap();

            for additional_jobs in [0, 1] {
                let row = store
                    .load_handoff_destination(&scope, revision, additional_jobs, expiry - 1)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(row.row.control, control);
                assert!(row.bodies.is_none());
                assert!(matches!(
                    store
                        .load_handoff_destination(&scope, revision, additional_jobs, expiry)
                        .await,
                    Err(StoreError::Corrupt(_))
                ));
            }
        }
    }

    #[tokio::test]
    async fn a_verified_install_can_confirm_and_replay_with_both_state_bodies_damaged() {
        use crate::{
            codec::binary,
            lifecycle::handoff::{Config, Error, Journal, Receipt, Status},
            scheduler::{Calendar, JobId, Schedule},
        };
        use tokio_util::sync::CancellationToken;

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let journal = Journal::new(store.clone(), Default::default()).unwrap();
        let mut plan = handoff_plan();
        plan.jobs.push(
            Schedule::calendar(
                JobId("scheduled".into()),
                "job".into(),
                serde_json::json!({"zero": -0.0}),
                Calendar::daily("UTC", "23:59:59.999".parse().unwrap()).unwrap(),
                0,
            )
            .unwrap(),
        );
        let cancel = CancellationToken::new();
        // Save the frozen source before resuming the reference journal to
        // install the destination. Import both snapshots as new redb rows.
        let reference = Arc::new(MemoryStore::default());
        let initial = Record::default();
        assert!(
            reference
                .compare_exchange(&plan.source, None, &initial, None)
                .await
                .unwrap()
        );
        let config = Config::default();
        let receipt = Receipt {
            id: plan.id,
            source: plan.source.clone(),
            destination: plan.destination.clone(),
            digest: binary::digest(&plan, config.max_plan_bytes).unwrap(),
            installed_revision: 1,
        };
        let handoff = serde_json::from_value(serde_json::json!({
            "outgoing": {
                "receipt": receipt,
                "source_revision": plan.source_revision,
                "plan": plan,
                "cooldown": initial.state.cooldown_until,
            },
            "incoming": null,
            "aborted": [],
        }))
        .unwrap();
        let before = reference.load_handoff(&plan.source).await.unwrap().unwrap();
        assert!(
            reference
                .compare_exchange_handoff(&plan.source, &before, handoff, None)
                .await
                .unwrap()
                .is_some()
        );
        let frozen = reference.load(&plan.source).await.unwrap().unwrap();
        assert_eq!(
            Journal::new(reference.clone(), config)
                .unwrap()
                .run(&plan, &cancel)
                .await
                .unwrap(),
            receipt
        );
        let installed = reference.load(&plan.destination).await.unwrap().unwrap();
        for (scope, mut row) in [(&plan.source, frozen), (&plan.destination, installed)] {
            row.version = 0;
            assert!(
                store
                    .compare_exchange(scope, None, &row, None)
                    .await
                    .unwrap()
            );
        }

        let source_key = plan.source.storage_key();
        let key = plan.destination.storage_key();
        let txn = store.db.begin_write().unwrap();
        {
            let mut states = txn.open_table(STATE).unwrap();
            for key in [&source_key, &key] {
                let mut corrupt = states.get(key.as_str()).unwrap().unwrap().value().to_vec();
                corrupt[0] ^= 1;
                states.insert(key.as_str(), corrupt.as_slice()).unwrap();
            }
        }
        txn.commit().unwrap();

        assert!(matches!(
            store.load(&plan.destination).await,
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            journal
                .inspect(&plan.source, plan.id, &cancel)
                .await
                .unwrap(),
            Some(Status::Frozen(frozen)) if frozen.as_ref() == &plan
        ));
        assert!(matches!(
            journal.abort(&plan.source, plan.id, &cancel).await,
            Err(Error::Store(StoreError::Conflict))
        ));
        assert_eq!(journal.run(&plan, &cancel).await.unwrap(), receipt);
        assert_eq!(
            journal
                .inspect(&plan.source, plan.id, &cancel)
                .await
                .unwrap(),
            Some(Status::Complete(Arc::new(receipt.clone())))
        );
        assert!(matches!(
            store.load(&plan.destination).await,
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            store.load_state(&plan.source).await,
            Err(StoreError::Corrupt(_))
        ));
        assert_eq!(journal.run(&plan, &cancel).await.unwrap(), receipt);
    }

    #[tokio::test]
    async fn handoff_skips_both_source_payloads_and_preserves_wide_cooldown() {
        use crate::{lifecycle::handoff::Journal, rate::Deadline};
        use tokio_util::sync::CancellationToken;

        for already_frozen in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
            let plan = handoff_plan();
            let cancel = CancellationToken::new();
            let journal = Journal::new(store.clone(), Default::default()).unwrap();
            let mut initial = Record::default();
            let cooldown = Deadline::from_millis(u128::from(u64::MAX) + 1);
            initial.state.cooldown_until = cooldown;
            assert!(
                store
                    .compare_exchange(&plan.source, None, &initial, None)
                    .await
                    .unwrap()
            );
            let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
            inbox
                .ingest(inline_query(plan.source.clone()))
                .await
                .unwrap();
            if already_frozen {
                let reference = Arc::new(MemoryStore::default());
                assert!(
                    reference
                        .compare_exchange(&plan.source, None, &Record::default(), None)
                        .await
                        .unwrap()
                );
                let receipt = Journal::new(reference, Default::default())
                    .unwrap()
                    .run(&plan, &cancel)
                    .await
                    .unwrap();
                let before = store.load_handoff(&plan.source).await.unwrap().unwrap();
                let mut handoff = serde_json::json!({
                    "outgoing": {"receipt": receipt, "source_revision": before.control.state_revision,
                                 "plan": plan, "cooldown": Deadline::default()},
                    "incoming": null,
                    "aborted": [],
                });
                assert!(matches!(
                    store
                        .compare_exchange_handoff(
                            &plan.source,
                            &before,
                            serde_json::from_value(handoff.clone()).unwrap(),
                            None,
                        )
                        .await,
                    Err(StoreError::Corrupt(_))
                ));
                assert_eq!(
                    store.load_control(&plan.source).await.unwrap(),
                    Some(before.control)
                );
                handoff["outgoing"]["cooldown"] = serde_json::to_value(cooldown).unwrap();
                assert!(
                    store
                        .compare_exchange_handoff(
                            &plan.source,
                            &before,
                            serde_json::from_value(handoff).unwrap(),
                            None,
                        )
                        .await
                        .unwrap()
                        .is_some()
                );
            }
            let key = plan.source.storage_key();
            let write = store.db.begin_write().unwrap();
            for definition in [STATE, INBOX] {
                let mut table = write.open_table(definition).unwrap();
                let mut bytes = table.get(key.as_str()).unwrap().unwrap().value().to_vec();
                bytes[0] ^= 1;
                table.insert(key.as_str(), bytes.as_slice()).unwrap();
            }
            write.commit().unwrap();
            assert!(matches!(
                store.load(&plan.source).await,
                Err(StoreError::Corrupt(_))
            ));
            let receipt = journal.run(&plan, &cancel).await.unwrap();
            assert_eq!(journal.run(&plan, &cancel).await.unwrap(), receipt);
            let destination = store.load_state(&plan.destination).await.unwrap().unwrap();
            assert_eq!(destination.state.cooldown_until, cooldown);
            assert!(matches!(
                store.load(&plan.source).await,
                Err(StoreError::Corrupt(_))
            ));
        }
    }

    #[tokio::test]
    async fn jobless_install_retains_inbox_bytes_but_requires_their_stored_length() {
        use crate::lifecycle::handoff::{Error, Journal};
        use tokio_util::sync::CancellationToken;

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let journal = Journal::new(store.clone(), Default::default()).unwrap();
        let mut plan = handoff_plan();
        let record = Record::default();
        let expected = record.control();
        plan.destination_revision = Some(expected.state_revision);
        for scope in [&plan.source, &plan.destination] {
            assert!(
                store
                    .compare_exchange(scope, None, &record, None)
                    .await
                    .unwrap()
            );
        }
        let key = plan.destination.storage_key();
        let cancel = CancellationToken::new();
        let txn = store.db.begin_write().unwrap();
        let mut damaged = {
            let mut inboxes = txn.open_table(INBOX).unwrap();
            let mut bytes = inboxes
                .remove(key.as_str())
                .unwrap()
                .unwrap()
                .value()
                .to_vec();
            bytes[0] ^= 1;
            bytes
        };
        txn.commit().unwrap();

        assert!(matches!(
            journal.run(&plan, &cancel).await,
            Err(Error::Store(StoreError::Corrupt(_)))
        ));
        assert_eq!(
            store.load_control(&plan.destination).await.unwrap(),
            Some(expected)
        );

        let txn = store.db.begin_write().unwrap();
        let last = damaged.pop().unwrap();
        txn.open_table(INBOX)
            .unwrap()
            .insert(key.as_str(), damaged.as_slice())
            .unwrap();
        txn.commit().unwrap();
        assert!(matches!(
            journal.run(&plan, &cancel).await,
            Err(Error::Store(StoreError::Corrupt(_)))
        ));
        assert_eq!(
            store.load_control(&plan.destination).await.unwrap(),
            Some(expected)
        );

        let txn = store.db.begin_write().unwrap();
        damaged.push(last);
        txn.open_table(INBOX)
            .unwrap()
            .insert(key.as_str(), damaged.as_slice())
            .unwrap();
        txn.commit().unwrap();
        let receipt = journal.run(&plan, &cancel).await.unwrap();
        assert_eq!(journal.run(&plan, &cancel).await.unwrap(), receipt);
        let txn = store.db.begin_read().unwrap();
        let inboxes = txn.open_table(INBOX).unwrap();
        assert_eq!(
            inboxes.get(key.as_str()).unwrap().unwrap().value(),
            damaged.as_slice()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn bounded_freeze_and_abort_only_touch_handoff_and_readiness() {
        use crate::lifecycle::handoff::{Journal, Status};
        use tokio_util::sync::CancellationToken;

        let plan = handoff_plan();
        let cancel = CancellationToken::new();
        let reference = Arc::new(MemoryStore::default());
        assert!(
            reference
                .compare_exchange(&plan.source, None, &Record::default(), None)
                .await
                .unwrap()
        );
        let receipt = Journal::new(reference, Default::default())
            .unwrap()
            .run(&plan, &cancel)
            .await
            .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        let event = inline_query(plan.source.clone());
        inbox.ingest(event.clone()).await.unwrap();
        let before = store.load_handoff(&plan.source).await.unwrap().unwrap();
        let handoff: Metadata = serde_json::from_value(serde_json::json!({
            "outgoing": {"receipt": receipt, "source_revision": before.control.state_revision, "plan": plan, "cooldown": "0"},
            "incoming": null,
            "aborted": [],
        })).unwrap();

        let key = plan.source.storage_key();
        let txn = store.db.begin_write().unwrap();
        {
            let mut states = txn.open_table(STATE).unwrap();
            let mut damaged = states.get(key.as_str()).unwrap().unwrap().value().to_vec();
            damaged[0] ^= 1;
            states.insert(key.as_str(), damaged.as_slice()).unwrap();
        }
        txn.commit().unwrap();

        let gate = store.writer.lock().await;
        let cutoff = tokio::time::Instant::now() + Duration::from_millis(100);
        let deadline = WriteDeadline::proposal(&store.clock, cutoff);
        let mut write = std::pin::pin!(store.compare_exchange_handoff(
            &plan.source,
            &before,
            handoff.clone(),
            Some(deadline),
        ));
        std::future::poll_fn(|cx| {
            assert!(write.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        tokio::time::advance(Duration::from_millis(100)).await;
        drop(gate);
        assert_eq!(write.await, Err(StoreError::ProposalExpired));
        assert_eq!(
            store.load_control(&plan.source).await.unwrap(),
            Some(before.control)
        );
        assert_eq!(
            store
                .scan_ready(None, u64::MAX, 2)
                .await
                .unwrap()
                .into_parts()
                .0
                .as_slice(),
            std::slice::from_ref(&plan.source)
        );

        let pending = store
            .compare_exchange_handoff(&plan.source, &before, handoff, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            store.load_control(&plan.source).await.unwrap(),
            Some(pending)
        );
        assert!(pending.handoff_pending);
        assert_eq!(pending.fence, before.control.fence + 1);
        assert_eq!(pending.inbox.fence, before.control.inbox.fence + 1);
        assert_eq!(pending.state_revision, before.control.state_revision + 1);
        let frozen = store.load_handoff(&plan.source).await.unwrap().unwrap();
        assert!(
            store
                .scan_ready(None, u64::MAX, 2)
                .await
                .unwrap()
                .into_parts()
                .0
                .is_empty()
        );

        let journal = Journal::new(store.clone(), Default::default()).unwrap();
        for definition in [STATE, INBOX] {
            let txn = store.db.begin_write().unwrap();
            let mut bytes = txn
                .open_table(definition)
                .unwrap()
                .remove(key.as_str())
                .unwrap()
                .unwrap()
                .value()
                .to_vec();
            txn.commit().unwrap();

            assert!(matches!(
                journal.abort(&plan.source, plan.id, &cancel).await,
                Err(crate::lifecycle::handoff::Error::Store(
                    StoreError::Corrupt(_)
                ))
            ));
            let last = bytes.pop().unwrap();
            let txn = store.db.begin_write().unwrap();
            txn.open_table(definition)
                .unwrap()
                .insert(key.as_str(), bytes.as_slice())
                .unwrap();
            txn.commit().unwrap();
            assert!(matches!(
                journal.abort(&plan.source, plan.id, &cancel).await,
                Err(crate::lifecycle::handoff::Error::Store(
                    StoreError::Corrupt(_)
                ))
            ));
            assert_eq!(
                store.load_control(&plan.source).await.unwrap(),
                Some(pending)
            );
            assert!(
                store
                    .scan_ready(None, u64::MAX, 2)
                    .await
                    .unwrap()
                    .into_parts()
                    .0
                    .is_empty()
            );

            bytes.push(last);
            let txn = store.db.begin_write().unwrap();
            txn.open_table(definition)
                .unwrap()
                .insert(key.as_str(), bytes.as_slice())
                .unwrap();
            txn.commit().unwrap();
        }
        journal.abort(&plan.source, plan.id, &cancel).await.unwrap();
        let row = store.load_handoff(&plan.source).await.unwrap().unwrap();
        assert_eq!(row.control.state_revision, pending.state_revision + 1);
        assert_eq!(row.control.inbox, pending.inbox);
        assert!(!row.control.frozen);
        assert!(
            store
                .compare_exchange_handoff(&plan.source, &frozen, row.handoff, None)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            journal
                .inspect(&plan.source, plan.id, &cancel)
                .await
                .unwrap(),
            Some(Status::Aborted {
                digest: receipt.digest
            })
        );
        assert_eq!(
            store
                .scan_ready(None, u64::MAX, 2)
                .await
                .unwrap()
                .into_parts()
                .0
                .as_slice(),
            std::slice::from_ref(&plan.source)
        );
        let mut rows = store
            .load_inboxes(std::slice::from_ref(&plan.source))
            .await
            .unwrap();
        assert_eq!(*rows.pop().unwrap().unwrap().inbox.queue[0].envelope, event);
        assert!(matches!(
            store.load_state(&plan.source).await,
            Err(StoreError::Corrupt(_))
        ));
    }

    #[tokio::test]
    async fn batch_budget_counts_duplicate_slots_and_only_projected_fragments() {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(dir.path().join("store")).unwrap();
        let scope = Scope::private(BotId(1), UserId(1));
        let mut record = Record::default();
        record
            .state
            .data
            .insert("wide".into(), serde_json::Value::String("x".repeat(8192)));
        assert!(
            store
                .compare_exchange(&scope, None, &record, None)
                .await
                .unwrap()
        );
        let one =
            BatchKeys::with_limit(std::slice::from_ref(&scope), MAX_SCOPE_KEY_BYTES, 0).unwrap();
        let repeated = BatchKeys::with_limit(
            &[scope.clone(), scope],
            MAX_SCOPE_KEY_BYTES,
            MAX_BATCH_BYTES as usize,
        )
        .unwrap();
        let txn = store.db.begin_read().unwrap();
        let single =
            batch_controls(&txn, &one, |parts| parts.into_iter().sum(), 0).unwrap()[0].unwrap();
        let [state, inbox, handoff] = single.projected_lengths();
        let full = |parts: [usize; 3]| parts.into_iter().sum();
        let budget = (state + inbox + handoff) as u64;
        assert!(matches!(
            batch_controls(&txn, &repeated, full, budget),
            Err(StoreError::BatchCapacity)
        ));
        let rows = batch_controls(&txn, &repeated, inbox_bytes, 2 * inbox as u64).unwrap();
        assert_eq!(rows[0].unwrap().control, record.control());
        assert!(rows[1].is_none());
        assert!(matches!(
            batch_controls(&txn, &repeated, inbox_bytes, 2 * inbox as u64 - 1),
            Err(StoreError::BatchCapacity)
        ));
    }

    #[tokio::test]
    async fn state_batch_ignores_large_inbox_and_preserves_input_slots() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let [other, missing, scope] = [1, 2, 3].map(|id| Scope::private(BotId(1), UserId(id)));
        let mut record = Record::default();
        record
            .state
            .data
            .insert("other".into(), serde_json::Value::Bool(true));
        assert!(
            store
                .compare_exchange(&other, None, &record, None)
                .await
                .unwrap()
        );
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        let mut event = inline_query(scope.clone());
        event.raw = Some(RawUpdate {
            format: RawFormat::Mtproto { layer: 1 },
            bytes: bytes::Bytes::from(vec![255; 8192]),
        });
        inbox.ingest(event).await.unwrap();
        let scopes = [scope.clone(), missing, other.clone(), scope.clone()];
        let keys =
            BatchKeys::with_limit(&scopes, MAX_SCOPE_KEY_BYTES, MAX_BATCH_BYTES as usize).unwrap();
        let projected = {
            let txn = store.db.begin_read().unwrap();
            let controls = txn.open_table(CONTROL).unwrap();
            let [state, inbox, _] = load_control(&controls, &scope.storage_key())
                .unwrap()
                .unwrap()
                .projected_lengths();
            let other_state = load_control(&controls, &other.storage_key())
                .unwrap()
                .unwrap()
                .lengths[0];
            let limit = (2 * state + other_state) as u64;
            assert!(inbox as u64 > limit);
            assert!(matches!(
                batch_controls(&txn, &keys, inbox_bytes, limit),
                Err(StoreError::BatchCapacity)
            ));
            assert!(matches!(
                batch_states(&txn, &keys, limit - 1),
                Err(StoreError::BatchCapacity)
            ));
            let one = BatchKeys::with_limit(&scopes[..1], MAX_SCOPE_KEY_BYTES, 0).unwrap();
            assert!(batch_states(&txn, &one, 0).unwrap()[0].is_some());
            keys.finish(batch_states(&txn, &keys, limit).unwrap())
        };
        let expected = store.load_state(&scope).await.unwrap().unwrap();
        let rows = store.load_states(&scopes).await.unwrap();
        for rows in [projected, rows] {
            for i in [0, 3] {
                let row = rows[i].as_ref().unwrap();
                assert_eq!(row.control, expected.control);
                assert_eq!(row.state, expected.state);
            }
            assert!(rows[1].is_none());
            let row = rows[2].as_ref().unwrap();
            assert_eq!(row.control, record.control());
            assert_eq!(row.state, record.state);
        }
    }

    #[tokio::test]
    async fn oversized_batch_still_checks_later_control_and_ready_index() {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(dir.path().join("store")).unwrap();
        let scopes = [1, 2].map(|id| Scope::private(BotId(1), UserId(id)));
        for scope in &scopes {
            assert!(
                store
                    .compare_exchange(scope, None, &Record::default(), None)
                    .await
                    .unwrap()
            );
        }
        let key = scopes[1].storage_key();
        let keys =
            BatchKeys::with_limit(&scopes, MAX_SCOPE_KEY_BYTES, MAX_BATCH_BYTES as usize).unwrap();
        let preflight = || {
            let txn = store.db.begin_read().unwrap();
            (
                batch_controls(&txn, &keys, inbox_bytes, 0),
                batch_states(&txn, &keys, 0),
            )
        };
        assert!(matches!(
            preflight(),
            (
                Err(StoreError::BatchCapacity),
                Err(StoreError::BatchCapacity)
            )
        ));

        let txn = store.db.begin_write().unwrap();
        txn.open_table(READY_AT)
            .unwrap()
            .insert(key.as_str(), u64::MAX)
            .unwrap();
        txn.commit().unwrap();
        assert!(matches!(
            preflight(),
            (Err(StoreError::Corrupt(_)), Err(StoreError::Corrupt(_)))
        ));

        let txn = store.db.begin_write().unwrap();
        txn.open_table(READY_AT)
            .unwrap()
            .remove(key.as_str())
            .unwrap();
        {
            let mut controls = txn.open_table(CONTROL).unwrap();
            let mut bytes = *controls.get(key.as_str()).unwrap().unwrap().value();
            bytes[0] ^= 1;
            controls.insert(key.as_str(), &bytes).unwrap();
        }
        txn.commit().unwrap();
        assert!(matches!(
            preflight(),
            (Err(StoreError::Corrupt(_)), Err(StoreError::Corrupt(_)))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn inbox_lease_cas_cannot_release_after_waiting_past_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let scope = Scope::private(BotId(1), UserId(1));
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        inbox.ingest(inline_query(scope.clone())).await.unwrap();
        inbox
            .claim(&scope, Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        let expected = store.load_control(&scope).await.unwrap().unwrap();
        let deadline =
            WriteDeadline::from_clock(&store.clock, expected.inbox.lease.unwrap().expires_at_ms)
                .unwrap();
        let mut released = expected;
        released.version += 1;
        released.inbox.lease = None;

        let gate = store.writer.lock().await;
        let mut write = std::pin::pin!(store.compare_exchange_lease(
            &scope,
            expected,
            released,
            Some(deadline),
        ));
        std::future::poll_fn(|cx| {
            assert!(write.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        tokio::time::advance(Duration::from_secs(6)).await;
        drop(gate);

        assert_eq!(write.await, Err(StoreError::LeaseLost));
        assert_eq!(
            store.load(&scope).await.unwrap().unwrap().control(),
            expected
        );
    }

    #[tokio::test(start_paused = true)]
    async fn ordinary_completion_cannot_commit_after_waiting_past_inbox_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let scope = Scope::private(BotId(1), UserId(1));
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        inbox.ingest(inline_query(scope.clone())).await.unwrap();
        let claim = inbox
            .claim(&scope, Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        let expected = store.load_control(&scope).await.unwrap().unwrap();
        let gate = store.writer.lock().await;
        let mut completion = std::pin::pin!(inbox.complete(&claim));
        std::future::poll_fn(|cx| {
            assert!(completion.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        tokio::time::advance(Duration::from_secs(6)).await;
        drop(gate);
        assert_eq!(completion.await, Err(StoreError::LeaseLost));
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
        let next = inbox
            .claim(&scope, Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.entry.sequence, claim.entry.sequence);
        assert_eq!(next.attempt, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn state_write_waiting_on_writer_respects_the_earlier_proposal_or_lease_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let repository = Repository::new(store.clone());
        let cases = [(false, false), (false, true), (true, false), (true, true)];
        for (compound, proposal_first) in cases {
            let scope = Scope::private(
                BotId(1),
                UserId(1 + i64::from(proposal_first) + 2 * i64::from(compound)),
            );
            repository
                .claim(&scope, Uuid::new_v4(), Duration::from_secs(5))
                .await
                .unwrap();
            let mut next = store.load_state(&scope).await.unwrap().unwrap();
            let expected = next.control;
            let cutoff = Instant::now() + Duration::from_secs(if proposal_first { 1 } else { 10 });
            let deadline = WriteDeadline::for_proposal(
                &store.clock,
                expected.lease.unwrap().expires_at_ms,
                Some(cutoff),
            )
            .unwrap();
            next.control.version += 1;
            next.control.state_revision += 1;
            next.state
                .data
                .insert("late".into(), serde_json::Value::Bool(true));
            let inbox = Partition::default();

            let gate = store.writer.lock().await;
            let mut write = std::pin::pin!(store.compare_exchange_state(
                &scope,
                expected,
                &next,
                compound.then_some(&inbox),
                Some(deadline)
            ));
            std::future::poll_fn(|cx| {
                assert!(write.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            tokio::time::advance(deadline.local - Instant::now()).await;
            drop(gate);

            let error = if proposal_first {
                StoreError::ProposalExpired
            } else {
                StoreError::LeaseLost
            };
            assert_eq!(write.await, Err(error));
            let stored = store.load_state(&scope).await.unwrap().unwrap();
            assert_eq!(stored.control, expected);
            assert!(stored.state.data.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn inbox_lease_cas_without_deadline_cannot_extend_after_waiting_past_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let scope = Scope::private(BotId(1), UserId(1));
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        inbox.ingest(inline_query(scope.clone())).await.unwrap();
        inbox
            .claim(&scope, Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        let expected = store.load_control(&scope).await.unwrap().unwrap();
        let expires_at = expected.inbox.lease.unwrap().expires_at_ms;
        let mut extended = expected;
        extended.version += 1;
        extended.inbox.lease.as_mut().unwrap().expires_at_ms += 10_000;

        let gate = store.writer.lock().await;
        let mut write =
            std::pin::pin!(store.compare_exchange_lease(&scope, expected, extended, None));
        std::future::poll_fn(|cx| {
            assert!(write.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let expiry = store.clock.instant_at_ms(expires_at).unwrap();
        tokio::time::advance(expiry - tokio::time::Instant::now()).await;
        drop(gate);

        assert_eq!(write.await, Err(StoreError::LeaseLost));
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
        assert_eq!(
            store
                .scan_ready(None, expires_at, 1)
                .await
                .unwrap()
                .into_parts()
                .0,
            std::slice::from_ref(&scope)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn first_insert_waiting_past_either_lease_expiry_leaves_no_record_or_index() {
        use crate::inbox::{Entry, Partition};

        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(dir.path().join("store")).unwrap();
        let scope = Scope::private(BotId(1), UserId(1));
        for (render_ttl, inbox_ttl) in [(100, 500), (500, 100)] {
            let now = store.clock.now();
            let lease = |owner, ttl| Lease {
                token: LeaseToken {
                    owner: Uuid::from_u128(owner),
                    fence: 1,
                },
                expires_at_ms: now + ttl,
            };
            let next = Record {
                fence: 1,
                lease: Some(lease(1, render_ttl)),
                inbox: Partition {
                    next_sequence: 1,
                    fence: 1,
                    lease: Some(lease(2, inbox_ttl)),
                    head_attempts: 1,
                    queue: [Entry::pending(0, inline_query(scope.clone()), None)].into(),
                    ..Default::default()
                },
                ..Default::default()
            };

            let gate = store.writer.lock().await;
            let mut write = std::pin::pin!(store.compare_exchange(&scope, None, &next, None));
            std::future::poll_fn(|cx| {
                assert!(write.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            tokio::time::advance(Duration::from_millis(101)).await;
            drop(gate);

            assert_eq!(write.await, Err(StoreError::LeaseLost));
            assert!(store.load(&scope).await.unwrap().is_none());
            let txn = store.db.begin_read().unwrap();
            assert!(txn.open_table(READY_AT).unwrap().is_empty().unwrap());
            assert!(txn.open_table(READY).unwrap().is_empty().unwrap());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn state_creation_waiting_past_its_proposal_deadline_leaves_no_record() {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(dir.path().join("store")).unwrap();
        let scope = Scope::private(BotId(1), UserId(1));
        let cutoff = Instant::now() + Duration::from_secs(1);
        let deadline = WriteDeadline::proposal(&store.clock, cutoff);
        let mut next = StateRow::default();
        next.state.data.insert("quota".into(), true.into());

        let gate = store.writer.lock().await;
        let mut write =
            std::pin::pin!(write_state(&store, &scope, None, &mut next, Some(deadline)));
        std::future::poll_fn(|cx| {
            assert!(write.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        tokio::time::advance(cutoff - Instant::now()).await;
        drop(gate);

        assert_eq!(write.await, Err(StoreError::ProposalExpired));
        assert!(store.load(&scope).await.unwrap().is_none());
        assert!(store.scan(None, 1).await.unwrap().scopes().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn expiry_or_cancellation_after_staging_rolls_back_payload_and_ready_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let scope = Scope::private(BotId(1), UserId(1));
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        inbox.ingest(inline_query(scope.clone())).await.unwrap();
        let original = store.load(&scope).await.unwrap().unwrap();
        let expected = original.control();
        let due = expected.ready_at_ms().unwrap();
        let key = scope.storage_key();
        let cutoff = Instant::now() + Duration::from_secs(1);
        let deadline = WriteDeadline::proposal(&store.clock, cutoff);
        let mut state = original.state.clone();
        state.data.insert("updated".into(), true.into());
        let mut bytes = Vec::new();
        parts::encode(
            &key,
            Part::State,
            &state,
            &mut bytes,
            record_limit(key.len()),
        )
        .unwrap();
        for deadline in [None, Some(deadline)] {
            let (staged, staging_done) = tokio::sync::oneshot::channel();
            let (resume, resume_worker) = tokio::sync::oneshot::channel();
            let writer = store.writer.clone().lock_owned().await;
            let key = key.clone();
            let bytes = bytes.clone();
            let mut write = Box::pin(store.write(
                writer,
                WriteGuards::from_deadline(deadline),
                deadline,
                move |txn, attempt, _| {
                    set_ready_at(txn, &key, Some(due), Some(due + 1), || {
                        attempt.check_staging()
                    })?;
                    txn.open_table(STATE)
                        .map_err(db_error)?
                        .insert(key.as_str(), bytes.as_slice())
                        .map_err(db_error)?;
                    staged.send(()).unwrap();
                    resume_worker.blocking_recv().unwrap();
                    Ok(true)
                },
            ));
            tokio::select! {
                staged = staging_done => staged.unwrap(),
                result = &mut write => panic!("write returned before staging: {result:?}"),
            }
            if deadline.is_some() {
                tokio::time::advance(cutoff - Instant::now()).await;
                resume.send(()).unwrap();
                assert_eq!(write.await, Err(StoreError::ProposalExpired));
            } else {
                drop(write);
                resume.send(()).unwrap();
                // Wait for the blocking transaction to finish rolling back.
                drop(store.writer.lock().await);
            }
            let restored = store.load(&scope).await.unwrap().unwrap();
            assert_eq!(restored.control(), expected);
            assert_eq!(restored.state, original.state);
            assert_eq!(
                store.scan_ready(None, due, 1).await.unwrap().into_parts().0,
                std::slice::from_ref(&scope)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn full_cas_rejects_stale_control_and_waits_until_exact_render_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let scope = Scope::private(BotId(1), UserId(1));
        Repository::new(store.clone())
            .claim_with_state(&scope, Uuid::new_v4(), Duration::from_secs(5))
            .await
            .unwrap();
        let mut next = store.load(&scope).await.unwrap().unwrap();
        let expected = next.control();
        let until_ms = expected.lease.unwrap().expires_at_ms;
        next.version += 1;
        next.lease = None;

        let mut stale = expected;
        stale.lease.as_mut().unwrap().expires_at_ms += 1;
        assert_eq!(
            store
                .compare_exchange(&scope, Some(stale), &next, None)
                .await,
            Ok(false)
        );
        assert_eq!(
            store
                .compare_exchange(&scope, Some(expected), &next, None)
                .await,
            Err(StoreError::Busy { until_ms })
        );
        let expiry = store.clock.instant_at_ms(until_ms).unwrap();
        tokio::time::advance(expiry - tokio::time::Instant::now()).await;
        assert_eq!(store.clock.now(), until_ms);
        assert_eq!(
            store
                .compare_exchange(&scope, Some(expected), &next, None)
                .await,
            Ok(true)
        );
    }

    #[tokio::test]
    async fn matched_lease_cas_does_not_repair_an_inconsistent_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let scope = Scope::private(BotId(1), UserId(1));
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        inbox.ingest(inline_query(scope.clone())).await.unwrap();
        inbox
            .claim(&scope, std::time::Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        let expected = store.load_control(&scope).await.unwrap().unwrap();
        let key = scope.storage_key();
        let txn = store.db.begin_write().unwrap();
        txn.open_table(READY_AT)
            .unwrap()
            .insert(key.as_str(), 0)
            .unwrap();
        txn.commit().unwrap();
        let mut released = expected;
        released.version += 1;
        released.inbox.lease = None;
        assert!(matches!(
            store
                .compare_exchange_lease(&scope, expected, released, None)
                .await,
            Err(StoreError::Corrupt(_))
        ));
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
    }

    #[tokio::test]
    async fn missing_ready_member_is_rejected_by_discovery_reads_and_cas() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let scope = Scope::private(BotId(1), UserId(1));
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        inbox.ingest(inline_query(scope.clone())).await.unwrap();
        let next = store
            .load_inboxes(std::slice::from_ref(&scope))
            .await
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
        let expected = next.control;
        let key = scope.storage_key();
        let txn = store.db.begin_write().unwrap();
        let [state, inbox_bytes, handoff] = load_control(&txn.open_table(CONTROL).unwrap(), &key)
            .unwrap()
            .unwrap()
            .lengths;
        assert!(
            txn.open_table(READY)
                .unwrap()
                .remove(ready_member(expected.ready_at_ms().unwrap(), key.as_bytes()).as_slice())
                .unwrap()
                .is_some()
        );
        txn.commit().unwrap();

        assert!(matches!(
            inbox.discover(None, 1).await,
            Err(StoreError::Corrupt(_))
        ));
        let after = ReadyCursor::after_key(expected.ready_at_ms().unwrap(), key.as_str());
        assert!(matches!(
            store.scan_ready(Some(&after), u64::MAX, 1).await,
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            store.load(&scope).await,
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            store.load_inboxes(std::slice::from_ref(&scope)).await,
            Err(StoreError::Corrupt(_))
        ));
        let control = validate_inbox_cas(&scope, expected, &next.inbox).unwrap();
        assert!(matches!(
            store
                .compare_exchange_inbox(&scope, expected, &next.inbox, None)
                .await,
            Err(StoreError::Corrupt(_))
        ));
        for limit in [inbox_bytes - 1, state + inbox_bytes + handoff - 1] {
            assert!(matches!(
                store
                    .compare_exchange_fragments(
                        key.clone(),
                        expected,
                        control,
                        Fragments::Inbox(&next.inbox),
                        None,
                        limit,
                    )
                    .await,
                Err(StoreError::Corrupt(_))
            ));
        }
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
        assert!(matches!(
            store.load_if_changed(&scope, Some(expected.version)).await,
            Ok(RecordUpdate::Unchanged)
        ));
        assert!(matches!(
            store.load_if_changed(&scope, None).await,
            Err(StoreError::Corrupt(_))
        ));
    }

    #[tokio::test]
    async fn deadline_probe_rejects_a_scope_less_row_at_its_inclusive_bound() {
        use crate::scheduler::{Schedule, Scheduler};

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("store")).unwrap());
        let scope = Scope::private(BotId(1), UserId(1));
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        let at = u64::MAX;
        Scheduler::new(inbox.clone(), Default::default())
            .unwrap()
            .schedule(
                &scope,
                Schedule::once(
                    JobId("job".into()),
                    "job".into(),
                    serde_json::Value::Null,
                    at,
                ),
            )
            .await
            .unwrap();
        let key = scope.storage_key();
        let txn = store.db.begin_write().unwrap();
        {
            let mut ready = txn.open_table(READY).unwrap();
            assert!(
                ready
                    .remove(ready_member(at, key.as_bytes()).as_slice())
                    .unwrap()
                    .is_some()
            );
            assert!(
                ready
                    .insert(at.to_be_bytes().as_slice(), ())
                    .unwrap()
                    .is_none()
            );
        }
        txn.commit().unwrap();

        assert!(matches!(
            inbox.next_indexed_deadline(at - 1).await,
            Err(StoreError::Corrupt(message)) if message == "redb ready index member has no scope key"
        ));
        let after = ReadyCursor::after_key(at, "");
        let page = store.scan_ready(Some(&after), at - 1, 1).await.unwrap();
        assert_eq!(page.next_due_ms(), None);
        assert_eq!(page.into_parts(), (Vec::new(), None));
    }

    #[tokio::test]
    async fn a_truncated_ready_key_is_reported_on_scan_lookup_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store");
        let store = Arc::new(RedbStore::open(&path).unwrap());
        let scope = Scope::private(BotId(1), UserId(1));
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        inbox.ingest(inline_query(scope.clone())).await.unwrap();
        let at = store
            .load_control(&scope)
            .await
            .unwrap()
            .unwrap()
            .ready_at_ms()
            .unwrap();
        let member = ready_member(at, scope.storage_key().as_bytes());
        let txn = store.db.begin_write().unwrap();
        {
            let mut ready = txn.open_table(READY).unwrap();
            assert!(ready.remove(member.as_slice()).unwrap().is_some());
            assert!(
                ready
                    .insert(&member[..DEADLINE_BYTES - 1], ())
                    .unwrap()
                    .is_none()
            );
        }
        txn.commit().unwrap();

        assert!(matches!(
            store.scan_ready(None, at, 1).await,
            Err(StoreError::Corrupt(message)) if message == "truncated redb ready index deadline"
        ));
        assert!(matches!(
            store.load(&scope).await,
            Err(StoreError::Corrupt(_))
        ));
        drop(inbox);
        drop(store);
        assert!(matches!(
            RedbStore::open(&path),
            Err(StoreError::Corrupt(message)) if message == "truncated redb ready index deadline"
        ));
        assert!(matches!(
            visit_existing_records(&path, |_, _| Ok::<_, StoreError>(())),
            Err(StoreError::Corrupt(message)) if message == "truncated redb ready index deadline"
        ));
    }

    #[tokio::test]
    async fn reopen_rejects_a_deadline_index_that_traverses_out_of_order() {
        // Write the same keys and table type in reverse order to emulate
        // corrupt B-tree ordering without relying on redb's page layout.
        #[derive(Debug)]
        struct DescendingKey;

        impl Value for DescendingKey {
            type SelfType<'a> = &'a [u8];
            type AsBytes<'a> = &'a [u8];

            fn fixed_width() -> Option<usize> {
                None
            }

            fn from_bytes<'a>(data: &'a [u8]) -> Self::SelfType<'a>
            where
                Self: 'a,
            {
                data
            }

            fn as_bytes<'a, 'b: 'a>(value: &'a Self::SelfType<'b>) -> Self::AsBytes<'a>
            where
                Self: 'b,
            {
                value
            }

            fn type_name() -> TypeName {
                <&[u8] as Value>::type_name()
            }
        }

        impl Key for DescendingKey {
            fn compare(left: &[u8], right: &[u8]) -> Ordering {
                right.cmp(left)
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store");
        let store = Arc::new(RedbStore::open(&path).unwrap());
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        let mut members = Vec::new();
        for id in [1, 2] {
            let scope = Scope::private(BotId(1), UserId(id));
            inbox.ingest(inline_query(scope.clone())).await.unwrap();
            if id == 1 {
                // The first scope has a later deadline. Its member is
                // visited first in the reversed tree, bypassing the seek
                // and letting the walk catch the next key out of order.
                inbox
                    .claim(&scope, Duration::from_secs(10))
                    .await
                    .unwrap()
                    .unwrap();
            }
            let at = store
                .load_control(&scope)
                .await
                .unwrap()
                .unwrap()
                .ready_at_ms()
                .unwrap();
            members.push(ready_member(at, scope.storage_key().as_bytes()));
        }
        let txn = store.db.begin_write().unwrap();
        {
            let mut table = txn.open_table(READY).unwrap();
            for member in &members {
                assert!(table.remove(member.as_slice()).unwrap().is_some());
            }
        }
        {
            let mut table = txn
                .open_table(TableDefinition::<DescendingKey, ()>::new(READY.name()))
                .unwrap();
            for member in &members {
                assert!(table.insert(member.as_slice(), ()).unwrap().is_none());
            }
        }
        txn.commit().unwrap();
        drop(inbox);
        drop(store);

        assert!(matches!(
            RedbStore::open(path),
            Err(StoreError::Corrupt(message)) if message == "redb ready index keys are not strictly increasing"
        ));
    }

    #[tokio::test]
    async fn ready_scan_rejects_matching_indexes_for_an_idle_control() {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(dir.path().join("store")).unwrap();
        let scope = Scope::private(BotId(1), UserId(1));
        let record = Record::default();
        assert!(
            store
                .compare_exchange(&scope, None, &record, None)
                .await
                .unwrap()
        );
        let key = scope.storage_key();
        let txn = store.db.begin_write().unwrap();
        txn.open_table(READY_AT)
            .unwrap()
            .insert(key.as_str(), 1)
            .unwrap();
        txn.open_table(READY)
            .unwrap()
            .insert(ready_member(1, key.as_bytes()).as_slice(), ())
            .unwrap();
        txn.commit().unwrap();

        assert_eq!(
            store.load_control(&scope).await.unwrap(),
            Some(record.control())
        );
        assert!(matches!(
            store.scan_ready(None, 1, 1).await,
            Err(StoreError::Corrupt(_))
        ));
    }

    #[tokio::test]
    async fn reopen_validates_keys_beyond_the_payload_sample() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("store");
        let store = RedbStore::open(&path).unwrap();
        let first = Scope::private(BotId(1), UserId(1));
        let second = Scope::private(BotId(1), UserId(2));
        for scope in [&first, &second] {
            assert!(
                store
                    .compare_exchange(scope, None, &Record::default(), None)
                    .await
                    .unwrap()
            );
        }
        let key = second.storage_key();
        let malformed = format!("{key}|extra");
        assert!(first.storage_key() < malformed);
        let txn = store.db.begin_write().unwrap();
        {
            let mut controls = txn.open_table(CONTROL).unwrap();
            let stored = load_control(&controls, &key).unwrap().unwrap();
            controls.remove(key.as_str()).unwrap();
            controls
                .insert(malformed.as_str(), &stored.encode(&malformed))
                .unwrap();
        }
        for fragment in [STATE, INBOX, HANDOFF] {
            let mut table = txn.open_table(fragment).unwrap();
            let body = table
                .remove(key.as_str())
                .unwrap()
                .unwrap()
                .value()
                .to_vec();
            table.insert(malformed.as_str(), body.as_slice()).unwrap();
        }
        txn.commit().unwrap();
        drop(store);
        assert!(matches!(
            RedbStore::open(path),
            Err(StoreError::Corrupt(message)) if message == "invalid stored scope key"
        ));
    }

    #[tokio::test]
    async fn reopen_rejects_mismatched_fragment_keys_and_lengths_beyond_the_sample() {
        let directory = tempfile::tempdir().unwrap();
        let first = Scope::private(BotId(1), UserId(1));
        let second = Scope::private(BotId(1), UserId(2));
        let first_key = first.storage_key();
        let second_key = second.storage_key();
        for (index, fragment) in [STATE, INBOX, HANDOFF].into_iter().enumerate() {
            for move_key in [false, true] {
                let path = directory.path().join(format!("{index}-{move_key}"));
                let store = RedbStore::open(&path).unwrap();
                for scope in [&second, &first] {
                    assert!(
                        store
                            .compare_exchange(scope, None, &Record::default(), None)
                            .await
                            .unwrap()
                    );
                }
                let txn = store.db.begin_write().unwrap();
                {
                    let mut table = txn.open_table(fragment).unwrap();
                    let mut bytes = table
                        .remove(second_key.as_str())
                        .unwrap()
                        .unwrap()
                        .value()
                        .to_vec();
                    if move_key {
                        // Keep the row count and payload size unchanged.
                        table.insert("orphan", bytes.as_slice()).unwrap();
                    } else {
                        // Keep the key set and row count unchanged.
                        bytes.push(0);
                        table.insert(second_key.as_str(), bytes.as_slice()).unwrap();
                    }
                }
                txn.commit().unwrap();
                drop(store);
                let mut visited = Vec::new();
                let inspected = visit_existing_records(&path, |key, _| {
                    visited.push(key.to_owned());
                    Ok::<_, StoreError>(())
                });
                assert_eq!(inspected, Err(inconsistent_parts()));
                assert_eq!(visited.as_slice(), std::slice::from_ref(&first_key));
                assert!(
                    matches!(RedbStore::open(path), Err(error) if error == inconsistent_parts())
                );
            }
        }
    }

    #[tokio::test]
    async fn reopen_rejects_ready_scope_missing_from_both_indexes() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("store");
        let idle = Scope::private(BotId(1), UserId(42));
        let queued = Scope::private(BotId(1), UserId(43));
        let store = Arc::new(RedbStore::open(&path).unwrap());
        assert!(idle.storage_key() < queued.storage_key());
        assert!(
            store
                .compare_exchange(&idle, None, &Record::default(), None)
                .await
                .unwrap()
        );
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        inbox.ingest(inline_query(queued.clone())).await.unwrap();
        let at_ms = store
            .load_control(&queued)
            .await
            .unwrap()
            .unwrap()
            .ready_at_ms()
            .unwrap();
        drop(inbox);
        drop(store);
        drop(RedbStore::open(&path).unwrap());

        let db = Database::open(&path).unwrap();
        let txn = db.begin_write().unwrap();
        let key = queued.storage_key();
        assert!(
            txn.open_table(READY_AT)
                .unwrap()
                .remove(key.as_str())
                .unwrap()
                .is_some()
        );
        assert!(
            txn.open_table(READY)
                .unwrap()
                .remove(ready_member(at_ms, key.as_bytes()).as_slice())
                .unwrap()
                .is_some()
        );
        txn.commit().unwrap();
        db.close().unwrap();

        assert!(matches!(RedbStore::open(path), Err(StoreError::Corrupt(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn reopen_matches_ready_scope_keys_independently_of_deadline_order() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("store");
        let mut first = Scope::private(BotId(1), UserId(41));
        first.target = Target::Inline {
            id: "東京".repeat(200),
        };
        let idle = Scope::private(BotId(1), UserId(42));
        let mut second = Scope::private(BotId(1), UserId(43));
        second.target = Target::Inline {
            id: "é".repeat(50)
        };
        let last = Scope::private(BotId(1), UserId(44));
        let first_key = first.storage_key();
        let idle_key = idle.storage_key();
        assert!(first_key < idle_key && idle_key < last.storage_key());
        let store = Arc::new(RedbStore::open(&path).unwrap());
        assert!(
            store
                .compare_exchange(&idle, None, &Record::default(), None)
                .await
                .unwrap()
        );
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        for scope in [&first, &second, &last] {
            inbox.ingest(inline_query(scope.clone())).await.unwrap();
        }
        inbox
            .claim(&first, Duration::from_secs(20))
            .await
            .unwrap()
            .unwrap();
        inbox
            .claim(&second, Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        drop(inbox);
        drop(store);

        let store = RedbStore::open(&path).unwrap();
        let page = store.scan_ready(None, u64::MAX, 4).await.unwrap();
        assert_eq!(
            page.into_parts().0,
            [last.clone(), second.clone(), first.clone()]
        );
        let scopes = [last, first, second, idle];
        let records = store.load_batch(&scopes).await.unwrap();
        let inboxes = store.load_inboxes(&scopes).await.unwrap();
        for (record, inbox) in records.into_iter().zip(inboxes) {
            let record = record.unwrap();
            let indexed = record.control().ready_at_ms();
            let projected = inbox.unwrap();
            assert_eq!(record.control(), projected.control);
            assert_eq!(indexed.is_some(), !projected.inbox.queue.is_empty());
        }
        let txn = store.db.begin_write().unwrap();
        {
            let mut scopes = txn.open_table(READY_AT).unwrap();
            let deadline = scopes.remove(first_key.as_str()).unwrap().unwrap().value();
            // The metadata still reports the right counts, but the first
            // ready scope has been replaced by a different scope.
            assert!(
                scopes
                    .insert(idle_key.as_str(), deadline)
                    .unwrap()
                    .is_none()
            );
        }
        txn.commit().unwrap();
        drop(store);
        assert!(matches!(RedbStore::open(path), Err(StoreError::Corrupt(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn controls_and_binary_payloads_roundtrip_across_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("store");
        let scope = Scope::private(BotId(1), UserId(42));
        let other = Scope::private(BotId(1), UserId(43));
        let store = Arc::new(RedbStore::open(&path).unwrap());
        let mut event = inline_query(scope.clone());
        event.raw = Some(RawUpdate {
            format: RawFormat::Mtproto { layer: 1 },
            bytes: bytes::Bytes::from(vec![255; 4096]),
        });
        let max_event_bytes = inbox_event_size(&event, usize::MAX).unwrap();
        let inbox = crate::inbox::Inbox::new(
            store.clone(),
            crate::inbox::InboxConfig {
                max_event_bytes,
                ..Default::default()
            },
        )
        .unwrap();
        let mut oversized = event.clone();
        oversized.raw.as_mut().unwrap().bytes = bytes::Bytes::from(vec![0; 4097]);
        assert_eq!(
            inbox.ingest(oversized).await.unwrap_err(),
            StoreError::InboxEventTooLarge {
                limit: max_event_bytes
            },
        );
        inbox.ingest(event.clone()).await.unwrap();
        let repository = Repository::new(store.clone());
        let mut claimed = repository
            .claim_with_state(&scope, Uuid::new_v4(), Duration::from_millis(100))
            .await
            .unwrap();
        claimed.state.desired = Some(Screen::new(
            "screen",
            [Message::text("message", "hello")
                .keyboard(Keyboard::inline(vec![vec![Button::callback("go", "a:go")]]))],
        ));
        claimed.state.data.insert(
            "sample".into(),
            serde_json::json!({"u": u64::MAX, "negative_zero": -0.0, "null": null}),
        );
        let (revision, state) = repository
            .save(&scope, claimed.token, claimed.revision, claimed.state)
            .await
            .unwrap();
        let old = store.load_control(&scope).await.unwrap().unwrap();
        tokio::time::advance(Duration::from_millis(3)).await;
        repository
            .renew(&scope, claimed.token, Duration::from_millis(150))
            .await
            .unwrap();
        let renewed = store.load_control(&scope).await.unwrap().unwrap();
        assert_eq!(renewed.state_revision, revision);
        assert_eq!(renewed.version, old.version + 1);
        // The same repository clock rounded both deadlines; only the 3 ms
        // advance and the 50 ms TTL increase should move the stored expiry.
        assert_eq!(
            renewed.lease.unwrap().expires_at_ms,
            old.lease.unwrap().expires_at_ms + 53
        );
        assert!(
            !store
                .compare_exchange_lease(
                    &scope,
                    old,
                    RecordControl {
                        lease: None,
                        ..renewed
                    },
                    None,
                )
                .await
                .unwrap()
        );
        assert!(store.load_control(&other).await.unwrap().is_none());
        let claim = inbox
            .claim(&scope, Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*claim.entry.envelope, event);
        let deadline = inbox
            .inspect(&scope)
            .await
            .unwrap()
            .lease
            .unwrap()
            .expires_at_ms;
        let early = store.scan_ready(None, deadline - 1, 1).await.unwrap();
        assert_eq!(early.next_due_ms(), Some(deadline));
        assert!(early.into_parts().0.is_empty());
        assert_eq!(
            store
                .scan_ready(None, deadline, 1)
                .await
                .unwrap()
                .into_parts()
                .0,
            std::slice::from_ref(&scope)
        );
        let active = store.load_control(&scope).await.unwrap().unwrap();
        inbox.renew(&claim, Duration::from_secs(1)).await.unwrap();
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(active));
        inbox.renew(&claim, Duration::from_secs(20)).await.unwrap();
        let extended = store.load_control(&scope).await.unwrap().unwrap();
        let new_deadline = extended.inbox.lease.unwrap().expires_at_ms;
        assert!(new_deadline > deadline);
        assert_eq!(extended.version, active.version + 1);
        assert!(
            store
                .scan_ready(None, deadline, 1)
                .await
                .unwrap()
                .into_parts()
                .0
                .is_empty()
        );
        assert_eq!(
            store
                .scan_ready(None, new_deadline, 1)
                .await
                .unwrap()
                .into_parts()
                .0,
            std::slice::from_ref(&scope)
        );
        inbox.fail(&claim, "hold for review", None).await.unwrap();
        let held_control = store.load_control(&scope).await.unwrap().unwrap();
        assert_eq!(held_control.version, extended.version + 1);
        assert_eq!(held_control.state_revision, renewed.state_revision);
        drop(repository);
        drop(inbox);
        drop(store);

        let store = RedbStore::open(path).unwrap();
        let store = Arc::new(store);
        assert!(
            store
                .scan_ready(None, u64::MAX, 1)
                .await
                .unwrap()
                .into_parts()
                .0
                .is_empty()
        );
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        let held = inbox.inspect(&scope).await.unwrap();
        let reviewed = held.held_head().unwrap();
        let old = store
            .load_inboxes(std::slice::from_ref(&scope))
            .await
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
        inbox
            .resolve_held(&scope, reviewed, crate::inbox::HeldResolution::Retry)
            .await
            .unwrap();
        assert!(
            !store
                .compare_exchange_inbox(&scope, old.control, &old.inbox, None)
                .await
                .unwrap()
        );
        let resumed = store.load_control(&scope).await.unwrap().unwrap();
        let (ready, next) = store
            .scan_ready(None, u64::MAX, 1)
            .await
            .unwrap()
            .into_parts();
        assert_eq!(ready, std::slice::from_ref(&scope));
        assert!(
            store
                .scan_ready(next.as_ref(), u64::MAX, 1)
                .await
                .unwrap()
                .into_parts()
                .0
                .is_empty()
        );
        let mut rows = store
            .load_batch(&[other, scope.clone(), scope.clone()])
            .await
            .unwrap();
        assert!(rows[0].is_none());
        for row in &mut rows[1..] {
            let row = row.take().unwrap();
            assert_eq!(row.control(), resumed);
            assert_eq!(row.state, state);
            assert!(crate::codec::json_values_equal(
                &row.state.data["sample"],
                &state.data["sample"]
            ));
            assert_eq!(*row.inbox.queue[0].envelope, event);
        }
    }
}
