//! Durable scope fragments. The record archive has a separate, logical format.

mod inbox_meta;
#[cfg(feature = "redb")]
pub(super) use inbox_meta::inbox_claim_prefix;
#[cfg(feature = "redis")]
pub(super) use inbox_meta::validate_inbox_metadata;
use inbox_meta::{Execution, Frame, InboxMetadata, ProjectedJobs, decode_inbox_metadata};
#[cfg(any(feature = "postgres", feature = "redis"))]
pub(super) use inbox_meta::{
    INBOX_CORE_FIXED_BYTES, INBOX_CORE_SIZE_OFFSET, INBOX_HEAD_JOB_OFFSET, INBOX_HEAD_SIZE_OFFSET,
};
pub(super) use inbox_meta::{decode_inbox_head, encode_inbox_metadata};

/// Up to two unchanged ranges of the prior metadata and their insertion
/// offsets in the compact output (before any range has been inserted).
pub(super) type JobSplices = [Option<(std::ops::Range<usize>, usize)>; 2];

use std::{
    collections::{BTreeMap, VecDeque},
    io::Write,
    marker::PhantomData,
    sync::Arc,
};

use serde::{Serialize, Serializer, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use super::{
    HandoffReadiness, InboxControl, InboxHead, Lease, LeaseToken, Record, RecordControl, Scope,
    State, StoreError,
    format::{CompletionInboxEvent, InboxEvent, StoredInboxEvent},
};
use crate::{
    codec::{BoundedBuffer, binary},
    event::Priority,
    inbox::{
        DurableEntryOrigin, Entry, Partition, QueueEntryRef, QueueValidation, Receipt,
        ReceiptOutcome, ReceiptRetention,
    },
    lifecycle::handoff::Metadata,
    scheduler::{
        Job, JobCompletion, JobId, JobRef, Occurrence, ReadJobProjection, RetainedJobs, StoredJob,
        WireJob,
    },
};

pub(super) const DIGEST_LEN: usize = 32;
const RENDER_FIELDS: usize = 57;
const JOB_COUNT_OFFSET: usize = LEASE_OFFSET + LEASE_EXPIRY_OFFSET + size_of::<u64>();
const HEAD_PRIORITY_OFFSET: usize = JOB_COUNT_OFFSET + size_of::<u64>();
const HEAD_ATTEMPTS_OFFSET: usize = HEAD_PRIORITY_OFFSET + 1;
const QUEUED_JOB_COUNT_OFFSET: usize = HEAD_ATTEMPTS_OFFSET + size_of::<u32>();
const INBOX_FIELDS: usize = QUEUED_JOB_COUNT_OFFSET + size_of::<u64>();
const PREFLIGHT_FIELDS: usize = size_of::<u128>();
const RENDER_STATE_REVISION_OFFSET: usize = size_of::<u64>();
const RENDER_FLAGS_OFFSET: usize = 32;
const LEASE_OFFSET: usize = 33;
const LEASE_EXPIRY_OFFSET: usize = 16;
const INBOX_FENCE_OFFSET: usize = 1;
const HEAD_SEQUENCE_OFFSET: usize = INBOX_FENCE_OFFSET + size_of::<u64>();
const HEAD_DUE_OFFSET: usize = HEAD_SEQUENCE_OFFSET + size_of::<u64>();
const ACTIVE_HEAD_FLAG: u8 = 1 << 1;
const HEAD_DUE_FLAG: u8 = 1 << 2;
#[cfg(any(feature = "postgres", feature = "redis"))]
pub(super) const CLAIM_HEAD_FLAGS: u8 = ACTIVE_HEAD_FLAG | HEAD_DUE_FLAG;
pub(super) const INBOX_LEASE_FLAG: u8 = 1 << 4;
pub(super) const FROZEN_FLAG: u8 = 1 << 1;
const PENDING_FLAG: u8 = 1 << 2;
const HANDOFF_READINESS_SHIFT: u8 = 3;
const HANDOFF_READINESS_MASK: u8 = 0b11 << HANDOFF_READINESS_SHIFT;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const HANDOFF_STATE_FLAGS: u8 = FROZEN_FLAG | PENDING_FLAG;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const DESTINATION_BLOCKED_FLAGS: u8 = FROZEN_FLAG | HANDOFF_READINESS_MASK;
const PENDING_RENDER_FLAGS: u8 = FROZEN_FLAG | PENDING_FLAG;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const CONTROL_FLAGS_OFFSET: usize = DIGEST_LEN + RENDER_FLAGS_OFFSET;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const CONTROL_STATE_REVISION_OFFSET: usize = DIGEST_LEN + RENDER_STATE_REVISION_OFFSET;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const CONTROL_INBOX_FLAGS_OFFSET: usize = DIGEST_LEN + RENDER_FIELDS;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const CONTROL_INBOX_POSITION_OFFSET: usize =
    CONTROL_INBOX_FLAGS_OFFSET + INBOX_FENCE_OFFSET;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const CONTROL_INBOX_OWNER_OFFSET: usize = CONTROL_INBOX_FLAGS_OFFSET + LEASE_OFFSET;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const CONTROL_HEAD_DUE_OFFSET: usize = CONTROL_INBOX_FLAGS_OFFSET + HEAD_DUE_OFFSET;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const CONTROL_HEAD_ATTEMPTS_OFFSET: usize =
    CONTROL_INBOX_FLAGS_OFFSET + HEAD_ATTEMPTS_OFFSET;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const CONTROL_RENDER_EXPIRY_OFFSET: usize =
    DIGEST_LEN + LEASE_OFFSET + LEASE_EXPIRY_OFFSET;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const CONTROL_INBOX_EXPIRY_OFFSET: usize =
    CONTROL_INBOX_OWNER_OFFSET + LEASE_EXPIRY_OFFSET;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const CONTROL_INBOX_JOB_COUNT_OFFSET: usize =
    DIGEST_LEN + RENDER_FIELDS + JOB_COUNT_OFFSET;
pub(super) const CONTROL_FIELDS: usize = RENDER_FIELDS + INBOX_FIELDS + PREFLIGHT_FIELDS;
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) const CONTROL_LEN: usize = DIGEST_LEN + CONTROL_FIELDS;

/// The two adjacent integers used to match a completion to the stored head.
#[cfg(any(feature = "redis", feature = "postgres"))]
pub(super) fn completion_position(fence: crate::inbox::EventFence) -> [u8; 16] {
    let mut position = [0; 16];
    let (counter, sequence) = position.split_at_mut(size_of::<u64>());
    counter.copy_from_slice(&fence.token.fence.to_le_bytes());
    sequence.copy_from_slice(&fence.sequence.to_le_bytes());
    position
}

#[cfg(all(test, any(feature = "redis", feature = "postgres")))]
pub(super) fn mismatched_completion_fences(
    fence: crate::inbox::EventFence,
) -> [crate::inbox::EventFence; 3] {
    let mut wrong_owner = fence;
    wrong_owner.token.owner = uuid::Uuid::nil();
    let mut wrong_fence = fence;
    wrong_fence.token.fence += 1;
    let mut wrong_head = fence;
    wrong_head.sequence += 1;
    [wrong_owner, wrong_fence, wrong_head]
}

#[cfg(all(test, any(feature = "redis", feature = "postgres")))]
pub(super) async fn expire_during_checkout<C, T>(
    connections: Vec<C>,
    expiry: u64,
    read: impl AsyncFnOnce(&std::sync::atomic::AtomicU64) -> T,
) -> T {
    use std::{
        future::{Future, poll_fn},
        sync::atomic::{AtomicU64, Ordering},
        task::Poll,
    };

    let cutoff = AtomicU64::new(expiry - 1);
    let mut read = std::pin::pin!(read(&cutoff));
    poll_fn(|cx| {
        assert!(read.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    cutoff.store(expiry, Ordering::Relaxed);
    drop(connections);
    read.await
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub(super) enum Part {
    State = 1,
    Handoff = 3,
}

pub(super) const QUEUE_ENTRY_DOMAIN: [u8; 2] = [0, 5];

fn fragment_hasher(key: &str, tag: u8) -> Sha256 {
    let mut hash = Sha256::new();
    // Canonical scope keys contain no NUL bytes.
    hash.update(key.as_bytes());
    hash.update([0, tag]);
    hash
}

pub(super) fn digest(key: &str, tag: u8, body: &[u8]) -> [u8; DIGEST_LEN] {
    let mut hash = fragment_hasher(key, tag);
    hash.update(body);
    hash.finalize().into()
}

fn digest_chunks(
    mut hash: Sha256,
    body: &[u8],
    check_work: impl FnMut() -> Result<(), StoreError>,
) -> Result<[u8; DIGEST_LEN], StoreError> {
    hash_chunks(&mut hash, body, check_work)?;
    Ok(hash.finalize().into())
}

fn hash_chunks(
    hash: &mut Sha256,
    body: &[u8],
    mut check_work: impl FnMut() -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    for chunk in body.chunks(HASH_SLICE) {
        check_work()?;
        hash.update(chunk);
    }
    Ok(())
}

fn corrupt() -> StoreError {
    StoreError::Corrupt("invalid stored scope fragment".into())
}

pub(super) fn checked_body<'a>(
    key: &str,
    tag: u8,
    bytes: &'a [u8],
) -> Result<&'a [u8], StoreError> {
    checked_body_with(bytes, |body| Ok(digest(key, tag, body)))
}

fn checked_body_with(
    bytes: &[u8],
    checksum: impl FnOnce(&[u8]) -> Result<[u8; DIGEST_LEN], StoreError>,
) -> Result<&[u8], StoreError> {
    let (check, body) = bytes.split_at_checked(DIGEST_LEN).ok_or_else(corrupt)?;
    if check != checksum(body)? {
        return Err(corrupt());
    }
    Ok(body)
}

pub(super) fn encode(
    key: &str,
    part: Part,
    value: &impl Serialize,
    out: &mut Vec<u8>,
    limit: usize,
) -> Result<(), StoreError> {
    encode_checked(value, out, limit, |body| digest(key, part as u8, body))
}

fn encode_checked(
    value: &impl Serialize,
    out: &mut Vec<u8>,
    limit: usize,
    checksum: impl FnOnce(&[u8]) -> [u8; DIGEST_LEN],
) -> Result<(), StoreError> {
    let start = out.len();
    let payload_limit = limit
        .checked_sub(DIGEST_LEN)
        .ok_or(StoreError::RecordCapacity)?;
    BoundedBuffer::new(out, limit)
        .write_all(&[0; DIGEST_LEN])
        .map_err(buffer_error)?;
    if let Err(error) = binary::append(value, out, payload_limit) {
        out.truncate(start);
        return Err(encode_error(error));
    }
    let (check, body) = out[start..].split_at_mut(DIGEST_LEN);
    check.copy_from_slice(&checksum(body));
    Ok(())
}

fn buffer_error(error: std::io::Error) -> StoreError {
    match error.kind() {
        std::io::ErrorKind::OutOfMemory => {
            StoreError::Unavailable("allocating scope fragment failed".into())
        }
        _ => StoreError::RecordCapacity,
    }
}

fn encode_error(error: binary::Error) -> StoreError {
    match error {
        binary::Error::Capacity => StoreError::RecordCapacity,
        binary::Error::Allocation => {
            StoreError::Unavailable("allocating scope fragment failed".into())
        }
        error => StoreError::Invalid(error.to_string()),
    }
}

pub(super) fn decode<T: DeserializeOwned>(
    key: &str,
    part: Part,
    bytes: &[u8],
) -> Result<T, StoreError> {
    use rmp::Marker::{self, FixArray, FixMap, Map16, Map32};

    let body = checked_body(key, part as u8, bytes)?;
    let marker = body.first().copied().map(Marker::from_u8);
    let valid_shape = match part {
        Part::State => matches!(marker, Some(FixMap(_) | Map16 | Map32)),
        Part::Handoff => marker == Some(FixArray(3)),
    };
    if !valid_shape {
        return Err(corrupt());
    }
    binary::decode(body).map_err(|_| corrupt())
}

struct WireJobs<'a>(&'a BTreeMap<JobId, Job>);

impl Serialize for WireJobs<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.values().map(WireJob))
    }
}

fn queue_entry_hasher(key: &str, sequence: u64) -> Sha256 {
    let mut hash = Sha256::new();
    hash.update(key.as_bytes());
    hash.update(QUEUE_ENTRY_DOMAIN);
    hash.update(sequence.to_be_bytes());
    hash
}

fn queue_entry_digest(key: &str, sequence: u64, body: &[u8]) -> [u8; DIGEST_LEN] {
    let mut hash = queue_entry_hasher(key, sequence);
    hash.update(body);
    hash.finalize().into()
}

pub(super) fn encode_queue_entry(
    key: &str,
    entry: &Entry,
    out: &mut Vec<u8>,
    limit: usize,
) -> Result<(), StoreError> {
    let job = entry
        .job
        .as_ref()
        .map(|job| (&job.id, job.token, job.occurrence));
    encode_checked(
        &(InboxEvent::from_envelope(&entry.envelope), job),
        out,
        limit,
        |body| queue_entry_digest(key, entry.sequence, body),
    )
}

const HASH_SLICE: usize = 256 * 1024;

struct CheckedQueueEntry<'a> {
    digest: &'a [u8; DIGEST_LEN],
    body: &'a [u8],
}

fn checked_queue_entry<'a>(
    key: &str,
    sequence: u64,
    bytes: &'a [u8],
) -> Result<CheckedQueueEntry<'a>, StoreError> {
    let (check, body) = bytes.split_first_chunk().ok_or_else(corrupt)?;
    CheckedQueueEntry::verify(check, body, queue_entry_digest(key, sequence, body))
}

impl<'a> CheckedQueueEntry<'a> {
    fn verify(
        digest: &'a [u8; DIGEST_LEN],
        body: &'a [u8],
        actual: [u8; DIGEST_LEN],
    ) -> Result<Self, StoreError> {
        if *digest != actual {
            return Err(corrupt());
        }
        Ok(Self { digest, body })
    }
}

/// Hash an oversized follower without monopolizing the async worker.
///
/// Use the same scope- and sequence-bound digest as the encoder.
#[cfg(feature = "redis")]
pub(super) async fn verify_queue_entry_cooperatively(
    key: &str,
    sequence: u64,
    bytes: &[u8],
    check_work: impl Fn() -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let (expected, body) = bytes
        .split_first_chunk::<DIGEST_LEN>()
        .ok_or_else(corrupt)?;
    let mut hash = queue_entry_hasher(key, sequence);
    for (index, chunk) in body.chunks(HASH_SLICE).enumerate() {
        if index != 0 {
            tokio::task::yield_now().await;
        }
        check_work()?;
        hash.update(chunk);
    }
    CheckedQueueEntry::verify(expected, body, hash.finalize().into())?;
    check_work()
}

#[cfg(test)]
fn decode_queue_entry(
    key: &str,
    scope: &Scope,
    sequence: u64,
    bytes: &[u8],
    keep_origin: bool,
) -> Result<Entry, StoreError> {
    checked_queue_entry(key, sequence, bytes)?.decode(scope, sequence, keep_origin)
}

#[derive(serde::Deserialize)]
struct QueueJobRef(JobId, uuid::Uuid, u64);

impl From<QueueJobRef> for JobRef {
    fn from(QueueJobRef(id, token, occurrence): QueueJobRef) -> Self {
        Self {
            id,
            token,
            occurrence,
        }
    }
}

impl CheckedQueueEntry<'_> {
    fn decode(self, scope: &Scope, sequence: u64, keep_origin: bool) -> Result<Entry, StoreError> {
        let parts = binary::decode(self.body).map_err(|_| corrupt())?;
        Ok(self.into_entry(scope, sequence, keep_origin, parts))
    }

    fn decode_for_claim(
        self,
        scope: &Scope,
        sequence: u64,
        check_work: &impl Fn() -> Result<(), StoreError>,
    ) -> Result<Entry, StoreError> {
        check_work()?;
        let mut stopped = None;
        let result = if self.body.len() > HASH_SLICE {
            binary::decode_with_checkpoint(self.body, HASH_SLICE, || {
                check_work().map_err(|error| {
                    stopped = Some(error);
                    binary::Error::Interrupted
                })
            })
        } else {
            binary::decode(self.body)
        };
        let parts = result.map_err(|_| stopped.unwrap_or_else(corrupt))?;
        check_work()?;
        Ok(self.into_entry(scope, sequence, false, parts))
    }

    fn into_entry(
        self,
        scope: &Scope,
        sequence: u64,
        keep_origin: bool,
        (envelope, job): (StoredInboxEvent, Option<QueueJobRef>),
    ) -> Entry {
        let mut entry = Entry::pending(
            sequence,
            envelope.into_envelope(scope.clone()),
            job.map(Into::into),
        );
        if keep_origin {
            entry.origin = Some(Arc::new(DurableEntryOrigin {
                sequence,
                envelope: Arc::downgrade(&entry.envelope),
                job: entry.job.clone(),
                bytes: DIGEST_LEN + self.body.len(),
                digest: *self.digest,
            }));
        }
        entry
    }
}

pub(super) fn queue_entry_witness(entry: &Entry) -> Option<(usize, &[u8; DIGEST_LEN])> {
    let origin = entry.origin.as_ref()?;
    // The Weak prevents Arc::get_mut from modifying the recorded allocation.
    // Arc::make_mut dissociates the Weak before returning a mutable reference.
    (origin.sequence == entry.sequence
        && std::ptr::eq(origin.envelope.as_ptr(), Arc::as_ptr(&entry.envelope))
        && origin.job == entry.job)
        .then_some((origin.bytes, &origin.digest))
}

#[cfg(any(feature = "redis", test))]
pub(super) fn decode_inbox_rows<'scope, 'bytes>(
    key: &str,
    scope: &'scope Scope,
    metadata: &[u8],
    control: InboxControl,
    rows: impl IntoIterator<Item = Result<(u64, &'bytes [u8]), StoreError>>,
) -> Result<DecodedInbox<'scope>, StoreError> {
    let mut inbox = InboxRows::new(key, scope, metadata, control)?;
    for row in rows {
        let (sequence, bytes) = row?;
        inbox.push(sequence, bytes)?;
    }
    inbox.finish()
}

/// Bound and order native rows without tying verification to a queue buffer.
struct QueueOrder {
    next_sequence: u64,
    floor: u64,
    remaining: usize,
}

impl QueueOrder {
    fn new(next_sequence: u64, head: Option<InboxHead>, count: usize) -> Self {
        Self {
            next_sequence,
            floor: head.map_or(next_sequence, |head| head.sequence),
            remaining: count,
        }
    }

    fn accept(&mut self, sequence: u64, first: bool) -> Result<(), StoreError> {
        let remaining = self.remaining.checked_sub(1).ok_or_else(corrupt)?;
        if sequence < self.floor
            || sequence >= self.next_sequence
            || first && sequence != self.floor
        {
            return Err(corrupt());
        }
        self.remaining = remaining;
        self.floor = sequence + 1;
        Ok(())
    }
}

/// Allows embedded backends to consume one page guard at a time.
pub(super) struct InboxRows<'a, 'key> {
    key: &'key str,
    scope: &'a Scope,
    control: InboxControl,
    partition: Partition,
    execution: Option<Execution>,
    head_has_job: bool,
    order: QueueOrder,
}

impl<'a, 'key> InboxRows<'a, 'key> {
    pub(super) fn new(
        key: &'key str,
        scope: &'a Scope,
        metadata: &[u8],
        control: InboxControl,
    ) -> Result<Self, StoreError> {
        let InboxMetadata {
            partition,
            execution,
            queue_len,
            head_has_job,
        } = decode_inbox_metadata(key, metadata, control)?;
        let order = QueueOrder::new(partition.next_sequence, control.head, queue_len);
        Ok(Self {
            key,
            scope,
            control,
            partition,
            execution,
            head_has_job,
            order,
        })
    }

    pub(super) fn push(&mut self, sequence: u64, bytes: &[u8]) -> Result<(), StoreError> {
        self.order
            .accept(sequence, self.partition.queue.is_empty())?;
        let entry =
            checked_queue_entry(self.key, sequence, bytes)?.decode(self.scope, sequence, true)?;
        self.push_entry(entry);
        Ok(())
    }

    fn push_entry(&mut self, mut entry: Entry) {
        if self.partition.queue.is_empty()
            && let Some(head) = self.execution.take()
        {
            head.apply(&mut entry);
        }
        self.partition.queue.push_back(entry);
    }

    pub(super) fn finish(self) -> Result<DecodedInbox<'a>, StoreError> {
        if self.order.remaining != 0
            || self
                .partition
                .queue
                .front()
                .is_some_and(|entry| entry.job.is_some())
                != self.head_has_job
            || InboxControl::validated(self.scope, (&self.partition).into())? != self.control
        {
            return Err(corrupt());
        }
        Ok(DecodedInbox {
            scope: self.scope,
            control: self.control,
            partition: self.partition,
        })
    }
}

fn checked_queue_entry_interruptible<'a>(
    key: &str,
    sequence: u64,
    bytes: &'a [u8],
    check_work: impl FnMut() -> Result<(), StoreError>,
) -> Result<CheckedQueueEntry<'a>, StoreError> {
    let (digest, body) = bytes.split_first_chunk().ok_or_else(corrupt)?;
    let actual = if body.len() > HASH_SLICE {
        digest_chunks(queue_entry_hasher(key, sequence), body, check_work)?
    } else {
        queue_entry_digest(key, sequence, body)
    };
    CheckedQueueEntry::verify(digest, body, actual)
}

struct CompletionEntry<'a> {
    sequence: u64,
    envelope: CompletionInboxEvent<'a>,
    job: Option<JobRef>,
}

impl<'snapshot> CompletionEntry<'snapshot> {
    fn view<'a>(&'a self, scope: &'a Scope, execution: Option<&'a Execution>) -> QueueEntryRef<'a> {
        let mut view = QueueEntryRef {
            scope,
            sequence: self.sequence,
            event: self.envelope.event_ref(),
            job: self.job.as_ref(),
            ready: true,
            not_before_ms: 0,
            has_error: false,
            has_draft: false,
            stream_frame: None,
        };
        if let Some(execution) = execution {
            execution.apply_to_ref(&mut view);
        }
        view
    }

    fn decode<C: binary::DecodeCheckpoint>(
        sequence: u64,
        mut row: binary::ArrayReader<'snapshot, C>,
    ) -> Result<Self, binary::Error> {
        let envelope = row.next_tuple(7, CompletionInboxEvent::read)?;
        let job = row.next(PhantomData::<Option<QueueJobRef>>)?;
        row.finish()?;
        Ok(Self {
            sequence,
            envelope,
            job: job.map(Into::into),
        })
    }
}

/// Settlement borrows the head and successor payloads and reads history and
/// retained jobs directly from the metadata frame.
pub(super) struct CompletionRows<'a, 'key, 'metadata> {
    key: &'key str,
    scope: &'a Scope,
    control: InboxControl,
    order: QueueOrder,
    execution: Option<Execution>,
    head: Option<CompletionEntry<'metadata>>,
    successor: Option<CompletionEntry<'metadata>>,
    frame: Frame<'metadata, 'key>,
}

impl<'a, 'key, 'metadata> CompletionRows<'a, 'key, 'metadata> {
    pub(super) fn new(
        key: &'key str,
        scope: &'a Scope,
        metadata: &'metadata [u8],
        control: InboxControl,
        check_work: impl Fn() -> Result<(), StoreError>,
    ) -> Result<Self, StoreError> {
        let frame = Frame::read_interruptible(key, metadata, control, &check_work)?;
        if control.queued_job_count == 0
            && frame
                .core
                .validate_ordinary_jobs(control.job_count, &check_work)?
                != control.next_schedule_at()
        {
            return Err(corrupt());
        }
        Ok(Self {
            key,
            scope,
            control,
            order: QueueOrder::new(
                frame.core.header.next_sequence,
                control.head,
                frame.core.header.queue_len,
            ),
            execution: frame.core.header.execution()?,
            head: None,
            successor: None,
            frame,
        })
    }

    fn prefix_len(&self) -> usize {
        usize::from(self.head.is_some()) + usize::from(self.successor.is_some())
    }

    pub(super) fn push(
        &mut self,
        sequence: u64,
        bytes: &'metadata [u8],
        mut check_work: impl FnMut() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        if self.successor.is_some() {
            return Err(corrupt());
        }
        self.order.accept(sequence, self.head.is_none())?;
        let body =
            checked_queue_entry_interruptible(self.key, sequence, bytes, &mut check_work)?.body;
        let row = binary::ArrayReader::new(body, 2).map_err(|_| corrupt())?;
        let mut stopped = None;
        let result = if body.len() > HASH_SLICE {
            check_work()?;
            CompletionEntry::decode(
                sequence,
                row.with_checkpoint(HASH_SLICE, || {
                    check_work().map_err(|error| {
                        stopped = Some(error);
                        binary::Error::Interrupted
                    })
                }),
            )
        } else {
            CompletionEntry::decode(sequence, row)
        };
        if let Some(error) = stopped {
            return Err(error);
        }
        let entry = result.map_err(|_| corrupt())?;
        check_work()?;
        if self.head.is_none() {
            if entry.job.is_some() != self.frame.core.header.head_has_job {
                return Err(corrupt());
            }
            self.head = Some(entry);
        } else {
            self.successor = Some(entry);
        }
        Ok(())
    }

    #[cfg(feature = "redb")]
    pub(super) fn verify_follower(
        &mut self,
        sequence: u64,
        bytes: &[u8],
        mut check_work: impl FnMut() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        if self.successor.is_none() {
            return Err(corrupt());
        }
        self.order.accept(sequence, false)?;
        checked_queue_entry_interruptible(self.key, sequence, bytes, &mut check_work)?;
        check_work()
    }

    /// Reconcile the verified tail's count and unsigned bounds with the metadata.
    #[cfg(any(feature = "postgres", feature = "redis"))]
    pub(super) fn confirm_tail(&mut self, count: usize, last: u64) -> Result<(), StoreError> {
        let prefix = self.prefix_len();
        let order = &mut self.order;
        if count == 0
            || prefix != count.min(2)
            || count.checked_sub(prefix) != Some(order.remaining)
            || last >= order.next_sequence
            || if order.remaining == 0 {
                order.floor.checked_sub(1) != Some(last)
            } else {
                last.checked_sub(order.floor)
                    .is_none_or(|span| span < order.remaining as u64 - 1)
            }
        {
            return Err(corrupt());
        }
        order.remaining = 0;
        Ok(())
    }

    /// Settle the validated prefix after accounting for every follower's
    /// sequence, length and checksum.
    #[cfg(any(feature = "redb", test))]
    pub(super) fn finish(
        self,
        now: u64,
        retention: ReceiptRetention,
        out: &mut Vec<u8>,
        limit: usize,
        check_work: impl Fn() -> Result<(), StoreError>,
    ) -> Result<InboxControl, StoreError> {
        self.finish_output(now, retention, (out, limit, false), check_work)
            .map(|(control, _)| control)
    }

    /// Return the unchanged schedule ranges omitted from the output, if any.
    /// With omitted ranges, the output is a delta rather than a standalone frame.
    #[cfg(any(feature = "postgres", feature = "redis"))]
    pub(super) fn finish_retaining_jobs(
        self,
        now: u64,
        retention: ReceiptRetention,
        out: &mut Vec<u8>,
        limit: usize,
        check_work: impl Fn() -> Result<(), StoreError>,
    ) -> Result<(InboxControl, JobSplices), StoreError> {
        self.finish_output(now, retention, (out, limit, true), check_work)
    }

    fn finish_output(
        self,
        now: u64,
        retention: ReceiptRetention,
        output: (&mut Vec<u8>, usize, bool),
        check_work: impl Fn() -> Result<(), StoreError>,
    ) -> Result<(InboxControl, JobSplices), StoreError> {
        let prefix_len = self.prefix_len();
        if self.order.remaining != 0 || prefix_len != self.frame.core.header.queue_len.min(2) {
            return Err(corrupt());
        }
        let Self {
            scope,
            control,
            frame,
            execution,
            head,
            successor,
            ..
        } = self;
        let first = head.ok_or_else(corrupt)?;
        let first_view = first.view(scope, execution.as_ref());
        let prefix = [
            Some(first_view),
            successor.as_ref().map(|entry| entry.view(scope, None)),
        ];
        let stored_head = control.head.ok_or_else(corrupt)?;
        let jobs = if control.queued_job_count == 0 {
            ProjectedJobs {
                queued: 0,
                earliest: control.next_schedule_at(),
                active: [true; 2],
                update: None,
            }
        } else {
            let occurrence = |index: usize| -> Result<_, StoreError> {
                prefix[index]
                    .and_then(|entry| {
                        entry
                            .job
                            .map(|job| Occurrence::new(job, entry.sequence, entry.event))
                    })
                    .transpose()
            };
            frame.core.project_jobs(
                control.job_count,
                ReadJobProjection {
                    occurrences: [occurrence(0)?, occurrence(1)?],
                    complete_at: Some(now),
                },
                &check_work,
            )?
        };
        let (_, prefix_refs, prefix_active) = QueueValidation {
            next_sequence: frame.core.header.next_sequence,
            fence: control.fence,
            lease: control.lease,
            head_attempts: stored_head.attempts,
            // Retained receipts are independently checked against the head
            // sequence in the frame's receipt scan.
            last_receipt_sequence: None,
        }
        .validate(
            scope,
            prefix.into_iter().flatten(),
            frame.draft_stop_ids(),
            |index, _, _| Ok(jobs.active[index]),
            &check_work,
        )?;
        let tail_refs = control
            .queued_job_count
            .checked_sub(prefix_refs)
            .ok_or_else(corrupt)?;
        let tail_active = jobs.queued.checked_sub(prefix_active).ok_or_else(corrupt)?;
        let (head, due) = InboxHead::project(first_view, jobs.active[0], stored_head.attempts);
        if jobs.earliest != control.next_schedule_at()
            || head != stored_head
            || due != control.head_due_at()
            || tail_active as u64 > tail_refs
            || tail_refs > (frame.core.header.queue_len - prefix_len) as u64
        {
            return Err(corrupt());
        }
        let finished_ref = u64::from(first.job.is_some());
        let (head, head_due_at) = prefix[1].map_or((None, None), |entry| {
            let (head, due) = InboxHead::project(entry, jobs.active[1], 0);
            (Some(head), due)
        });
        let successor_has_job = prefix[1].is_some_and(|entry| entry.job.is_some());
        drop(successor);
        let next_schedule_at = jobs
            .earliest
            .into_iter()
            .chain(jobs.update.as_ref().and_then(|update| update.next_due_at()))
            .min();
        let receipt = Receipt {
            id: first.envelope.into_id(),
            sequence: first.sequence,
            finished_at_ms: now,
            outcome: ReceiptOutcome::Completed,
        };
        let retained = frame.encode_completion(
            &receipt,
            retention,
            (successor_has_job, jobs.update),
            output,
            check_work,
        )?;
        Ok((
            InboxControl {
                lease: None,
                head,
                head_due_at,
                next_schedule_at,
                queued_job_count: control.queued_job_count - finished_ref,
                ..control
            },
            retained,
        ))
    }
}

/// A durable inbox checked against both its resolved scope and its control
/// projection. Only the fragment decoder can construct this value.
pub(super) struct DecodedInbox<'a> {
    scope: &'a Scope,
    control: InboxControl,
    partition: Partition,
}

impl DecodedInbox<'_> {
    fn restore_partition(self, control: InboxControl) -> Result<Partition, StoreError> {
        if self.control != control {
            return Err(corrupt());
        }
        Ok(self.partition)
    }
}

fn integer(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("control integer width"),
    )
}

fn put_lease(out: &mut [u8], lease: Lease) {
    out[..LEASE_EXPIRY_OFFSET].copy_from_slice(lease.token.owner.as_bytes());
    // Keep the deadline sortable without numeric conversion on either server.
    out[LEASE_EXPIRY_OFFSET..].copy_from_slice(&lease.expires_at_ms.to_be_bytes());
}

fn read_lease(bytes: &[u8], fence: u64, present: bool) -> Result<Option<Lease>, StoreError> {
    if present {
        Ok(Some(Lease {
            token: LeaseToken {
                owner: uuid::Uuid::from_bytes(
                    bytes[..LEASE_EXPIRY_OFFSET]
                        .try_into()
                        .expect("control owner width"),
                ),
                fence,
            },
            expires_at_ms: u64::from_be_bytes(
                bytes[LEASE_EXPIRY_OFFSET..]
                    .try_into()
                    .expect("control lease expiry width"),
            ),
        }))
    } else if bytes.iter().all(|&byte| byte == 0) {
        Ok(None)
    } else {
        Err(corrupt())
    }
}

impl InboxControl {
    // Flag bits: head present, active head, head due, schedule due, lease.
    fn encode(self, out: &mut [u8]) {
        out[INBOX_FENCE_OFFSET..HEAD_SEQUENCE_OFFSET].copy_from_slice(&self.fence.to_le_bytes());
        if let Some(head) = self.head {
            out[0] |= 1;
            if head.active {
                out[0] |= ACTIVE_HEAD_FLAG;
            }
            out[HEAD_SEQUENCE_OFFSET..HEAD_DUE_OFFSET]
                .copy_from_slice(&head.sequence.to_le_bytes());
            out[HEAD_PRIORITY_OFFSET] = match head.priority {
                Priority::Normal => 1,
                Priority::Query => 2,
            };
            out[HEAD_ATTEMPTS_OFFSET..QUEUED_JOB_COUNT_OFFSET]
                .copy_from_slice(&head.attempts.to_le_bytes());
        }
        if let Some(at_ms) = self.head_due_at {
            out[0] |= HEAD_DUE_FLAG;
            out[HEAD_DUE_OFFSET..HEAD_DUE_OFFSET + 8].copy_from_slice(&at_ms.to_be_bytes());
        }
        if let Some(at_ms) = self.next_schedule_at {
            out[0] |= 8;
            out[25..33].copy_from_slice(&at_ms.to_le_bytes());
        }
        if let Some(lease) = self.lease {
            out[0] |= INBOX_LEASE_FLAG;
            put_lease(&mut out[LEASE_OFFSET..JOB_COUNT_OFFSET], lease);
        }
        out[QUEUED_JOB_COUNT_OFFSET..].copy_from_slice(&self.queued_job_count.to_le_bytes());
        out[JOB_COUNT_OFFSET..HEAD_PRIORITY_OFFSET].copy_from_slice(&self.job_count.to_le_bytes());
    }

    fn decode(bytes: &[u8]) -> Result<Self, StoreError> {
        let flags = bytes[0];
        let field = |bit, value| match (flags & bit != 0, value) {
            (true, _) => Ok(Some(value)),
            (false, 0) => Ok(None),
            _ => Err(corrupt()),
        };
        if flags & !31 != 0
            || flags & 1 == 0 && flags & (ACTIVE_HEAD_FLAG | HEAD_DUE_FLAG | INBOX_LEASE_FLAG) != 0
        {
            return Err(corrupt());
        }
        let fence = integer(bytes, INBOX_FENCE_OFFSET);
        let attempts = u32::from_le_bytes(
            bytes[HEAD_ATTEMPTS_OFFSET..QUEUED_JOB_COUNT_OFFSET]
                .try_into()
                .expect("attempt width"),
        );
        let head = match (
            field(1, integer(bytes, HEAD_SEQUENCE_OFFSET))?,
            bytes[HEAD_PRIORITY_OFFSET],
        ) {
            (None, 0) if attempts == 0 => None,
            (Some(sequence), value @ (1 | 2)) => Some(InboxHead {
                sequence,
                attempts,
                active: flags & ACTIVE_HEAD_FLAG != 0,
                priority: if value == 1 {
                    Priority::Normal
                } else {
                    Priority::Query
                },
            }),
            _ => return Err(corrupt()),
        };
        let head_due_at = field(
            HEAD_DUE_FLAG,
            u64::from_be_bytes(
                bytes[HEAD_DUE_OFFSET..HEAD_DUE_OFFSET + 8]
                    .try_into()
                    .expect("fixed head deadline width"),
            ),
        )?;
        let lease = read_lease(
            &bytes[LEASE_OFFSET..JOB_COUNT_OFFSET],
            fence,
            flags & INBOX_LEASE_FLAG != 0,
        )?;
        Ok(Self {
            fence,
            lease,
            head,
            job_count: integer(bytes, JOB_COUNT_OFFSET),
            queued_job_count: integer(bytes, QUEUED_JOB_COUNT_OFFSET),
            head_due_at,
            next_schedule_at: field(8, integer(bytes, 25))?,
        })
    }
}

impl RecordControl {
    #[cfg(any(feature = "redis", feature = "postgres"))]
    pub(super) fn encode(self, key: &str) -> [u8; CONTROL_LEN] {
        let mut bytes = [0; CONTROL_LEN];
        let (check, body) = bytes.split_at_mut(DIGEST_LEN);
        self.encode_fields(body.try_into().expect("fixed control width"));
        check.copy_from_slice(&digest(key, 0, body));
        bytes
    }

    pub(super) fn encode_fields(self, body: &mut [u8; CONTROL_FIELDS]) {
        let (render, rest) = body.split_at_mut(RENDER_FIELDS);
        let (inbox, preflight) = rest.split_at_mut(INBOX_FIELDS);
        render[..8].copy_from_slice(&self.version.to_le_bytes());
        render[RENDER_STATE_REVISION_OFFSET..][..size_of::<u64>()]
            .copy_from_slice(&self.state_revision.to_le_bytes());
        render[16..24].copy_from_slice(&self.generation.to_le_bytes());
        render[24..32].copy_from_slice(&self.fence.to_le_bytes());
        render[RENDER_FLAGS_OFFSET] = (u8::from(self.handoff_pending) * PENDING_FLAG)
            | (u8::from(self.frozen) * FROZEN_FLAG)
            | ((self.handoff_readiness as u8) << HANDOFF_READINESS_SHIFT);
        if let Some(lease) = self.lease {
            render[RENDER_FLAGS_OFFSET] |= 1;
            put_lease(&mut render[LEASE_OFFSET..], lease);
        }
        self.inbox.encode(inbox);
        preflight.copy_from_slice(&self.cooldown_until.as_millis().to_le_bytes());
    }

    #[cfg(any(feature = "redis", feature = "postgres"))]
    pub(super) fn decode(key: &str, bytes: &[u8]) -> Result<Self, StoreError> {
        if bytes.len() != CONTROL_LEN {
            return Err(corrupt());
        }
        let body = checked_body(key, 0, bytes)?;
        Self::decode_fields(body.try_into().expect("fixed control width"))
    }

    pub(super) fn decode_fields(body: &[u8; CONTROL_FIELDS]) -> Result<Self, StoreError> {
        let (render, rest) = body.split_at(RENDER_FIELDS);
        let (inbox, preflight) = rest.split_at(INBOX_FIELDS);
        let cooldown_until = crate::rate::Deadline::from_millis(u128::from_le_bytes(
            preflight
                .try_into()
                .expect("fixed preflight deadline width"),
        ));
        let fence = integer(render, 24);
        let flags = render[RENDER_FLAGS_OFFSET];
        let handoff_readiness = match (flags & HANDOFF_READINESS_MASK) >> HANDOFF_READINESS_SHIFT {
            n if n == HandoffReadiness::Ready as u8 => HandoffReadiness::Ready,
            n if n == HandoffReadiness::SourceOnly as u8 => HandoffReadiness::SourceOnly,
            n if n == HandoffReadiness::Blocked as u8 => HandoffReadiness::Blocked,
            _ => return Err(corrupt()),
        };
        let flags = flags & !HANDOFF_READINESS_MASK;
        let inbox = InboxControl::decode(inbox)?;
        if !matches!(flags, 0 | 1 | FROZEN_FLAG | PENDING_RENDER_FLAGS) {
            return Err(corrupt());
        }
        let lease = read_lease(&render[LEASE_OFFSET..], fence, flags == 1)?;
        let control = Self {
            version: integer(render, 0),
            state_revision: integer(render, RENDER_STATE_REVISION_OFFSET),
            generation: integer(render, 16),
            cooldown_until,
            handoff_readiness,
            fence,
            lease,
            frozen: flags & FROZEN_FLAG != 0,
            handoff_pending: flags & PENDING_FLAG != 0,
            inbox,
        };
        if !control.has_valid_shape() {
            return Err(corrupt());
        }
        Ok(control)
    }

    pub(super) fn restore_state(self, state: State) -> Result<super::StateRow, StoreError> {
        if self.state_projection() != state.control_projection() {
            return Err(corrupt());
        }
        state.validate_payload()?;
        Ok(super::StateRow {
            control: self,
            state,
        })
    }

    pub(super) fn restore_inbox(
        self,
        inbox: DecodedInbox<'_>,
    ) -> Result<super::InboxRow, StoreError> {
        Ok(super::InboxRow {
            control: self,
            inbox: inbox.restore_partition(self.inbox)?,
        })
    }

    pub(super) fn restore_retired_inbox<'a>(
        self,
        scope: &'a Scope,
        id: super::OperationId,
        handoff: Metadata,
        decode_inbox: impl FnOnce() -> Result<DecodedInbox<'a>, StoreError>,
    ) -> Result<(super::InboxRow, crate::lifecycle::handoff::Receipt), StoreError> {
        self.check_handoff_flags(&handoff)?;
        let receipt = handoff.completed_receipt(scope, id, self.state_revision)?;
        let inbox = decode_inbox()?;
        if inbox.scope != scope {
            return Err(corrupt());
        }
        Ok((self.restore_inbox(inbox)?, receipt))
    }

    pub(super) fn restore(
        self,
        scope: &Scope,
        state: State,
        inbox: DecodedInbox<'_>,
        handoff: Metadata,
    ) -> Result<Record, StoreError> {
        if inbox.scope != scope
            || self
                .lease
                .is_some_and(|lease| !lease.matches_fence(self.fence))
        {
            return Err(corrupt());
        }
        Ok(Record {
            version: self.version,
            state_revision: self.state_revision,
            fence: self.fence,
            lease: self.lease,
            state: self.restore_state(state)?.state,
            inbox: inbox.restore_partition(self.inbox)?,
            handoff: self.restore_handoff(scope, handoff)?.handoff,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        event::EventId,
        inbox::{DraftStop, EntryStatus, Receipt, ReceiptOutcome},
    };
    use inbox_meta::encode_metadata_fixture;

    fn decode_metadata<'a>(
        key: &str,
        scope: &'a Scope,
        metadata: &[u8],
        control: InboxControl,
    ) -> Result<DecodedInbox<'a>, StoreError> {
        decode_inbox_rows(key, scope, metadata, control, [])
    }

    fn test_rows(key: &str, inbox: &Partition, limit: usize) -> Vec<(u64, Vec<u8>)> {
        inbox
            .queue
            .iter()
            .map(|entry| {
                let mut bytes = Vec::new();
                encode_queue_entry(key, entry, &mut bytes, limit).unwrap();
                (entry.sequence, bytes)
            })
            .collect()
    }

    fn rows(
        entries: &[(u64, Vec<u8>)],
    ) -> impl DoubleEndedIterator<Item = Result<(u64, &[u8]), StoreError>> {
        entries
            .iter()
            .map(|(id, bytes)| Ok((*id, bytes.as_slice())))
    }

    #[test]
    fn native_metadata_checks_section_boundaries_and_exact_history_rows() {
        use crate::model::{BotId, UserId};

        let scope = Scope::private(BotId(1), UserId(2));
        let key = scope.storage_key();
        let rejected = |seq, count, sections: [&[u8]; 4]| {
            let bytes = encode_metadata_fixture(&key, seq, count, sections);
            assert!(matches!(
                decode_metadata(&key, &scope, &bytes, InboxControl::default()),
                Err(StoreError::Corrupt(_)),
            ));
        };
        rejected(0, 1, [b"", b"", b"", b""]);
        rejected(0, 0, [b"invalid head", b"", b"", b""]);
        rejected(0, 0, [b"", b"unexpected jobs", b"", b""]);
        rejected(1, 0, [b"", b"", b"", &[0; 15]]);
        rejected(1, 0, [b"", b"", b"", &[0; 17]]);

        let receipt = |id: &[u8], sequence: u8| {
            let length = u8::try_from(id.len() - 1).unwrap();
            let mut bytes = vec![length, 0];
            bytes.extend_from_slice(&19_u64.to_le_bytes());
            bytes.push(sequence);
            bytes.extend_from_slice(id);
            bytes
        };
        let first = receipt(b"first", 0);
        let second = receipt(b"second", 1);
        let mut wrong_outcome = first.clone();
        wrong_outcome[1] = 2;
        let invalid_sequence = |sequence: &[u8]| [&first[..10], sequence, &first[11..]].concat();
        for invalid in [
            wrong_outcome,
            invalid_sequence(&[128, 0]),
            invalid_sequence(&[128; 10]),
            invalid_sequence(&[255, 255, 255, 255, 255, 255, 255, 255, 255, 2]),
            first[..first.len() - 1].to_vec(),
            receipt(&[255], 0),
            receipt(b"unallocated", 3),
            [first.as_slice(), first.as_slice()].concat(),
            [second.as_slice(), first.as_slice()].concat(),
        ] {
            rejected(3, 0, [b"", b"", &invalid, b""]);
        }
        let info = encode_metadata_fixture(&key, 2, 0, [b"", b"", &[first, second].concat(), b""]);
        let restored = decode_metadata(&key, &scope, &info, InboxControl::default()).unwrap();
        assert_eq!(restored.partition.receipts.back().unwrap().id.0, "second");
        assert!(matches!(
            decode_metadata(
                &key,
                &scope,
                &info[..info.len() - 1],
                InboxControl::default()
            ),
            Err(StoreError::Corrupt(_)),
        ));
    }

    #[test]
    fn compact_history_fits_a_small_fragment_budget_without_losing_values() {
        let scope = Scope::private(crate::model::BotId(1), crate::model::UserId(2));
        let key = scope.storage_key();
        let receipts = (0..256u64)
            .map(|i| Receipt {
                id: EventId(format!("botapi:{}", 1_000_000 + i)),
                sequence: if i == 255 { u64::MAX - 1 } else { 2 * i },
                finished_at_ms: u64::MAX - (i % 3),
                outcome: if i.is_multiple_of(2) {
                    ReceiptOutcome::Completed
                } else {
                    ReceiptOutcome::Discarded
                },
            })
            .collect::<Vec<_>>();
        let inbox = Partition {
            next_sequence: u64::MAX,
            receipts: serde_json::from_slice(&serde_json::to_vec(&receipts).unwrap()).unwrap(),
            draft_stops: [
                DraftStop {
                    draft_id: i64::MIN,
                    received_at_ms: 0,
                },
                DraftStop {
                    draft_id: i64::MAX,
                    received_at_ms: u64::MAX,
                },
            ]
            .into(),
            ..Partition::default()
        };
        let mut bytes = Vec::new();
        encode_inbox_metadata(&key, &inbox, &mut bytes, 8 * 1024).unwrap();
        let decoded = decode_metadata(&key, &scope, &bytes, (&inbox).into())
            .unwrap()
            .partition;
        assert!(decoded.receipts.iter().eq(&receipts));
        assert_eq!(decoded.draft_stops, inbox.draft_stops);
    }

    #[test]
    fn valid_draft_stops_are_private_nonzero_unique_and_within_inbox_history() {
        use crate::model::{BotId, UserId};

        let private = Scope::private(BotId(1), UserId(2));
        let other_owner = Scope {
            owner: Some(UserId(3)),
            ..private.clone()
        };
        let draft = |draft_id| DraftStop {
            draft_id,
            received_at_ms: 39,
        };
        for (scope, next_sequence, stops, valid) in [
            (&private, 0, vec![draft(1)], false),
            (&private, 1, vec![draft(0)], false),
            (&private, 2, vec![draft(-1), draft(-1)], false),
            (&other_owner, 1, vec![draft(1)], false),
            (&private, 2, vec![draft(1), draft(-1)], true),
        ] {
            let inbox = Partition {
                next_sequence,
                draft_stops: VecDeque::from(stops),
                ..Partition::default()
            };
            let mut bytes = Vec::new();
            let key = scope.storage_key();
            let control = RecordControl::default();
            encode_inbox_metadata(&key, &inbox, &mut bytes, 4096).unwrap();
            let restored = decode_metadata(&key, scope, &bytes, control.inbox)
                .and_then(|inbox| control.restore_inbox(inbox));
            if valid {
                assert!(
                    restored
                        .unwrap()
                        .inbox
                        .draft_stops
                        .iter()
                        .map(|s| s.draft_id)
                        .eq([1, -1])
                );
            } else {
                assert!(matches!(restored, Err(StoreError::Corrupt(_))));
            }
        }
    }

    #[test]
    fn compact_jobs_preserve_schedule_rules_and_progress_within_the_fragment_budget() {
        use crate::{
            model::{BotId, UserId},
            scheduler::{Calendar, Phase, Recurrence, Schedule, Weekday},
        };
        use std::num::NonZeroU64;

        let scope = Scope::private(BotId(1), UserId(2));
        let key = scope.storage_key();
        let mut inbox = Partition {
            next_sequence: 256,
            ..Partition::default()
        };
        for i in 0..64 {
            let id = JobId(format!("job-{i:02}"));
            let mut schedule = Schedule::once(
                id.clone(),
                "work".into(),
                serde_json::json!({"signed": -0.0}),
                u64::MAX - 10,
            );
            if i % 4 == 0 {
                schedule.recurrence = Recurrence::FixedRate(NonZeroU64::new(5).unwrap());
            }
            let mut job = Job::scheduled(&schedule);
            match i % 4 {
                0 => {
                    job.occurrence = 2;
                    job.next_due_at_ms = u64::MAX;
                }
                1 => job.phase = Phase::Complete,
                2 => job.phase = Phase::Cancelled,
                _ => {
                    job.phase = Phase::Rejected;
                    job.last_error = Some("too large".into());
                }
            }
            inbox.jobs.insert(id, job);
        }
        let id = JobId("calendar".into());
        let rule =
            Calendar::weekly("UTC", "23:59:59.999".parse().unwrap(), &[Weekday::Thursday]).unwrap();
        let schedule =
            Schedule::calendar(id.clone(), "daily".into(), serde_json::Value::Null, rule, 0)
                .unwrap();
        let mut calendar = Job::scheduled(&schedule);
        calendar.occurrence = 1;
        calendar.next_due_at_ms = 691_199_999; // The second Thursday ends at 8 days minus 1 ms.
        inbox.jobs.insert(id, calendar);

        let mut bytes = Vec::new();
        encode_inbox_metadata(&key, &inbox, &mut bytes, 5 * 1024).unwrap();
        let control = InboxControl::from(&inbox);
        let frame = Frame::read(&key, &bytes, control).unwrap();
        assert_eq!(
            frame
                .core
                .validate_ordinary_jobs(control.job_count, &|| Ok(()))
                .unwrap(),
            Some(691_199_999)
        );
        let mut jobs = Vec::new();
        let completed = ["job-01", "job-05"].map(|id| WireJob(&inbox.jobs[&JobId(id.into())]));
        binary::append(&completed, &mut jobs, 4096).unwrap();
        let too_few_receipts = encode_metadata_fixture(&key, 1, 0, [b"", &jobs, b"", b""]);
        let completed_control = InboxControl {
            job_count: 2,
            ..InboxControl::default()
        };
        assert!(matches!(
            CompletionRows::new(
                &key,
                &scope,
                &too_few_receipts,
                completed_control,
                || Ok(())
            ),
            Err(StoreError::Corrupt(_))
        ));
        let decoded = decode_metadata(&key, &scope, &bytes, (&inbox).into()).unwrap();
        assert_eq!(decoded.partition.jobs, inbox.jobs);
        let restored = &decoded.partition.jobs[&JobId("calendar".into())];
        let Recurrence::Calendar(rule) = &restored.schedule.recurrence else {
            panic!("expected a calendar rule");
        };
        assert_eq!(rule.next_at_or_after(86_400_000), Some(691_199_999));
        assert_eq!(rule.next_at_or_after(u64::MAX), None);
    }

    #[test]
    fn durable_jobs_reject_invalid_phase_progress_and_recurrence_rows() {
        use crate::{
            model::{BotId, UserId},
            scheduler::{Phase, Recurrence, Schedule, WireSchedule},
        };
        use std::num::NonZeroU64;

        let scope = Scope::private(BotId(1), UserId(2));
        let key = scope.storage_key();
        let mut schedule = Schedule::once(
            JobId("work".into()),
            "work".into(),
            serde_json::Value::Null,
            0,
        );
        schedule.recurrence = Recurrence::FixedRate(NonZeroU64::MIN);
        let control = InboxControl {
            job_count: 1,
            ..InboxControl::default()
        };
        let mut bytes = Vec::new();

        fn reject(
            scope: &Scope,
            key: &str,
            control: InboxControl,
            job: impl Serialize,
            bytes: &mut Vec<u8>,
        ) {
            let mut jobs = Vec::new();
            binary::append(&[job], &mut jobs, 4096).unwrap();
            *bytes = encode_metadata_fixture(key, u64::MAX, 0, [b"", &jobs, b"", b""]);
            assert!(matches!(
                decode_metadata(key, scope, bytes, control),
                Err(StoreError::Corrupt(_))
            ));
            assert!(matches!(
                CompletionRows::new(key, scope, bytes, control, || Ok(())),
                Err(StoreError::Corrupt(_))
            ));
        }

        let mut job = Job::scheduled(&schedule);
        reject(
            &scope,
            &key,
            InboxControl {
                next_schedule_at: Some(0),
                ..control
            },
            &job,
            &mut bytes,
        );
        reject(
            &scope,
            &key,
            control,
            (
                9u8,
                Option::<(u64, u64)>::None,
                Option::<&str>::None,
                WireSchedule(&schedule),
            ),
            &mut bytes,
        );
        reject(
            &scope,
            &key,
            control,
            (
                2u8,
                Some((0u64, 0u64)),
                Option::<&str>::None,
                WireSchedule(&schedule),
            ),
            &mut bytes,
        );
        for rule in [
            serde_json::json!(0),
            serde_json::json!(-1),
            serde_json::json!(1.5),
            serde_json::json!(["UTC", 86_400_000, 127]),
            serde_json::json!(["UTC", 0, 0]),
            serde_json::json!(["UTC", 0, 128]),
            serde_json::json!(["UTC", 0, 127, null]),
            serde_json::json!({"zone": "UTC", "time": "00:00:00", "weekdays": 127}),
        ] {
            reject(
                &scope,
                &key,
                control,
                (
                    3u8,
                    Option::<(u64, u64)>::None,
                    Option::<&str>::None,
                    (
                        &schedule.id,
                        schedule.token,
                        &schedule.name,
                        0u64,
                        rule,
                        &schedule.payload,
                    ),
                ),
                &mut bytes,
            );
        }
        // Reject the old seven-cell schedule even when its logical values are valid.
        reject(
            &scope,
            &key,
            control,
            (
                3u8,
                Option::<(u64, u64)>::None,
                Option::<&str>::None,
                (
                    &schedule.id,
                    schedule.token,
                    &schedule.name,
                    &schedule.payload,
                    0u64,
                    1u64,
                    (),
                ),
            ),
            &mut bytes,
        );
        job.phase = Phase::Queued;
        reject(&scope, &key, control, WireJob(&job), &mut bytes);
        // The retained phase would report MAX + 1 completed runs.
        job.phase = Phase::Complete;
        job.occurrence = u64::MAX;
        job.next_due_at_ms = u64::MAX;
        reject(&scope, &key, control, WireJob(&job), &mut bytes);
    }

    #[test]
    fn rejects_duplicate_jobs_in_an_otherwise_valid_durable_inbox() {
        use crate::{
            model::{BotId, UserId},
            scheduler::Schedule,
        };

        let scope = Scope::private(BotId(1), UserId(2));
        let key = scope.storage_key();
        let job = Job::scheduled(&Schedule::once(
            JobId("run-once".into()),
            "first".into(),
            serde_json::Value::Null,
            10,
        ));
        let mut jobs = Vec::new();
        binary::append(&[WireJob(&job), WireJob(&job)], &mut jobs, 4096).unwrap();
        let bytes = encode_metadata_fixture(&key, 0, 0, [b"", &jobs, b"", b""]);
        // Both cells fit the claimed count; their identities must still be unique.
        let control = InboxControl {
            job_count: 2,
            next_schedule_at: Some(10),
            ..InboxControl::default()
        };
        assert!(matches!(
            decode_metadata(&key, &scope, &bytes, control),
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            CompletionRows::new(&key, &scope, &bytes, control, || Ok(())),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[test]
    fn native_rows_validate_head_count_scope_sequence_and_payload_shape() {
        use crate::{
            event::{Envelope, RawFormat, RawUpdate},
            model::{BotId, UserId},
        };
        let mut scope = Scope::private(BotId(1), UserId(2));
        scope.viewport = "pane".repeat(24);
        let key = scope.storage_key();
        let envelope = Envelope {
            id: EventId("ordinary".into()),
            scope: scope.clone(),
            actor: Some(UserId(2)),
            actor_language_code: Some("pt-BR".into()),
            received_at_ms: 4,
            event: crate::event::Event::Internal {
                name: "ordinary".into(),
                payload: serde_json::Value::Null.into(),
            },
            message_metadata: None,
            raw: Some(RawUpdate {
                format: RawFormat::BotApi,
                bytes: bytes::Bytes::from_static(br#"{"update_id":4}"#),
            }),
        };
        let mut second = envelope.clone();
        second.id = EventId("follower".into());
        let inbox = Partition {
            next_sequence: 9,
            queue: [
                Entry::pending(7, envelope, None),
                Entry::pending(8, second, None),
            ]
            .into(),
            ..Partition::default()
        };
        let envelope = inbox.queue[0].envelope.as_ref();
        let control = InboxControl::from(&inbox);
        let mut metadata = Vec::new();
        encode_inbox_metadata(&key, &inbox, &mut metadata, 128).unwrap();
        let budget = super::super::inbox_event_size(envelope, 4096).unwrap();
        let entries = test_rows(&key, &inbox, budget);
        let decoded = decode_inbox_rows(&key, &scope, &metadata, control, rows(&entries)).unwrap();
        assert_eq!(decoded.partition.queue[0].sequence, 7);
        assert_eq!(decoded.partition.queue[0].envelope.as_ref(), envelope);
        let mut inconsistent = control;
        inconsistent.head.as_mut().unwrap().priority = Priority::Query;
        assert!(matches!(
            decode_inbox_rows(&key, &scope, &metadata, inconsistent, rows(&entries)),
            Err(StoreError::Corrupt(_)),
        ));

        for entries in [&entries[..1], &entries[1..], &[]] {
            assert!(matches!(
                decode_inbox_rows(&key, &scope, &metadata, control, rows(entries)),
                Err(StoreError::Corrupt(_)),
            ));
        }
        assert!(matches!(
            decode_inbox_rows(&key, &scope, &metadata, control, rows(&entries).rev()),
            Err(StoreError::Corrupt(_)),
        ));
        let wrong_scope = Scope::private(BotId(1), UserId(3)).storage_key();
        for (key, sequence) in [(&wrong_scope, 7), (&key, 8)] {
            assert!(matches!(
                decode_queue_entry(key, &scope, sequence, &entries[0].1, true),
                Err(StoreError::Corrupt(_)),
            ));
        }

        let mut malformed = Vec::new();
        encode_checked(
            &(InboxEvent::from_envelope(envelope), (), ()),
            &mut malformed,
            4096,
            |body| queue_entry_digest(&key, 7, body),
        )
        .unwrap();
        assert!(matches!(
            decode_queue_entry(&key, &scope, 7, &malformed, true),
            Err(StoreError::Corrupt(_)),
        ));

        let mut entry = decoded.partition.queue.into_iter().next().unwrap();
        assert_eq!(
            queue_entry_witness(&entry),
            Some((
                entries[0].1.len(),
                entries[0].1.first_chunk::<DIGEST_LEN>().unwrap()
            )),
        );
        entry.status = EntryStatus::Held;
        assert!(queue_entry_witness(&entry).is_some());
        Arc::make_mut(&mut entry.envelope).id = EventId("replacement".into());
        assert!(queue_entry_witness(&entry).is_none());
    }

    #[test]
    fn full_and_scoped_loads_reject_a_stale_schedule_projection() {
        use crate::{
            model::{BotId, UserId},
            scheduler::{Phase, Schedule},
        };

        let scope = Scope::private(BotId(1), UserId(2));
        let key = scope.storage_key();
        let mut inbox = Partition::default();
        for (id, due, phase) in [
            ("cancelled", 0, Phase::Cancelled),
            ("later", 20, Phase::Scheduled),
            ("sooner", 10, Phase::Scheduled),
        ] {
            let id = JobId(id.into());
            let mut job = Job::scheduled(&Schedule::once(
                id.clone(),
                "work".into(),
                serde_json::Value::Null,
                due,
            ));
            job.phase = phase;
            inbox.jobs.insert(id, job);
        }
        let mut bytes = Vec::new();
        encode_inbox_metadata(&key, &inbox, &mut bytes, 4096).unwrap();
        for (count, due) in [
            (2, Some(10)),
            (3, None),
            (3, Some(0)),
            (3, Some(10)),
            (3, Some(20)),
            (4, Some(10)),
        ] {
            let control = RecordControl {
                inbox: InboxControl {
                    job_count: count,
                    next_schedule_at: due,
                    ..InboxControl::default()
                },
                ..RecordControl::default()
            };
            let mut fields = [0; CONTROL_FIELDS];
            control.encode_fields(&mut fields);
            let control = RecordControl::decode_fields(&fields).unwrap();
            let decode = || decode_metadata(&key, &scope, &bytes, control.inbox);
            let scoped = decode().and_then(|inbox| control.restore_inbox(inbox));
            let full = decode().and_then(|inbox| {
                control.restore(&scope, State::default(), inbox, Metadata::default())
            });
            let completion = CompletionRows::new(&key, &scope, &bytes, control.inbox, || Ok(()));
            if (count, due) == (3, Some(10)) {
                assert_eq!(scoped.unwrap().control.ready_at_ms(), Some(10));
                assert_eq!(full.unwrap().ready_at_ms(), Some(10));
                completion.unwrap();
            } else {
                assert!(matches!(scoped, Err(StoreError::Corrupt(_))));
                assert!(matches!(full, Err(StoreError::Corrupt(_))));
                assert!(matches!(completion, Err(StoreError::Corrupt(_))));
            }
        }
    }

    #[test]
    fn schedule_replacement_and_cancellation_do_not_change_the_native_queue_row() {
        use crate::{
            model::{BotId, UserId},
            scheduler::{Phase, Schedule, maintain},
        };

        const PAYLOAD_BYTES: usize = 16 * 1024;
        let scope = Scope::private(BotId(1), UserId(2));
        let key = scope.storage_key();
        let id = JobId("office-hours".into());
        let schedule = Schedule::once(
            id.clone(),
            "original".into(),
            serde_json::Value::String("z".repeat(PAYLOAD_BYTES)),
            20,
        );
        let mut inbox = Partition::default();
        inbox.jobs.insert(id.clone(), Job::scheduled(&schedule));
        assert_eq!(
            maintain(&mut inbox, &scope, 30, 1, 1, usize::MAX),
            (true, 1)
        );
        let original = Arc::clone(&inbox.queue[0].envelope);
        inbox.queue[0].status = EntryStatus::Held;
        inbox.head_attempts = 2;
        inbox.queue[0].last_error = Some("review requested".into());
        let mut bytes = Vec::new();
        let limit = PAYLOAD_BYTES + 2048;
        let entries = test_rows(&key, &inbox, limit);
        for phase in [Phase::Queued, Phase::Cancelled] {
            inbox.jobs.get_mut(&id).unwrap().phase = phase;
            bytes.clear();
            encode_inbox_metadata(&key, &inbox, &mut bytes, limit).unwrap();
            let decoded = decode_inbox_rows(&key, &scope, &bytes, (&inbox).into(), rows(&entries))
                .unwrap()
                .partition;
            assert_eq!(&*decoded.queue[0].envelope, &*original);
        }

        let replacement = Schedule::once(
            id.clone(),
            "replacement".into(),
            serde_json::Value::Null,
            40,
        );
        inbox.jobs.insert(id.clone(), Job::scheduled(&replacement));
        bytes.clear();
        encode_inbox_metadata(&key, &inbox, &mut bytes, limit).unwrap();
        let decoded = decode_inbox_rows(&key, &scope, &bytes, (&inbox).into(), rows(&entries))
            .unwrap()
            .partition;
        assert_eq!(&*decoded.queue[0].envelope, &*original);
        assert_eq!(decoded.queue[0].status, EntryStatus::Held);
        assert_eq!(decoded.head_attempts, 2);
        assert_eq!(
            decoded.queue[0].last_error.as_deref(),
            Some("review requested")
        );
        assert_eq!(decoded.queue[0].job.as_ref().unwrap().token, schedule.token);
        assert_eq!(decoded.jobs[&id].schedule, replacement);

        // Removing the last schedule does not remove the retained head reference.
        inbox.jobs.remove(&id);
        bytes.clear();
        encode_inbox_metadata(&key, &inbox, &mut bytes, limit).unwrap();
        let control = RecordControl {
            inbox: InboxControl::validated(&scope, (&inbox).into()).unwrap(),
            ..RecordControl::default()
        };
        assert_eq!(control.inbox, InboxControl::from(&inbox));
        assert_eq!(control.inbox.job_count, 0);
        assert_eq!(control.inbox.queued_job_count, 1);
        let mut fields = [0; CONTROL_FIELDS];
        control.encode_fields(&mut fields);
        let control = RecordControl::decode_fields(&fields).unwrap();
        let decoded = decode_inbox_rows(&key, &scope, &bytes, control.inbox, rows(&entries))
            .unwrap()
            .partition;
        assert_eq!(decoded.queue[0].job.as_ref().unwrap().token, schedule.token);
        for mismatch in [
            InboxControl {
                job_count: 1,
                ..control.inbox
            },
            InboxControl {
                queued_job_count: 0,
                ..control.inbox
            },
            InboxControl {
                head: Some(InboxHead {
                    sequence: inbox.next_sequence,
                    active: false,
                    priority: Priority::Normal,
                    attempts: 0,
                }),
                ..control.inbox
            },
        ] {
            assert!(matches!(
                decode_inbox_rows(&key, &scope, &bytes, mismatch, rows(&entries)),
                Err(StoreError::Corrupt(_))
            ));
        }
    }

    #[test]
    fn fragment_size_rejection_leaves_the_previous_parts_untouched() {
        let prefix = [17, 31, 42];
        let state = State::default();
        let mut out = prefix.to_vec();
        encode("test", Part::State, &state, &mut out, 4096).unwrap();
        let exact_limit = out.len() - prefix.len();
        out.truncate(prefix.len());
        assert_eq!(
            encode("test", Part::State, &state, &mut out, exact_limit - 1),
            Err(StoreError::RecordCapacity)
        );
        assert_eq!(out, prefix);
        encode("test", Part::State, &state, &mut out, exact_limit).unwrap();
        assert_eq!(out.len(), prefix.len() + exact_limit);
    }

    #[test]
    fn empty_handoff_fits_four_payload_bytes_and_rejects_the_old_map() {
        let mut bytes = Vec::new();
        let empty = Metadata::default();
        encode("key", Part::Handoff, &empty, &mut bytes, DIGEST_LEN + 4).unwrap();
        assert_eq!(bytes.len(), DIGEST_LEN + 4);
        assert_eq!(
            decode::<Metadata>("key", Part::Handoff, &bytes).unwrap(),
            empty
        );

        let old = serde_json::to_value(&empty).unwrap();
        bytes.clear();
        encode("key", Part::Handoff, &old, &mut bytes, 1024).unwrap();
        assert!(matches!(
            decode::<Metadata>("key", Part::Handoff, &bytes),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[test]
    fn inbox_control_rejects_job_projections_that_require_missing_fields() {
        for inbox in [
            InboxControl {
                next_schedule_at: Some(0),
                ..InboxControl::default()
            },
            InboxControl {
                queued_job_count: 1,
                ..InboxControl::default()
            },
            InboxControl {
                head: Some(InboxHead {
                    sequence: 0,
                    active: false,
                    priority: Priority::Normal,
                    attempts: 0,
                }),
                head_due_at: Some(0),
                ..InboxControl::default()
            },
        ] {
            let control = RecordControl {
                inbox,
                ..RecordControl::default()
            };
            let mut fields = [0; CONTROL_FIELDS];
            control.encode_fields(&mut fields);
            assert!(matches!(
                RecordControl::decode_fields(&fields),
                Err(StoreError::Corrupt(_))
            ));
        }
    }

    #[test]
    fn frozen_controls_require_resolved_effects_and_pending_has_one_version_left() {
        for handoff_pending in [false, true] {
            let control = RecordControl {
                version: if handoff_pending {
                    u64::MAX - 1
                } else {
                    u64::MAX
                },
                frozen: true,
                handoff_readiness: HandoffReadiness::SourceOnly,
                handoff_pending,
                ..RecordControl::default()
            };
            let mut fields = [0; CONTROL_FIELDS];
            control.encode_fields(&mut fields);
            assert_eq!(RecordControl::decode_fields(&fields).unwrap(), control);

            let unsafe_control = RecordControl {
                handoff_readiness: HandoffReadiness::Blocked,
                ..control
            };
            unsafe_control.encode_fields(&mut fields);
            assert!(matches!(
                RecordControl::decode_fields(&fields),
                Err(StoreError::Corrupt(_))
            ));
            if handoff_pending {
                let exhausted = RecordControl {
                    version: u64::MAX,
                    ..control
                };
                exhausted.encode_fields(&mut fields);
                assert!(matches!(
                    RecordControl::decode_fields(&fields),
                    Err(StoreError::Corrupt(_))
                ));
            }
        }
    }

    #[test]
    fn state_projection_round_trips_and_rejects_independent_mismatches() {
        let scope = Scope::private(crate::model::BotId(1), crate::model::UserId(1));
        let state = State {
            generation: u64::MAX,
            cooldown_until: crate::rate::Deadline::from_millis(u128::MAX),
            ..State::default()
        };
        let record = Record {
            state,
            ..Record::default()
        };
        let control = record.control();
        let mut fields = [0; CONTROL_FIELDS];
        control.encode_fields(&mut fields);
        let projected = RecordControl::decode_fields(&fields).unwrap();
        assert_eq!(
            projected.restore_state(record.state.clone()).unwrap().state,
            record.state
        );
        let key = scope.storage_key();
        let mut bytes = Vec::new();
        encode_inbox_metadata(&key, &record.inbox, &mut bytes, 4096).unwrap();
        let decode = || decode_metadata(&key, &scope, &bytes, projected.inbox).unwrap();
        for incorrect in [
            RecordControl {
                generation: 0,
                ..projected
            },
            RecordControl {
                cooldown_until: crate::rate::Deadline::default(),
                ..projected
            },
            RecordControl {
                handoff_readiness: HandoffReadiness::SourceOnly,
                ..projected
            },
        ] {
            assert!(matches!(
                incorrect.restore_state(record.state.clone()),
                Err(StoreError::Corrupt(_))
            ));
            assert!(matches!(
                incorrect.restore(&scope, record.state.clone(), decode(), Metadata::default()),
                Err(StoreError::Corrupt(_))
            ));
        }
        for invalid in [HANDOFF_READINESS_MASK, 1 << 5] {
            fields[RENDER_FLAGS_OFFSET] = invalid;
            assert!(matches!(
                RecordControl::decode_fields(&fields),
                Err(StoreError::Corrupt(_))
            ));
        }
        let other = Scope::private(crate::model::BotId(1), crate::model::UserId(2));
        assert!(matches!(
            projected.restore(&other, record.state.clone(), decode(), Metadata::default()),
            Err(StoreError::Corrupt(_))
        ));
    }
}
