//! Scope-local queue metadata. Only schedules use the general payload codec.
//! A checked head commits to separate schedule and history sections.
use super::*;

#[cfg(test)]
mod tests;

use super::super::InboxHeadRow;
use crate::event::EventId;
use crate::{
    draft::Attempt,
    inbox::{DraftStop, EntryStatus, Receipt, ReceiptBuilder, ReceiptOutcome, ReceiptRetention},
    streaming::Checkpoint,
};
use std::num::NonZeroI64;

const TAG: u8 = 6;
const HISTORY_TAG: u8 = 7;
const JOBS_TAG: u8 = 8;
const DRAFT_STOP_BYTES: usize = 16;
// Receipt: ID width minus one, outcome, fixed timestamp, base-128 sequence,
// then the ID bytes. Small sequence numbers need one byte.
const RECEIPT_FIXED_BYTES: usize = 2 + size_of::<u64>();
const MIN_RECEIPT_BYTES: usize = RECEIPT_FIXED_BYTES + 2;
const VARINT_BYTES: usize = u64::BITS.div_ceil(7) as usize;
// next_sequence: u64; queue count, head end, jobs end, receipt bytes, and
// history bytes: u32; head kind: u8. The two section digests follow.
const HEADER_BYTES: usize = 29;
const HEAD_SIZE_OFFSET: usize = 12;
const CORE_SIZE_OFFSET: usize = 16;
const RECEIPTS_SIZE_OFFSET: usize = 20;
const HISTORY_SIZE_OFFSET: usize = 24;
const HEAD_JOB_OFFSET: usize = 28;
const JOBS_DIGEST_OFFSET: usize = DIGEST_LEN + HEADER_BYTES;
const HISTORY_DIGEST_OFFSET: usize = JOBS_DIGEST_OFFSET + DIGEST_LEN;
pub(in crate::store) const INBOX_HEAD_SIZE_OFFSET: usize = DIGEST_LEN + HEAD_SIZE_OFFSET;
pub(in crate::store) const INBOX_CORE_SIZE_OFFSET: usize = DIGEST_LEN + CORE_SIZE_OFFSET;
pub(in crate::store) const INBOX_HEAD_JOB_OFFSET: usize = DIGEST_LEN + HEAD_JOB_OFFSET;
pub(in crate::store) const INBOX_CORE_FIXED_BYTES: usize = HISTORY_DIGEST_OFFSET + DIGEST_LEN;

const HEAD_FIXED_BYTES: usize = 1 + size_of::<u64>();
const HEAD_HELD: u8 = 1;
const HEAD_REASON: u8 = 2;
const HEAD_DRAFT: u8 = 4;
const HEAD_DRAFT_STOPPED: u8 = 8;
const HEAD_CHECKPOINT: u8 = 16;
const HEAD_FLAGS: u8 = HEAD_HELD | HEAD_REASON | HEAD_DRAFT | HEAD_DRAFT_STOPPED | HEAD_CHECKPOINT;

fn write_head(out: &mut BoundedBuffer<'_>, entry: &Entry) -> Result<(), StoreError> {
    let mut flags = if entry.status == EntryStatus::Held {
        HEAD_HELD
    } else {
        0
    };
    if entry.last_error.is_some() {
        flags |= HEAD_REASON;
    }
    if let Some(draft) = entry.draft {
        flags |= HEAD_DRAFT;
        if draft.stopped {
            flags |= HEAD_DRAFT_STOPPED;
        }
    }
    if entry.stream_frame.is_some() {
        flags |= HEAD_CHECKPOINT;
    }
    if flags == 0 && entry.not_before_ms == 0 {
        return Ok(());
    }
    let mut fixed = [0; HEAD_FIXED_BYTES];
    fixed[0] = flags;
    fixed[1..].copy_from_slice(&entry.not_before_ms.to_le_bytes());
    out.write_all(&fixed).map_err(buffer_error)?;
    if let Some(draft) = entry.draft {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&draft.id.get().to_le_bytes());
        bytes[8..].copy_from_slice(&draft.generation.to_le_bytes());
        out.write_all(&bytes).map_err(buffer_error)?;
    }
    if let Some(checkpoint) = entry.stream_frame {
        out.write_all(&checkpoint.durable_fields())
            .map_err(buffer_error)?;
    }
    if let Some(reason) = &entry.last_error {
        out.write_all(reason.as_bytes()).map_err(buffer_error)?;
    }
    Ok(())
}

pub(super) struct Execution {
    status: EntryStatus,
    not_before_ms: u64,
    last_error: Option<String>,
    draft: Option<Attempt>,
    stream_frame: Option<Checkpoint>,
}

impl Execution {
    fn read(bytes: &[u8]) -> Result<Option<Self>, StoreError> {
        if bytes.is_empty() {
            return Ok(None);
        }
        let (fixed, mut rest) = bytes
            .split_first_chunk::<HEAD_FIXED_BYTES>()
            .ok_or_else(corrupt)?;
        let flags = fixed[0];
        let not_before_ms = integer(fixed, 1);
        if flags & !HEAD_FLAGS != 0
            || flags & HEAD_DRAFT == 0 && flags & HEAD_DRAFT_STOPPED != 0
            || flags == 0 && not_before_ms == 0
        {
            return Err(corrupt());
        }
        let draft = if flags & HEAD_DRAFT == 0 {
            None
        } else {
            let (data, remaining) = rest.split_first_chunk::<16>().ok_or_else(corrupt)?;
            rest = remaining;
            Some(Attempt {
                id: NonZeroI64::new(integer(data, 0) as i64).ok_or_else(corrupt)?,
                generation: integer(data, 8),
                stopped: flags & HEAD_DRAFT_STOPPED != 0,
            })
        };
        let stream_frame = if flags & HEAD_CHECKPOINT == 0 {
            None
        } else {
            let (data, remaining) = rest
                .split_first_chunk::<{ Checkpoint::DURABLE_BYTES }>()
                .ok_or_else(corrupt)?;
            rest = remaining;
            Some(Checkpoint::from_durable_fields(data).ok_or_else(corrupt)?)
        };
        let last_error = if flags & HEAD_REASON == 0 {
            if !rest.is_empty() {
                return Err(corrupt());
            }
            None
        } else {
            Some(std::str::from_utf8(rest).map_err(|_| corrupt())?.into())
        };
        Ok(Some(Self {
            status: if flags & HEAD_HELD != 0 {
                EntryStatus::Held
            } else {
                EntryStatus::Ready
            },
            not_before_ms,
            last_error,
            draft,
            stream_frame,
        }))
    }

    pub(super) fn apply(self, entry: &mut Entry) {
        entry.status = self.status;
        entry.not_before_ms = self.not_before_ms;
        entry.last_error = self.last_error;
        entry.draft = self.draft;
        entry.stream_frame = self.stream_frame;
    }

    pub(super) fn apply_to_ref<'a>(&'a self, entry: &mut crate::inbox::QueueEntryRef<'a>) {
        entry.ready = self.status == EntryStatus::Ready;
        entry.not_before_ms = self.not_before_ms;
        entry.has_error = self.last_error.is_some();
        entry.has_draft = self.draft.is_some();
        entry.stream_frame = self.stream_frame.as_ref();
    }
}

fn write_varint(mut value: u64, dst: &mut [u8]) -> usize {
    let mut i = 0;
    while value >= 128 {
        dst[i] = (value as u8 & 127) | 128;
        value >>= 7;
        i += 1;
    }
    dst[i] = value as u8;
    i + 1
}

fn read_varint(bytes: &[u8]) -> Result<(u64, &[u8]), StoreError> {
    let mut value = 0_u64;
    for (i, &byte) in bytes.iter().take(VARINT_BYTES).enumerate() {
        if i + 1 == VARINT_BYTES && byte > 1 {
            return Err(corrupt());
        }
        value |= u64::from(byte & 127) << (7 * i);
        if byte < 128 {
            if byte == 0 && i != 0 {
                return Err(corrupt());
            }
            return Ok((value, &bytes[i + 1..]));
        }
    }
    Err(corrupt())
}

pub(in crate::store) fn encode_inbox_metadata(
    key: &str,
    inbox: &Partition,
    out: &mut Vec<u8>,
    limit: usize,
) -> Result<(), StoreError> {
    let queue_len = inbox.queue.len();
    append_frame(
        inbox.next_sequence,
        (
            queue_len,
            inbox.queue.front().is_some_and(|head| head.job.is_some()),
        ),
        out,
        limit,
        |tag, bytes| Ok(digest(key, tag, bytes)),
        |body| {
            if let Some(head) = inbox.queue.front() {
                write_head(&mut body.bytes(), head)?;
            }
            body.end_prefix(HEAD_SIZE_OFFSET)?;
            if !inbox.jobs.is_empty() {
                body.value(&WireJobs(&inbox.jobs))?;
            }
            body.end_prefix(CORE_SIZE_OFFSET)?;
            let mut receipts = body.bytes();
            for receipt in inbox.receipts.iter() {
                ReceiptWire::new(receipt)?.write(&mut receipts)?;
            }
            body.end_section(RECEIPTS_SIZE_OFFSET)?;
            write_stops(&mut body.bytes(), &inbox.draft_stops)
        },
    )
}

struct ReceiptWire<'a> {
    header: [u8; RECEIPT_FIXED_BYTES + VARINT_BYTES],
    header_len: usize,
    id: &'a [u8],
}

impl<'a> ReceiptWire<'a> {
    fn new(receipt: &'a Receipt) -> Result<Self, StoreError> {
        let id = receipt.id.0.as_bytes();
        let mut header = [0; RECEIPT_FIXED_BYTES + VARINT_BYTES];
        header[0] = id
            .len()
            .checked_sub(1)
            .and_then(|len| u8::try_from(len).ok())
            .ok_or_else(|| StoreError::Corrupt("invalid inbox receipt identity".into()))?;
        header[1] = u8::from(receipt.outcome == ReceiptOutcome::Discarded);
        header[2..RECEIPT_FIXED_BYTES].copy_from_slice(&receipt.finished_at_ms.to_le_bytes());
        let header_len = RECEIPT_FIXED_BYTES
            + write_varint(receipt.sequence, &mut header[RECEIPT_FIXED_BYTES..]);
        Ok(Self {
            header,
            header_len,
            id,
        })
    }

    fn len(&self) -> usize {
        self.header_len + self.id.len()
    }

    fn write(&self, out: &mut BoundedBuffer<'_>) -> Result<(), StoreError> {
        out.write_all(&self.header[..self.header_len])
            .map_err(buffer_error)?;
        out.write_all(self.id).map_err(buffer_error)
    }
}

fn write_stops(out: &mut BoundedBuffer<'_>, stops: &VecDeque<DraftStop>) -> Result<(), StoreError> {
    for stop in stops {
        let mut bytes = [0; DRAFT_STOP_BYTES];
        bytes[..8].copy_from_slice(&stop.draft_id.to_le_bytes());
        bytes[8..].copy_from_slice(&stop.received_at_ms.to_le_bytes());
        out.write_all(&bytes).map_err(buffer_error)?;
    }
    Ok(())
}

struct ReceiptFields<'a> {
    id: &'a [u8],
    sequence: u64,
    finished_at_ms: u64,
    outcome: u8,
}

impl<'a> ReceiptFields<'a> {
    fn take(bytes: &mut &'a [u8]) -> Result<Option<Self>, StoreError> {
        if bytes.is_empty() {
            return Ok(None);
        }
        let (prefix, rest) = bytes
            .split_first_chunk::<RECEIPT_FIXED_BYTES>()
            .ok_or_else(corrupt)?;
        let (sequence, rest) = read_varint(rest)?;
        let (id, rest) = rest
            .split_at_checked(usize::from(prefix[0]) + 1)
            .ok_or_else(corrupt)?;
        *bytes = rest;
        Ok(Some(Self {
            id,
            sequence,
            finished_at_ms: integer(prefix, 2),
            outcome: prefix[1],
        }))
    }
}

struct ReceiptRow<'a> {
    wire: &'a [u8],
    id: &'a str,
    sequence: u64,
    finished_at_ms: u64,
    outcome: ReceiptOutcome,
}

struct ReceiptRows<'a> {
    rest: &'a [u8],
    ceiling: u64,
    previous: Option<u64>,
}

impl<'a> ReceiptRows<'a> {
    fn next(&mut self) -> Result<Option<ReceiptRow<'a>>, StoreError> {
        let bytes = self.rest;
        let Some(fields) = ReceiptFields::take(&mut self.rest)? else {
            return Ok(None);
        };
        let outcome = match fields.outcome {
            0 => ReceiptOutcome::Completed,
            1 => ReceiptOutcome::Discarded,
            _ => return Err(corrupt()),
        };
        if fields.sequence >= self.ceiling
            || self.previous.is_some_and(|prior| prior >= fields.sequence)
        {
            return Err(corrupt());
        }
        let id = std::str::from_utf8(fields.id).map_err(|_| corrupt())?;
        self.previous = Some(fields.sequence);
        Ok(Some(ReceiptRow {
            wire: &bytes[..bytes.len() - self.rest.len()],
            id,
            sequence: fields.sequence,
            finished_at_ms: fields.finished_at_ms,
            outcome,
        }))
    }
}

// Call the deadline check as the cursor consumes byte-sized windows, not
// for every small receipt or stop or only when something is retained.
struct HistoryProgress(usize);

impl HistoryProgress {
    fn advance(
        &mut self,
        remaining: usize,
        check_work: &impl Fn() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        if self.0 - remaining >= HASH_SLICE {
            check_work()?;
            self.0 = remaining;
        }
        Ok(())
    }
}

fn copy_retained(
    out: &mut BoundedBuffer<'_>,
    bytes: &[u8],
    check_work: &impl Fn() -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    if bytes.is_empty() {
        return Ok(());
    }
    if bytes.len() <= HASH_SLICE {
        return out.write_all(bytes).map_err(buffer_error);
    }
    check_work()?;
    // Reserve the whole run once; splitting the copies must not grow the
    // destination repeatedly or copy already written bytes to a new buffer.
    out.reserve(bytes.len()).map_err(buffer_error)?;
    let (first, rest) = bytes.split_at(HASH_SLICE);
    out.write_all(first).map_err(buffer_error)?;
    for chunk in rest.chunks(HASH_SLICE) {
        check_work()?;
        out.write_all(chunk).map_err(buffer_error)?;
    }
    Ok(())
}

/// An already validated window of receipt bytes in settlement order.
struct RetainedReceipts<'a> {
    wire: &'a [u8],
    skip: usize,
    cutoff: Option<u64>,
}

impl RetainedReceipts<'_> {
    fn write(
        mut self,
        out: &mut BoundedBuffer<'_>,
        check_work: &impl Fn() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let mut progress = HistoryProgress(self.wire.len());
        while self.skip != 0 {
            let row = ReceiptFields::take(&mut self.wire)?.ok_or_else(corrupt)?;
            progress.advance(self.wire.len(), check_work)?;
            if self.cutoff.is_none_or(|cutoff| row.finished_at_ms > cutoff) {
                self.skip -= 1;
            }
        }
        if let Some(cutoff) = self.cutoff {
            let mut run = self.wire;
            while !self.wire.is_empty() {
                let before = self.wire;
                let row = ReceiptFields::take(&mut self.wire)?.ok_or_else(corrupt)?;
                progress.advance(self.wire.len(), check_work)?;
                if row.finished_at_ms <= cutoff {
                    let run_bytes = run.len() - before.len();
                    if run_bytes != 0 {
                        copy_retained(out, &run[..run_bytes], check_work)?;
                    }
                    run = self.wire;
                }
            }
            self.wire = run;
        }
        copy_retained(out, self.wire, check_work)
    }
}

#[derive(Default)]
struct JobSection {
    digest: Option<[u8; DIGEST_LEN]>,
    omitted: usize,
}

struct FrameWriter<'a> {
    out: &'a mut Vec<u8>,
    start: usize,
    limit: usize,
    section: usize,
    jobs: JobSection,
}

impl FrameWriter<'_> {
    fn remaining(&self) -> usize {
        self.limit - self.logical_len()
    }

    fn logical_len(&self) -> usize {
        self.out.len() - self.start + self.jobs.omitted
    }

    fn value(&mut self, value: &impl Serialize) -> Result<(), StoreError> {
        let remaining = self.remaining();
        binary::append(value, self.out, remaining).map_err(encode_error)?;
        Ok(())
    }

    fn bytes(&mut self) -> BoundedBuffer<'_> {
        let remaining = self.remaining();
        BoundedBuffer::new(self.out, remaining)
    }

    fn copy_jobs(
        &mut self,
        core: &InboxCore<'_>,
        retained_history_bytes: usize,
        check_work: &impl Fn() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let mut out = self.bytes();
        if core.jobs.len() > HASH_SLICE {
            check_work()?;
            // Don't grow the destination immediately after copying a large
            // section. Reserve room for the history whose output size is known.
            out.reserve(core.jobs.len() + retained_history_bytes)
                .map_err(buffer_error)?;
        }
        copy_retained(&mut out, core.jobs, check_work)?;
        self.jobs.digest = Some(*core.header.jobs_digest);
        Ok(())
    }

    fn skip_job_bytes(&mut self, bytes: usize) -> Result<(), StoreError> {
        if bytes > self.remaining() {
            return Err(StoreError::RecordCapacity);
        }
        self.jobs.omitted += bytes;
        Ok(())
    }

    fn end_section(&mut self, offset: usize) -> Result<(), StoreError> {
        self.write_size(offset, self.out.len() - self.section)?;
        self.section = self.out.len();
        Ok(())
    }

    fn end_prefix(&mut self, offset: usize) -> Result<(), StoreError> {
        self.write_size(offset, self.logical_len())?;
        self.section = self.out.len();
        Ok(())
    }

    fn write_size(&mut self, offset: usize, size: usize) -> Result<(), StoreError> {
        let size = u32::try_from(size).map_err(|_| StoreError::RecordCapacity)?;
        let offset = self.start + DIGEST_LEN + offset;
        self.out[offset..offset + 4].copy_from_slice(&size.to_le_bytes());
        Ok(())
    }
}

fn append_frame<T>(
    next_sequence: u64,
    (queue_len, head_has_job): (usize, bool),
    out: &mut Vec<u8>,
    limit: usize,
    checksum: impl Fn(u8, &[u8]) -> Result<[u8; DIGEST_LEN], StoreError>,
    write: impl FnOnce(&mut FrameWriter<'_>) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    let count = u32::try_from(queue_len).map_err(|_| StoreError::RecordCapacity)?;
    let start = out.len();
    let mut header = [0; INBOX_CORE_FIXED_BYTES];
    header[DIGEST_LEN..DIGEST_LEN + 8].copy_from_slice(&next_sequence.to_le_bytes());
    header[DIGEST_LEN + 8..DIGEST_LEN + 12].copy_from_slice(&count.to_le_bytes());
    for offset in [INBOX_HEAD_SIZE_OFFSET, INBOX_CORE_SIZE_OFFSET] {
        header[offset..offset + 4].copy_from_slice(&(INBOX_CORE_FIXED_BYTES as u32).to_le_bytes());
    }
    header[INBOX_HEAD_JOB_OFFSET] = u8::from(head_has_job);
    BoundedBuffer::new(out, limit)
        .write_all(&header)
        .map_err(buffer_error)?;
    let mut body = FrameWriter {
        out,
        start,
        limit,
        section: start + header.len(),
        jobs: JobSection::default(),
    };
    let result = write(&mut body).and_then(|result| {
        let core_len = frame_end(&body.out[start..], INBOX_CORE_SIZE_OFFSET)?;
        body.write_size(HISTORY_SIZE_OFFSET, body.logical_len() - core_len)?;
        seal_metadata(&mut body.out[start..], body.jobs, &checksum)?;
        Ok(result)
    });
    if result.is_err() {
        out.truncate(start);
    }
    result
}

fn frame_end(bytes: &[u8], offset: usize) -> Result<usize, StoreError> {
    let fixed = bytes
        .first_chunk::<INBOX_CORE_FIXED_BYTES>()
        .ok_or_else(corrupt)?;
    let size = u32::from_le_bytes(
        fixed[offset..offset + 4]
            .try_into()
            .expect("frame endpoint width"),
    ) as usize;
    (size >= INBOX_CORE_FIXED_BYTES)
        .then_some(size)
        .ok_or_else(corrupt)
}

#[cfg(any(feature = "redb", test))]
pub(in crate::store) fn inbox_claim_prefix(bytes: &[u8]) -> Result<&[u8], StoreError> {
    let offset = if bytes.get(INBOX_HEAD_JOB_OFFSET) == Some(&1) {
        INBOX_CORE_SIZE_OFFSET
    } else {
        INBOX_HEAD_SIZE_OFFSET
    };
    bytes.get(..frame_end(bytes, offset)?).ok_or_else(corrupt)
}

fn seal_metadata(
    bytes: &mut [u8],
    jobs: JobSection,
    checksum: &impl Fn(u8, &[u8]) -> Result<[u8; DIGEST_LEN], StoreError>,
) -> Result<(), StoreError> {
    let core_end = frame_end(bytes, INBOX_CORE_SIZE_OFFSET)?
        .checked_sub(jobs.omitted)
        .ok_or_else(corrupt)?;
    let head_end = frame_end(bytes, INBOX_HEAD_SIZE_OFFSET)?;
    let (core, history) = bytes.split_at_mut_checked(core_end).ok_or_else(corrupt)?;
    let (head, encoded_jobs) = core.split_at_mut_checked(head_end).ok_or_else(corrupt)?;
    let jobs_digest = match jobs.digest {
        Some(digest) => digest,
        None => checksum(JOBS_TAG, encoded_jobs)?,
    };
    head[JOBS_DIGEST_OFFSET..HISTORY_DIGEST_OFFSET].copy_from_slice(&jobs_digest);
    head[HISTORY_DIGEST_OFFSET..INBOX_CORE_FIXED_BYTES]
        .copy_from_slice(&checksum(HISTORY_TAG, history)?);
    let (check, body) = head.split_at_mut(DIGEST_LEN);
    check.copy_from_slice(&checksum(TAG, body)?);
    Ok(())
}

pub(super) struct InboxHeader<'a> {
    pub(super) next_sequence: u64,
    pub(super) queue_len: usize,
    settled_prefix: u64,
    pub(super) head_has_job: bool,
    execution: &'a [u8],
    jobs_bytes: usize,
    receipt_bytes: usize,
    jobs_digest: &'a [u8; DIGEST_LEN],
    history_digest: &'a [u8; DIGEST_LEN],
}

pub(super) struct InboxCore<'a> {
    pub(super) header: InboxHeader<'a>,
    jobs: &'a [u8],
}

pub(super) struct Frame<'a, 'key> {
    key: &'key str,
    pub(super) core: InboxCore<'a>,
    receipts: &'a [u8],
    stops: &'a [[u8; DRAFT_STOP_BYTES]],
}

pub(super) struct ProjectedJobs<'a> {
    pub(super) queued: usize,
    pub(super) earliest: Option<u64>,
    pub(super) active: [bool; 2],
    pub(super) update: Option<JobUpdate<'a>>,
}

pub(super) struct JobUpdate<'a> {
    before: &'a [u8],
    after: &'a [u8],
    progress: JobCompletion,
}

impl JobUpdate<'_> {
    pub(super) fn next_due_at(&self) -> Option<u64> {
        self.progress.next_due_at
    }

    fn write(
        &self,
        frame: &mut FrameWriter<'_>,
        check_work: &impl Fn() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        copy_retained(&mut frame.bytes(), self.before, check_work)?;
        self.write_progress(frame)?;
        copy_retained(&mut frame.bytes(), self.after, check_work)
    }

    fn write_progress(&self, frame: &mut FrameWriter<'_>) -> Result<(), StoreError> {
        frame
            .bytes()
            .write_all(&[rmp::Marker::FixArray(4).to_u8()])
            .map_err(buffer_error)?;
        frame.value(&self.progress.phase)?;
        frame.value(&self.progress.progress)
    }

    fn write_delta(
        &self,
        frame: &mut FrameWriter<'_>,
        key: &str,
        source: std::ops::Range<usize>,
        check_work: &impl Fn() -> Result<(), StoreError>,
    ) -> Result<JobSplices, StoreError> {
        frame.skip_job_bytes(self.before.len() + self.after.len())?;
        let at = frame.out.len();
        self.write_progress(frame)?;
        let end = frame.out.len();
        let mut hash = fragment_hasher(key, JOBS_TAG);
        for bytes in [self.before, &frame.out[at..end], self.after] {
            hash_chunks(&mut hash, bytes, check_work)?;
        }
        frame.jobs.digest = Some(hash.finalize().into());
        Ok([
            Some((
                source.start..source.start + self.before.len(),
                at - frame.start,
            )),
            Some((source.end - self.after.len()..source.end, end - frame.start)),
        ])
    }
}

impl<'a, 'key> Frame<'a, 'key> {
    pub(super) fn read(
        key: &'key str,
        metadata: &'a [u8],
        control: InboxControl,
    ) -> Result<Self, StoreError> {
        Self::read_with(key, metadata, control, &|tag, body| {
            Ok(digest(key, tag, body))
        })
    }

    pub(super) fn read_interruptible(
        key: &'key str,
        metadata: &'a [u8],
        control: InboxControl,
        check_work: &impl Fn() -> Result<(), StoreError>,
    ) -> Result<Self, StoreError> {
        Self::read_with(key, metadata, control, &|tag, body| {
            let digest = digest_chunks(fragment_hasher(key, tag), body, check_work)?;
            check_work()?;
            Ok(digest)
        })
    }

    fn read_with(
        key: &'key str,
        metadata: &'a [u8],
        control: InboxControl,
        checksum: &impl Fn(u8, &[u8]) -> Result<[u8; DIGEST_LEN], StoreError>,
    ) -> Result<Self, StoreError> {
        let (core_bytes, history) = metadata
            .split_at_checked(frame_end(metadata, INBOX_CORE_SIZE_OFFSET)?)
            .ok_or_else(corrupt)?;
        let (head, jobs) = core_bytes
            .split_at_checked(frame_end(core_bytes, INBOX_HEAD_SIZE_OFFSET)?)
            .ok_or_else(corrupt)?;
        let header = InboxHeader::read(head, metadata.len(), control, checksum)?;
        let jobs = header.check_jobs(jobs, checksum)?;
        if *header.history_digest != checksum(HISTORY_TAG, history)? {
            return Err(corrupt());
        }
        let (receipts, stops) = history.split_at(header.receipt_bytes);
        let (stops, _) = stops.as_chunks::<DRAFT_STOP_BYTES>();
        Ok(Self {
            key,
            core: InboxCore { header, jobs },
            receipts,
            stops,
        })
    }
}

impl<'a> InboxHeader<'a> {
    fn read(
        head: &'a [u8],
        total: usize,
        control: InboxControl,
        checksum: &impl Fn(u8, &[u8]) -> Result<[u8; DIGEST_LEN], StoreError>,
    ) -> Result<Self, StoreError> {
        if head.len() != frame_end(head, INBOX_HEAD_SIZE_OFFSET)? {
            return Err(corrupt());
        }
        let core_len = frame_end(head, INBOX_CORE_SIZE_OFFSET)?;
        let jobs_bytes = core_len.checked_sub(head.len()).ok_or_else(corrupt)?;
        let body = checked_body_with(head, |body| checksum(TAG, body))?;
        let (header, body) = body
            .split_first_chunk::<HEADER_BYTES>()
            .ok_or_else(corrupt)?;
        let (jobs_digest, body) = body.split_first_chunk::<DIGEST_LEN>().ok_or_else(corrupt)?;
        let (history_digest, execution) =
            body.split_first_chunk::<DIGEST_LEN>().ok_or_else(corrupt)?;
        let head_has_job = match header[HEAD_JOB_OFFSET] {
            0 => false,
            1 => true,
            _ => return Err(corrupt()),
        };
        let (next, lengths) = header
            .split_first_chunk::<8>()
            .expect("fixed metadata header");
        let next_sequence = u64::from_le_bytes(*next);
        let (lengths, _) = lengths.as_chunks::<4>();
        let [queue_len, receipt_bytes, history_len] =
            [0, 3, 4].map(|i| u32::from_le_bytes(lengths[i]) as usize);
        let stop_bytes = history_len.checked_sub(receipt_bytes).ok_or_else(corrupt)?;
        let settled_prefix = match control.head {
            Some(head) if head.sequence < next_sequence => head.sequence,
            Some(_) => return Err(corrupt()),
            None => next_sequence,
        };
        if total.checked_sub(core_len) != Some(history_len)
            || !stop_bytes.is_multiple_of(DRAFT_STOP_BYTES)
            || (queue_len != 0) != control.head.is_some()
            || queue_len as u64 > next_sequence - settled_prefix
            || control.queued_job_count > queue_len as u64
            || head_has_job && (queue_len == 0 || control.queued_job_count == 0)
            || (queue_len == 0 && !execution.is_empty())
            || (control.job_count == 0) != (jobs_bytes == 0)
            || (settled_prefix == 0 && receipt_bytes != 0)
            || (stop_bytes / DRAFT_STOP_BYTES) as u64 > next_sequence
        {
            return Err(corrupt());
        }
        Ok(Self {
            next_sequence,
            queue_len,
            settled_prefix,
            head_has_job,
            execution,
            jobs_bytes,
            receipt_bytes,
            jobs_digest,
            history_digest,
        })
    }

    fn check_jobs<'b>(
        &self,
        jobs: &'b [u8],
        checksum: &impl Fn(u8, &[u8]) -> Result<[u8; DIGEST_LEN], StoreError>,
    ) -> Result<&'b [u8], StoreError> {
        if jobs.len() != self.jobs_bytes || *self.jobs_digest != checksum(JOBS_TAG, jobs)? {
            return Err(corrupt());
        }
        Ok(jobs)
    }

    pub(super) fn execution(&self) -> Result<Option<Execution>, StoreError> {
        Execution::read(self.execution)
    }
}

impl<'a> InboxCore<'a> {
    fn jobs(&self, count: u64) -> Result<BTreeMap<JobId, Job>, StoreError> {
        let mut jobs = BTreeMap::<JobId, Job>::new();
        if !self.jobs.is_empty() {
            let mut reader = binary::ArrayReader::new(self.jobs, count).map_err(|_| corrupt())?;
            for _ in 0..count {
                let StoredJob(job) = reader
                    .next(std::marker::PhantomData)
                    .map_err(|_| corrupt())?;
                let id = &job.schedule.id;
                check_job_order(
                    jobs.last_key_value().map(|(last, _)| last.0.as_str()),
                    &id.0,
                )?;
                jobs.insert(id.clone(), job);
            }
            reader.finish().map_err(|_| corrupt())?;
        }
        Ok(jobs)
    }

    pub(super) fn validate_ordinary_jobs(
        &self,
        count: u64,
        check_work: &impl Fn() -> Result<(), StoreError>,
    ) -> Result<Option<u64>, StoreError> {
        let projected = self.project_jobs(count, ReadJobProjection::default(), check_work)?;
        if projected.queued != 0 {
            return Err(corrupt());
        }
        Ok(projected.earliest)
    }

    pub(super) fn project_jobs(
        &self,
        count: u64,
        lookup: ReadJobProjection<'_>,
        check_work: &impl Fn() -> Result<(), StoreError>,
    ) -> Result<ProjectedJobs<'a>, StoreError> {
        let mut retained = RetainedJobs::new(self.header.settled_prefix);
        let mut previous = None;
        let mut matched = [None; 2];
        let mut update = None;
        if !self.jobs.is_empty() {
            let interrupted = std::cell::Cell::new(None);
            let mut reader = binary::ArrayReader::new(self.jobs, count)
                .map_err(|_| corrupt())?
                .with_checkpoint(HASH_SLICE, || {
                    check_work().map_err(|error| {
                        interrupted.set(Some(error));
                        binary::Error::Interrupted
                    })
                });
            for _ in 0..count {
                let start = reader.remaining_bytes();
                let job = lookup
                    .read(&mut reader)
                    .map_err(|_| interrupted.take().unwrap_or_else(corrupt))?;
                check_job_order(previous, job.id)?;
                previous = Some(job.id);
                if let Some((index, active)) = job.matched {
                    matched[index] = Some(active);
                }
                if let Some((after, progress)) = job.completion {
                    update = Some(JobUpdate {
                        before: &self.jobs[..self.jobs.len() - start.len()],
                        after,
                        progress,
                    });
                }
                retained.push(job.summary)?;
            }
            check_work()?;
            reader.finish().map_err(|_| corrupt())?;
        }
        let (queued, earliest) = retained.finish();
        let mut active = [true; 2];
        for (index, occurrence) in lookup.occurrences.into_iter().enumerate() {
            if let Some(occurrence) = occurrence {
                active[index] = match matched[index] {
                    Some(active) => active,
                    None => occurrence.detached()?,
                };
            }
        }
        Ok(ProjectedJobs {
            queued,
            earliest,
            active,
            update,
        })
    }
}

impl<'a> Frame<'a, '_> {
    fn receipt_rows(&self) -> ReceiptRows<'a> {
        ReceiptRows {
            rest: self.receipts,
            ceiling: self.core.header.settled_prefix,
            previous: None,
        }
    }

    pub(super) fn draft_stop_ids(&self) -> impl ExactSizeIterator<Item = i64> + '_ {
        self.stops.iter().map(|bytes| integer(bytes, 0) as i64)
    }

    fn write_retained_stops(
        &self,
        out: &mut BoundedBuffer<'_>,
        cutoff: Option<u64>,
        capacity: usize,
        check_work: &impl Fn() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let Some(cutoff) = cutoff else {
            let suffix = &self.stops[self.stops.len().saturating_sub(capacity)..];
            return copy_retained(out, suffix.as_flattened(), check_work);
        };
        // History is in admission order, not timestamp order. Count back
        // from the newest admitted stop and copy only contiguous live runs.
        let expired = |bytes: &[u8; DRAFT_STOP_BYTES]| integer(bytes, 8) <= cutoff;
        let mut kept = 0;
        let mut range = 0..0;
        let mut progress = HistoryProgress(self.stops.len() * DRAFT_STOP_BYTES);
        for (index, bytes) in self.stops.iter().enumerate().rev() {
            progress.advance(index * DRAFT_STOP_BYTES, check_work)?;
            if expired(bytes) {
                continue;
            }
            if kept == 0 {
                range.end = index + 1;
            }
            range.start = index;
            kept += 1;
            if kept == capacity {
                break;
            }
        }
        let window = &self.stops[range];
        if window.len() == kept {
            return copy_retained(out, window.as_flattened(), check_work);
        }
        let mut start = 0;
        let mut progress = HistoryProgress(window.len() * DRAFT_STOP_BYTES);
        for (index, bytes) in window.iter().enumerate() {
            progress.advance((window.len() - index - 1) * DRAFT_STOP_BYTES, check_work)?;
            if expired(bytes) {
                copy_retained(out, window[start..index].as_flattened(), check_work)?;
                start = index + 1;
            }
        }
        copy_retained(out, window[start..].as_flattened(), check_work)
    }

    fn retained_receipts(
        &self,
        cutoff: Option<u64>,
        capacity: usize,
        check_work: &impl Fn() -> Result<(), StoreError>,
    ) -> Result<Option<RetainedReceipts<'a>>, StoreError> {
        let mut rows = self.receipt_rows();
        let mut progress = HistoryProgress(rows.rest.len());
        let mut kept = 0;
        let mut first = 0;
        let mut newest = 0..0;
        let mut newest_count = 0;
        // Validate every row, including expired entries and those dropped by
        // the capacity limit. Track the last contiguous run of live bytes.
        while let Some(row) = rows.next()? {
            progress.advance(rows.rest.len(), check_work)?;
            if cutoff.is_some_and(|cutoff| row.finished_at_ms <= cutoff) {
                continue;
            }
            let end = self.receipts.len() - rows.rest.len();
            let start = end - row.wire.len();
            if kept == 0 {
                first = start;
            }
            if start != newest.end {
                newest.start = start;
                newest_count = 0;
            }
            newest.end = end;
            newest_count += 1;
            kept += 1;
        }
        let wanted = kept.min(capacity);
        Ok(if wanted == 0 {
            None
        } else if wanted <= newest_count {
            Some(RetainedReceipts {
                wire: &self.receipts[newest],
                skip: newest_count - wanted,
                cutoff: None,
            })
        } else {
            Some(RetainedReceipts {
                wire: &self.receipts[first..newest.end],
                skip: kept - wanted,
                cutoff,
            })
        })
    }

    pub(super) fn encode_completion(
        &self,
        receipt: &Receipt,
        retention: ReceiptRetention,
        (successor_has_job, update): (bool, Option<JobUpdate<'_>>),
        (out, limit, retain_jobs): (&mut Vec<u8>, usize, bool),
        check_work: impl Fn() -> Result<(), StoreError>,
    ) -> Result<JobSplices, StoreError> {
        let cutoff = retention.cutoff(receipt.finished_at_ms);
        let capacity = retention.capacity();
        check_work()?;
        let retained = self.retained_receipts(cutoff, capacity - 1, &check_work)?;
        let receipt = ReceiptWire::new(receipt)?;
        let start = INBOX_CORE_FIXED_BYTES + self.core.header.execution.len();
        let source = start..start + self.core.jobs.len();
        append_frame(
            self.core.header.next_sequence,
            (self.core.header.queue_len - 1, successor_has_job),
            out,
            limit,
            |tag, body| {
                let checksum = digest_chunks(fragment_hasher(self.key, tag), body, &check_work)?;
                check_work()?;
                Ok(checksum)
            },
            |body| {
                // Followers have no execution state. Only the completed
                // revision's phase and progress can change.
                body.end_prefix(HEAD_SIZE_OFFSET)?;
                let splices = match (update, retain_jobs) {
                    (Some(update), true) => {
                        update.write_delta(body, self.key, source, &check_work)?
                    }
                    (Some(update), false) => {
                        update.write(body, &check_work)?;
                        [None, None]
                    }
                    (None, true) if !source.is_empty() => {
                        body.skip_job_bytes(source.len())?;
                        body.jobs.digest = Some(*self.core.header.jobs_digest);
                        [Some((source, body.out.len() - body.start)), None]
                    }
                    (None, _) => {
                        let kept_receipts = retained
                            .as_ref()
                            .filter(|run| run.skip == 0 && run.cutoff.is_none())
                            .map_or(0, |run| run.wire.len());
                        let kept_stops = if cutoff.is_none() {
                            self.stops.len().min(capacity) * DRAFT_STOP_BYTES
                        } else {
                            0
                        };
                        body.copy_jobs(
                            &self.core,
                            receipt.len() + kept_receipts + kept_stops,
                            &check_work,
                        )?;
                        [None, None]
                    }
                };
                body.end_prefix(CORE_SIZE_OFFSET)?;
                let mut receipts = body.bytes();
                if let Some(retained) = retained {
                    retained.write(&mut receipts, &check_work)?;
                }
                receipt.write(&mut receipts)?;
                body.end_section(RECEIPTS_SIZE_OFFSET)?;
                self.write_retained_stops(&mut body.bytes(), cutoff, capacity, &check_work)?;
                Ok(splices)
            },
        )
    }
}

fn check_job_order(previous: Option<&str>, id: &str) -> Result<(), StoreError> {
    if previous.is_some_and(|previous| previous >= id) {
        return Err(StoreError::Corrupt(
            "stored job IDs are not strictly increasing".into(),
        ));
    }
    Ok(())
}

pub(in crate::store) fn decode_inbox_head(
    key: &str,
    scope: &Scope,
    control: RecordControl,
    (metadata, total): (&[u8], usize),
    (count, last): (usize, Option<u64>),
    row: Option<(u64, &[u8])>,
    check_work: &impl Fn() -> Result<(), StoreError>,
) -> Result<InboxHeadRow, StoreError> {
    let checksum = |tag, body: &[u8]| {
        let digest = digest_chunks(fragment_hasher(key, tag), body, check_work)?;
        check_work()?;
        Ok(digest)
    };
    let (prefix, job_bytes) = metadata
        .split_at_checked(frame_end(metadata, INBOX_HEAD_SIZE_OFFSET)?)
        .ok_or_else(corrupt)?;
    let header = InboxHeader::read(prefix, total, control.inbox, &checksum)?;
    if count != header.queue_len || !header.head_has_job && !job_bytes.is_empty() {
        return Err(corrupt());
    }
    let entry = match (control.inbox.head, row, last) {
        (None, None, None) => None,
        (Some(head), Some((sequence, bytes)), Some(last))
            if head.sequence == sequence
                && last < header.next_sequence
                && last.checked_sub(sequence).is_some_and(|span| {
                    if count == 1 {
                        span == 0
                    } else {
                        span >= count as u64 - 1
                    }
                }) =>
        {
            let mut entry = checked_queue_entry_interruptible(key, sequence, bytes, check_work)?
                .decode_for_claim(scope, sequence, check_work)?;
            if header.head_has_job != entry.job.is_some() {
                return Err(corrupt());
            }
            if let Some(execution) = header.execution()? {
                execution.apply(&mut entry);
            }
            let active = if let Some(reference) = &entry.job {
                let occurrence =
                    Occurrence::new(reference, sequence, entry.envelope.as_ref().into())?;
                let jobs = header.check_jobs(job_bytes, &checksum)?;
                let jobs = InboxCore { header, jobs }.project_jobs(
                    control.inbox.job_count,
                    ReadJobProjection {
                        occurrences: [Some(occurrence), None],
                        complete_at: None,
                    },
                    check_work,
                )?;
                let active = jobs.active[0];
                if jobs.earliest != control.inbox.next_schedule_at()
                    || jobs.queued as u64 > control.inbox.queued_job_count - u64::from(!active)
                {
                    return Err(corrupt());
                }
                active
            } else {
                if control.inbox.queued_job_count == count as u64 {
                    return Err(corrupt());
                }
                crate::inbox::validate_queued_event(entry.envelope.as_ref().into())?;
                true
            };
            let (projection, due) = InboxHead::project((&entry).into(), active, head.attempts);
            if projection != head
                || due != control.inbox.head_due_at()
                || control.inbox.lease.is_some() && entry.status != EntryStatus::Ready
                || entry.draft.is_some()
                    && crate::draft::recipient(&scope.target)
                        .is_none_or(|user| scope.owner.is_some_and(|owner| owner != user))
            {
                return Err(corrupt());
            }
            Some(entry)
        }
        _ => return Err(corrupt()),
    };
    check_work()?;
    Ok(InboxHeadRow { control, entry })
}

pub(super) struct InboxMetadata {
    pub(super) partition: Partition,
    pub(super) execution: Option<Execution>,
    pub(super) queue_len: usize,
    pub(super) head_has_job: bool,
}

pub(super) fn decode_inbox_metadata(
    key: &str,
    metadata: &[u8],
    control: InboxControl,
) -> Result<InboxMetadata, StoreError> {
    let frame = Frame::read(key, metadata, control)?;
    let mut decoded = InboxMetadata {
        partition: Partition {
            next_sequence: frame.core.header.next_sequence,
            fence: control.fence,
            lease: control.lease,
            head_attempts: control.head_attempts(),
            jobs: frame.core.jobs(control.job_count)?,
            ..Partition::default()
        },
        execution: frame.core.header.execution()?,
        queue_len: frame.core.header.queue_len,
        head_has_job: frame.core.header.head_has_job,
    };
    decoded.partition.draft_stops = frame
        .stops
        .iter()
        .map(|bytes| DraftStop {
            draft_id: integer(bytes, 0) as i64,
            received_at_ms: integer(bytes, 8),
        })
        .collect();
    let mut rows = frame.receipt_rows();
    let mut builder = ReceiptBuilder::default();
    while let Some(row) = rows.next()? {
        builder.push(
            Receipt {
                id: EventId(row.id.into()),
                sequence: row.sequence,
                finished_at_ms: row.finished_at_ms,
                outcome: row.outcome,
            },
            rows.rest.len() / MIN_RECEIPT_BYTES,
        )?;
    }
    decoded.partition.receipts = builder.finish();
    Ok(decoded)
}

#[cfg(feature = "redis")]
pub(in crate::store) fn validate_inbox_metadata(
    key: &str,
    metadata: &[u8],
    control: InboxControl,
) -> Result<usize, StoreError> {
    // A matched CAS only observes the checksum and structural framing of
    // old bytes. A snapshot read is responsible for decoding history and
    // comparing its contents with the logical queue/control projection.
    Ok(Frame::read(key, metadata, control)?.core.header.queue_len)
}

#[cfg(test)]
pub(super) fn encode_metadata_fixture(
    key: &str,
    next_sequence: u64,
    queue_len: usize,
    [head, jobs, receipts, stops]: [&[u8]; 4],
) -> Vec<u8> {
    let mut out = Vec::new();
    append_frame(
        next_sequence,
        (queue_len, false),
        &mut out,
        4096,
        |tag, bytes| Ok(digest(key, tag, bytes)),
        |body| {
            body.bytes().write_all(head).map_err(buffer_error)?;
            body.end_prefix(HEAD_SIZE_OFFSET)?;
            body.bytes().write_all(jobs).map_err(buffer_error)?;
            body.end_prefix(CORE_SIZE_OFFSET)?;
            body.bytes().write_all(receipts).map_err(buffer_error)?;
            body.end_section(RECEIPTS_SIZE_OFFSET)?;
            body.bytes().write_all(stops).map_err(buffer_error)
        },
    )
    .unwrap();
    out
}
