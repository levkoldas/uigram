//! Portable, bounded, checksummed state export and insert-only restore.
//!
//! A scan is consistent per record, not a global database snapshot. Stop every
//! writer before export for a consistent backup. Stop source and destination
//! workers during a move; Telegram cannot fence two independently restored bots.
//! Session credentials and external media files are not part of these archives.
use std::{
    any::Any,
    borrow::Cow,
    io::{ErrorKind, SeekFrom, Write},
    time::Duration,
};

use bytes::BufMut;
use serde::{
    Deserialize, Serialize,
    de::{self, MapAccess, Visitor},
};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::{
    fs::File,
    io::{
        AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt,
        AsyncWrite, AsyncWriteExt, BufReader, BufWriter, Take,
    },
    time::Instant,
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use uuid::Uuid;

use super::format::EncodeError;
use super::{
    BatchSize, InboxView, MAX_LOAD_BATCH, MemoryStore, Record, RecordBatch, RecordView, Scope,
    Store, StoreError, validate_page,
};
use crate::codec::{
    BoundedBuffer, append_bounded, decode_object, json_values_equal, matches_json, prefixed_hex,
    reserve_buffer,
};
use crate::time::before_deadline;
use crate::{
    event::{Envelope, Event},
    inbox::Entry,
};

#[derive(Debug, Clone)]
pub struct Config {
    /// Scope keys per export page and maximum records per restore batch.
    pub page_size: usize,
    /// Includes the JSON frame, embedded record and terminating newline.
    /// Does not constrain records already in the destination store.
    pub max_frame_bytes: usize,
    /// Zero permits only archives with no records.
    pub max_records: u64,
    /// Also bounds temporary disk usage while preparing a restore.
    pub max_archive_bytes: u64,
    /// Per IO operation; must be nonzero and form a representable Tokio deadline.
    pub io_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            page_size: 64,
            max_frame_bytes: 64 * 1024 * 1024,
            max_records: 1_000_000,
            max_archive_bytes: 1 << 40,
            io_timeout: Duration::from_secs(30),
        }
    }
}

impl Config {
    fn validate(&self) -> Result<(), Error> {
        validate_page(self.page_size)?;
        if self.max_frame_bytes == 0
            || self.max_archive_bytes == 0
            || self.io_timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(self.io_timeout)
                .is_none()
        {
            return Err(Error::Invalid("invalid archive bounds"));
        }
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("archive IO failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid archive: {0}")]
    Invalid(&'static str),
    #[error("archive limit exceeded: {0}")]
    Limit(&'static str),
    #[error("archive operation cancelled")]
    Cancelled,
    #[error("archive IO timed out")]
    Timeout,
    #[error("destination contains a different record; nothing was overwritten")]
    Conflict { scope: Box<Scope> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub archive_id: Uuid,
    pub created_at_ms: u64,
    pub records: u64,
    pub bytes: u64,
    /// SHA-256 of exact header and record frames, including their newlines.
    pub sha256: String,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Applied {
    pub inserted: u64,
    pub already_present: u64,
}

enum Format {
    Store,
}

impl Format {
    const STORE_NAME: &str = "uigram-store";
}

impl Serialize for Format {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Store => serializer.serialize_str(Self::STORE_NAME),
        }
    }
}

const RECORD_PREFIX: &str = "{\"kind\":\"record\",\"scope\":";
const RECORD_SEPARATOR: &str = ",\"record\":";
const RECORD_END: &str = "}\n";

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Frame<'a> {
    Header {
        format: Format,
        archive_id: Uuid,
        created_at_ms: u64,
    },
    #[serde(skip_serializing)]
    Record {
        scope: Scope,
        scope_bytes: &'a str,
        record: &'a str,
    },
    End {
        records: u64,
        sha256: Cow<'a, str>,
    },
}

fn check_cancel(cancel: &CancellationToken) -> Result<(), Error> {
    if cancel.is_cancelled() {
        Err(Error::Cancelled)
    } else {
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct IoWindow<'a> {
    deadline: Instant,
    cancel: &'a CancellationToken,
}

impl IoWindow<'_> {
    fn check(self) -> Result<(), Error> {
        check_cancel(self.cancel)?;
        if Instant::now() >= self.deadline {
            Err(Error::Timeout)
        } else {
            Ok(())
        }
    }
}

async fn timed<'a, T, E: Into<Error>>(
    config: &Config,
    cancel: &'a CancellationToken,
    work: impl AsyncFnOnce(IoWindow<'a>) -> Result<T, E>,
) -> Result<T, Error> {
    let window = IoWindow {
        deadline: Instant::now()
            .checked_add(config.io_timeout)
            .ok_or(Error::Invalid("archive IO deadline is out of range"))?,
        cancel,
    };
    let value = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(Error::Cancelled),
        result = before_deadline(window.deadline, work(window)) => {
            result.ok_or(Error::Timeout)?
        }
    };
    // A late acknowledgement is not a rollback or permission to continue.
    window.check()?;
    value.map_err(Into::into)
}

async fn insert_restored(
    store: &dyn Store,
    memory: Option<&MemoryStore>,
    scope: &Scope,
    record: &mut Cow<'_, Record>,
    config: &Config,
    cancel: &CancellationToken,
) -> Result<bool, Error> {
    timed(config, cancel, async |window| {
        if let Some(memory) = memory {
            return memory
                .compare_exchange_record(scope, None, record, None)
                .map_err(Error::from);
        }
        // Retry only confirmed aborts, never unknown write outcomes.
        let mut attempts = 1;
        loop {
            window.check()?;
            match store.compare_exchange(scope, None, record, None).await {
                Err(StoreError::Conflict) if attempts < 64 => {
                    attempts += 1;
                    tokio::task::yield_now().await;
                }
                result => return result.map_err(Error::from),
            }
        }
    })
    .await
}

fn encode(
    bytes: &mut Vec<u8>,
    frame: &Frame<'_>,
    config: &Config,
    archive_bytes: u64,
) -> Result<(), Error> {
    let (limit, exceeded) = frame_limit(config, archive_bytes, "serialized frame");
    bytes.clear();
    let mut output = BoundedBuffer::new(bytes, limit);
    serde_json::to_writer(&mut output, frame)
        .map_err(|error| frame_encoding_error(error, exceeded))?;
    output
        .write_all(b"\n")
        .map_err(|error| frame_encoding_error(serde_json::Error::io(error), exceeded))
}

fn encode_record(
    bytes: &mut Vec<u8>,
    scope: &Scope,
    record: RecordView<'_>,
    config: &Config,
    archive_bytes: u64,
) -> Result<(), Error> {
    let (limit, exceeded) = frame_limit(config, archive_bytes, "serialized frame");
    bytes.clear();
    let mut frame = BoundedBuffer::new(bytes, limit);
    let write_error = |error| frame_encoding_error(serde_json::Error::io(error), exceeded);
    frame
        .write_all(RECORD_PREFIX.as_bytes())
        .map_err(write_error)?;
    serde_json::to_writer(&mut frame, scope)
        .map_err(|error| frame_encoding_error(error, exceeded))?;
    frame
        .write_all(RECORD_SEPARATOR.as_bytes())
        .map_err(write_error)?;
    record
        .write_archive(scope, &mut frame)
        .map_err(|error| match error {
            EncodeError::Json(error) => frame_encoding_error(error, exceeded),
            error => Error::Store(error.into()),
        })?;
    frame.write_all(RECORD_END.as_bytes()).map_err(write_error)
}

fn frame_encoding_error(error: serde_json::Error, exceeded: &'static str) -> Error {
    match error.io_error_kind() {
        Some(ErrorKind::FileTooLarge) => Error::Limit(exceeded),
        Some(ErrorKind::OutOfMemory) => Error::Limit("frame buffer capacity"),
        _ => Error::Store(EncodeError::Json(error).into()),
    }
}

fn malformed(_: serde_json::Error) -> Error {
    Error::Invalid("malformed frame")
}

fn compact_record_frame(text: &str) -> Option<Frame<'_>> {
    let body = text.strip_prefix(RECORD_PREFIX)?.strip_suffix(RECORD_END)?;
    if !body.starts_with('{') {
        return None;
    }
    let mut scopes = serde_json::Deserializer::from_str(body).into_iter::<Scope>();
    let scope = scopes.next()?.ok()?;
    let (scope_bytes, rest) = body.split_at_checked(scopes.byte_offset())?;
    let record = rest.strip_prefix(RECORD_SEPARATOR)?;
    if !record.starts_with('{') || !record.ends_with('}') {
        return None;
    }
    // The record decoder must consume this entire object before the frame
    // contributes to the archive digest or is staged.
    Some(Frame::Record {
        scope,
        scope_bytes,
        record,
    })
}

fn parse(bytes: &[u8]) -> Result<Frame<'_>, Error> {
    let text = std::str::from_utf8(bytes).map_err(|_| Error::Invalid("malformed frame"))?;
    if let Some(record) = compact_record_frame(text) {
        return Ok(record);
    }

    #[derive(Deserialize)]
    #[serde(field_identifier, rename_all = "snake_case")]
    enum Field {
        Kind,
        Format,
        ArchiveId,
        CreatedAtMs,
        Scope,
        Record,
        Records,
        Sha256,
        #[serde(other)]
        Other,
    }

    const FIELDS: usize = Field::Other as usize;
    struct Fields;
    impl<'de> Visitor<'de> for Fields {
        type Value = [Option<&'de RawValue>; FIELDS];

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a named archive frame")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut fields = [None; FIELDS];
            while let Some(field) = map.next_key::<Field>()? {
                let Some(slot) = fields.get_mut(field as usize) else {
                    return Err(de::Error::custom("unexpected archive frame field"));
                };
                if slot.is_some() {
                    return Err(de::Error::custom("duplicate archive frame field"));
                }
                *slot = Some(map.next_value()?);
            }
            Ok(fields)
        }
    }

    #[derive(Deserialize)]
    #[serde(transparent)]
    struct Name<'a>(#[serde(borrow)] Cow<'a, str>);
    fn decode<'a, T: Deserialize<'a>>(value: &'a RawValue) -> Result<T, Error> {
        serde_json::from_str(value.get()).map_err(malformed)
    }

    // Borrow fields from the original frame in one pass, even when `kind`
    // follows the record. Serde's internally tagged enum would buffer the
    // fields and lose RawValue's exact source representation.
    let mut de = serde_json::Deserializer::from_str(text);
    let [
        kind,
        format,
        archive_id,
        created_at_ms,
        scope,
        record,
        records,
        sha256,
    ] = serde::Deserializer::deserialize_map(&mut de, Fields).map_err(malformed)?;
    de.end().map_err(malformed)?;
    let missing = || Error::Invalid("malformed frame");
    let Name(kind) = decode(kind.ok_or_else(missing)?)?;
    match (
        kind.as_ref(),
        [format, archive_id, created_at_ms],
        [scope, record],
        [records, sha256],
    ) {
        ("header", [Some(format), Some(id), Some(created)], [None, None], [None, None]) => {
            let id = decode(id)?;
            let created_at_ms = decode(created)?;
            let Name(format) = decode(format)?;
            if format.as_ref() != Format::STORE_NAME {
                return Err(Error::Invalid("unsupported archive format"));
            }
            Ok(Frame::Header {
                format: Format::Store,
                archive_id: id,
                created_at_ms,
            })
        }
        ("record", [None, None, None], [Some(scope), Some(record)], [None, None]) => {
            Ok(Frame::Record {
                scope: decode_object(serde_json::Deserializer::from_str(scope.get()))
                    .map_err(malformed)?,
                scope_bytes: scope.get(),
                record: record.get(),
            })
        }
        ("end", [None, None, None], [None, None], [Some(records), Some(sha256)]) => {
            let Name(sha256) = decode(sha256)?;
            Ok(Frame::End {
                records: decode(records)?,
                sha256,
            })
        }
        ("header" | "record" | "end", ..) => Err(missing()),
        _ => Err(Error::Invalid("unknown frame kind")),
    }
}

fn frame_limit(
    config: &Config,
    archive_bytes: u64,
    frame_exceeded: &'static str,
) -> (usize, &'static str) {
    let remaining = config.max_archive_bytes - archive_bytes;
    if remaining < config.max_frame_bytes as u64 {
        (remaining as usize, "archive bytes")
    } else {
        (config.max_frame_bytes, frame_exceeded)
    }
}

fn check_key_order(scope: &Scope, keys: &mut [String; 2]) -> Result<(), Error> {
    let [previous, next] = keys;
    super::validate_scope(scope)?;
    next.clear();
    scope.append_storage_key(next);
    if previous.as_str() >= next.as_str() {
        return Err(Error::Invalid("scopes must be unique and strictly ordered"));
    }
    std::mem::swap(previous, next);
    Ok(())
}

async fn load_batch(
    store: &dyn Store,
    scopes: &[Scope],
    batch_size: &mut BatchSize,
    config: &Config,
    cancel: &CancellationToken,
) -> Result<(usize, RecordBatch), Error> {
    timed(config, cancel, async |window| {
        let (count, records) = batch_size
            .load(
                scopes,
                |batch| RecordBatch::read(store, batch),
                || window.check(),
            )
            .await;
        records.map(|records| (count, records))
    })
    .await
}

async fn write_frame(
    output: &mut (impl AsyncWrite + Unpin),
    mut frame: &[u8],
    window: IoWindow<'_>,
) -> Result<(), Error> {
    // Several short writes can finish in a single poll. Check the window
    // before handing the next slice to the writer, even without a yield.
    while !frame.is_empty() {
        window.check()?;
        match tokio::task::coop::cooperative(output.write(frame)).await {
            Ok(0) => return Err(std::io::Error::from(ErrorKind::WriteZero).into()),
            Ok(n) => {
                frame = frame.get(n..).ok_or_else(|| {
                    std::io::Error::new(ErrorKind::InvalidData, "writer exceeded frame length")
                })?;
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

async fn flush_output(
    output: &mut (impl AsyncWrite + Unpin),
    window: IoWindow<'_>,
) -> Result<(), Error> {
    loop {
        window.check()?;
        match tokio::task::coop::cooperative(output.flush()).await {
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            result => return result.map_err(Error::from),
        }
    }
}

/// Stream records in key order with a footer detecting truncation, duplication,
/// corruption and reordering. Do not publish the output if export fails.
/// Up to [`MAX_LOAD_BATCH`] record bodies are held at a time, never a whole page
/// of bodies when the scan page is larger.
/// Export retries interrupted writes and flushes within the operation deadline.
/// A filesystem caller must also sync and publish its file.
pub async fn export(
    store: &dyn Store,
    output: &mut (impl AsyncWrite + Unpin),
    config: &Config,
    cancel: &CancellationToken,
) -> Result<Manifest, Error> {
    config.validate()?;
    check_cancel(cancel)?;
    let mut manifest = Manifest {
        archive_id: Uuid::new_v4(),
        created_at_ms: crate::time::Clock::new().now(),
        records: 0,
        bytes: 0,
        sha256: String::new(),
    };
    let mut hash = Sha256::new();
    let mut frame = Vec::new();
    encode(
        &mut frame,
        &Frame::Header {
            format: Format::Store,
            archive_id: manifest.archive_id,
            created_at_ms: manifest.created_at_ms,
        },
        config,
        manifest.bytes,
    )?;
    manifest.bytes += frame.len() as u64;
    timed(config, cancel, async |window| {
        write_frame(output, &frame, window).await
    })
    .await?;
    hash.update(&frame);
    let mut last = None;
    let mut batch_size = BatchSize::default();
    loop {
        let remaining =
            usize::try_from(config.max_records - manifest.records).unwrap_or(usize::MAX);
        // One extra key proves overflow without loading its body. At the cap,
        // a full preceding page still needs a positive-limit EOF probe.
        let limit = config.page_size.min(remaining.saturating_add(1));
        let page = timed(config, cancel, async |_| {
            store.scan(last.as_deref(), limit).await
        })
        .await?;
        page.validate_request(last.as_deref(), limit)?;
        let (scopes, next) = page.into_parts();
        if scopes.len() > remaining {
            return Err(Error::Limit("record count"));
        }
        let mut tail = scopes.as_slice();
        while !tail.is_empty() {
            let (count, mut records) =
                load_batch(store, tail, &mut batch_size, config, cancel).await?;
            let (scopes, rest) = tail.split_at(count);
            for (i, scope) in scopes.iter().enumerate() {
                check_cancel(cancel)?;
                let record = records
                    .view(i)
                    .ok_or(Error::Invalid("scanned record disappeared"))?;
                restore_fences(record)?;
                check_cancel(cancel)?;
                encode_record(&mut frame, scope, record, config, manifest.bytes)?;
                records.release(i);
                manifest.bytes += frame.len() as u64;
                timed(config, cancel, async |window| {
                    write_frame(output, &frame, window).await
                })
                .await?;
                hash.update(&frame);
                manifest.records += 1;
            }
            // Advance only after consuming the successful, possibly smaller batch.
            tail = rest;
        }
        let Some(next) = next else {
            break;
        };
        last = Some(next);
    }
    check_cancel(cancel)?;
    manifest.sha256 = prefixed_hex("", &hash.finalize());
    encode(
        &mut frame,
        &Frame::End {
            records: manifest.records,
            sha256: Cow::Borrowed(&manifest.sha256),
        },
        config,
        manifest.bytes,
    )?;
    manifest.bytes += frame.len() as u64;
    timed(config, cancel, async |window| {
        write_frame(output, &frame, window).await
    })
    .await?;
    timed(config, cancel, async |window| {
        flush_output(output, window).await
    })
    .await?;
    Ok(manifest)
}

struct FrameReader<R> {
    input: BufReader<Take<R>>,
    scratch: Vec<u8>,
    borrowed: usize,
}

impl<R: AsyncRead + Unpin> FrameReader<R> {
    fn new(input: R, limit: u64) -> Self {
        Self {
            input: BufReader::new(input.take(limit)),
            scratch: Vec::new(),
            borrowed: 0,
        }
    }

    async fn next(
        &mut self,
        config: &Config,
        archive_bytes: u64,
        cancel: &CancellationToken,
    ) -> Result<&[u8], Error> {
        self.input.consume(self.borrowed);
        self.scratch.clear();
        self.borrowed = timed(config, cancel, async |window| {
            stage_frame(
                &mut self.input,
                &mut self.scratch,
                config,
                archive_bytes,
                window,
            )
            .await
        })
        .await?;
        if self.borrowed == 0 {
            Ok(&self.scratch)
        } else {
            Ok(&self.input.buffer()[..self.borrowed])
        }
    }

    async fn finish(&mut self, config: &Config, cancel: &CancellationToken) -> Result<(), Error> {
        self.input.consume(self.borrowed);
        timed(config, cancel, async |window| {
            if !self.input.buffer().is_empty() {
                return Err(Error::Invalid("data after archive footer"));
            }
            require_eof(self.input.get_mut().get_mut(), window).await
        })
        .await
    }
}

/// Leave a complete frame in the buffer and return its length, or assemble
/// a fragmented frame in scratch and return zero.
async fn stage_frame(
    input: &mut (impl AsyncBufRead + Unpin),
    scratch: &mut Vec<u8>,
    config: &Config,
    archive_bytes: u64,
    window: IoWindow<'_>,
) -> Result<usize, Error> {
    let (limit, exceeded) = frame_limit(config, archive_bytes, "frame bytes");
    let buffer_limit = limit.min(isize::MAX as usize);
    loop {
        let remaining = limit - scratch.len();
        if remaining == 0 {
            return Err(Error::Limit(exceeded));
        }
        // Immediately ready reads and repeated interruptions must both yield
        // so the surrounding cancellation and timer can run.
        tokio::task::consume_budget().await;
        window.check()?;
        let bytes = match input.fill_buf().await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        window.check()?;
        if bytes.is_empty() {
            return Err(Error::Invalid("truncated archive"));
        }
        let prefix = &bytes[..bytes.len().min(remaining)];
        let newline = memchr::memchr(b'\n', prefix);
        if newline.is_none() && prefix.len() == remaining {
            return Err(Error::Limit(exceeded));
        }
        let count = newline.map_or(prefix.len(), |index| index + 1);
        if newline.is_some() && scratch.is_empty() {
            return Ok(count);
        }
        let needed = scratch
            .len()
            .checked_add(count)
            .filter(|&needed| needed <= buffer_limit)
            .ok_or(Error::Limit("frame buffer capacity"))?;
        reserve_buffer(scratch, needed, buffer_limit)
            .map_err(|_| Error::Limit("frame buffer capacity"))?;
        scratch.extend_from_slice(&prefix[..count]);
        input.consume(count);
        if newline.is_some() {
            return Ok(0);
        }
    }
}

async fn require_eof(
    input: &mut (impl AsyncRead + Unpin),
    window: IoWindow<'_>,
) -> Result<(), Error> {
    let mut byte = [0];
    loop {
        tokio::task::consume_budget().await;
        window.check()?;
        let count = match input.read(&mut byte).await {
            Ok(count) => count,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        window.check()?;
        return if count == 0 {
            Ok(())
        } else {
            Err(Error::Invalid("data after archive footer"))
        };
    }
}

fn restore_fences(record: RecordView<'_>) -> Result<(u64, u64), Error> {
    let render = restore_fence(record.fence, "render fence overflow")?;
    let inbox = restore_fence(record.inbox.fence, "inbox fence overflow")?;
    Ok((render, inbox))
}

fn restore_fence(fence: u64, overflow: &'static str) -> Result<u64, Error> {
    // Restoration advances the fence; the next worker must be able to advance it again.
    fence
        .checked_add(1)
        .filter(|restored| *restored < u64::MAX)
        .ok_or(Error::Invalid(overflow))
}

pub(super) fn verify_record(scope: &Scope, text: &str) -> Result<(), Error> {
    // The frame parser has already checked UTF-8, including ignored fields.
    let record = Record::parse_archive(text)?;
    let view = record.view();
    view.validate_for_scope(scope)?;
    restore_fences(view)?;
    Ok(())
}

fn decode_staged_record(raw: &[u8]) -> Result<Record, Error> {
    // The private spool checksum binds these bytes to the verified row.
    let text =
        std::str::from_utf8(raw).map_err(|_| Error::Invalid("prepared record is not UTF-8"))?;
    let mut record = Record::parse_archive(text)?;
    let (render, inbox) = restore_fences(record.view())?;
    // Never transfer running worker ownership into an independent database.
    record.version = 0;
    record.fence = render;
    record.inbox.fence = inbox;
    record.lease = None;
    record.inbox.lease = None;
    // Keep pending delivery states/IDs, retry deadlines, jobs, event receipts,
    // draft stop receipts and application revisions exactly as captured.
    Ok(record)
}

fn same_record(
    scope: &Scope,
    wanted: &Record,
    current: RecordView<'_>,
    payload: &mut Vec<u8>,
) -> Result<bool, Error> {
    current.validate_for_scope(scope)?;
    let RecordView {
        version,
        state_revision,
        fence,
        lease,
        state,
        inbox,
        handoff,
    } = wanted.view();
    let InboxView {
        next_sequence,
        fence: inbox_fence,
        lease: inbox_lease,
        head_attempts,
        queue,
        receipts,
        jobs,
        draft_stops,
    } = inbox;
    if version != current.version
        || state_revision != current.state_revision
        || fence != current.fence
        || lease != current.lease
        || inbox_fence != current.inbox.fence
        || inbox_lease != current.inbox.lease
        || head_attempts != current.inbox.head_attempts
        || next_sequence != current.inbox.next_sequence
        || queue.len() != current.inbox.queue.len()
        || receipts.len() != current.inbox.receipts.len()
        || !receipts.iter().eq(current.inbox.receipts.iter())
        || draft_stops != current.inbox.draft_stops
        || jobs != current.inbox.jobs
    {
        return Ok(false);
    }
    for (wanted, current) in queue.iter().zip(current.inbox.queue) {
        if !same_entry(wanted, current, payload)? {
            return Ok(false);
        }
    }
    Ok(handoff == current.handoff && same_encoding(state, current.state, payload)?)
}

fn same_entry(wanted: &Entry, current: &Entry, payload: &mut Vec<u8>) -> Result<bool, Error> {
    let Entry {
        sequence,
        envelope,
        status,
        not_before_ms,
        last_error,
        job,
        draft,
        stream_frame,
        ..
    } = wanted;
    let Envelope {
        id,
        scope,
        actor,
        actor_language_code,
        received_at_ms,
        event,
        message_metadata,
        raw,
    } = envelope.as_ref();
    let other = current.envelope.as_ref();
    Ok(*sequence == current.sequence
        && *status == current.status
        && *not_before_ms == current.not_before_ms
        && *last_error == current.last_error
        && *job == current.job
        && *draft == current.draft
        && *stream_frame == current.stream_frame
        && *id == other.id
        && *scope == other.scope
        && *actor == other.actor
        && *actor_language_code == other.actor_language_code
        && *received_at_ms == other.received_at_ms
        // Compare retained evidence without re-encoding it for the archive.
        && *raw == other.raw
        && match (event, &other.event) {
            (
                Event::Internal { name, payload },
                Event::Internal {
                    name: other_name,
                    payload: other_payload,
                },
            ) => name == other_name && json_values_equal(payload, other_payload),
            (Event::Internal { .. }, _) | (_, Event::Internal { .. }) => false,
            (event, other) => same_encoding(event, other, payload)?,
        }
        && match (message_metadata, &other.message_metadata) {
            (None, None) => true,
            (Some(wanted), Some(current)) => same_encoding(wanted, current, payload)?,
            (None, Some(_)) | (Some(_), None) => false,
        })
}

fn same_encoding<T: Serialize>(
    wanted: &T,
    current: &T,
    payload: &mut Vec<u8>,
) -> Result<bool, Error> {
    // Keep exact encodings where PartialEq loses distinctions such as signed
    // zero. Buffer only one logical component, not the complete record.
    let encoding_error = |error| Error::Store(EncodeError::Json(error).into());
    payload.clear();
    append_bounded(wanted, payload, usize::MAX).map_err(encoding_error)?;
    matches_json(current, payload).map_err(encoding_error)
}

/// Fully verified input; nonempty archives are staged in anonymous temporary files.
/// The caller's input cannot change between validation and application.
pub struct PreparedRestore {
    spool: Option<RestoreSpool<File>>,
    manifest: Manifest,
    config: Config,
}

struct RestoreSpool<F> {
    directory: F,
    records: F,
}

// Two lengths, a body digest, and a digest binding key and body to their ordinal.
// Each source frame has more framing bytes than its private directory entry.
type SpoolDigest = [u8; 8];
const SPOOL_HEADER_BYTES: usize = 2 * size_of::<u64>() + 2 * size_of::<SpoolDigest>();
const _: () =
    assert!(SPOOL_HEADER_BYTES <= RECORD_PREFIX.len() + RECORD_SEPARATOR.len() + RECORD_END.len());

// Short digests detect accidental damage to the private spool. The portable
// archive still validates the full SHA-256 of the original header and rows.
fn short_digest(digest: [u8; 32]) -> SpoolDigest {
    *digest.first_chunk().expect("SHA-256 contains eight bytes")
}

fn directory_digest(
    ordinal: u64,
    key: &[u8],
    body_len: u64,
    body_digest: SpoolDigest,
) -> SpoolDigest {
    let mut hash = Sha256::new();
    hash.update(ordinal.to_le_bytes());
    hash.update(body_len.to_le_bytes());
    hash.update(body_digest);
    hash.update(key);
    short_digest(hash.finalize().into())
}

/// Validate a complete archive and return its manifest without staging it or
/// accessing a destination. Checksums detect corruption, not authenticity.
pub async fn verify(
    input: impl AsyncRead + Unpin,
    config: &Config,
    cancel: &CancellationToken,
) -> Result<Manifest, Error> {
    config.validate()?;
    read_manifest(input, false, config, cancel)
        .await
        .map(|(manifest, _)| manifest)
}

/// Validate the entire stream and spool it privately before any destination IO.
/// Temporary storage is opened only after validating the first record.
/// Checksums detect accidental corruption; archives are neither encrypted nor
/// authenticated. Accept only archives from a trusted source.
pub async fn prepare(
    input: impl AsyncRead + Unpin,
    config: &Config,
    cancel: &CancellationToken,
) -> Result<PreparedRestore, Error> {
    config.validate()?;
    let (manifest, spool) = read_manifest(input, true, config, cancel).await?;
    Ok(PreparedRestore {
        spool,
        manifest,
        config: config.clone(),
    })
}

async fn open_spool(
    config: &Config,
    cancel: &CancellationToken,
) -> Result<RestoreSpool<BufWriter<File>>, Error> {
    let files = timed(config, cancel, async |_| {
        AbortOnDropHandle::new(tokio::task::spawn_blocking(|| {
            Ok::<_, std::io::Error>(RestoreSpool {
                directory: tempfile::tempfile()?,
                records: tempfile::tempfile()?,
            })
        }))
        .await
        .map_err(|_| Error::Invalid("temporary file worker failed"))?
        .map_err(Error::from)
    })
    .await?;
    Ok(RestoreSpool {
        directory: BufWriter::new(File::from_std(files.directory)),
        records: BufWriter::new(File::from_std(files.records)),
    })
}

async fn read_manifest(
    input: impl AsyncRead + Unpin,
    stage: bool,
    config: &Config,
    cancel: &CancellationToken,
) -> Result<(Manifest, Option<RestoreSpool<File>>), Error> {
    check_cancel(cancel)?;
    // Cap read-ahead as well as frame assembly. Only the footer's EOF check
    // may read outside the archive budget.
    let mut input = FrameReader::new(input, config.max_archive_bytes);
    let mut spool = None;
    let bytes = input.next(config, 0, cancel).await?;
    let Frame::Header {
        archive_id,
        created_at_ms,
        ..
    } = parse(bytes)?
    else {
        return Err(Error::Invalid("missing archive header"));
    };
    check_cancel(cancel)?;
    let mut manifest = Manifest {
        archive_id,
        created_at_ms,
        records: 0,
        bytes: bytes.len() as u64,
        sha256: String::new(),
    };
    let mut hash = Sha256::new();
    hash.update(bytes);
    let mut keys = [String::new(), String::new()];
    manifest.sha256 = loop {
        let bytes = input.next(config, manifest.bytes, cancel).await?;
        manifest.bytes += bytes.len() as u64;
        let frame = parse(bytes)?;
        check_cancel(cancel)?;
        match frame {
            Frame::Record {
                scope,
                scope_bytes,
                record,
            } => {
                if manifest.records == config.max_records {
                    return Err(Error::Limit("record count"));
                }
                let record_bytes = record.as_bytes();
                check_key_order(&scope, &mut keys)?;
                check_cancel(cancel)?;
                verify_record(&scope, record)?;
                check_cancel(cancel)?;
                hash.update(bytes);
                if stage {
                    let spool = match &mut spool {
                        Some(spool) => spool,
                        slot @ None => slot.insert(open_spool(config, cancel).await?),
                    };
                    let key = scope_bytes.as_bytes();
                    let body_len = record_bytes.len() as u64;
                    let body_digest = short_digest(Sha256::digest(record_bytes).into());
                    let header = [
                        (key.len() as u64).to_le_bytes(),
                        body_len.to_le_bytes(),
                        body_digest,
                        directory_digest(manifest.records, key, body_len, body_digest),
                    ];
                    timed(config, cancel, async |window| {
                        write_frame(&mut spool.directory, header.as_flattened(), window).await?;
                        write_frame(&mut spool.directory, key, window).await?;
                        write_frame(&mut spool.records, record_bytes, window).await
                    })
                    .await?;
                }
                manifest.records += 1;
            }
            Frame::End { records, sha256 } => {
                let actual = prefixed_hex("", &hash.finalize());
                if records != manifest.records || actual.as_str() != sha256.as_ref() {
                    return Err(Error::Invalid("archive checksum or record count mismatch"));
                }
                break actual;
            }
            Frame::Header { .. } => return Err(Error::Invalid("repeated archive header")),
        }
    };
    input.finish(config, cancel).await?;
    let spool = if let Some(mut spool) = spool {
        timed(config, cancel, async |window| {
            flush_output(&mut spool.directory, window).await?;
            flush_output(&mut spool.records, window).await
        })
        .await?;
        Some(RestoreSpool {
            directory: spool.directory.into_inner(),
            records: spool.records.into_inner(),
        })
    } else {
        None
    };
    Ok((manifest, spool))
}

// Bound batches by the staged row sizes. A row over the target is loaded alone.
const APPLY_BATCH_BYTES: usize = 1024 * 1024;
const APPLY_READ_BYTES: usize = 256 * 1024;
const _: () = assert!(MAX_LOAD_BATCH <= u16::BITS as usize);

// Leave empty stretches unrepresented. A dense index still takes two bytes
// per batch plus one starting index for every 32 batches.
const MATCH_BLOCK_BATCHES: usize = 32;

struct MatchBlock {
    number: u64,
    masks: [u16; MATCH_BLOCK_BATCHES],
}

impl MatchBlock {
    fn position(batch: u64) -> (u64, usize) {
        (
            batch / MATCH_BLOCK_BATCHES as u64,
            (batch % MATCH_BLOCK_BATCHES as u64) as usize,
        )
    }
}

async fn seek_spooled(
    input: &mut (impl AsyncSeek + Unpin),
    offset: u64,
    window: IoWindow<'_>,
) -> Result<(), Error> {
    loop {
        tokio::task::consume_budget().await;
        window.check()?;
        match input.seek(SeekFrom::Start(offset)).await {
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            result => {
                result?;
                return window.check();
            }
        }
    }
}

/// Fill precisely the staged span, leaving any following row for the caller.
async fn read_spooled(
    input: &mut (impl AsyncRead + Unpin),
    mut output: impl BufMut,
    window: IoWindow<'_>,
) -> Result<(), Error> {
    while output.has_remaining_mut() {
        tokio::task::consume_budget().await;
        window.check()?;
        let count = match input.read_buf(&mut output).await {
            Ok(count) => count,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        window.check()?;
        if count == 0 {
            return Err(Error::Invalid("truncated prepared record"));
        }
    }
    Ok(())
}

async fn read_spooled_bytes(
    input: &mut (impl AsyncRead + Unpin),
    bytes: &mut Vec<u8>,
    len: usize,
    max_frame_bytes: usize,
    window: IoWindow<'_>,
) -> Result<(), Error> {
    window.check()?;
    bytes.clear();
    reserve_buffer(bytes, len, max_frame_bytes.min(isize::MAX as usize))
        .map_err(|_| Error::Limit("prepared record buffer"))?;
    // read_buf appends without zero-filling. When the read-ahead buffer is
    // empty, large requests go directly to the underlying reader.
    read_spooled(input, bytes.limit(len), window).await
}

struct DirectoryRow {
    key_len: usize,
    body_len: usize,
    total: usize,
    body_digest: SpoolDigest,
    key_digest: SpoolDigest,
}

impl DirectoryRow {
    fn decode_scope(&self, ordinal: u64, key: &[u8]) -> Result<Scope, Error> {
        if directory_digest(ordinal, key, self.body_len as u64, self.body_digest) != self.key_digest
        {
            return Err(Error::Invalid("prepared scope checksum mismatch"));
        }
        decode_object(serde_json::Deserializer::from_slice(key)).map_err(malformed)
    }
}

fn decode_directory_header(
    header: &[u8; SPOOL_HEADER_BYTES],
    max_frame_bytes: usize,
) -> Result<DirectoryRow, Error> {
    let [key_len, body_len, body_digest, key_digest] = header.as_chunks::<8>().0 else {
        unreachable!("directory header contains four fixed-width fields");
    };
    let len = |bytes| {
        usize::try_from(u64::from_le_bytes(bytes))
            .ok()
            .filter(|&len| len >= 2)
            .ok_or(Error::Invalid("malformed prepared record length"))
    };
    let key_len = len(*key_len)?;
    let body_len = len(*body_len)?;
    let total = key_len
        .checked_add(body_len)
        .and_then(|len| len.checked_add(SPOOL_HEADER_BYTES))
        .filter(|&total| total <= max_frame_bytes)
        .ok_or(Error::Invalid("prepared record exceeds source frame bound"))?;
    Ok(DirectoryRow {
        key_len,
        body_len,
        total,
        body_digest: *body_digest,
        key_digest: *key_digest,
    })
}

/// Read only the key and span of the record in the separate body file.
/// If it will not fit in this batch, retain its header without reading its key.
async fn read_directory_row(
    input: &mut BufReader<impl AsyncRead + Unpin>,
    bytes: &mut Vec<u8>,
    pending: &mut Option<DirectoryRow>,
    ordinal: u64,
    max_frame_bytes: usize,
    row_limit: usize,
    window: IoWindow<'_>,
) -> Result<Option<(Scope, DirectoryRow)>, Error> {
    let row = if let Some(row) = pending.take() {
        row
    } else {
        tokio::task::consume_budget().await;
        window.check()?;
        let buffered = match input.fill_buf().await {
            Ok(buffered) => buffered,
            Err(error) if error.kind() == ErrorKind::Interrupted => &[],
            Err(error) => return Err(error.into()),
        };
        window.check()?;
        if let Some(header) = buffered.first_chunk::<SPOOL_HEADER_BYTES>() {
            let row = decode_directory_header(header, max_frame_bytes)?;
            input.consume(SPOOL_HEADER_BYTES);
            row
        } else {
            let mut header = [0; SPOOL_HEADER_BYTES];
            read_spooled(input, header.as_mut_slice(), window).await?;
            decode_directory_header(&header, max_frame_bytes)?
        }
    };
    if row.total > row_limit {
        *pending = Some(row);
        return Ok(None);
    }
    let scope = if let Some(key) = input.buffer().get(..row.key_len) {
        let scope = row.decode_scope(ordinal, key)?;
        input.consume(row.key_len);
        scope
    } else {
        read_spooled_bytes(input, bytes, row.key_len, max_frame_bytes, window).await?;
        row.decode_scope(ordinal, bytes)?
    };
    Ok(Some((scope, row)))
}

#[derive(Clone, Copy, Default)]
struct BodySpan {
    offset: u64,
    len: usize,
    digest: SpoolDigest,
}

struct RecordReader<'a> {
    file: BufReader<&'a mut File>,
    offset: Option<u64>,
    bytes: Vec<u8>,
}

impl RecordReader<'_> {
    async fn stage(
        &mut self,
        span: BodySpan,
        max_frame_bytes: usize,
        window: IoWindow<'_>,
    ) -> Result<bool, Error> {
        if self.offset != Some(span.offset) {
            let ahead = self
                .offset
                .and_then(|offset| span.offset.checked_sub(offset))
                .and_then(|distance| usize::try_from(distance).ok());
            if let Some(ahead) = ahead
                && ahead <= self.file.buffer().len()
            {
                self.file.consume(ahead);
            } else {
                seek_spooled(&mut self.file, span.offset, window).await?;
            }
        }
        // A body larger than the read-ahead capacity cannot be borrowed.
        // Do not fill a second buffer just to copy it into scratch.
        if span.len <= APPLY_READ_BYTES {
            loop {
                tokio::task::consume_budget().await;
                window.check()?;
                let buffered = match self.file.fill_buf().await {
                    Ok(buffered) => buffered,
                    Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                    Err(error) => return Err(error.into()),
                };
                window.check()?;
                if buffered.len() >= span.len {
                    return Ok(true);
                }
                if buffered.is_empty() {
                    return Err(Error::Invalid("truncated prepared record"));
                }
                break;
            }
        }
        read_spooled_bytes(
            &mut self.file,
            &mut self.bytes,
            span.len,
            max_frame_bytes,
            window,
        )
        .await?;
        Ok(false)
    }

    async fn read(
        &mut self,
        span: BodySpan,
        config: &Config,
        cancel: &CancellationToken,
    ) -> Result<Record, Error> {
        let contiguous = timed(config, cancel, async |window| {
            self.stage(span, config.max_frame_bytes, window).await
        })
        .await?;
        let raw = if contiguous {
            &self.file.buffer()[..span.len]
        } else {
            &self.bytes
        };
        // Keep both the checksum and decoding outside the I/O deadline.
        if short_digest(Sha256::digest(raw).into()) != span.digest {
            return Err(Error::Invalid("prepared record checksum mismatch"));
        }
        let record = decode_staged_record(raw)?;
        if contiguous {
            self.file.consume(span.len);
        }
        self.offset = Some(span.offset + span.len as u64);
        check_cancel(cancel)?;
        Ok(record)
    }
}

impl PreparedRestore {
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// Insert into an offline destination, never overwrite. All destination
    /// collisions are checked first. CAS still catches a writer racing that check.
    /// There is no cross-record transaction: failures may leave a committed prefix,
    /// including a write whose acknowledgement arrived after cancellation or timeout.
    /// Retry the same archive; exact previously imported records are accepted.
    /// If every record already matches, the collision check is the only pass.
    /// Starting application workers before completion prevents safe resumption.
    pub async fn apply(
        &mut self,
        store: &dyn Store,
        cancel: &CancellationToken,
    ) -> Result<Applied, Error> {
        check_cancel(cancel)?;
        let Some(spool) = &mut self.spool else {
            return Ok(Applied::default());
        };
        let memory = (store as &dyn Any).downcast_ref::<MemoryStore>();
        let mut applied = Applied::default();
        let mut scope_bytes = Vec::new();
        let mut payload = Vec::new();
        let batch_records = self.config.page_size.min(MAX_LOAD_BATCH);
        let mut scopes = Vec::with_capacity(batch_records);
        let batch_bytes = APPLY_BATCH_BYTES.min(self.config.max_frame_bytes);
        let mut unselected = [const { None }; MAX_LOAD_BATCH];
        // Directory batches are identical in both passes. Track an exact
        // committed prefix with one counter and only index matches after it.
        let mut existing = Vec::<MatchBlock>::new();
        let mut matched_prefix_batches = 0;
        let mut directory = BufReader::new(&mut spool.directory);
        let capacity = self.manifest.bytes.min(APPLY_READ_BYTES as u64) as usize;
        let mut records = RecordReader {
            file: BufReader::with_capacity(capacity, &mut spool.records),
            offset: None,
            bytes: Vec::new(),
        };
        for write in [false, true] {
            timed(&self.config, cancel, async |window| {
                seek_spooled(&mut directory, 0, window).await
            })
            .await?;
            let mut record_offset = 0u64;
            let mut ordinal = 0;
            let mut batch = 0u64;
            let mut match_block = 0;
            let mut pending = None;
            let mut backend_batch_size = BatchSize::default();
            while ordinal < self.manifest.records {
                let (block, lane) = MatchBlock::position(batch);
                let read = if !write || batch < matched_prefix_batches {
                    u16::MAX
                } else if let Some(saved) = existing
                    .get(match_block)
                    .filter(|saved| saved.number == block)
                {
                    if lane + 1 == MATCH_BLOCK_BATCHES {
                        match_block += 1;
                    }
                    saved.masks[lane]
                } else {
                    0
                };
                let mut spans = [BodySpan::default(); MAX_LOAD_BATCH];
                let max_count = (self.manifest.records - ordinal).min(batch_records as u64);
                let mut count = 0;
                let mut batch_size = 0usize;
                for slot in &mut spans[..max_count as usize] {
                    let row_limit = if count == 0 {
                        self.config.max_frame_bytes
                    } else {
                        batch_bytes - batch_size
                    };
                    let Some((scope, row)) = timed(&self.config, cancel, async |window| {
                        read_directory_row(
                            &mut directory,
                            &mut scope_bytes,
                            &mut pending,
                            ordinal + count as u64,
                            self.config.max_frame_bytes,
                            row_limit,
                            window,
                        )
                        .await
                    })
                    .await?
                    else {
                        break;
                    };
                    *slot = BodySpan {
                        offset: record_offset,
                        len: row.body_len,
                        digest: row.body_digest,
                    };
                    record_offset = record_offset
                        .checked_add(row.body_len as u64)
                        .filter(|&offset| offset <= self.manifest.bytes)
                        .ok_or(Error::Invalid(
                            "prepared record exceeds source archive bound",
                        ))?;
                    let i = count;
                    count += 1;
                    if read & (1 << i) != 0 {
                        scopes.push(scope);
                    } else {
                        unselected[i] = Some(scope);
                    }
                    batch_size += row.total;
                    if batch_size >= batch_bytes {
                        break;
                    }
                }
                // Absent preflight entries go directly to CAS in the write pass.
                let mut selected = scopes.drain(..);
                let mut loaded = None;
                let (mut index, mut current_len) = (0, 0);
                let mut matches = 0u16;
                for (i, span) in spans[..count].iter().copied().enumerate() {
                    let (scope, current) = if read & (1 << i) != 0 {
                        if index == current_len {
                            drop(loaded.take());
                            let (len, rows) = load_batch(
                                store,
                                selected.as_slice(),
                                &mut backend_batch_size,
                                &self.config,
                                cancel,
                            )
                            .await?;
                            loaded = Some(rows);
                            (index, current_len) = (0, len);
                        }
                        let scope = selected.next().expect("one key per selected slot");
                        let record = loaded
                            .as_ref()
                            .expect("loaded batch for selected slots")
                            .view(index);
                        index += 1;
                        (scope, record)
                    } else {
                        (unselected[i].take().expect("unselected scope"), None)
                    };
                    if !write && current.is_none() {
                        continue;
                    }
                    let mut record = Cow::Owned(records.read(span, &self.config, cancel).await?);
                    if let Some(current) = current {
                        let same = same_record(&scope, &record, current, &mut payload)?;
                        loaded
                            .as_mut()
                            .expect("selected record loaded")
                            .release(index - 1);
                        if !same {
                            return Err(Error::Conflict {
                                scope: Box::new(scope),
                            });
                        }
                        if write {
                            applied.already_present += 1;
                        } else {
                            matches |= 1 << i;
                        }
                    } else if insert_restored(
                        store,
                        memory,
                        &scope,
                        &mut record,
                        &self.config,
                        cancel,
                    )
                    .await?
                    {
                        applied.inserted += 1;
                    } else {
                        let current =
                            timed(&self.config, cancel, async |_| store.load(&scope).await).await?;
                        let matches = match current {
                            Some(current) => {
                                same_record(&scope, &record, current.view(), &mut payload)?
                            }
                            None => false,
                        };
                        if !matches {
                            return Err(Error::Conflict {
                                scope: Box::new(scope),
                            });
                        }
                        applied.already_present += 1;
                    }
                }
                if matches != 0 {
                    if batch == matched_prefix_batches && matches.count_ones() as usize == count {
                        matched_prefix_batches += 1;
                    } else {
                        if existing.last().is_none_or(|saved| saved.number != block) {
                            existing
                                .try_reserve(1)
                                .map_err(|_| Error::Limit("restore match index"))?;
                            existing.push(MatchBlock {
                                number: block,
                                masks: [0; MATCH_BLOCK_BATCHES],
                            });
                        }
                        existing.last_mut().expect("match block retained").masks[lane] = matches;
                    }
                }
                ordinal += count as u64;
                batch += 1;
            }
            if !write && matched_prefix_batches == batch {
                applied.already_present = self.manifest.records;
                break;
            }
        }
        check_cancel(cancel)?;
        Ok(applied)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::event::{Event, EventId, RawFormat, RawUpdate};
    use crate::inbox::Inbox;
    use crate::model::{BotId, UserId};

    fn archive_with_rows(rows: &[&[u8]], config: &Config) -> Vec<u8> {
        let mut bytes = Vec::new();
        encode(
            &mut bytes,
            &Frame::Header {
                format: Format::Store,
                archive_id: Uuid::from_u128(1),
                created_at_ms: 1,
            },
            config,
            0,
        )
        .unwrap();
        for row in rows {
            bytes.extend_from_slice(row);
        }
        let hash = prefixed_hex("", &Sha256::digest(&bytes));
        let mut footer = Vec::new();
        encode(
            &mut footer,
            &Frame::End {
                records: rows.len() as u64,
                sha256: Cow::Borrowed(&hash),
            },
            config,
            bytes.len() as u64,
        )
        .unwrap();
        bytes.extend_from_slice(&footer);
        bytes
    }

    #[tokio::test]
    async fn record_frames_validate_every_byte_in_compact_and_reordered_archives() {
        let config = Config::default();
        let cancel = CancellationToken::new();
        let scope = Scope::private(BotId(1), UserId(2));
        let mut record = Record::default();
        let data = serde_json::json!({"frame": "},\"record\":{\"extra\":{}} — 日本語"});
        record.state.data.insert("payload".into(), data.clone());
        let mut canonical = Vec::new();
        encode_record(&mut canonical, &scope, record.view(), &config, 0).unwrap();
        let Frame::Record {
            scope_bytes,
            record,
            ..
        } = parse(&canonical).unwrap()
        else {
            panic!("expected an encoded record");
        };
        let reordered =
            format!("{{\"record\":{record},\"scope\":{scope_bytes},\"kind\":\"record\"}}\n");
        for row in [canonical.as_slice(), reordered.as_bytes()] {
            let archive = archive_with_rows(&[row], &config);
            let manifest = verify(archive.as_slice(), &config, &cancel).await.unwrap();
            assert_eq!(manifest.records, 1);
            assert_eq!(manifest.bytes, archive.len() as u64);

            let mut prepared = prepare(archive.as_slice(), &config, &cancel).await.unwrap();
            let destination = MemoryStore::default();
            let applied = prepared.apply(&destination, &cancel).await.unwrap();
            assert_eq!(applied.inserted, 1);
            let restored = destination.load(&scope).await.unwrap().unwrap();
            assert_eq!(restored.state.data.get("payload"), Some(&data));
        }

        // Give the malformed row a valid footer digest. Reject the extra
        // member rather than relying on the whole-archive checksum.
        let appended = format!(
            "{RECORD_PREFIX}{scope_bytes}{RECORD_SEPARATOR}{record},\"extra\":{{}}{RECORD_END}"
        );
        let archive = archive_with_rows(&[appended.as_bytes()], &config);
        assert!(matches!(
            verify(archive.as_slice(), &config, &cancel).await,
            Err(Error::Invalid(_) | Error::Store(StoreError::Corrupt(_)))
        ));
    }

    #[tokio::test]
    async fn restore_rejects_damaged_staged_scope_or_record() {
        let config = Config::default();
        let cancel = CancellationToken::new();
        let scope = Scope::private(BotId(1), UserId(2));
        for (damage_scope, data_len, error) in [
            (true, 4, "prepared scope checksum mismatch"),
            (false, 4, "prepared record checksum mismatch"),
            (false, APPLY_READ_BYTES, "prepared record checksum mismatch"),
        ] {
            let mut record = Record::default();
            record
                .state
                .data
                .insert("value".into(), "x".repeat(data_len).into());
            let mut canonical = Vec::new();
            encode_record(&mut canonical, &scope, record.view(), &config, 0).unwrap();
            let archive = archive_with_rows(&[&canonical], &config);
            let mut prepared = prepare(archive.as_slice(), &config, &cancel).await.unwrap();
            let spool = prepared.spool.as_mut().unwrap();
            let (file, start, needle) = if damage_scope {
                (&mut spool.directory, SPOOL_HEADER_BYTES, b"\"main")
            } else {
                (&mut spool.records, 0, b"\"xxxx")
            };
            file.seek(SeekFrom::Start(start as u64)).await.unwrap();
            let mut original = Vec::new();
            file.read_to_end(&mut original).await.unwrap();
            let pos = original
                .windows(needle.len())
                .position(|window| window == needle)
                .unwrap();
            file.seek(SeekFrom::Start((start + pos + 1) as u64))
                .await
                .unwrap();
            file.write_all(b"z").await.unwrap();
            file.flush().await.unwrap();

            let destination = MemoryStore::default();
            assert!(matches!(
                prepared.apply(&destination, &cancel).await,
                Err(Error::Invalid(reason)) if reason == error
            ));
            assert!(destination.load(&scope).await.unwrap().is_none());
            let mut damaged = scope.clone();
            damaged.viewport = "zain".into();
            assert!(destination.load(&damaged).await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn restore_rejects_a_duplicated_directory_row_even_with_identical_bodies() {
        let config = Config::default();
        let cancel = CancellationToken::new();
        let mut scopes = [
            Scope::private(BotId(1), UserId(21)),
            Scope::private(BotId(1), UserId(22)),
        ];
        scopes.sort_by_cached_key(Scope::storage_key);
        let rows = scopes.each_ref().map(|scope| {
            let mut row = Vec::new();
            encode_record(&mut row, scope, Record::default().view(), &config, 0).unwrap();
            row
        });
        let archive = archive_with_rows(&rows.each_ref().map(Vec::as_slice), &config);
        let mut prepared = prepare(archive.as_slice(), &config, &cancel).await.unwrap();
        let directory = &mut prepared.spool.as_mut().unwrap().directory;
        directory.seek(SeekFrom::Start(0)).await.unwrap();
        let mut bytes = Vec::new();
        directory.read_to_end(&mut bytes).await.unwrap();
        let (first, second) = bytes.split_at(bytes.len() / 2);
        assert_eq!(first[..24], second[..24]);
        directory
            .seek(SeekFrom::Start(first.len() as u64))
            .await
            .unwrap();
        directory.write_all(first).await.unwrap();
        directory.flush().await.unwrap();

        let destination = MemoryStore::default();
        assert!(matches!(
            prepared.apply(&destination, &cancel).await,
            Err(Error::Invalid("prepared scope checksum mismatch"))
        ));
        for scope in &scopes {
            assert!(destination.load(scope).await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn archive_footer_detects_valid_json_changes_to_scope_and_record() {
        let config = Config::default();
        let cancel = CancellationToken::new();
        let scope = Scope::private(BotId(1), UserId(2));
        let mut record = Record::default();
        record.state.data.insert("value".into(), "xxxx".into());
        let mut row = Vec::new();
        encode_record(&mut row, &scope, record.view(), &config, 0).unwrap();
        let original = archive_with_rows(&[&row], &config);
        for needle in [b"\"main\"", b"\"xxxx\""] {
            let mut damaged = original.clone();
            let pos = damaged
                .windows(needle.len())
                .position(|window| window == needle)
                .unwrap();
            damaged[pos + 1] = b'z';
            assert!(matches!(
                verify(damaged.as_slice(), &config, &cancel).await,
                Err(Error::Invalid("archive checksum or record count mismatch"))
            ));
        }
    }

    #[tokio::test]
    async fn archive_rejects_duplicate_persisted_data_keys_before_staging() {
        let config = Config::default();
        let cancel = CancellationToken::new();
        let scope = Scope::private(BotId(1), UserId(2));
        let mut record = Record::default();
        let value = serde_json::json!([{"$serde_json::private::RawValue": "true", "keep": -0.0}]);
        record.state.data.insert("setting".into(), value.clone());
        let mut row = Vec::new();
        encode_record(&mut row, &scope, record.view(), &config, 0).unwrap();
        let original = archive_with_rows(&[&row], &config);
        let mut prepared = prepare(original.as_slice(), &config, &cancel)
            .await
            .unwrap();
        let target = MemoryStore::default();
        let applied = prepared.apply(&target, &cancel).await.unwrap();
        assert_eq!(applied.inserted, 1);
        let restored = target.load(&scope).await.unwrap().unwrap();
        assert!(json_values_equal(&restored.state.data["setting"], &value));

        // Escape the second spelling: uniqueness is checked on decoded keys.
        let row = std::str::from_utf8(&row).unwrap();
        for (original, duplicate) in [
            (r#""setting":"#, r#""setting":"discarded","sett\u0069ng":"#),
            (r#""keep":-0.0"#, r#""keep":"discarded","k\u0065ep":-0.0"#),
        ] {
            let row = row.replace(original, duplicate);
            let archive = archive_with_rows(&[row.as_bytes()], &config);
            assert!(matches!(
                prepare(archive.as_slice(), &config, &cancel).await,
                Err(Error::Store(StoreError::Corrupt(_)))
            ));
        }
    }

    #[tokio::test]
    async fn archive_rejects_non_utf8_even_in_ignored_scope_fields() {
        let config = Config::default();
        let cancel = CancellationToken::new();
        let scope = Scope::private(BotId(1), UserId(2));
        let mut row = Vec::new();
        encode_record(&mut row, &scope, Record::default().view(), &config, 0).unwrap();

        // Even unknown fields ignored by Scope must be valid UTF-8 before
        // lending the verified frame to a string decoder.
        let offset = RECORD_PREFIX.len() + 1;
        row.splice(offset..offset, b"\"ignored\":\"\xff\",".iter().copied());
        let archive = archive_with_rows(&[&row], &config);
        assert!(matches!(
            verify(archive.as_slice(), &config, &cancel).await,
            Err(Error::Invalid("malformed frame"))
        ));
    }

    #[test]
    fn staged_record_checks_utf8_in_ignored_fields() {
        let mut body = serde_json::to_vec(&Record::default()).unwrap();
        let cursor = b"\"rendering\":{";
        let offset = body
            .windows(cursor.len())
            .position(|s| s == cursor)
            .unwrap()
            + cursor.len();
        let field = b"\"ignored\":\"x\",";
        body.splice(offset..offset, field.iter().copied());
        let restored = decode_staged_record(&body).unwrap();
        assert_eq!(
            restored.state.rendering,
            crate::rendering::Cursor::default()
        );

        body[offset + b"\"ignored\":\"".len()] = 0xff;
        assert!(matches!(
            decode_staged_record(&body),
            Err(Error::Invalid("prepared record is not UTF-8"))
        ));
    }

    #[tokio::test]
    async fn replay_rejects_changes_to_raw_evidence_and_signed_zero() {
        let config = Config::default();
        let cancel = CancellationToken::new();
        let scope = Scope::private(BotId(1), UserId(2));
        let source = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(source.clone(), Default::default()).unwrap();
        inbox
            .ingest(Envelope {
                id: EventId("replay-test".into()),
                scope: scope.clone(),
                actor: None,
                actor_language_code: None,
                received_at_ms: 0,
                event: Event::Internal {
                    name: "replay-test".into(),
                    payload: serde_json::json!({"offset": -0.0}).into(),
                },
                message_metadata: None,
                raw: Some(RawUpdate {
                    format: RawFormat::BotApi,
                    bytes: bytes::Bytes::from_static(br#"{"update_id":7}"#),
                }),
            })
            .await
            .unwrap();
        let mut archive = Vec::new();
        export(source.as_ref(), &mut archive, &config, &cancel)
            .await
            .unwrap();
        let frame = archive
            .split_inclusive(|&byte| byte == b'\n')
            .nth(1)
            .unwrap();
        let frame: serde_json::Value = serde_json::from_slice(frame).unwrap();
        assert_eq!(
            frame["record"]["inbox"]["queue"][0]["envelope"]["raw"]["bytes"],
            "eyJ1cGRhdGVfaWQiOjd9"
        );
        let mut prepared = prepare(archive.as_slice(), &config, &cancel).await.unwrap();
        let destination = MemoryStore::default();
        assert_eq!(
            prepared
                .apply(&destination, &cancel)
                .await
                .unwrap()
                .inserted,
            1
        );
        assert_eq!(
            prepared
                .apply(&destination, &cancel)
                .await
                .unwrap()
                .already_present,
            1
        );
        let replayed = destination.load(&scope).await.unwrap().unwrap();

        for change_wire in [true, false] {
            let occupied = MemoryStore::default();
            let mut different = replayed.clone();
            let envelope = Arc::make_mut(&mut different.inbox.queue[0].envelope);
            if change_wire {
                envelope.raw.as_mut().unwrap().bytes =
                    bytes::Bytes::from_static(br#"{"update_id":8}"#);
            } else {
                let Event::Internal { payload, .. } = &mut envelope.event else {
                    panic!("restored the wrong event");
                };
                *payload = serde_json::json!({"offset": 0.0}).into();
            }
            assert!(
                occupied
                    .compare_exchange(&scope, None, &different, None)
                    .await
                    .unwrap()
            );
            assert!(matches!(
                prepared.apply(&occupied, &cancel).await,
                Err(Error::Conflict { scope: conflicting }) if *conflicting == scope
            ));
        }
    }

    #[tokio::test]
    async fn archive_replays_a_held_head_without_losing_its_attempts() {
        let config = Config::default();
        let cancel = CancellationToken::new();
        let scope = Scope::private(BotId(1), UserId(2));
        let source = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(source.clone(), Default::default()).unwrap();
        inbox
            .ingest(Envelope {
                id: EventId("held".into()),
                scope: scope.clone(),
                actor: None,
                actor_language_code: None,
                received_at_ms: 0,
                event: Event::Internal {
                    name: "held".into(),
                    payload: serde_json::Value::Null.into(),
                },
                message_metadata: None,
                raw: None,
            })
            .await
            .unwrap();
        let claim = inbox
            .claim(&scope, Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        inbox.fail(&claim, "inspect me", None).await.unwrap();

        let mut archive = Vec::new();
        export(source.as_ref(), &mut archive, &config, &cancel)
            .await
            .unwrap();
        let mut prepared = prepare(archive.as_slice(), &config, &cancel).await.unwrap();
        let destination = MemoryStore::default();
        assert_eq!(
            prepared
                .apply(&destination, &cancel)
                .await
                .unwrap()
                .inserted,
            1
        );
        let mut restored = destination.load(&scope).await.unwrap().unwrap();
        assert_eq!(restored.inbox.head_attempts, 1);
        assert!(restored.inbox.held_head().is_some());
        assert_eq!(
            prepared
                .apply(&destination, &cancel)
                .await
                .unwrap()
                .already_present,
            1
        );

        restored.inbox.head_attempts += 1;
        let occupied = MemoryStore::default();
        assert!(
            occupied
                .compare_exchange(&scope, None, &restored, None)
                .await
                .unwrap()
        );
        assert!(
            matches!(prepared.apply(&occupied, &cancel).await, Err(Error::Conflict { scope: conflicting }) if *conflicting == scope)
        );
    }

    #[tokio::test]
    async fn replay_distinguishes_job_payload_bits_and_progress() {
        use crate::scheduler::{JobId, Phase, Recurrence, Schedule, Scheduler};

        let config = Config::default();
        let cancel = CancellationToken::new();
        let scope = Scope::private(BotId(1), UserId(2));
        let source = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(source.clone(), Default::default()).unwrap();
        let scheduler = Scheduler::new(inbox, Default::default()).unwrap();
        let id = JobId("retained-job".into());
        let mut schedule = Schedule::once(
            id.clone(),
            "internal".into(),
            serde_json::json!({"sample": [-0.0, "日本語"]}),
            u64::MAX,
        );
        schedule.recurrence = Recurrence::FixedRate(std::num::NonZeroU64::MAX);
        scheduler.schedule(&scope, schedule.clone()).await.unwrap();
        scheduler.schedule(&scope, schedule.clone()).await.unwrap();
        let mut changed_schedule = schedule;
        changed_schedule.payload = serde_json::json!({"sample": [0.0, "日本語"]}).into();
        assert!(matches!(
            scheduler.schedule(&scope, changed_schedule.clone()).await,
            Err(StoreError::Invalid(_))
        ));

        let mut archive = Vec::new();
        export(source.as_ref(), &mut archive, &config, &cancel)
            .await
            .unwrap();
        let mut prepared = prepare(archive.as_slice(), &config, &cancel).await.unwrap();
        let restored = MemoryStore::default();
        let first = prepared.apply(&restored, &cancel).await.unwrap();
        assert_eq!(first.inserted, 1);
        let replay = prepared.apply(&restored, &cancel).await.unwrap();
        assert_eq!(replay.already_present, 1);
        let record = restored.load(&scope).await.unwrap().unwrap();
        let mut obsolete = serde_json::to_value(&record).unwrap();
        obsolete["inbox"]["jobs"][id.0.as_str()]["completed"] = 0.into();
        assert!(matches!(
            verify_record(&scope, &obsolete.to_string()),
            Err(Error::Store(StoreError::Corrupt(_)))
        ));
        let mut obsolete = serde_json::to_value(&record).unwrap();
        let spec = obsolete["inbox"]["jobs"][id.0.as_str()]["schedule"]
            .as_object_mut()
            .unwrap();
        spec.remove("recurrence");
        spec.insert("every_ms".into(), u64::MAX.into());
        assert!(matches!(
            verify_record(&scope, &obsolete.to_string()),
            Err(Error::Store(StoreError::Corrupt(_)))
        ));
        for change_payload in [true, false] {
            let mut different = record.clone();
            let job = different.inbox.jobs.get_mut(&id).unwrap();
            if change_payload {
                job.schedule = changed_schedule.clone();
            } else {
                job.phase = Phase::Cancelled;
            }
            let occupied = MemoryStore::default();
            assert!(
                occupied
                    .compare_exchange(&scope, None, &different, None)
                    .await
                    .unwrap()
            );
            assert!(matches!(
                prepared.apply(&occupied, &cancel).await,
                Err(Error::Conflict { scope: conflicting }) if *conflicting == scope
            ));
        }
    }

    #[tokio::test]
    async fn archive_limits_are_independent_and_allow_empty_only_archives() {
        let cancel = CancellationToken::new();
        let empty = MemoryStore::default();
        let mut config = Config {
            max_frame_bytes: 256,
            max_archive_bytes: 255,
            max_records: 0,
            ..Config::default()
        };
        let mut archive = Vec::new();
        let manifest = export(&empty, &mut archive, &config, &cancel)
            .await
            .unwrap();
        assert_eq!(manifest.records, 0);
        config.max_archive_bytes = manifest.bytes;
        assert_eq!(
            verify(archive.as_slice(), &config, &cancel).await.unwrap(),
            manifest
        );
        let mut prepared = prepare(archive.as_slice(), &config, &cancel).await.unwrap();
        assert_eq!(
            prepared.apply(&empty, &cancel).await.unwrap(),
            Applied::default()
        );

        config.max_archive_bytes -= 1;
        assert!(matches!(
            verify(archive.as_slice(), &config, &cancel).await,
            Err(Error::Limit("archive bytes"))
        ));
        let scope = Scope::private(BotId(1), UserId(2));
        assert!(
            empty
                .compare_exchange(&scope, None, &Record::default(), None)
                .await
                .unwrap()
        );
        assert!(matches!(
            export(&empty, &mut Vec::new(), &config, &cancel).await,
            Err(Error::Limit("record count"))
        ));
        let mut archive = Vec::new();
        export(&empty, &mut archive, &Config::default(), &cancel)
            .await
            .unwrap();
        let config = Config {
            max_records: 0,
            ..Config::default()
        };
        assert!(matches!(
            verify(archive.as_slice(), &config, &cancel).await,
            Err(Error::Limit("record count"))
        ));
    }

    #[tokio::test]
    async fn archive_rejects_duplicate_and_descending_keys_even_with_valid_checksums() {
        let config = Config::default();
        let cancel = CancellationToken::new();
        let mut scopes = [
            Scope::private(BotId(1), UserId(21)),
            Scope::private(BotId(1), UserId(22)),
        ];
        scopes.sort_by_cached_key(Scope::storage_key);
        let rows = scopes.map(|scope| {
            let mut row = Vec::new();
            encode_record(&mut row, &scope, Record::default().view(), &config, 0).unwrap();
            row
        });
        for indices in [[0, 0], [1, 0]] {
            let archive = archive_with_rows(&indices.map(|i| rows[i].as_slice()), &config);
            assert!(matches!(
                verify(archive.as_slice(), &config, &cancel).await,
                Err(Error::Invalid("scopes must be unique and strictly ordered"))
            ));
        }
    }
}
