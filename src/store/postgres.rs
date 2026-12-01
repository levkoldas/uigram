use std::cell::Cell;

use super::{
    parts::{CONTROL_LEN as CONTROL_BYTES, DIGEST_LEN, Part},
    *,
};
use crate::lifecycle::handoff::handoff_job_limit;
use async_trait::async_trait;
use futures_util::TryStreamExt;
use sqlx::{
    Arguments, AssertSqlSafe, Connection, Decode, Encode, PgPool, Postgres, Row, Type, ValueRef,
    encode::IsNull,
    error::BoxDynError,
    pool::PoolConnection,
    postgres::{
        PgArgumentBuffer, PgArguments, PgConnection, PgPoolOptions, PgRow, PgTypeInfo, PgValueRef,
    },
    query::Query,
};

mod queue;
use queue::{HandoffWrite, InboxWrite, QUEUE_ARRAY_BYTES, QueueQueries};

// The complete Bind message is limited to 1 GiB - 2. Reserve 128 bytes
// for framing and scalar arguments in full-record writes. Completion has
// more scalar arguments but does not bind state, handoff, or queue bodies.
const MAX_BIND_VALUE_BYTES: usize = (1 << 30) - 2 - 128;

// Apply one legal record's byte ceiling to the materialized batch payload,
// counting repeated result slots even though only distinct rows cross the wire.
const MAX_BATCH_PAYLOAD_BYTES: usize = MAX_BIND_VALUE_BYTES;

const OPEN_TIMEOUT: &str = "PostgreSQL store opening timed out";
const REQUEST_TIMEOUT: &str = "PostgreSQL store request timed out";
const SERIALIZATION_FAILURE: &str = "40001";
const DEADLOCK_DETECTED: &str = "40P01";

const WALL_CLOCK_MS: &str =
    "EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()) OPERATOR(pg_catalog.*) 1000";
const READY_AT_SIGN_OFFSET: u64 = 1 << 63;

const POINT_KEY: &str =
    "r.namespace OPERATOR(pg_catalog.=) $1 AND r.scope OPERATOR(pg_catalog.=) $2";

struct PgRequest {
    connection: Option<PoolConnection<Postgres>>,
    budget: StorageBudget,
    in_flight: bool,
}

impl PgRequest {
    async fn run<T, F: Future<Output = Result<T, StoreError>>>(
        pool: &PgPool,
        budget: StorageBudget,
        work: impl FnOnce(Self) -> F,
    ) -> Result<T, StoreError> {
        budget
            .acknowledge(async {
                let connection = pool.acquire().await.map_err(db_error)?;
                budget.check()?;
                work(Self {
                    connection: Some(connection),
                    budget,
                    in_flight: false,
                })
                .await
            })
            .await
    }

    fn start(&mut self) -> Result<&mut PgConnection, StoreError> {
        self.budget.check()?;
        self.in_flight = true;
        Ok(self
            .connection
            .as_deref_mut()
            .expect("checked-out PostgreSQL connection"))
    }

    fn settle<T>(&mut self, result: sqlx::Result<T>) -> sqlx::Result<T> {
        // A server error can leave a ReadyForQuery message to drain, but
        // unlike an interruption it does not leave the statement running.
        self.in_flight = result
            .as_ref()
            .is_err_and(|error| error.as_database_error().is_none());
        result
    }
}

impl Drop for PgRequest {
    fn drop(&mut self) {
        if self.in_flight
            && let Some(connection) = self.connection.take()
        {
            // Pool return waits behind the unfinished command. Graceful close
            // can flush its unwritten bytes. Drop the socket without either.
            drop(connection.detach());
        }
    }
}

struct PartArgument<'a, F> {
    encode: F,
    remaining: &'a Cell<usize>,
}

impl<F> Type<Postgres> for PartArgument<'_, F> {
    fn type_info() -> PgTypeInfo {
        <&[u8] as Type<Postgres>>::type_info()
    }
}

impl<F> Encode<'_, Postgres> for PartArgument<'_, F>
where
    F: Fn(&mut Vec<u8>, usize) -> Result<(), StoreError>,
{
    fn encode_by_ref(&self, buffer: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
        let start = buffer.len();
        let limit = self.remaining.get();
        (self.encode)(buffer, limit)?;
        self.remaining.set(limit - (buffer.len() - start));
        Ok(IsNull::No)
    }
}

fn bind_part(
    args: &mut PgArguments,
    key: &str,
    part: Part,
    value: &impl Serialize,
    remaining: &Cell<usize>,
) -> Result<(), StoreError> {
    bind_fragment(args, remaining, |buffer, limit| {
        parts::encode(key, part, value, buffer, limit)
    })
}

fn bind_fragment(
    args: &mut PgArguments,
    remaining: &Cell<usize>,
    encode: impl Fn(&mut Vec<u8>, usize) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    args.add(PartArgument { encode, remaining })
        .map_err(bind_error)
}

pub struct PostgresStore {
    pool: PgPool,
    namespace: String,
    max_scope_key_bytes: usize,
    // Build schema-qualified statements with catalog operators once.
    load: Arc<String>,
    load_if_changed: Arc<String>,
    load_batch: Arc<String>,
    load_inbox: Arc<String>,
    load_inbox_completion: Arc<String>,
    load_inbox_head: Arc<String>,
    load_inboxes: Arc<String>,
    load_retired_inbox: Arc<String>,
    load_control: Arc<String>,
    load_handoff: Arc<String>,
    load_handoff_destination: Arc<String>,
    load_state: Arc<String>,
    load_states: Arc<String>,
    load_cas_probe: Arc<String>,
    load_insert_probe: Arc<String>,
    queue: QueueQueries,
    update_render_lease: CasUpdate,
    update_inbox_lease: CasUpdate,
    update_state: CasUpdate,
    update_handoff: CasUpdate,
    install_handoff: CasUpdate,
    scan: Arc<String>,
    scan_after: Arc<String>,
    scan_ready: Arc<String>,
    scan_ready_after: Arc<String>,
    scan_ready_from_deadline: Arc<String>,
    scan_ready_first: Arc<String>,
    scan_ready_first_after: Arc<String>,
    scan_ready_first_from_deadline: Arc<String>,
}

fn db_error(error: sqlx::Error) -> StoreError {
    if let Some(code) = error.as_database_error().and_then(|error| error.code()) {
        match code.as_ref() {
            "42501" => return StoreError::Invalid("PostgreSQL permission denied".into()),
            "3D000" | "3F000" | "42P01" | "42703" | "42704" => {
                return StoreError::Invalid(
                    "PostgreSQL store database or schema is incompatible".into(),
                );
            }
            code if code.starts_with("28") => {
                return StoreError::Invalid("PostgreSQL authentication failed".into());
            }
            "XX001" | "XX002" => {
                return StoreError::Corrupt("PostgreSQL reported data or index corruption".into());
            }
            SERIALIZATION_FAILURE | DEADLOCK_DETECTED => return StoreError::Conflict,
            "53100" | "53200" => return StoreError::Capacity,
            // Insert CAS already handles a conflict on its primary key.
            "23505" => {
                return StoreError::Invalid(
                    "PostgreSQL operation violates a unique constraint".into(),
                );
            }
            code if code.starts_with("23") => {
                return StoreError::Invalid(
                    "PostgreSQL operation violates an integrity constraint".into(),
                );
            }
            // Includes oversized B-tree entries.
            code if code.starts_with("54") => {
                return StoreError::Invalid("PostgreSQL operation exceeds a database limit".into());
            }
            code if code.starts_with("42") => {
                return StoreError::Invalid("PostgreSQL rejected a store statement".into());
            }
            code if code.starts_with("22") => {
                return StoreError::Invalid("PostgreSQL rejected a store value".into());
            }
            _ => {}
        }
    }
    match error {
        sqlx::Error::Configuration(_)
        | sqlx::Error::InvalidArgument(_)
        | sqlx::Error::Encode(_) => {
            StoreError::Invalid("invalid PostgreSQL configuration or query argument".into())
        }
        sqlx::Error::PoolClosed => StoreError::Invalid("PostgreSQL pool is closed".into()),
        sqlx::Error::RowNotFound
        | sqlx::Error::ColumnDecode { .. }
        | sqlx::Error::ColumnNotFound(_)
        | sqlx::Error::ColumnIndexOutOfBounds { .. }
        | sqlx::Error::Decode(_) => row_error(error),
        sqlx::Error::PoolTimedOut => {
            StoreError::Unavailable("PostgreSQL pool acquisition timed out".into())
        }
        sqlx::Error::Io(_) | sqlx::Error::Tls(_) => {
            StoreError::Unavailable("PostgreSQL connection failed".into())
        }
        sqlx::Error::Protocol(_) => {
            StoreError::Unavailable("invalid PostgreSQL protocol response".into())
        }
        // Server and driver diagnostics can contain scope keys, values or
        // connection options. Do not pass them through in storage errors.
        _ => StoreError::Unavailable("PostgreSQL store operation failed".into()),
    }
}

fn write_error(error: sqlx::Error) -> StoreError {
    if error
        .as_database_error()
        .is_some_and(|error| error.code().as_deref() == Some("54000"))
    {
        // PostgreSQL rejected the write (for example, an oversized index tuple).
        return StoreError::RecordCapacity;
    }
    db_error(error)
}

fn retry_aborted(error: &sqlx::Error, retried: bool, budget: StorageBudget) -> bool {
    !retried
        && error.as_database_error().is_some_and(|error| {
            matches!(
                error.code().as_deref(),
                Some(SERIALIZATION_FAILURE | DEADLOCK_DETECTED)
            )
        })
        // A definite abort can arrive in the poll that exhausts the budget.
        // Return that outcome instead of rebuilding a payload for a dead retry.
        && Instant::now() < budget.cutoff()
}

fn bind_error(error: BoxDynError) -> StoreError {
    match error.downcast::<StoreError>() {
        Ok(error) => *error,
        Err(error) => db_error(sqlx::Error::Encode(error)),
    }
}

fn row_error(_: sqlx::Error) -> StoreError {
    StoreError::Corrupt("invalid PostgreSQL record row".into())
}

fn batch_shape_error() -> StoreError {
    StoreError::Corrupt("invalid PostgreSQL record batch shape".into())
}

fn stored_length_error() -> StoreError {
    StoreError::Corrupt("invalid PostgreSQL stored record fragment lengths".into())
}

fn cas_rows_affected(rows: u64) -> Result<bool, StoreError> {
    match rows {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(StoreError::Corrupt(
            "PostgreSQL CAS affected multiple record rows".into(),
        )),
    }
}

struct BatchArguments<'a> {
    encoded: [&'a str; MAX_LOAD_BATCH],
    weights: [i64; MAX_LOAD_BATCH],
    slots: [Option<usize>; MAX_LOAD_BATCH],
}

fn batch_bind_arguments(keys: &BatchKeys, budget: usize) -> Result<BatchArguments<'_>, StoreError> {
    let mut args = BatchArguments {
        encoded: [""; MAX_LOAD_BATCH],
        weights: [0; MAX_LOAD_BATCH],
        slots: [None; MAX_LOAD_BATCH],
    };
    // Two one-dimensional arrays, each with five 32-bit header fields
    // and one 32-bit length prefix per element; weights also carry an int8.
    let framing = (10 + 2 * keys.count) * size_of::<i32>() + keys.count * size_of::<i64>();
    budget
        .checked_sub(framing)
        .and_then(|body| body.checked_sub(keys.encoded.len()))
        .ok_or(StoreError::BatchCapacity)?;
    for (ordinal, group) in keys.groups().enumerate() {
        args.encoded[ordinal] = group.key;
        args.weights[ordinal] = i64::from(1 + group.duplicates.count_ones());
        args.slots[ordinal] = Some(group.index);
    }
    Ok(args)
}

fn validate_namespace(name: impl Into<String>) -> Result<String, StoreError> {
    let name = name.into();
    if name.is_empty() || name.len() > 128 || name.contains('\0') {
        return Err(StoreError::Invalid(
            "PostgreSQL namespace must be 1..=128 bytes without NUL".into(),
        ));
    }
    Ok(name)
}

fn scope_key_budget(block_size: i32, namespace: &str) -> Result<usize, StoreError> {
    let block_size = block_size as usize;
    if !(1024..=32_768).contains(&block_size) || !block_size.is_power_of_two() {
        return Err(StoreError::Invalid(
            "unsupported PostgreSQL block size".into(),
        ));
    }

    // PostgreSQL's BTMaxItemSize (access/nbtree.h), conservatively using
    // 8-byte MAXALIGN: page header, three item IDs, and B-tree opaque data.
    // Also cap the pivot at INDEX_SIZE_MASK (access/itup.h) on 32 KiB pages
    // before reserving the aligned tiebreaker heap TID appended on splits.
    const ALIGN: usize = 8;
    let page_overhead = (24_usize + 3 * 4).next_multiple_of(ALIGN) + 16;
    let pivot_limit = ((block_size - page_overhead) / 3).min(0x1fff);
    let tuple_limit = pivot_limit - pivot_limit % ALIGN - 6_usize.next_multiple_of(ALIGN);

    // Bound the covering queue tuple, which is wider than the ready index
    // tuple. Charge both texts and the digest their full varlena headers.
    const VARLENA_HEADER: usize = 4;
    let sequence_offset = (8 + VARLENA_HEADER + namespace.len()).next_multiple_of(ALIGN);
    // Placing the sequence here overestimates the actual alignment before
    // the bigint at the end of the combined texts. The included int4 and
    // digest take a further 40 bytes, an exact multiple of MAXALIGN.
    let manifest_bytes = size_of::<i32>() + VARLENA_HEADER + DIGEST_LEN;
    Ok(tuple_limit - sequence_offset - size_of::<i64>() - VARLENA_HEADER - manifest_bytes)
}

// Flip the sign bit so PostgreSQL's signed BIGINT ordering matches u64.
fn encode_u64(value: u64) -> i64 {
    (value as i64) ^ i64::MIN
}

fn decode_u64(value: i64) -> u64 {
    (value ^ i64::MIN) as u64
}

fn row_ready_at(row: &PgRow, column: usize) -> Result<Option<u64>, StoreError> {
    let at: Option<i64> = row.try_get(column).map_err(row_error)?;
    Ok(at.map(decode_u64))
}

fn bounded_scope_key(limit: usize) -> String {
    // B-tree indexes can hold longer logical keys after TOAST compression.
    // Check the logical length without sending an unusable cursor to the client.
    format!(
        "CASE WHEN pg_catalog.octet_length(r.scope) OPERATOR(pg_catalog.<=) {limit} THEN r.scope END"
    )
}

// Preserve SQLx's text type check without validating UTF-8 when comparing
// the preceding row. PgValueRef borrows the bytes from the row buffer.
struct PgScopeBytes<'a>(&'a [u8]);

impl Type<Postgres> for PgScopeBytes<'_> {
    fn type_info() -> PgTypeInfo {
        <&str as Type<Postgres>>::type_info()
    }

    fn compatible(ty: &PgTypeInfo) -> bool {
        <&str as Type<Postgres>>::compatible(ty)
    }
}

impl<'a> Decode<'a, Postgres> for PgScopeBytes<'a> {
    fn decode(value: PgValueRef<'a>) -> Result<Self, BoxDynError> {
        value.as_bytes().map(Self)
    }
}

fn read_scope_key(row: &PgRow, column: usize) -> Result<ScopeKeyRef<'_>, StoreError> {
    row.try_get::<Option<PgScopeBytes<'_>>, _>(column)
        .map_err(row_error)?
        .map(|key| ScopeKeyRef::Raw(key.0))
        .ok_or_else(|| StoreError::Corrupt("stored PostgreSQL scope key is too large".into()))
}

fn ready_key(row: &PgRow) -> Result<(u64, ScopeKeyRef<'_>), StoreError> {
    let at: i64 = row.try_get(0).map_err(row_error)?;
    Ok((decode_u64(at), read_scope_key(row, 1)?))
}

fn decode_record_parts(
    row: &PgRow,
    control: RecordControl,
    key: &str,
    scope: &Scope,
) -> Result<Record, StoreError> {
    control.restore(
        scope,
        parts::decode(key, Part::State, row.try_get(2).map_err(row_error)?)?,
        queue::decode_inbox(row, key, scope, control.inbox, 3, 5)?,
        parts::decode(key, Part::Handoff, row.try_get(4).map_err(row_error)?)?,
    )
}

fn decode_inbox_row(
    row: &PgRow,
    control: RecordControl,
    key: &str,
    scope: &Scope,
) -> Result<InboxRow, StoreError> {
    control.restore_inbox(queue::decode_inbox(row, key, scope, control.inbox, 2, 3)?)
}

fn decode_state_row(
    row: &PgRow,
    control: RecordControl,
    key: &str,
    _: &Scope,
) -> Result<StateRow, StoreError> {
    control.restore_state(parts::decode(
        key,
        Part::State,
        row.try_get(2).map_err(row_error)?,
    )?)
}

fn ready_at_error() -> StoreError {
    StoreError::Corrupt("PostgreSQL ready deadline does not match the record".into())
}

fn decode_control(
    key: &str,
    stored_version: i64,
    bytes: &[u8],
) -> Result<RecordControl, StoreError> {
    let mismatch = || StoreError::Corrupt("PostgreSQL row and control versions differ".into());
    let control = RecordControl::decode(key, bytes)?;
    if decode_u64(stored_version) != control.version {
        return Err(mismatch());
    }
    Ok(control)
}

fn decode_control_row(key: &str, row: &PgRow) -> Result<RecordControl, StoreError> {
    decode_control(
        key,
        row.try_get(0).map_err(row_error)?,
        row.try_get(1).map_err(row_error)?,
    )
}

fn decode_indexed_control(
    key: &str,
    row: &PgRow,
    version: i64,
    ready_column: usize,
) -> Result<RecordControl, StoreError> {
    let control = decode_control(key, version, row.try_get(1).map_err(row_error)?)?;
    control.check_ready_at(row_ready_at(row, ready_column)?)?;
    Ok(control)
}

fn validate_ready_entry(
    key: &str,
    version: i64,
    bytes: &[u8],
    at_ms: u64,
) -> Result<InboxControl, StoreError> {
    let control = decode_control(key, version, bytes)?;
    control.check_ready_at(Some(at_ms))?;
    Ok(control.inbox)
}

fn inbox_bytes(inbox: &str) -> String {
    // A projection may measure a malformed row before applying its
    // stored-size gate. Do not let the byte accounting itself overflow.
    format!(
        "pg_catalog.octet_length({inbox})::pg_catalog.int8 OPERATOR(pg_catalog.+)
         LEAST(GREATEST(r.queue_bytes, 0), {MAX_BIND_VALUE_BYTES})"
    )
}

fn body_bytes(state: &str, inbox: &str, handoff: &str) -> String {
    // octet_length(bytea) uses the stored length without fetching TOAST
    // data. Widen before adding because a malformed row can exceed 2 GiB.
    format!(
        "{} OPERATOR(pg_catalog.+) pg_catalog.octet_length({handoff})
            OPERATOR(pg_catalog.+) pg_catalog.octet_length({state})",
        inbox_bytes(inbox)
    )
}

fn body_budget() -> String {
    let remaining = MAX_BIND_VALUE_BYTES - CONTROL_BYTES - QUEUE_ARRAY_BYTES;
    format!(
        "({remaining} OPERATOR(pg_catalog.-) pg_catalog.octet_length(r.namespace)
                     OPERATOR(pg_catalog.-) pg_catalog.octet_length(r.scope))"
    )
}

fn body_fits(state: &str, inbox: &str, handoff: &str) -> String {
    format!(
        "{} OPERATOR(pg_catalog.<=) {}",
        body_bytes(state, inbox, handoff),
        body_budget()
    )
}

fn stored_body_fits() -> String {
    let within_budget = body_fits("r.state", "r.inbox_meta", "r.handoff");
    format!(
        "CASE WHEN r.queue_bytes OPERATOR(pg_catalog.>=) 0
                   AND r.queue_bytes OPERATOR(pg_catalog.<=) {MAX_BIND_VALUE_BYTES}
         THEN {within_budget}
          AND pg_catalog.octet_length(r.state) OPERATOR(pg_catalog.>) {DIGEST_LEN}
          AND pg_catalog.octet_length(r.inbox_meta) OPERATOR(pg_catalog.>) {DIGEST_LEN}
          AND pg_catalog.octet_length(r.handoff) OPERATOR(pg_catalog.>) {DIGEST_LEN}
         ELSE false END"
    )
}

enum BatchProjection {
    Record,
    Inbox,
    State,
}

fn batch_query(
    table: &str,
    entries: &str,
    projection: BatchProjection,
    stored_fits: &str,
    control_fits: &str,
) -> Arc<String> {
    let (reply_bytes, read_body, select_body, queue_join) = match projection {
        BatchProjection::Record => (
            format!(
                "{} OPERATOR(pg_catalog.+) {QUEUE_ARRAY_BYTES}",
                body_bytes("r.state", "r.inbox_meta", "r.handoff")
            ),
            "r.state, r.inbox_meta, r.handoff, queue.sequences, queue.payloads",
            "payload.state, payload.inbox_meta, payload.handoff, payload.sequences, payload.payloads",
            queue::queue_join(entries, "bounded.within_budget AND bounded.fits"),
        ),
        BatchProjection::Inbox => (
            format!(
                "{} OPERATOR(pg_catalog.+) {QUEUE_ARRAY_BYTES}",
                inbox_bytes("r.inbox_meta")
            ),
            "r.inbox_meta, queue.sequences, queue.payloads",
            "payload.inbox_meta, payload.sequences, payload.payloads",
            queue::queue_join(entries, "bounded.within_budget AND bounded.fits"),
        ),
        BatchProjection::State => (
            "pg_catalog.octet_length(r.state)::pg_catalog.int8".into(),
            "r.state",
            "payload.state",
            String::new(),
        ),
    };
    // The window sees only bounded controls, lengths, status and tuple IDs.
    // Controls remain visible on capacity rejection; only accepted rows
    // reach the body probe in the same statement snapshot.
    // Clamp each nonnegative charge just above the rejection threshold so
    // SUM(int4) can use a bigint accumulator instead of numeric arithmetic.
    const _: () = assert!(MAX_BATCH_PAYLOAD_BYTES < i32::MAX as usize);
    let over_limit = MAX_BATCH_PAYLOAD_BYTES + 1;
    Arc::new(format!(
        r#"SELECT bounded.cas_version, bounded.control, {select_body},
                  bounded.ready_at, bounded.ord, bounded.within_budget, bounded.fits
           FROM (
               SELECT measured.cas_version, measured.control, measured.ready_at, measured.tuple_id, requested.ord,
                      measured.fits, pg_catalog.sum(
                          CASE WHEN measured.fits THEN
                              LEAST(
                                  (measured.reply_bytes OPERATOR(pg_catalog.+) {CONTROL_BYTES})
                                  OPERATOR(pg_catalog.*) requested.weight,
                                  {over_limit}
                              )::pg_catalog.int4
                          ELSE 0 END
                      ) OVER () OPERATOR(pg_catalog.<=) {MAX_BATCH_PAYLOAD_BYTES} AS within_budget
               FROM ROWS FROM (pg_catalog.unnest($2::pg_catalog.text[]),
                               pg_catalog.unnest($3::pg_catalog.int8[]))
                    WITH ORDINALITY AS requested(scope, weight, ord)
               LEFT JOIN LATERAL (
                   SELECT r.cas_version, r.ready_at, r.ctid AS tuple_id, {reply_bytes} AS reply_bytes,
                          CASE WHEN {control_fits} THEN r.control END AS control,
                          {stored_fits} AND {control_fits} AS fits
                   FROM {table} AS r
                   WHERE r.namespace OPERATOR(pg_catalog.=) $1
                     AND r.scope OPERATOR(pg_catalog.=) requested.scope COLLATE pg_catalog."C"
                   OFFSET 0
               ) AS measured ON true
           ) AS bounded
           LEFT JOIN LATERAL (
               SELECT {read_body}
               FROM {table} AS r
               {queue_join}
               WHERE bounded.within_budget AND bounded.fits
                 AND r.ctid OPERATOR(pg_catalog.=) bounded.tuple_id
               OFFSET 0
           ) AS payload ON true"#
    ))
}

fn point_query(table: &str, projection: &str) -> Arc<String> {
    Arc::new(format!(
        "SELECT {projection} FROM {table} AS r WHERE {POINT_KEY}"
    ))
}

fn point_queue_query(table: &str, entries: &str, projection: &str, gate: &str) -> Arc<String> {
    let queue_join = queue::queue_join(entries, gate);
    Arc::new(format!(
        "SELECT {projection} FROM {table} AS r {queue_join} WHERE {POINT_KEY}"
    ))
}

fn ready_matches(argument: usize) -> String {
    // Null-safe equality without resolving an unqualified operator in a
    // caller-configured search_path.
    format!(
        "COALESCE(r.ready_at OPERATOR(pg_catalog.=) ${argument}::pg_catalog.int8,
                  r.ready_at IS NULL AND ${argument} IS NULL)"
    )
}

impl WriteGuards {
    fn bind(self, args: &mut PgArguments) -> Result<(), StoreError> {
        args.add(self.expires_at_ms().map(encode_u64))
            .map_err(bind_error)?;
        args.add(self.not_before_ms.map(encode_u64))
            .map_err(bind_error)
    }

    fn rejection(self, row: &PgRow, column: usize, not_written: &'static str) -> StoreError {
        match (row.try_get::<Option<bool>, _>(column), self.not_before_ms) {
            (Ok(Some(false)), _) => self.expiry_error(),
            (Ok(None), Some(until_ms)) => StoreError::Busy { until_ms },
            (Ok(_), _) => StoreError::Corrupt(not_written.into()),
            (Err(error), _) => row_error(error),
        }
    }
}

fn write_guard(deadline_argument: usize) -> (String, String) {
    let lower_argument = deadline_argument + 1;
    // Undo the sign-bit flip of each bound with exact numeric arithmetic.
    // Integral millisecond cutoffs need no rounding of epoch time.
    let clock = format!(
        "CASE WHEN ${deadline_argument}::pg_catalog.int8 IS NOT NULL
                   OR ${lower_argument}::pg_catalog.int8 IS NOT NULL
              THEN {WALL_CLOCK_MS}
         END"
    );
    // On a matched, writable row NULL means too early and false means expired.
    let live = format!(
        "CASE WHEN now_ms OPERATOR(pg_catalog.<)
                   (${lower_argument}::pg_catalog.int8::pg_catalog.numeric
                    OPERATOR(pg_catalog.+) {READY_AT_SIGN_OFFSET})
              THEN NULL
              WHEN now_ms OPERATOR(pg_catalog.>=)
                   (${deadline_argument}::pg_catalog.int8::pg_catalog.numeric
                    OPERATOR(pg_catalog.+) {READY_AT_SIGN_OFFSET})
              THEN false ELSE true END"
    );
    (clock, live)
}

struct CasUpdate {
    projected: Arc<String>,
    // A render cleanup release can use a direct UPDATE instead of this projection.
    unguarded: Option<Arc<String>>,
    checks_ready: bool,
    checks_handoff_snapshot: bool,
}

enum UpdateChecks {
    Control,
    Ready(usize),
    HandoffSnapshot { ready: usize, handoff: usize },
}

fn projected_update_query(
    table: &str,
    bounded_control: &str,
    stored_fits: &str,
    replacement_fits: &str,
    checks: UpdateChecks,
    assignments: &str,
    deadline_argument: usize,
) -> CasUpdate {
    // Check size on the same locked row used for the write, so a
    // concurrent CAS cannot turn a capacity error into a stale miss.
    // Sample the clock only once, after locking and only if the matched
    // row is otherwise writable and at least one bound is present.
    let (clock, live) = write_guard(deadline_argument);
    let (ready_argument, handoff_argument) = match checks {
        UpdateChecks::Control => (None, None),
        UpdateChecks::Ready(ready) => (Some(ready), None),
        UpdateChecks::HandoffSnapshot { ready, handoff } => (Some(ready), Some(handoff)),
    };
    let (ready_at, ready_matches) = ready_argument.map_or_else(
        || ("NULL::pg_catalog.int8", "true".into()),
        |argument| ("r.ready_at", ready_matches(argument)),
    );
    let handoff_matches = handoff_argument.map_or_else(
        || "true".into(),
        |argument| {
            format!(
                "CASE WHEN {bounded_control} OPERATOR(pg_catalog.=) $6
                            AND {stored_fits} AND {ready_matches}
                      THEN r.handoff OPERATOR(pg_catalog.=) ${argument}::pg_catalog.bytea
                      ELSE true END"
            )
        },
    );
    // Fence on the whole checksummed control from the locked row. The
    // UPDATE's statement snapshot can still see the pre-lock row.
    let projected = Arc::new(format!(
        "WITH sampled AS (
             SELECT locked.*, CASE
                 WHEN control OPERATOR(pg_catalog.=) $6
                      AND stored_fits AND replacement_fits AND ready_matches AND handoff_matches
                 THEN {clock}
             END AS now_ms
             FROM (
                 SELECT {bounded_control} AS control, {stored_fits} AS stored_fits,
                        {replacement_fits} AS replacement_fits,
                        {ready_matches} AS ready_matches, {ready_at} AS ready_at,
                        {handoff_matches} AS handoff_matches
                 FROM {table} AS r
                 WHERE {POINT_KEY} AND r.cas_version OPERATOR(pg_catalog.=) $5
                 FOR UPDATE
             ) AS locked
         ), checked AS (
             SELECT control, stored_fits, replacement_fits, ready_matches, ready_at, handoff_matches,
                    {live} AS live
             FROM sampled
         ), written AS (
             UPDATE {table} AS r SET cas_version = $3, control = $4{assignments}
             FROM checked
             WHERE {POINT_KEY} AND r.cas_version OPERATOR(pg_catalog.=) $5
               AND checked.control OPERATOR(pg_catalog.=) $6
               AND checked.stored_fits AND checked.replacement_fits AND checked.ready_matches
               AND checked.handoff_matches AND checked.live
             RETURNING true AS updated
         )
         SELECT CASE WHEN written.updated IS NULL THEN checked.control END,
                checked.stored_fits, checked.replacement_fits, checked.ready_matches,
                written.updated IS NOT NULL, checked.live, checked.ready_at, checked.handoff_matches
         FROM checked LEFT JOIN written ON true"
    ));
    CasUpdate {
        projected,
        unguarded: None,
        checks_ready: ready_argument.is_some(),
        checks_handoff_snapshot: matches!(checks, UpdateChecks::HandoffSnapshot { .. }),
    }
}

impl PostgresStore {
    /// Open a store with a new pool of capacity `1..=4096`.
    ///
    /// Use [`Self::from_pool`] to supply a caller-configured pool.
    /// A five-second deadline covers both schema setup and each store request.
    ///
    /// # Errors
    ///
    /// Rejects an invalid capacity or namespace before creating the pool or connecting.
    pub async fn connect(
        url: &str,
        namespace: impl Into<String>,
        max_connections: u32,
    ) -> Result<Self, StoreError> {
        validate_pool_capacity(u64::from(max_connections))?;
        let namespace = validate_namespace(namespace)?;
        // Let the opening transaction acquire the first connection directly.
        // An eager pool would acquire, release and then check out that connection again.
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(std::time::Duration::from_secs(5))
            .connect_lazy(url)
            .map_err(db_error)?;
        Self::open(pool, namespace).await
    }

    /// Bind the store to `uigram_records` and `uigram_records_queue` in the
    /// opening session's current schema, regardless of pooled search paths.
    /// Requires UTF-8 database and client encodings for byte-ordered scope
    /// keys. Stop all stores using this schema before changing its tables.
    /// Custom triggers, rewrite rules, and identity columns are incompatible.
    /// Encoded scope keys must fit the record, work, and queue indexes.
    /// Older queue layouts are not migrated.
    /// The limit depends on namespace bytes and the server's block size.
    ///
    /// The pool's acquisition timeout bounds schema setup and each store
    /// request, including checkout, execution, and retries of definite aborts.
    pub async fn from_pool(pool: PgPool, namespace: impl Into<String>) -> Result<Self, StoreError> {
        Self::open(pool, validate_namespace(namespace)?).await
    }

    async fn open(pool: PgPool, namespace: String) -> Result<Self, StoreError> {
        let budget = StorageBudget::new(pool.options().get_acquire_timeout(), OPEN_TIMEOUT)?;
        let control_fits =
            format!("pg_catalog.octet_length(r.control) OPERATOR(pg_catalog.=) {CONTROL_BYTES}");
        let bounded_control = format!("CASE WHEN {control_fits} THEN r.control END");
        let stored_fits = stored_body_fits();
        let bounded_state = format!("CASE WHEN {stored_fits} AND {control_fits} THEN r.state END");
        let inbox_fits = format!("{stored_fits} AND {control_fits}");
        let bounded_inbox = format!("CASE WHEN {inbox_fits} THEN r.inbox_meta END");
        let bounded_handoff =
            format!("CASE WHEN {stored_fits} AND {control_fits} THEN r.handoff END");
        // An invalid fragment cannot pass the projection; keep the scalar
        // version to distinguish a corrupt row from a missing record.
        let projection = format!(
            "r.cas_version, {bounded_control}, {bounded_state}, {bounded_inbox}, {bounded_handoff},
             queue.sequences, queue.payloads, r.ready_at"
        );
        let inbox_projection = format!(
            "r.cas_version, {bounded_control}, {bounded_inbox}, queue.sequences, queue.payloads, r.ready_at"
        );
        let flags_offset = parts::CONTROL_INBOX_FLAGS_OFFSET;
        let attempts = queue::le_u32_sql("r.control", parts::CONTROL_HEAD_ATTEMPTS_OFFSET);
        // This gate controls transfer only. Rust verifies the stored control,
        // and the lease writer still checks the database clock.
        let claim_fits = format!(
            "CASE WHEN {control_fits} THEN CASE WHEN
                 (pg_catalog.get_byte(r.control, {render_flags}) OPERATOR(pg_catalog.&) {frozen})
                     OPERATOR(pg_catalog.=) 0
                 AND (pg_catalog.get_byte(r.control, {flags_offset}) OPERATOR(pg_catalog.&) {claim_head})
                     OPERATOR(pg_catalog.=) {claim_head}
                 AND pg_catalog.substring(r.control, {head_due}, 8) OPERATOR(pg_catalog.<=) $3::pg_catalog.bytea
                 AND pg_catalog.substring(r.control, {lease_expiry}, 8) OPERATOR(pg_catalog.<=) $3
                 AND ($4::pg_catalog.int8 IS NULL OR ({attempts}) OPERATOR(pg_catalog.<) $4)
             THEN {stored_fits} ELSE false END ELSE false END",
            render_flags = parts::CONTROL_FLAGS_OFFSET,
            frozen = parts::FROZEN_FLAG,
            claim_head = parts::CLAIM_HEAD_FLAGS,
            head_due = parts::CONTROL_HEAD_DUE_OFFSET + 1,
            lease_expiry = parts::CONTROL_INBOX_EXPIRY_OFFSET + 1,
        );
        // Check the complete lease identity against this snapshot before
        // reading bodies. Rust still verifies control and lease authority.
        let completion_fits = format!(
            "CASE WHEN {control_fits} THEN CASE WHEN
                 pg_catalog.get_byte(r.control, {flags}) OPERATOR(pg_catalog.&) {lease_flag}
                   OPERATOR(pg_catalog.<>) 0
                 AND pg_catalog.substring(r.control, {position}, 16) OPERATOR(pg_catalog.=) $3::pg_catalog.bytea
                 AND pg_catalog.substring(r.control, {owner}, 16) OPERATOR(pg_catalog.=) $4::pg_catalog.bytea
                 AND pg_catalog.substring(r.control, {expiry}, 8) OPERATOR(pg_catalog.>) $5::pg_catalog.bytea
             THEN {stored_fits} ELSE false END ELSE false END",
            flags = parts::CONTROL_INBOX_FLAGS_OFFSET,
            lease_flag = parts::INBOX_LEASE_FLAG,
            position = parts::CONTROL_INBOX_POSITION_OFFSET + 1,
            owner = parts::CONTROL_INBOX_OWNER_OFFSET + 1,
            expiry = parts::CONTROL_INBOX_EXPIRY_OFFSET + 1,
        );
        // The check only controls transfer. Rust still verifies the bound
        // control and handoff from this same row before decoding the inbox.
        let retired_inbox_projection = format!(
            "CASE WHEN {control_fits} THEN CASE
             WHEN (pg_catalog.get_byte(r.control, {offset}) OPERATOR(pg_catalog.&) {handoff_mask})
                  OPERATOR(pg_catalog.=) {frozen}
             AND {stored_fits} THEN true ELSE false END ELSE false END",
            offset = parts::CONTROL_FLAGS_OFFSET,
            handoff_mask = parts::HANDOFF_STATE_FLAGS,
            frozen = parts::FROZEN_FLAG,
        );
        let destination_bodies_fit = format!(
            "CASE WHEN {control_fits} AND $3::pg_catalog.bytea IS NOT NULL THEN
             (pg_catalog.get_byte(r.control, {flags_offset}) OPERATOR(pg_catalog.&) {blocked_mask})
                 OPERATOR(pg_catalog.=) 0
             AND pg_catalog.substring(r.control, {revision_start}, 8) OPERATOR(pg_catalog.=) $3
             AND pg_catalog.substring(r.control, {render_expiry_start}, 8) OPERATOR(pg_catalog.<=) $5::pg_catalog.bytea
             AND pg_catalog.substring(r.control, {inbox_expiry_start}, 8) OPERATOR(pg_catalog.<=) $5::pg_catalog.bytea
             AND CASE WHEN $4::pg_catalog.int4 OPERATOR(pg_catalog.=) -1 THEN true
                      ELSE pg_catalog.get_byte(r.control, {job_count_offset}) OPERATOR(pg_catalog.<=) $4
                       AND pg_catalog.substring(r.control, {job_count_high_start}, 7)
                           OPERATOR(pg_catalog.=) pg_catalog.decode('00000000000000', 'hex')
                 END
             AND {stored_fits} ELSE false END",
            flags_offset = parts::CONTROL_FLAGS_OFFSET,
            blocked_mask = parts::DESTINATION_BLOCKED_FLAGS,
            revision_start = parts::CONTROL_STATE_REVISION_OFFSET + 1,
            render_expiry_start = parts::CONTROL_RENDER_EXPIRY_OFFSET + 1,
            inbox_expiry_start = parts::CONTROL_INBOX_EXPIRY_OFFSET + 1,
            job_count_offset = parts::CONTROL_INBOX_JOB_COUNT_OFFSET,
            job_count_high_start = parts::CONTROL_INBOX_JOB_COUNT_OFFSET + 2,
        );
        let destination_inbox_fits =
            format!("$4::pg_catalog.int4 OPERATOR(pg_catalog.>=) 0 AND ({destination_bodies_fit})");
        // Guard the body size checks as well as the payload columns: an
        // unchanged poll need not visit any of the TOASTed fragments.
        let changed_fits = format!(
            "CASE WHEN r.cas_version IS DISTINCT FROM $3::pg_catalog.int8
                  THEN {stored_fits} AND {control_fits} ELSE false END"
        );
        let conditional_projection = format!(
            "r.cas_version, {bounded_control},
             CASE WHEN {changed_fits} THEN r.state END,
             CASE WHEN {changed_fits} THEN r.inbox_meta END,
             CASE WHEN {changed_fits} THEN r.handoff END,
             queue.sequences, queue.payloads, r.ready_at"
        );
        let (table, entries, primary_key, max_scope_key_bytes) =
            PgRequest::run(&pool, budget, |mut request| {
                let (namespace, control, bodies) = (&namespace, &bounded_control, &stored_fits);
                async move {
                    let result =
                        Self::initialize(request.start()?, namespace, control, bodies).await;
                    request.in_flight = result.is_err();
                    drop(request);
                    result
                }
            })
            .await?;
        // As with a budgeted load, preserve a definite error but do not
        // return a usable store after the deadline. Schema setup can have
        // committed; reopening will validate the existing table.
        budget.check()?;
        let bounded_scope = bounded_scope_key(max_scope_key_bytes);
        let ready_range = |scope: &str, bounds: &str| {
            format!(
                "SELECT r.ready_at, {scope}, r.cas_version, {bounded_control} AS control FROM {table} AS r
                 WHERE r.namespace OPERATOR(pg_catalog.=) $1 AND r.ready_at IS NOT NULL {bounds}
                 ORDER BY r.ready_at, r.scope"
            )
        };
        let ready_resume = |at: u8, scope: u8| {
            format!("AND ROW(r.ready_at, r.scope) OPERATOR(pg_catalog.>) ROW(${at}, ${scope})")
        };
        let ready_from_deadline = |at: u8| format!("AND r.ready_at OPERATOR(pg_catalog.>=) ${at}");
        let ready_first = |bounds: &str| format!("{} LIMIT 1", ready_range(&bounded_scope, bounds));
        let ready_query = |resume: &str, limit: &str| {
            let due = ready_range(
                "r.scope",
                &format!("AND r.ready_at OPERATOR(pg_catalog.<=) $2 {resume}"),
            );
            let future = ready_range(
                "r.scope",
                &format!("AND r.ready_at OPERATOR(pg_catalog.>) $2 {resume}"),
            );
            // Sort on the actual key, not on the nullable wire projection.
            format!(
                "SELECT r.ready_at, {bounded_scope}, r.cas_version, r.control
                 FROM (({due} LIMIT {limit}) UNION ALL ({future} LIMIT 1)) AS r
                 ORDER BY r.ready_at, r.scope LIMIT {limit}"
            )
        };
        Ok(Self {
            pool,
            namespace,
            max_scope_key_bytes,
            load: point_queue_query(&table, &entries, &projection, &inbox_fits),
            load_if_changed: point_queue_query(
                &table,
                &entries,
                &conditional_projection,
                &changed_fits,
            ),
            load_batch: batch_query(
                &table,
                &entries,
                BatchProjection::Record,
                &stored_fits,
                &control_fits,
            ),
            load_inbox: point_queue_query(&table, &entries, &inbox_projection, &inbox_fits),
            load_inbox_completion: queue::completion_query(
                &table,
                &entries,
                &bounded_control,
                &completion_fits,
            ),
            load_inbox_head: queue::head_query(&table, &entries, &bounded_control, &claim_fits),
            load_inboxes: batch_query(
                &table,
                &entries,
                BatchProjection::Inbox,
                &stored_fits,
                &control_fits,
            ),
            load_retired_inbox: point_queue_query(
                &table,
                &entries,
                &format!(
                    "r.cas_version, {bounded_control},
                     CASE WHEN {retired_inbox_projection} THEN r.inbox_meta END,
                     r.ready_at, {bounded_handoff}, queue.sequences, queue.payloads"
                ),
                &retired_inbox_projection,
            ),
            load_control: point_query(&table, &format!("r.cas_version, {bounded_control}")),
            load_handoff: point_query(
                &table,
                &format!("r.cas_version, {bounded_control}, {bounded_handoff}, r.ready_at"),
            ),
            load_handoff_destination: point_queue_query(
                &table,
                &entries,
                &format!(
                    "r.cas_version, {bounded_control}, {bounded_handoff}, r.ready_at,
                     CASE WHEN {destination_bodies_fit} THEN r.state END,
                     CASE WHEN {destination_inbox_fits} THEN r.inbox_meta END,
                     queue.sequences, queue.payloads"
                ),
                &destination_inbox_fits,
            ),
            load_state: point_query(
                &table,
                &format!("r.cas_version, {bounded_control}, {bounded_state}, r.ready_at"),
            ),
            load_states: batch_query(
                &table,
                &entries,
                BatchProjection::State,
                &stored_fits,
                &control_fits,
            ),
            load_cas_probe: point_query(
                &table,
                &format!(
                    "r.cas_version, {bounded_control}, {stored_fits}, r.ready_at,
                     CASE WHEN $3::pg_catalog.bytea IS NOT NULL
                               AND r.cas_version OPERATOR(pg_catalog.=) $4 AND {stored_fits}
                          THEN r.handoff OPERATOR(pg_catalog.=) $3 ELSE true END"
                ),
            ),
            load_insert_probe: point_query(&table, "true"),
            queue: QueueQueries::new(
                &table,
                &primary_key,
                &entries,
                &bounded_control,
                &stored_fits,
            ),
            update_render_lease: CasUpdate {
                // Keep the successful release a single indexed UPDATE. On a
                // miss, inspect only different control bytes at the expected
                // version in the statement snapshot. A concurrent winner can
                // leave the old, known-good control visible to this read.
                unguarded: Some(Arc::new(format!(
                    "WITH written AS (
                         UPDATE {table} AS r SET cas_version = $3, control = $4
                         WHERE {POINT_KEY} AND r.cas_version OPERATOR(pg_catalog.=) $5
                           AND r.control OPERATOR(pg_catalog.=) $6
                         RETURNING true
                     )
                     SELECT true, NULL::pg_catalog.bytea FROM written
                     UNION ALL
                     SELECT false, {bounded_control} FROM {table} AS r
                     WHERE NOT EXISTS (SELECT 1 FROM written)
                       AND {POINT_KEY} AND r.cas_version OPERATOR(pg_catalog.=) $5
                       AND r.control OPERATOR(pg_catalog.<>) $6"
                ))),
                ..projected_update_query(
                    &table,
                    &bounded_control,
                    "true",
                    "true",
                    UpdateChecks::Control,
                    "",
                    7,
                )
            },
            update_inbox_lease: projected_update_query(
                &table,
                &bounded_control,
                &stored_fits,
                "true",
                UpdateChecks::Ready(8),
                ", ready_at = $7",
                9,
            ),
            update_state: projected_update_query(
                &table,
                &bounded_control,
                &stored_fits,
                &body_fits("$7::pg_catalog.bytea", "r.inbox_meta", "r.handoff"),
                UpdateChecks::Control,
                ", state = $7",
                8,
            ),
            update_handoff: projected_update_query(
                &table,
                &bounded_control,
                &stored_fits,
                &body_fits("r.state", "r.inbox_meta", "$7::pg_catalog.bytea"),
                UpdateChecks::HandoffSnapshot {
                    ready: 9,
                    handoff: 12,
                },
                ", handoff = $7, ready_at = $8",
                10,
            ),
            install_handoff: projected_update_query(
                &table,
                &bounded_control,
                &stored_fits,
                &body_fits(
                    "$7::pg_catalog.bytea",
                    "r.inbox_meta",
                    "$8::pg_catalog.bytea",
                ),
                UpdateChecks::HandoffSnapshot {
                    ready: 10,
                    handoff: 13,
                },
                ", state = $7, handoff = $8, ready_at = $9",
                11,
            ),
            scan: Arc::new(format!(
                "SELECT {bounded_scope} FROM {table} AS r
                 WHERE r.namespace OPERATOR(pg_catalog.=) $1 ORDER BY r.scope LIMIT $2"
            )),
            scan_after: Arc::new(format!(
                "SELECT {bounded_scope} FROM {table} AS r
                 WHERE r.namespace OPERATOR(pg_catalog.=) $1 AND r.scope OPERATOR(pg_catalog.>) $2
                 ORDER BY r.scope LIMIT $3"
            )),
            scan_ready: Arc::new(ready_query("", "$3")),
            scan_ready_after: Arc::new(ready_query(&ready_resume(3, 4), "$5")),
            scan_ready_from_deadline: Arc::new(ready_query(&ready_from_deadline(3), "$4")),
            scan_ready_first: Arc::new(ready_first("")),
            scan_ready_first_after: Arc::new(ready_first(&ready_resume(2, 3))),
            scan_ready_first_from_deadline: Arc::new(ready_first(&ready_from_deadline(2))),
        })
    }

    async fn initialize(
        connection: &mut PgConnection,
        namespace: &str,
        bounded_control: &str,
        stored_fits: &str,
    ) -> Result<(String, String, String, usize), StoreError> {
        // A fresh statement snapshot after taking the advisory lock lets two
        // stores safely open the same previously empty schema concurrently.
        let mut transaction = connection
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await
            .map_err(db_error)?;
        let (schema_oid, schema, utf8, block_size): (i32, String, bool, i32) = sqlx::query_as(
            "SELECT oid::pg_catalog.int4, pg_catalog.quote_ident(nspname),
                    (pg_catalog.current_setting('server_encoding') OPERATOR(pg_catalog.=) 'UTF8'
                     AND pg_catalog.current_setting('client_encoding') OPERATOR(pg_catalog.=) 'UTF8'),
                    pg_catalog.current_setting('block_size')::pg_catalog.int4
             FROM pg_catalog.pg_namespace
             WHERE nspname OPERATOR(pg_catalog.=) pg_catalog.current_schema()
               AND oid OPERATOR(pg_catalog.<>) pg_catalog.pg_my_temp_schema()
               AND NOT pg_catalog.pg_is_other_temp_schema(oid)",
        )
        .fetch_optional(&mut *transaction)
        .await
        .map_err(db_error)?
        .ok_or_else(|| {
            StoreError::Invalid("PostgreSQL requires a current non-temporary schema".into())
        })?;
        if !utf8 {
            return Err(StoreError::Invalid(
                "PostgreSQL store requires UTF-8 server and client encodings".into(),
            ));
        }
        let max_scope_key_bytes = scope_key_budget(block_size, namespace)?;
        // Listing pg_temp explicitly prevents its types from shadowing
        // pg_catalog in schema checks and DDL. This setting is transaction-local.
        sqlx::query(
            "SELECT pg_catalog.pg_advisory_xact_lock($1, $2),
                    pg_catalog.set_config('search_path', 'pg_catalog, pg_temp', true)",
        )
        .bind(0x5549_4752_i32) // UIGR, with the schema OID as the second key.
        .bind(schema_oid)
        .execute(&mut *transaction)
        .await
        .map_err(db_error)?;
        let queue_layout = queue::layout_query();
        let (unexpected_table, layout, primary_key, ready_index, queue_layout) =
            sqlx::query_as::<_, (bool, Option<bool>, Option<String>, Option<bool>, Option<bool>)>(
                AssertSqlSafe(format!(
                    r#"SELECT prefixed.present, layout.compatible, layout.primary_key, layout.ready_index,
                              ({queue_layout})
                   FROM (
                       SELECT EXISTS (
                           SELECT 1 FROM pg_catalog.pg_class
                           WHERE relnamespace = $1::integer::oid
                             AND relkind IN ('r', 'p')
                             AND pg_catalog.starts_with(relname::text, 'uigram_records')
                             AND relname NOT IN ('uigram_records', 'uigram_records_queue')
                       ) AS present
                   ) AS prefixed
                   LEFT JOIN (
                       SELECT c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relrowsecurity
                              AND NOT EXISTS (
                                  SELECT 1 FROM pg_catalog.pg_inherits
                                  WHERE inhrelid = c.oid OR inhparent = c.oid
                              )
                              AND NOT EXISTS (
                                  SELECT 1 FROM pg_catalog.pg_trigger
                                  WHERE tgrelid = c.oid AND (NOT tgisinternal OR tgenabled NOT IN ('O', 'A'))
                              )
                              AND NOT EXISTS (
                                  SELECT 1 FROM pg_catalog.pg_rewrite WHERE ev_class = c.oid
                              )
                              AND (
                                  SELECT count(*) = 9 AND count(*) FILTER (
                                      WHERE a.attnotnull = (a.attname <> 'ready_at')
                                        AND a.attgenerated = '' AND a.attidentity = ''
                                        AND CASE
                                          WHEN a.attname IN ('namespace', 'scope')
                                            THEN a.atttypid = 'pg_catalog.text'::regtype
                                             AND a.attcollation = 'pg_catalog."C"'::regcollation
                                          WHEN a.attname IN ('cas_version', 'ready_at', 'queue_bytes')
                                            THEN a.atttypid = 'pg_catalog.int8'::regtype
                                          WHEN a.attname IN ('control', 'state', 'inbox_meta', 'handoff')
                                            THEN a.atttypid = 'pg_catalog.bytea'::regtype
                                          ELSE false
                                        END
                                  ) = 9
                                  FROM pg_catalog.pg_attribute AS a
                                  WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                              ) AS compatible,
                              (
                                  SELECT pg_catalog.quote_ident(p.conname)
                                  FROM pg_catalog.pg_index AS i
                                  JOIN pg_catalog.pg_constraint AS p
                                      ON p.conrelid = c.oid AND p.conindid = i.indexrelid
                                     AND p.contype = 'p' AND NOT p.condeferrable
                                  JOIN pg_catalog.pg_attribute AS n
                                      ON n.attrelid = c.oid AND n.attname = 'namespace'
                                  JOIN pg_catalog.pg_attribute AS s
                                      ON s.attrelid = c.oid AND s.attname = 'scope'
                                  WHERE i.indrelid = c.oid AND i.indisprimary AND i.indisvalid
                                    AND i.indisready AND i.indimmediate AND i.indnatts = 2
                                    AND i.indkey[0] = n.attnum AND i.indkey[1] = s.attnum
                                    AND i.indcollation[0] = n.attcollation
                                    AND i.indcollation[1] = s.attcollation
                              ) AS primary_key,
                              EXISTS (
                                  SELECT 1 FROM pg_catalog.pg_index AS i
                                  JOIN pg_catalog.pg_class AS idx ON idx.oid = i.indexrelid
                                  JOIN pg_catalog.pg_am AS am ON am.oid = idx.relam
                                  JOIN pg_catalog.pg_attribute AS n
                                      ON n.attrelid = c.oid AND n.attname = 'namespace'
                                  JOIN pg_catalog.pg_attribute AS t
                                      ON t.attrelid = c.oid AND t.attname = 'ready_at'
                                  JOIN pg_catalog.pg_attribute AS s
                                      ON s.attrelid = c.oid AND s.attname = 'scope'
                                  JOIN pg_catalog.pg_opclass AS text_ops ON text_ops.oid = i.indclass[0]
                                  JOIN pg_catalog.pg_opclass AS time_ops ON time_ops.oid = i.indclass[1]
                                  WHERE i.indrelid = c.oid AND i.indisvalid AND i.indisready
                                    AND am.amname = 'btree' AND i.indnatts = 3
                                    AND i.indkey[0] = n.attnum AND i.indkey[1] = t.attnum
                                    AND i.indkey[2] = s.attnum
                                    AND i.indcollation[0] = n.attcollation
                                    AND i.indcollation[2] = s.attcollation
                                    AND i.indoption[0] = 0 AND i.indoption[1] = 0
                                    AND i.indoption[2] = 0 AND i.indclass[2] = text_ops.oid
                                    AND text_ops.opcnamespace = 'pg_catalog'::regnamespace
                                    AND text_ops.opcname = 'text_ops'
                                    AND time_ops.opcnamespace = 'pg_catalog'::regnamespace
                                    AND time_ops.opcname = 'int8_ops'
                                    AND pg_catalog.pg_get_expr(i.indpred, i.indrelid) = '(ready_at IS NOT NULL)'
                              ) AS ready_index
                       FROM pg_catalog.pg_class AS c
                       WHERE c.relnamespace = $1::integer::oid AND c.relname = 'uigram_records'
                   ) AS layout ON true"#
                )),
            )
            .bind(schema_oid)
            .fetch_one(&mut *transaction)
            .await
            .map_err(db_error)?;
        if unexpected_table {
            return Err(StoreError::Corrupt(
                "unexpected Uigram record table in current PostgreSQL schema".into(),
            ));
        }
        // Interpolate only server-quoted identifiers; all record data is bound.
        let table = format!("{schema}.uigram_records");
        let entries = format!("{schema}.uigram_records_queue");
        let primary_key = match (layout, primary_key, ready_index, queue_layout) {
            (None, None, None, None) => {
                sqlx::query(AssertSqlSafe(format!(
                    r#"CREATE TABLE {table} (
                        namespace pg_catalog.text COLLATE pg_catalog."C" NOT NULL,
                        scope pg_catalog.text COLLATE pg_catalog."C" NOT NULL,
                        cas_version pg_catalog.int8 NOT NULL,
                        control pg_catalog.bytea NOT NULL,
                        state pg_catalog.bytea NOT NULL,
                        inbox_meta pg_catalog.bytea NOT NULL,
                        queue_bytes pg_catalog.int8 NOT NULL,
                        handoff pg_catalog.bytea NOT NULL,
                        ready_at pg_catalog.int8,
                        PRIMARY KEY (namespace, scope)
                    )"#
                )))
                .execute(&mut *transaction)
                .await
                .map_err(db_error)?;
                sqlx::query(AssertSqlSafe(format!(
                    "CREATE INDEX ON {table} USING btree
                     (namespace pg_catalog.text_ops, ready_at pg_catalog.int8_ops, scope pg_catalog.text_ops)
                     WHERE ready_at IS NOT NULL"
                )))
                .execute(&mut *transaction)
                .await
                .map_err(db_error)?;
                queue::create(&mut transaction, &entries, &table).await?;
                // PostgreSQL chooses the index name, which need not be the
                // usual one if another relation already has that name.
                sqlx::query_scalar(
                    "SELECT pg_catalog.quote_ident(conname)
                     FROM pg_catalog.pg_constraint
                     WHERE conrelid = $1::pg_catalog.regclass AND contype = 'p'",
                )
                .bind(&table)
                .fetch_one(&mut *transaction)
                .await
                .map_err(db_error)?
            }
            (Some(true), Some(primary_key), Some(true), Some(true)) => primary_key,
            _ => {
                return Err(StoreError::Corrupt(
                    "incompatible Uigram record table in PostgreSQL schema".into(),
                ));
            }
        };
        transaction.commit().await.map_err(db_error)?;
        // Schema creation and layout checks are serialized, but the scoped
        // sample uses a fresh snapshot without holding the schema lock.
        if layout.is_some() {
            let bounded_scope = bounded_scope_key(max_scope_key_bytes);
            let sample = sqlx::query(AssertSqlSafe(format!(
                "SELECT r.cas_version, {bounded_control}, r.ready_at, {bounded_scope}, {stored_fits}
                 FROM {table} AS r
                 WHERE r.namespace OPERATOR(pg_catalog.=) $1 ORDER BY r.scope LIMIT 1"
            )))
            .bind(namespace)
            .fetch_optional(connection)
            .await
            .map_err(db_error)?;
            if let Some(row) = sample {
                let key = read_scope_key(&row, 3)?.as_str()?;
                validate_stored_scope_key(key)?;
                let control = decode_control_row(key, &row)?;
                control.check_ready_at(row_ready_at(&row, 2)?)?;
                if !row.try_get::<bool, _>(4).map_err(row_error)? {
                    return Err(stored_length_error());
                }
            }
        }
        Ok((table, entries, primary_key, max_scope_key_bytes))
    }
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    fn bind_value_budget(&self, used: usize) -> Result<usize, StoreError> {
        (MAX_BIND_VALUE_BYTES - self.namespace.len())
            .checked_sub(used)
            .ok_or(StoreError::RecordCapacity)
    }

    fn request_budget(&self, outer: Option<StorageBudget>) -> Result<StorageBudget, StoreError> {
        Ok(
            StorageBudget::new(self.pool.options().get_acquire_timeout(), REQUEST_TIMEOUT)?
                .limit(outer),
        )
    }

    async fn request<T, F: Future<Output = Result<T, StoreError>>>(
        &self,
        work: impl FnOnce(PgRequest) -> F,
    ) -> Result<T, StoreError> {
        PgRequest::run(&self.pool, self.request_budget(None)?, work).await
    }

    async fn fetch_optional(
        &self,
        query: Query<'_, Postgres, PgArguments>,
    ) -> Result<Option<PgRow>, StoreError> {
        self.request(|mut request| async move {
            let result = query.fetch_optional(request.start()?).await;
            request.settle(result).map_err(db_error)
        })
        .await
    }

    async fn for_each_row(
        &self,
        query: Query<'_, Postgres, PgArguments>,
        mut push: impl FnMut(PgRow) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        self.request(|mut request| async move {
            let mut rows = query.fetch(request.start()?);
            let result = loop {
                match rows.try_next().await {
                    Ok(Some(row)) => push(row)?,
                    Ok(None) => break Ok(()),
                    Err(error) => break Err(error),
                }
            };
            drop(rows);
            request.settle(result).map_err(db_error)
        })
        .await
    }

    async fn load_point(
        &self,
        key: &str,
        statement: &Arc<String>,
    ) -> Result<Option<PgRow>, StoreError> {
        self.fetch_optional(
            sqlx::query(AssertSqlSafe(Arc::clone(statement)))
                .bind(&self.namespace)
                .bind(key),
        )
        .await
    }

    async fn load_key(&self, key: &str, scope: &Scope) -> Result<Option<Record>, StoreError> {
        self.load_point(key, &self.load)
            .await?
            .map(|row| {
                let control =
                    decode_indexed_control(key, &row, row.try_get(0).map_err(row_error)?, 7)?;
                decode_record_parts(&row, control, key, scope)
            })
            .transpose()
    }

    async fn execute_cas_update(
        &self,
        update: &CasUpdate,
        key: &str,
        expectation: (RecordControl, Option<&Metadata>),
        next: RecordControl,
        guards: WriteGuards,
        bind_payload: impl Fn(&mut PgArguments, &Cell<usize>) -> Result<(), StoreError> + Send,
    ) -> Result<bool, StoreError> {
        let (expected, prior_handoff) = expectation;
        let bind_budget = self.bind_value_budget(key.len())?;
        let prior_prefix = if prior_handoff.is_some() {
            size_of::<i32>()
        } else {
            0
        };
        let limit = bind_budget
            .checked_sub(2 * CONTROL_BYTES + prior_prefix)
            .ok_or(StoreError::RecordCapacity)?;
        let next_version = encode_u64(next.version);
        let expected_version = encode_u64(expected.version);
        let next_control: [u8; CONTROL_BYTES] = next.encode(key);
        let expected_control: [u8; CONTROL_BYTES] = expected.encode(key);

        let direct = update.unguarded.as_ref().filter(|_| !guards.is_guarded());
        self.request(|mut request| async move {
            let budget = request.budget;
            let mut retried = false;
            let row = loop {
                let mut args = PgArguments::default();
                args.add(&self.namespace).map_err(bind_error)?;
                args.add(key).map_err(bind_error)?;
                args.add(next_version).map_err(bind_error)?;
                args.add(next_control.as_slice()).map_err(bind_error)?;
                args.add(expected_version).map_err(bind_error)?;
                args.add(expected_control.as_slice()).map_err(bind_error)?;
                if let Some(statement) = direct {
                    let result = sqlx::query_with(AssertSqlSafe(Arc::clone(statement)), args)
                        .fetch_optional(request.start()?)
                        .await;
                    match request.settle(result) {
                        Ok(Some(row)) => {
                            if row.try_get::<bool, _>(0).map_err(row_error)? {
                                return Ok(true);
                            }
                            decode_control(
                                key,
                                expected_version,
                                row.try_get(1).map_err(row_error)?,
                            )?;
                            return Ok(false);
                        }
                        Ok(None) => return Ok(false),
                        Err(error) if retry_aborted(&error, retried, budget) => {
                            retried = true;
                            continue;
                        }
                        Err(error) => return Err(write_error(error)),
                    }
                }
                let remaining = Cell::new(limit);
                let bound = bind_payload(&mut args, &remaining)
                    .and_then(|()| guards.bind(&mut args))
                    .and_then(|()| match prior_handoff {
                        Some(prior) => bind_part(&mut args, key, Part::Handoff, prior, &remaining),
                        None => Ok(()),
                    });
                if let Err(error) = bound {
                    if error != StoreError::RecordCapacity {
                        return Err(error);
                    }
                    drop(args);
                    // The failed bind has not dispatched any write. Probe with
                    // the same checkout, including when the pool has one slot.
                    let mut probe = PgArguments::default();
                    probe.add(&self.namespace).map_err(bind_error)?;
                    probe.add(key).map_err(bind_error)?;
                    if let Some(prior) = prior_handoff {
                        // A valid stored handoff fits by itself in the record
                        // budget. A larger expected frame cannot match.
                        let remaining = Cell::new(bind_budget - CONTROL_BYTES);
                        match bind_part(&mut probe, key, Part::Handoff, prior, &remaining) {
                            Ok(()) => {}
                            Err(StoreError::RecordCapacity) => {
                                probe.add(&[] as &[u8]).map_err(bind_error)?;
                            }
                            Err(error) => return Err(error),
                        }
                    } else {
                        probe.add(None::<&[u8]>).map_err(bind_error)?;
                    }
                    probe.add(expected_version).map_err(bind_error)?;
                    let result =
                        sqlx::query_with(AssertSqlSafe(Arc::clone(&self.load_cas_probe)), probe)
                            .fetch_optional(request.start()?)
                            .await;
                    let current = request.settle(result).map_err(db_error)?;
                    let Some(row) = current else {
                        return Ok(false);
                    };
                    let stored_version = row.try_get(0).map_err(row_error)?;
                    // As in the UPDATE predicate, a different version is a miss
                    // regardless of the bounded control projection.
                    if stored_version != expected_version {
                        return Ok(false);
                    }
                    let bytes = row.try_get(1).map_err(row_error)?;
                    let current = decode_control(key, stored_version, bytes)?;
                    if !row.try_get::<bool, _>(2).map_err(row_error)? {
                        return Err(stored_length_error());
                    }
                    current.check_ready_at(row_ready_at(&row, 3)?)?;
                    if current != expected {
                        return Ok(false);
                    }
                    if !row.try_get::<bool, _>(4).map_err(row_error)? {
                        return Err(handoff_snapshot_error());
                    }
                    return Err(error);
                }
                let query = sqlx::query_with(AssertSqlSafe(Arc::clone(&update.projected)), args);
                let result = query.fetch_optional(request.start()?).await;
                match request.settle(result) {
                    Ok(row) => break row,
                    Err(error) if retry_aborted(&error, retried, budget) => retried = true,
                    Err(error) => return Err(write_error(error)),
                }
            };
            let Some(row) = row else {
                return Ok(false);
            };
            if row.try_get::<bool, _>(4).map_err(row_error)? {
                return Ok(true);
            }
            if !row.try_get::<bool, _>(1).map_err(row_error)? {
                return Err(stored_length_error());
            }
            let control: &[u8] = row.try_get(0).map_err(row_error)?;
            if control != expected_control.as_slice() {
                // A valid but different control is a miss; corrupt stored
                // control must not be mistaken for contention.
                let current = decode_control(key, expected_version, control)?;
                if update.checks_ready {
                    current.check_ready_at(row_ready_at(&row, 6)?)?;
                }
                return Ok(false);
            }
            if !row.try_get::<bool, _>(3).map_err(row_error)? {
                return Err(ready_at_error());
            }
            let handoff_matches = row.try_get::<bool, _>(7).map_err(row_error)?;
            if update.checks_handoff_snapshot && !handoff_matches {
                return Err(handoff_snapshot_error());
            }
            if !row.try_get::<bool, _>(2).map_err(row_error)? {
                return Err(StoreError::RecordCapacity);
            }
            if !handoff_matches {
                return Err(handoff_replacement_error());
            }
            Err(guards.rejection(
                &row,
                5,
                "PostgreSQL projected CAS did not update its locked record",
            ))
        })
        .await
    }

    async fn load_rows<T: Clone>(
        &self,
        scopes: &[Scope],
        statement: &Arc<String>,
        ready_column: usize,
        decode: impl Fn(&PgRow, RecordControl, &str, &Scope) -> Result<T, StoreError>,
    ) -> Result<Vec<Option<T>>, StoreError> {
        let budget = self.bind_value_budget(0)?;
        let keys = BatchKeys::with_limit(scopes, self.max_scope_key_bytes, budget)?;
        let BatchArguments {
            encoded,
            weights,
            mut slots,
        } = batch_bind_arguments(&keys, budget)?;
        let slots = &mut slots[..keys.count];
        let query = sqlx::query(AssertSqlSafe(Arc::clone(statement)))
            .bind(&self.namespace)
            .bind(&encoded[..keys.count])
            .bind(&weights[..keys.count]);
        let mut records = None;
        let mut within_budget = None;
        // Associate rows by ordinality instead of making the server sort rows
        // that include payloads. Every requested slot must reply once.
        self.for_each_row(query, |row| {
            let ordinal: i64 = row.try_get(ready_column + 1).map_err(row_error)?;
            let ordinal = ordinal
                .checked_sub(1)
                .and_then(|ordinal| usize::try_from(ordinal).ok())
                .ok_or_else(batch_shape_error)?;
            let index = slots
                .get_mut(ordinal)
                .and_then(Option::take)
                .ok_or_else(batch_shape_error)?;
            let batch_fits: bool = row.try_get(ready_column + 2).map_err(row_error)?;
            if within_budget
                .replace(batch_fits)
                .is_some_and(|previous| previous != batch_fits)
            {
                return Err(batch_shape_error());
            }
            let stored_fits: Option<bool> = row.try_get(ready_column + 3).map_err(row_error)?;
            let key = encoded[ordinal];
            let control =
                if let Some(version) = row.try_get::<Option<i64>, _>(0).map_err(row_error)? {
                    if stored_fits != Some(true) {
                        return Err(stored_length_error());
                    }
                    Some(decode_indexed_control(key, &row, version, ready_column)?)
                } else {
                    if stored_fits.is_some()
                        || row
                            .try_get::<Option<&[u8]>, _>(1)
                            .map_err(row_error)?
                            .is_some()
                        || row_ready_at(&row, ready_column)?.is_some()
                    {
                        return Err(batch_shape_error());
                    }
                    None
                };
            if let Some(control) = control.filter(|_| batch_fits) {
                let record = decode(&row, control, key, &scopes[index])?;
                records.get_or_insert_with(|| keys.empty_records())[index] = Some(record);
            } else {
                for column in 2..ready_column {
                    if !row.try_get_raw(column).map_err(row_error)?.is_null() {
                        return Err(batch_shape_error());
                    }
                }
            }
            Ok(())
        })
        .await?;
        if slots.iter().any(Option::is_some) {
            return Err(batch_shape_error());
        }
        if within_budget == Some(false) {
            return Err(StoreError::BatchCapacity);
        }
        Ok(keys.finish(records.unwrap_or_else(|| keys.empty_records())))
    }
}

#[async_trait]
impl Store for PostgresStore {
    async fn load(&self, scope: &Scope) -> Result<Option<Record>, StoreError> {
        self.load_key(
            &super::key_with_limit(scope, self.max_scope_key_bytes)?,
            scope,
        )
        .await
    }

    async fn load_if_changed(
        &self,
        scope: &Scope,
        known: Option<u64>,
    ) -> Result<RecordUpdate, StoreError> {
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        let query = sqlx::query(AssertSqlSafe(Arc::clone(&self.load_if_changed)))
            .bind(&self.namespace)
            .bind(&key)
            .bind(known.map(encode_u64));
        let Some(row) = self.fetch_optional(query).await? else {
            return Ok(if known.is_none() {
                RecordUpdate::Unchanged
            } else {
                RecordUpdate::Changed(None)
            });
        };
        let control = decode_control_row(&key, &row)?;
        Ok(if Some(control.version) == known {
            RecordUpdate::Unchanged
        } else {
            control.check_ready_at(row_ready_at(&row, 7)?)?;
            RecordUpdate::Changed(Some(decode_record_parts(&row, control, &key, scope)?))
        })
    }

    async fn load_batch(&self, scopes: &[Scope]) -> Result<Vec<Option<Record>>, StoreError> {
        if let [scope] = scopes {
            return Ok(vec![self.load(scope).await?]);
        }
        self.load_rows(scopes, &self.load_batch, 7, decode_record_parts)
            .await
    }

    async fn load_inboxes(&self, scopes: &[Scope]) -> Result<Vec<Option<InboxRow>>, StoreError> {
        if let [scope] = scopes {
            let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
            let inbox = self
                .load_point(&key, &self.load_inbox)
                .await?
                .map(|row| {
                    let control =
                        decode_indexed_control(&key, &row, row.try_get(0).map_err(row_error)?, 5)?;
                    decode_inbox_row(&row, control, &key, scope)
                })
                .transpose()?;
            return Ok(vec![inbox]);
        }
        self.load_rows(scopes, &self.load_inboxes, 5, decode_inbox_row)
            .await
    }

    async fn load_inbox_head(
        &self,
        scope: &Scope,
        now_ms: u64,
        max_attempts: Option<u32>,
        budget: StorageBudget,
    ) -> Result<Option<InboxHeadRow>, StoreError> {
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        let budget = self.request_budget(Some(budget))?;
        budget.check()?;
        let cutoff = now_ms.to_be_bytes();
        let query = sqlx::query(AssertSqlSafe(Arc::clone(&self.load_inbox_head)))
            .bind(&self.namespace)
            .bind(&key)
            .bind(cutoff.as_slice())
            .bind(max_attempts.map(i64::from));
        let row = PgRequest::run(&self.pool, budget, |mut request| async move {
            let result = query.fetch_optional(request.start()?).await;
            request.settle(result).map_err(db_error)
        })
        .await?;
        budget.check()?;
        let Some(row) = row else {
            return Ok(None);
        };
        let control = decode_indexed_control(&key, &row, row.try_get(0).map_err(row_error)?, 3)?;
        if control.needs_claim_head(now_ms, max_attempts) {
            queue::decode_head(&row, &key, scope, control, budget).map(Some)
        } else if row
            .try_get::<Option<&[u8]>, _>(2)
            .map_err(row_error)?
            .is_none()
        {
            Ok(Some(InboxHeadRow {
                control,
                entry: None,
            }))
        } else {
            Err(stored_length_error())
        }
    }

    async fn load_retired_inbox(
        &self,
        scope: &Scope,
        handoff: OperationId,
    ) -> Result<(InboxRow, crate::lifecycle::handoff::Receipt), StoreError> {
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        let row = self
            .load_point(&key, &self.load_retired_inbox)
            .await?
            .ok_or(StoreError::Conflict)?;
        let control = decode_indexed_control(&key, &row, row.try_get(0).map_err(row_error)?, 3)?;
        let metadata = parts::decode(&key, Part::Handoff, row.try_get(4).map_err(row_error)?)?;
        control.restore_retired_inbox(scope, handoff, metadata, || {
            queue::decode_inbox(&row, &key, scope, control.inbox, 2, 5)
        })
    }

    async fn load_control(&self, scope: &Scope) -> Result<Option<RecordControl>, StoreError> {
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        self.load_point(&key, &self.load_control)
            .await?
            .map(|row| decode_control_row(&key, &row))
            .transpose()
    }

    async fn load_handoff(&self, scope: &Scope) -> Result<Option<HandoffRow>, StoreError> {
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        self.load_point(&key, &self.load_handoff)
            .await?
            .map(|row| {
                let control =
                    decode_indexed_control(&key, &row, row.try_get(0).map_err(row_error)?, 3)?;
                let metadata =
                    parts::decode(&key, Part::Handoff, row.try_get(2).map_err(row_error)?)?;
                control.restore_handoff(scope, metadata)
            })
            .transpose()
    }

    async fn load_handoff_destination(
        &self,
        scope: &Scope,
        revision: Option<u64>,
        additional_jobs: usize,
        now_ms: u64,
    ) -> Result<Option<HandoffDestinationRow>, StoreError> {
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        let revision_bytes = revision.map(u64::to_le_bytes);
        let cutoff_bytes = now_ms.to_be_bytes();
        // -1 requests state only; NULL cannot pass the capacity check.
        let job_limit = if additional_jobs == 0 {
            Some(-1)
        } else {
            handoff_job_limit(additional_jobs).map(i32::from)
        };
        let query = sqlx::query(AssertSqlSafe(Arc::clone(&self.load_handoff_destination)))
            .bind(&self.namespace)
            .bind(&key)
            .bind(revision_bytes.as_ref().map(|bytes| bytes.as_slice()))
            .bind(job_limit)
            .bind(cutoff_bytes.as_slice());
        let Some(row) = self.fetch_optional(query).await? else {
            return Ok(None);
        };
        let control = decode_indexed_control(&key, &row, row.try_get(0).map_err(row_error)?, 3)?;
        let handoff = parts::decode(&key, Part::Handoff, row.try_get(2).map_err(row_error)?)?;
        let handoff_row = control.restore_handoff(scope, handoff)?;
        let state: Option<&[u8]> = row.try_get(4).map_err(row_error)?;
        let inbox: Option<&[u8]> = row.try_get(5).map_err(row_error)?;
        let matches = control.handoff_destination_loads_bodies(revision, additional_jobs, now_ms);
        let bodies = match (matches, state, inbox) {
            (false, None, None) => None,
            (true, Some(state), inbox) if inbox.is_some() == (additional_jobs != 0) => {
                let state = control.restore_state(parts::decode(&key, Part::State, state)?)?;
                let inbox = inbox
                    .map(|_| {
                        let inbox = queue::decode_inbox(&row, &key, scope, control.inbox, 5, 6)?;
                        control.restore_inbox(inbox).map(|row| row.inbox)
                    })
                    .transpose()?;
                Some(HandoffDestinationBodies {
                    state: state.state,
                    inbox,
                })
            }
            _ => return Err(stored_length_error()),
        };
        Ok(Some(HandoffDestinationRow {
            row: handoff_row,
            bodies,
        }))
    }

    async fn load_state(&self, scope: &Scope) -> Result<Option<StateRow>, StoreError> {
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        self.load_point(&key, &self.load_state)
            .await?
            .map(|row| {
                let control =
                    decode_indexed_control(&key, &row, row.try_get(0).map_err(row_error)?, 3)?;
                decode_state_row(&row, control, &key, scope)
            })
            .transpose()
    }

    async fn load_states(&self, scopes: &[Scope]) -> Result<Vec<Option<StateRow>>, StoreError> {
        if let [scope] = scopes {
            return Ok(vec![self.load_state(scope).await?]);
        }
        self.load_rows(scopes, &self.load_states, 3, decode_state_row)
            .await
    }

    async fn compare_exchange_lease(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: RecordControl,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let mutation = super::validate_lease_cas(expected, next)?;
        let guards = WriteGuards::for_lease(mutation, expected, next, deadline);
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        match mutation {
            LeaseMutation::Inbox => {
                self.execute_cas_update(
                    &self.update_inbox_lease,
                    &key,
                    (expected, None),
                    next,
                    guards,
                    |args, _| {
                        args.add(next.ready_at_ms().map(encode_u64))
                            .map_err(bind_error)?;
                        args.add(expected.ready_at_ms().map(encode_u64))
                            .map_err(bind_error)
                    },
                )
                .await
            }
            LeaseMutation::Render => {
                self.execute_cas_update(
                    &self.update_render_lease,
                    &key,
                    (expected, None),
                    next,
                    guards,
                    |_, _| Ok(()),
                )
                .await
            }
        }
    }

    async fn compare_exchange_inbox(
        &self,
        scope: &Scope,
        expected: RecordControl,
        inbox: &Partition,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let control = validate_inbox_cas(scope, expected, inbox)?;
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        let guards = WriteGuards::for_inbox(expected.inbox, control.inbox, deadline);
        self.write_native_inbox(
            &key,
            Some(expected),
            control,
            guards,
            InboxWrite {
                inbox,
                state: None,
                handoff: HandoffWrite::Keep,
            },
        )
        .await
    }

    async fn compare_exchange_handoff(
        &self,
        scope: &Scope,
        expected: &HandoffRow,
        handoff: Metadata,
        deadline: Option<WriteDeadline>,
    ) -> Result<Option<RecordControl>, StoreError> {
        let next = validate_handoff_cas(scope, expected, &handoff)?;
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        self.execute_cas_update(
            &self.update_handoff,
            &key,
            (expected.control, Some(&expected.handoff)),
            next,
            WriteGuards::for_full(Some(expected.control), next, deadline),
            |args, limit| {
                bind_part(args, &key, Part::Handoff, &handoff, limit)?;
                args.add(next.ready_at_ms().map(encode_u64))
                    .map_err(bind_error)?;
                args.add(expected.control.ready_at_ms().map(encode_u64))
                    .map_err(bind_error)
            },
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
        let next = validate_handoff_install(scope, expected, &state, inbox.as_ref(), &handoff)?;
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        let guards = WriteGuards::for_full(Some(expected.control), next, deadline);
        if let Some(inbox) = &inbox {
            return self
                .write_native_inbox(
                    &key,
                    Some(expected.control),
                    next,
                    guards,
                    InboxWrite {
                        inbox,
                        state: Some(&state),
                        handoff: HandoffWrite::Install {
                            prior: &expected.handoff,
                            next: &handoff,
                        },
                    },
                )
                .await;
        }
        self.execute_cas_update(
            &self.install_handoff,
            &key,
            (expected.control, Some(&expected.handoff)),
            next,
            guards,
            |args, limit| {
                bind_part(args, &key, Part::State, &state, limit)?;
                bind_part(args, &key, Part::Handoff, &handoff, limit)?;
                args.add(next.ready_at_ms().map(encode_u64))
                    .map_err(bind_error)?;
                args.add(expected.control.ready_at_ms().map(encode_u64))
                    .map_err(bind_error)
            },
        )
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
        let control = validate_state_cas(scope, expected, next, inbox)?;
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        let guards = WriteGuards::for_state(expected, control, deadline);
        if let Some(inbox) = inbox {
            return self
                .write_native_inbox(
                    &key,
                    Some(expected),
                    control,
                    guards,
                    InboxWrite {
                        inbox,
                        state: Some(&next.state),
                        handoff: HandoffWrite::Keep,
                    },
                )
                .await;
        }
        self.execute_cas_update(
            &self.update_state,
            &key,
            (expected, None),
            control,
            guards,
            |args, limit| bind_part(args, &key, Part::State, &next.state, limit),
        )
        .await
    }

    async fn compare_exchange(
        &self,
        scope: &Scope,
        expected: Option<RecordControl>,
        next: &Record,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let key = super::key_with_limit(scope, self.max_scope_key_bytes)?;
        let control = next.validated_control(scope)?;
        validate_cas(expected, control)?;
        let guards = WriteGuards::for_full(expected, control, deadline);
        let handoff = if expected.is_some() {
            HandoffWrite::Retain(&next.handoff)
        } else {
            HandoffWrite::Insert(&next.handoff)
        };
        self.write_native_inbox(
            &key,
            expected,
            control,
            guards,
            InboxWrite {
                inbox: &next.inbox,
                state: Some(&next.state),
                handoff,
            },
        )
        .await
    }

    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Page, StoreError> {
        validate_page(limit)?;
        validate_scan_cursor(after, self.max_scope_key_bytes)?;
        // Keep the cursor predicate usable as a composite index bound even
        // when PostgreSQL reuses a generic prepared plan.
        let query = if let Some(after) = after {
            // PostgreSQL text cannot contain NUL. No stored key contains it,
            // so a strict bytewise comparison against the prefix is equivalent.
            let cursor = after.split_once('\0').map_or(after, |(prefix, _)| prefix);
            sqlx::query(AssertSqlSafe(Arc::clone(&self.scan_after)))
                .bind(&self.namespace)
                .bind(cursor)
                .bind(limit as i64)
        } else {
            sqlx::query(AssertSqlSafe(Arc::clone(&self.scan)))
                .bind(&self.namespace)
                .bind(limit as i64)
        };
        let mut page = PageBuilder::new(ScanBounds::new(after, limit), 0, |row: &PgRow| {
            read_scope_key(row, 0)
        });
        self.for_each_row(query, |row| page.push(row)).await?;
        Ok(page.finish())
    }

    async fn scan_ready(
        &self,
        after: Option<&ReadyCursor>,
        now_ms: u64,
        limit: usize,
    ) -> Result<ReadyPage, StoreError> {
        validate_page(limit)?;
        validate_scan_cursor(
            after.and_then(ReadyCursor::scope_key),
            self.max_scope_key_bytes,
        )?;
        let first_only = first_ready_row_only(after, now_ms, limit);
        let query = if let Some(after) = after {
            let at = encode_u64(after.at_ms);
            if let Some(key) = after.scope_key() {
                // As in the scope scan, a cursor containing NUL is ordered
                // against stored keys exactly like its prefix before NUL.
                let cursor = key.split_once('\0').map_or(key, |(prefix, _)| prefix);
                if first_only {
                    sqlx::query(AssertSqlSafe(Arc::clone(&self.scan_ready_first_after)))
                        .bind(&self.namespace)
                        .bind(at)
                        .bind(cursor)
                } else {
                    sqlx::query(AssertSqlSafe(Arc::clone(&self.scan_ready_after)))
                        .bind(&self.namespace)
                        .bind(encode_u64(now_ms))
                        .bind(at)
                        .bind(cursor)
                        .bind(limit as i64)
                }
            } else if first_only {
                sqlx::query(AssertSqlSafe(Arc::clone(
                    &self.scan_ready_first_from_deadline,
                )))
                .bind(&self.namespace)
                .bind(at)
            } else {
                sqlx::query(AssertSqlSafe(Arc::clone(&self.scan_ready_from_deadline)))
                    .bind(&self.namespace)
                    .bind(encode_u64(now_ms))
                    .bind(at)
                    .bind(limit as i64)
            }
        } else if first_only {
            sqlx::query(AssertSqlSafe(Arc::clone(&self.scan_ready_first))).bind(&self.namespace)
        } else {
            sqlx::query(AssertSqlSafe(Arc::clone(&self.scan_ready)))
                .bind(&self.namespace)
                .bind(encode_u64(now_ms))
                .bind(limit as i64)
        };
        let mut page = ReadyPageBuilder::new(after.cloned(), now_ms, limit, ready_key)?;
        self.for_each_row(query, |row| {
            page.push(row, |row, at_ms, key| {
                validate_ready_entry(
                    key,
                    row.try_get(2).map_err(row_error)?,
                    row.try_get(3).map_err(row_error)?,
                    at_ms,
                )
            })
        })
        .await?;
        Ok(page.finish())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Target;

    #[tokio::test]
    #[ignore = "requires a private PostgreSQL fixture in UIGRAM_POSTGRES_TEST_URL"]
    async fn native_queue_retains_rows_and_rolls_back_rejected_compound_effects() {
        use crate::event::{Envelope, Event, EventId};
        use crate::inbox::{DraftStop, Inbox};

        let url = std::env::var("UIGRAM_POSTGRES_TEST_URL").unwrap();
        let namespace = Uuid::new_v4().to_string();
        let store = Arc::new(PostgresStore::connect(&url, &namespace, 4).await.unwrap());
        let scope = Scope::private(BotId(1), UserId(9));
        let key = key(&scope).unwrap();
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let tuples = || async {
            sqlx::query_as::<_, (i64, String)>(
                "SELECT sequence, ctid::text FROM uigram_records_queue
                 WHERE namespace = $1 AND scope = $2 ORDER BY sequence",
            )
            .bind(&namespace)
            .bind(&key)
            .fetch_all(store.pool())
            .await
            .unwrap()
        };
        let start = (1 << 63) - 1;
        let mut seed = Record::default();
        seed.inbox.next_sequence = start;
        assert!(
            store
                .compare_exchange(&scope, None, &seed, None)
                .await
                .unwrap()
        );
        for id in ["head", "follower"] {
            inbox
                .ingest(Envelope {
                    id: EventId(id.into()),
                    scope: scope.clone(),
                    actor: None,
                    actor_language_code: None,
                    received_at_ms: 0,
                    event: Event::Internal {
                        name: id.into(),
                        payload: serde_json::Value::Null.into(),
                    },
                    message_metadata: None,
                    raw: None,
                })
                .await
                .unwrap();
        }
        let mut with_history = store.load(&scope).await.unwrap().unwrap();
        let expected = with_history.control();
        with_history.inbox.draft_stops = (1..=512)
            .map(|draft_id| DraftStop {
                draft_id,
                received_at_ms: 0,
            })
            .collect();
        let id = crate::scheduler::JobId("future".into());
        with_history.inbox.jobs.insert(
            id.clone(),
            crate::scheduler::Job::scheduled(&crate::scheduler::Schedule::once(
                id,
                "later".into(),
                serde_json::Value::String("j".repeat(32 * 1024)),
                u64::MAX,
            )),
        );
        assert!(
            store
                .compare_exchange_inbox(&scope, expected, &with_history.inbox, None)
                .await
                .unwrap()
        );
        let cutoff = u64::MAX.to_be_bytes();
        let row = store
            .fetch_optional(
                sqlx::query(AssertSqlSafe(Arc::clone(&store.load_inbox_head)))
                    .bind(&namespace)
                    .bind(&key)
                    .bind(cutoff.as_slice())
                    .bind(None::<i64>),
            )
            .await
            .unwrap()
            .unwrap();
        let core: &[u8] = row.try_get(2).unwrap();
        assert_eq!(core.len(), parts::INBOX_CORE_FIXED_BYTES);
        assert!(row.try_get::<i32, _>(8).unwrap() as usize > core.len() + 512 * 16 + 32 * 1024);
        let head = store
            .load_inbox_head(&scope, u64::MAX, None, test_claim_budget())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head.entry.unwrap().sequence, start);

        let snapshot = store.load(&scope).await.unwrap().unwrap();
        let check_manifest = || async {
            assert!(matches!(
                store
                    .compare_exchange_inbox(&scope, snapshot.control(), &snapshot.inbox, None)
                    .await,
                Err(StoreError::Corrupt(_)),
            ));
        };
        for delta in [1_i64, -1] {
            sqlx::query(
                "UPDATE uigram_records SET queue_bytes = queue_bytes + $3
                 WHERE namespace = $1 AND scope = $2",
            )
            .bind(&namespace)
            .bind(&key)
            .bind(delta)
            .execute(store.pool())
            .await
            .unwrap();
            if delta > 0 {
                assert!(matches!(
                    store.load(&scope).await,
                    Err(StoreError::Corrupt(_)),
                ));
                assert!(matches!(
                    store
                        .load_inbox_head(&scope, u64::MAX, None, test_claim_budget())
                        .await,
                    Err(StoreError::Corrupt(_))
                ));
                check_manifest().await;
            }
        }
        // Same size and digest prefix: only body checksum verification can
        // detect this. Restore it before exercising normal queue writes.
        for damaged in [true, false] {
            sqlx::query(
                "UPDATE uigram_records_queue SET payload = set_byte(payload, $4, get_byte(payload, $4) # 1)
                 WHERE namespace = $1 AND scope = $2 AND sequence = $3",
            )
            .bind(&namespace)
            .bind(&key)
            .bind(encode_u64(start))
            .bind(DIGEST_LEN as i32)
            .execute(store.pool())
            .await
            .unwrap();
            if damaged {
                assert!(matches!(
                    store.load(&scope).await,
                    Err(StoreError::Corrupt(_)),
                ));
            }
        }
        // A wrong first sequence must fail a manifest-only write even when
        // both the byte accounting and digest sizes still match.
        for (from, to) in [(start, start + 2), (start + 2, start)] {
            sqlx::query(
                "UPDATE uigram_records_queue SET sequence = $4
                 WHERE namespace = $1 AND scope = $2 AND sequence = $3",
            )
            .bind(&namespace)
            .bind(&key)
            .bind(encode_u64(from))
            .bind(encode_u64(to))
            .execute(store.pool())
            .await
            .unwrap();
            if from == start {
                check_manifest().await;
            }
        }

        let before = tuples().await;
        assert_eq!(
            before
                .iter()
                .map(|row| decode_u64(row.0))
                .collect::<Vec<_>>(),
            [start, start + 1],
        );
        let claimed = inbox
            .claim(&scope, Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(tuples().await, before);
        inbox.complete(&claimed).await.unwrap();
        assert_eq!(tuples().await, before[1..]);

        let mut record = store.load(&scope).await.unwrap().unwrap();
        let control = record.control();
        let mut state = StateRow {
            control,
            state: record.state,
        };
        state.control.version += 1;
        state.control.state_revision += 1;
        state
            .state
            .data
            .insert("checkpoint".into(), "changed".into());
        record.inbox.queue.clear();
        let expired = WriteDeadline {
            expires_at_ms: 0,
            local: Instant::now(),
            expiry: WriteExpiry::Proposal,
            lease_bound: false,
        };
        assert_eq!(
            store
                .compare_exchange_state(&scope, control, &state, Some(&record.inbox), Some(expired))
                .await,
            Err(StoreError::ProposalExpired),
        );
        assert_eq!(tuples().await, before[1..]);
        assert_eq!(
            store.load_state(&scope).await.unwrap().unwrap().control,
            control,
        );

        assert!(
            store
                .compare_exchange_state(&scope, control, &state, Some(&record.inbox), None)
                .await
                .unwrap()
        );
        assert!(tuples().await.is_empty());
        let committed = store.load(&scope).await.unwrap().unwrap();
        assert_eq!(
            committed.state.get::<&str>("checkpoint").unwrap(),
            Some("changed"),
        );
        assert!(committed.inbox.queue.is_empty());

        sqlx::query(
            "UPDATE uigram_records SET queue_bytes = $3 WHERE namespace = $1 AND scope = $2",
        )
        .bind(&namespace)
        .bind(&key)
        .bind(i64::MAX)
        .execute(store.pool())
        .await
        .unwrap();
        assert!(matches!(
            store.load_batch(&[scope.clone(), scope.clone()]).await,
            Err(StoreError::Corrupt(_)),
        ));
        assert!(matches!(
            store
                .compare_exchange_inbox(&scope, committed.control(), &committed.inbox, None)
                .await,
            Err(StoreError::Corrupt(_)),
        ));
        assert_eq!(
            store
                .compare_exchange_inbox(&scope, control, &record.inbox, None)
                .await,
            Ok(false),
        );
    }

    #[tokio::test]
    #[ignore = "requires a private PostgreSQL fixture in UIGRAM_POSTGRES_TEST_URL"]
    async fn native_completion_transfers_two_entries_and_rejects_damaged_tail() {
        use crate::event::{Envelope, Event, EventId};
        use crate::inbox::Inbox;
        use crate::scheduler::{Job, JobId, Schedule};

        let url = std::env::var("UIGRAM_POSTGRES_TEST_URL").unwrap();
        let namespace = Uuid::new_v4().to_string();
        const CONNECTIONS: u32 = 4;
        let store = Arc::new(
            PostgresStore::connect(&url, &namespace, CONNECTIONS)
                .await
                .unwrap(),
        );
        let mut scope = Scope::private(BotId(1), UserId(9));
        scope.viewport = "münchen:日本".into();
        let key = key(&scope).unwrap();
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        // Exercise SQL's inverse sort transform on both sides of the sign
        // boundary in the rows checked only by PostgreSQL.
        let first = i64::MAX as u64 - 2;
        let mut seed = Record::default();
        seed.inbox.next_sequence = first;
        assert!(
            store
                .compare_exchange(&scope, None, &seed, None)
                .await
                .unwrap()
        );
        for id in ["head", "successor", "third", "fourth"] {
            inbox
                .ingest(Envelope {
                    id: EventId(id.into()),
                    scope: scope.clone(),
                    actor: None,
                    actor_language_code: None,
                    received_at_ms: 0,
                    event: Event::Internal {
                        name: id.into(),
                        payload: if matches!(id, "third" | "fourth") {
                            serde_json::Value::String("x".repeat(64 * 1024)).into()
                        } else {
                            serde_json::Value::Null.into()
                        },
                    },
                    message_metadata: None,
                    raw: None,
                })
                .await
                .unwrap();
        }
        let claim = inbox
            .claim(&scope, std::time::Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        let fence = claim.fence();
        let expected = store.load_control(&scope).await.unwrap().unwrap();
        let expiry = expected.inbox.lease.unwrap().expires_at_ms;
        let budget = store.request_budget(None).unwrap();
        let assert_skipped = |row: PgRow| {
            assert_eq!(
                decode_indexed_control(&key, &row, row.try_get(0).unwrap(), 3).unwrap(),
                expected
            );
            for column in [2, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13] {
                assert!(row.try_get_raw(column).unwrap().is_null());
            }
        };
        for rejected in parts::mismatched_completion_fences(fence) {
            let (_, row) = store
                .read_completion(&key, rejected, || expiry - 1, budget)
                .await
                .unwrap();
            assert_skipped(row.unwrap());
        }
        let mut checked_out = Vec::with_capacity(CONNECTIONS as usize);
        for _ in 0..CONNECTIONS {
            checked_out.push(store.pool().acquire().await.unwrap());
        }
        let (cutoff, row) = parts::expire_during_checkout(checked_out, expiry, async |now| {
            store
                .read_completion(
                    &key,
                    fence,
                    || now.load(std::sync::atomic::Ordering::Relaxed),
                    budget,
                )
                .await
                .unwrap()
        })
        .await;
        assert_eq!(cutoff, expiry);
        assert_skipped(row.unwrap());

        let (_, row) = store
            .read_completion(&key, fence, || expiry - 1, budget)
            .await
            .unwrap();
        let row = row.unwrap();
        assert_eq!(row.try_get::<i64, _>(7).unwrap(), 4);
        assert_eq!(decode_u64(row.try_get(8).unwrap()), first + 3);
        assert_eq!(decode_u64(row.try_get(9).unwrap()), first);
        assert_eq!(decode_u64(row.try_get(11).unwrap()), first + 1);
        let reply_bytes: usize = (0..row.columns().len())
            .map(|index| row.try_get_raw(index).unwrap())
            .filter(|value| !value.is_null())
            .map(|value| value.as_bytes().unwrap().len())
            .sum();
        assert!(
            reply_bytes < 4096,
            "completion transferred {reply_bytes} bytes"
        );
        drop(row);

        // Flipping a byte outside the stored digest leaves the ordered index
        // and its length/digest projection intact. A head read still works,
        // but successful completion must not step past this damage.
        let flip_last_byte = || {
            sqlx::query(
                "UPDATE uigram_records_queue SET payload = pg_catalog.set_byte(
                    payload, pg_catalog.octet_length(payload) - 1,
                    pg_catalog.get_byte(payload, pg_catalog.octet_length(payload) - 1) # 1)
                 WHERE namespace = $1 AND scope = $2 AND sequence = $3",
            )
            .bind(&namespace)
            .bind(&key)
            .bind(encode_u64(first + 3))
            .execute(store.pool())
        };
        assert_eq!(flip_last_byte().await.unwrap().rows_affected(), 1);
        let mut stale = claim.clone();
        stale.token.fence += 1;
        assert_eq!(inbox.complete(&stale).await, Err(StoreError::LeaseLost));
        assert_eq!(
            store
                .load_inbox_head(&scope, u64::MAX, None, test_claim_budget())
                .await
                .unwrap()
                .unwrap()
                .entry
                .unwrap()
                .sequence,
            first
        );
        assert!(matches!(
            inbox.complete(&claim).await,
            Err(StoreError::Corrupt(_))
        ));
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));

        assert_eq!(flip_last_byte().await.unwrap().rows_affected(), 1);
        let clock = Clock::new();
        let retention = ReceiptRetention::for_config(&Default::default());
        let move_tail = |from, to| {
            sqlx::query(
                "UPDATE uigram_records_queue SET sequence = $4
                 WHERE namespace = $1 AND scope = $2 AND sequence = $3",
            )
            .bind(&namespace)
            .bind(&key)
            .bind(encode_u64(from))
            .bind(encode_u64(to))
            .execute(store.pool())
        };
        let (_, plan) = store
            .prepare_completion(&scope, fence, &clock, budget, retention)
            .await
            .unwrap();
        let (_, mut expired) = store
            .prepare_completion(&scope, fence, &clock, budget, retention)
            .await
            .unwrap();
        // Model a plan that reached PostgreSQL after its cutoff, without
        // timing the test against the wall clock.
        expired.guards.expiry = Some((0, WriteExpiry::Lease));
        // Change the retained boundary after preparation without changing
        // row count or bytes. The attempted settlement must preserve the head.
        assert_eq!(
            move_tail(first + 3, first + 4)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        assert_eq!(
            store.commit_completion(expired).await,
            Err(StoreError::LeaseLost)
        );
        assert!(matches!(
            store.commit_completion(plan).await,
            Err(StoreError::Corrupt(_))
        ));
        assert_eq!(
            move_tail(first + 4, first + 3)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        let unchanged = inbox.inspect(&scope).await.unwrap();
        assert_eq!(unchanged.queue.front().unwrap().sequence, first);
        assert!(unchanged.receipts.is_empty());
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));

        let id = JobId("future".into());
        let job = Job::scheduled(&Schedule::once(
            id.clone(),
            "later".into(),
            serde_json::Value::String("s".repeat(512 * 1024)),
            u64::MAX,
        ));
        let mut with_job = unchanged;
        with_job.jobs.insert(id.clone(), job.clone());
        assert!(
            store
                .compare_exchange_inbox(&scope, expected, &with_job, None)
                .await
                .unwrap()
        );
        let expected = store.load_control(&scope).await.unwrap().unwrap();
        let (_, plan) = store
            .prepare_completion(&scope, fence, &clock, budget, retention)
            .await
            .unwrap();
        assert!(plan.metadata.len() < 1024);

        // Keep the application version, frame digest, and length unchanged.
        // The write must not splice bytes from this different database tuple.
        let flip_metadata_byte = || {
            sqlx::query(
                "UPDATE uigram_records SET inbox_meta = pg_catalog.set_byte(
                    inbox_meta, pg_catalog.octet_length(inbox_meta) - 1,
                    pg_catalog.get_byte(inbox_meta, pg_catalog.octet_length(inbox_meta) - 1) # 1)
                 WHERE namespace = $1 AND scope = $2",
            )
            .bind(&namespace)
            .bind(&key)
            .execute(store.pool())
        };
        assert_eq!(flip_metadata_byte().await.unwrap().rows_affected(), 1);
        assert_eq!(store.commit_completion(plan).await, Ok(false));
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
        assert!(matches!(
            inbox.complete(&claim).await,
            Err(StoreError::Corrupt(_))
        ));
        assert_eq!(flip_metadata_byte().await.unwrap().rows_affected(), 1);
        inbox.complete(&claim).await.unwrap();
        let committed = inbox.inspect(&scope).await.unwrap();
        assert_eq!(committed.receipts.back().unwrap().sequence, first);
        assert_eq!(
            committed
                .queue
                .iter()
                .map(|entry| entry.sequence)
                .collect::<Vec<_>>(),
            [first + 1, first + 2, first + 3]
        );
        assert!(committed.lease.is_none());
        assert_eq!(committed.jobs[&id], job);
    }

    #[tokio::test]
    #[ignore = "requires a private PostgreSQL fixture in UIGRAM_POSTGRES_TEST_URL"]
    async fn opening_rejects_partial_native_and_legacy_layouts() {
        let url = std::env::var("UIGRAM_POSTGRES_TEST_URL").unwrap();
        let schema = format!("uigram_test_{}", Uuid::new_v4().simple());
        let options = url
            .parse::<sqlx::postgres::PgConnectOptions>()
            .unwrap()
            .options([("search_path", schema.as_str())]);
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        sqlx::query(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&pool)
            .await
            .unwrap();
        let store = PostgresStore::from_pool(pool.clone(), "test")
            .await
            .unwrap();
        let scope = Scope::private(BotId(1), UserId(9));
        let key = key(&scope).unwrap();
        assert!(
            store
                .compare_exchange(&scope, None, &Record::default(), None)
                .await
                .unwrap()
        );
        PostgresStore::from_pool(pool.clone(), "test")
            .await
            .unwrap();

        // Check that the queue measurements are eligible for index-only scans.
        // The fixture is small; discourage sequential and bitmap scans so
        // the test does not depend on when the cost model prefers them.
        {
            let mut connection = pool.acquire().await.unwrap();
            let mut transaction = connection.begin_with("BEGIN").await.unwrap();
            for setting in [
                "SET LOCAL enable_seqscan = off",
                "SET LOCAL enable_bitmapscan = off",
            ] {
                sqlx::query(setting)
                    .execute(&mut *transaction)
                    .await
                    .unwrap();
            }
            for (statement, limit, cutoff) in [
                (store.queue.manifest.as_str(), Some(42_i64), None),
                (store.load_inbox.as_str(), None, None),
                (
                    store.load_inbox_head.as_str(),
                    None,
                    Some(u64::MAX.to_be_bytes()),
                ),
            ] {
                let mut explain = sqlx::query_scalar::<_, String>(AssertSqlSafe(format!(
                    "EXPLAIN (COSTS OFF) {statement}"
                )))
                .bind("test")
                .bind(&key);
                if let Some(limit) = limit {
                    explain = explain.bind(limit);
                }
                if let Some(cutoff) = &cutoff {
                    explain = explain.bind(cutoff.as_slice()).bind(None::<i64>);
                }
                let plan = explain.fetch_all(&mut *transaction).await.unwrap();
                assert!(
                    plan.iter().any(|line| {
                        line.contains("Index Only Scan using uigram_records_queue_pkey")
                    }),
                    "{}",
                    plan.join("\n"),
                );
            }
            transaction.rollback().await.unwrap();
        }

        let insert = "INSERT INTO uigram_records_queue (namespace, scope, sequence, payload)
                      VALUES ('test', $1, 0, $2)";
        let orphan = sqlx::query(insert)
            .bind("absent")
            .bind([0_u8; DIGEST_LEN + 1].as_slice())
            .execute(&pool)
            .await
            .unwrap_err();
        assert_eq!(
            orphan
                .as_database_error()
                .and_then(|error| error.code())
                .as_deref(),
            Some("23503"),
        );
        let short_body = sqlx::query(insert)
            .bind(&key)
            .bind([0_u8; DIGEST_LEN].as_slice())
            .execute(&pool)
            .await
            .unwrap_err();
        assert_eq!(
            short_body
                .as_database_error()
                .and_then(|error| error.code())
                .as_deref(),
            Some("23514"),
        );
        let override_size = sqlx::query(
            "INSERT INTO uigram_records_queue (namespace, scope, sequence, payload, payload_bytes)
             VALUES ('test', $1, 0, $2, 33)",
        )
        .bind(&key)
        .bind([0_u8; DIGEST_LEN + 1].as_slice())
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            override_size
                .as_database_error()
                .and_then(|error| error.code())
                .as_deref(),
            Some("428C9"),
        );

        let alter_queue = |changes: String| {
            let pool = &pool;
            let statement = format!("ALTER TABLE {schema}.uigram_records_queue {changes}");
            async move {
                sqlx::query(AssertSqlSafe(statement))
                    .execute(pool)
                    .await
                    .unwrap();
            }
        };
        let check_refused = || async {
            assert!(matches!(
                PostgresStore::from_pool(pool.clone(), "test").await,
                Err(StoreError::Corrupt(_)),
            ));
        };
        let check_definition = format!("CHECK (payload_bytes > {DIGEST_LEN})");
        alter_queue(format!(
            "DROP CONSTRAINT uigram_queue_payload_size,
             ADD CONSTRAINT uigram_queue_payload_size {check_definition} NOT VALID"
        ))
        .await;
        check_refused().await;
        alter_queue("VALIDATE CONSTRAINT uigram_queue_payload_size".into()).await;
        PostgresStore::from_pool(pool.clone(), "test")
            .await
            .unwrap();

        let reset_key = "DROP CONSTRAINT uigram_records_queue_pkey";
        alter_queue(format!(
            "{reset_key}, ADD PRIMARY KEY (namespace, scope, sequence)"
        ))
        .await;
        check_refused().await;
        let covering_key =
            "ADD PRIMARY KEY (namespace, scope, sequence) INCLUDE (payload_bytes, digest)";
        alter_queue(format!("{reset_key}, {covering_key}")).await;
        PostgresStore::from_pool(pool.clone(), "test")
            .await
            .unwrap();

        for (expression, accepted) in [
            ("octet_length(payload) + 1", false),
            ("octet_length(payload)", true),
        ] {
            alter_queue(format!(
                "{reset_key}, DROP CONSTRAINT uigram_queue_payload_size, DROP COLUMN payload_bytes"
            ))
            .await;
            alter_queue(format!(
                "ADD COLUMN payload_bytes integer GENERATED ALWAYS AS ({expression}) STORED NOT NULL,
                 ADD CONSTRAINT uigram_queue_payload_size {check_definition}, {covering_key}"
            ))
            .await;
            if accepted {
                PostgresStore::from_pool(pool.clone(), "test")
                    .await
                    .unwrap();
            } else {
                check_refused().await;
            }
        }

        sqlx::query(AssertSqlSafe(format!(
            "ALTER TABLE {schema}.uigram_records_queue DROP CONSTRAINT uigram_queue_scope"
        )))
        .execute(&pool)
        .await
        .unwrap();
        assert!(matches!(
            PostgresStore::from_pool(pool.clone(), "test").await,
            Err(StoreError::Corrupt(_)),
        ));
        sqlx::query(AssertSqlSafe(format!(
            "DROP TABLE {schema}.uigram_records_queue"
        )))
        .execute(&pool)
        .await
        .unwrap();
        assert!(matches!(
            PostgresStore::from_pool(pool.clone(), "test").await,
            Err(StoreError::Corrupt(_)),
        ));
        sqlx::query(AssertSqlSafe(format!(
            r#"CREATE TABLE {schema}.uigram_records_queue (
                namespace text COLLATE pg_catalog."C" NOT NULL,
                scope text COLLATE pg_catalog."C" NOT NULL,
                sequence bigint NOT NULL,
                payload bytea NOT NULL,
                digest bytea NOT NULL,
                PRIMARY KEY (namespace, scope, sequence),
                FOREIGN KEY (namespace, scope) REFERENCES {schema}.uigram_records (namespace, scope)
            )"#
        )))
        .execute(&pool)
        .await
        .unwrap();
        check_refused().await;
        sqlx::query(AssertSqlSafe(format!(
            "DROP TABLE {schema}.uigram_records_queue"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "ALTER TABLE {schema}.uigram_records RENAME COLUMN inbox_meta TO inbox"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "ALTER TABLE {schema}.uigram_records DROP COLUMN queue_bytes"
        )))
        .execute(&pool)
        .await
        .unwrap();
        let result = PostgresStore::from_pool(pool.clone(), "test").await;
        sqlx::query(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(result, Err(StoreError::Corrupt(_))));
    }

    #[test]
    fn batch_budget_charges_array_framing_and_duplicate_slots() {
        let first = Scope::private(BotId(1), UserId(9));
        let other = Scope::private(BotId(1), UserId(2));
        let keys = BatchKeys::with_limit(
            &[first.clone(), other.clone(), first.clone(), first.clone()],
            scope_key_budget(8192, "test").unwrap(),
            MAX_BIND_VALUE_BYTES,
        )
        .unwrap();
        let first_key = key(&first).unwrap();
        let other_key = key(&other).unwrap();
        // Binary text[] and int8[] headers, two length prefixes per array,
        // and two weights; duplicate keys don't add bytes to the bind.
        let wire_bytes = 40 + 16 + 16 + first_key.len() + other_key.len();
        assert!(matches!(
            batch_bind_arguments(&keys, wire_bytes - 1),
            Err(StoreError::BatchCapacity)
        ));
        let args = batch_bind_arguments(&keys, wire_bytes).unwrap();
        let first_ordinal = args.encoded[..2]
            .iter()
            .position(|key| *key == first_key.as_str())
            .unwrap();
        let other_ordinal = 1 - first_ordinal;
        assert_eq!(args.encoded[other_ordinal], other_key);
        assert_eq!(args.weights[first_ordinal], 3);
        assert_eq!(args.weights[other_ordinal], 1);
        assert_eq!(args.slots[first_ordinal], Some(0));
        assert_eq!(args.slots[other_ordinal], Some(1));
    }

    #[test]
    fn postgres_bind_budget_is_shared_across_fragments() {
        let state = State::default();
        let mut encoded = Vec::new();
        parts::encode("test", Part::State, &state, &mut encoded, 4096).unwrap();
        let part_size = encoded.len();
        let budget = Cell::new(2 * part_size - 1);
        let mut args = PgArguments::default();
        bind_part(&mut args, "test", Part::State, &state, &budget).unwrap();
        assert_eq!(
            bind_part(&mut args, "test", Part::State, &state, &budget),
            Err(StoreError::RecordCapacity)
        );
        assert_eq!(budget.get(), part_size - 1);

        let budget = Cell::new(2 * part_size);
        let mut args = PgArguments::default();
        bind_part(&mut args, "test", Part::State, &state, &budget).unwrap();
        bind_part(&mut args, "test", Part::State, &state, &budget).unwrap();
        assert_eq!(budget.get(), 0);
    }

    #[test]
    fn scope_key_limit_reserves_covering_queue_tuple_space() {
        let namespace = "é".repeat(64);
        assert_eq!(scope_key_budget(1_024, &namespace).unwrap(), 116);
        assert_eq!(scope_key_budget(32_768, &namespace).unwrap(), 7_980);

        // An 8 KiB B-tree accepts a 2704-byte leaf tuple. At 2508
        // scope bytes the conservative covering tuple fills it; the next byte
        // still fits the ready index but needs another alignment unit here.
        let budget = scope_key_budget(8192, &namespace).unwrap();
        let mut scope = Scope::private(BotId(1), UserId(1));
        scope.viewport = "a".into();
        scope.target = Target::Inline {
            id: "x".repeat(1874),
        };
        assert_eq!(super::key_with_limit(&scope, budget).unwrap().len(), 2508);
        assert!(
            BatchKeys::with_limit(std::slice::from_ref(&scope), budget, MAX_BIND_VALUE_BYTES)
                .is_ok()
        );

        scope.target = Target::Inline {
            id: "x".repeat(1875),
        };
        assert_eq!(key(&scope).unwrap().len(), 2509);
        assert!(matches!(
            super::key_with_limit(&scope, budget),
            Err(StoreError::Invalid(_))
        ));
        assert!(matches!(
            BatchKeys::with_limit(
                &[Scope::private(BotId(1), UserId(1)), scope],
                budget,
                MAX_BIND_VALUE_BYTES
            ),
            Err(StoreError::Invalid(_))
        ));
    }

    #[test]
    fn ready_entry_requires_checksummed_control_and_exact_deadline() {
        let scope_key = key(&Scope::private(BotId(1), UserId(1))).unwrap();
        let cutover = 1u64 << 63;
        let deadline = cutover + 8;
        for version in [0, cutover - 1, cutover, u64::MAX] {
            let control = RecordControl {
                version,
                inbox: InboxControl {
                    job_count: 1,
                    next_schedule_at: Some(deadline),
                    ..InboxControl::default()
                },
                ..RecordControl::default()
            };
            let mut bytes = control.encode(&scope_key);
            let encoded = encode_u64(version);
            assert_eq!(
                validate_ready_entry(&scope_key, encoded, &bytes, deadline),
                Ok(control.inbox)
            );
            assert!(matches!(
                validate_ready_entry(&scope_key, encoded, &bytes, deadline - 1),
                Err(StoreError::Corrupt(_))
            ));
            assert!(matches!(
                validate_ready_entry(&scope_key, encode_u64(version ^ 1), &bytes, deadline),
                Err(StoreError::Corrupt(_))
            ));
            bytes[0] ^= 1;
            assert!(matches!(
                validate_ready_entry(&scope_key, encoded, &bytes, deadline),
                Err(StoreError::Corrupt(_))
            ));
        }
    }
}
