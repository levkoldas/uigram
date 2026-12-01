use std::marker::PhantomData;

use super::*;
use sqlx::postgres::PgValueFormat;

// Binary int8[] and bytea[] headers, then one int8 and two element lengths
// per queue row. Charge even the empty arrays against the record ceiling.
pub(super) const QUEUE_ARRAY_BYTES: usize = 40;
// A bytea is limited to 1 GiB, so adding the framing fits in int4.
// SUM(int4) then uses bigint instead of the numeric accumulator of SUM(int8).
const QUEUE_ROW_BYTES: usize = 16;
// An ephemeral tuple witness, never a logical key or persisted identifier.
const ROW_WITNESS_BYTES: usize = 10;
const ROW_WITNESS_SQL: &str =
    "pg_catalog.xidsend(r.xmin) OPERATOR(pg_catalog.||) pg_catalog.tidsend(r.ctid)";

pub(super) async fn create(
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    entries: &str,
    scopes: &str,
) -> Result<(), StoreError> {
    sqlx::query(AssertSqlSafe(format!(
        r#"CREATE TABLE {entries} (
            namespace pg_catalog.text COLLATE pg_catalog."C" NOT NULL,
            scope pg_catalog.text COLLATE pg_catalog."C" NOT NULL,
            sequence pg_catalog.int8 NOT NULL,
            payload pg_catalog.bytea NOT NULL,
            payload_bytes pg_catalog.int4 GENERATED ALWAYS AS
                (pg_catalog.octet_length(payload)) STORED NOT NULL,
            digest pg_catalog.bytea GENERATED ALWAYS AS
                (pg_catalog.substr(payload, 1, {DIGEST_LEN})) STORED NOT NULL,
            CONSTRAINT uigram_queue_payload_size CHECK (payload_bytes OPERATOR(pg_catalog.>) {DIGEST_LEN}),
            PRIMARY KEY (namespace, scope, sequence) INCLUDE (payload_bytes, digest),
            CONSTRAINT uigram_queue_scope FOREIGN KEY (namespace, scope)
                REFERENCES {scopes} (namespace, scope)
        )"#
    )))
    .execute(&mut **transaction)
    .await
    .map_err(db_error)?;
    Ok(())
}

pub(super) fn layout_query() -> String {
    // Generated columns cannot drift from their source body. Attest the
    // expressions as well as the types before trusting index-only projections.
    format!(
        r#"SELECT c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relrowsecurity
                  AND NOT EXISTS (
                      SELECT 1 FROM pg_catalog.pg_inherits WHERE inhrelid = c.oid OR inhparent = c.oid
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM pg_catalog.pg_trigger
                      WHERE tgrelid = c.oid AND (NOT tgisinternal OR tgenabled NOT IN ('O', 'A'))
                  )
                  AND EXISTS (
                      SELECT 1 FROM pg_catalog.pg_constraint AS f
                      JOIN pg_catalog.pg_class AS r ON r.oid = f.confrelid
                      JOIN pg_catalog.pg_attribute AS n ON n.attrelid = c.oid AND n.attname = 'namespace'
                      JOIN pg_catalog.pg_attribute AS s ON s.attrelid = c.oid AND s.attname = 'scope'
                      JOIN pg_catalog.pg_attribute AS rn ON rn.attrelid = r.oid AND rn.attname = 'namespace'
                      JOIN pg_catalog.pg_attribute AS rs ON rs.attrelid = r.oid AND rs.attname = 'scope'
                      WHERE f.conrelid = c.oid AND f.contype = 'f' AND f.convalidated
                        AND NOT f.condeferrable AND f.confmatchtype = 's'
                        AND f.confupdtype = 'a' AND f.confdeltype = 'a'
                        AND f.conkey = ARRAY[n.attnum, s.attnum]
                        AND f.confkey = ARRAY[rn.attnum, rs.attnum]
                        AND r.relnamespace = c.relnamespace AND r.relname = 'uigram_records'
                  )
                  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite WHERE ev_class = c.oid)
                  AND EXISTS (
                      SELECT 1 FROM pg_catalog.pg_constraint AS size
                      WHERE size.conrelid = c.oid AND size.contype = 'c' AND size.convalidated
                        AND pg_catalog.pg_get_expr(size.conbin, c.oid) = '(payload_bytes > {DIGEST_LEN})'
                  )
                  AND (
                      SELECT count(*) = 6 AND count(*) FILTER (
                          WHERE a.attnotnull AND a.attidentity = ''
                            AND CASE
                                WHEN a.attname IN ('namespace', 'scope')
                                  THEN a.atttypid = 'pg_catalog.text'::regtype
                                   AND a.attcollation = 'pg_catalog."C"'::regcollation
                                WHEN a.attname = 'sequence' THEN a.atttypid = 'pg_catalog.int8'::regtype
                                WHEN a.attname IN ('payload', 'digest') THEN a.atttypid = 'pg_catalog.bytea'::regtype
                                WHEN a.attname = 'payload_bytes' THEN a.atttypid = 'pg_catalog.int4'::regtype
                                ELSE false
                            END
                            AND CASE a.attname
                                WHEN 'payload_bytes' THEN a.attgenerated = 's'
                                  AND pg_catalog.pg_get_expr(d.adbin, c.oid) = 'octet_length(payload)'
                                WHEN 'digest' THEN a.attgenerated = 's'
                                  AND pg_catalog.pg_get_expr(d.adbin, c.oid) = 'substr(payload, 1, {DIGEST_LEN})'
                                ELSE a.attgenerated = ''
                            END
                      ) = 6
                      FROM pg_catalog.pg_attribute AS a
                      LEFT JOIN pg_catalog.pg_attrdef AS d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
                      WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                  )
                  AND EXISTS (
                      SELECT 1 FROM pg_catalog.pg_index AS i
                      JOIN pg_catalog.pg_constraint AS p
                        ON p.conrelid = c.oid AND p.conindid = i.indexrelid
                       AND p.contype = 'p' AND NOT p.condeferrable
                      JOIN pg_catalog.pg_class AS idx ON idx.oid = i.indexrelid
                      JOIN pg_catalog.pg_am AS am ON am.oid = idx.relam
                      JOIN pg_catalog.pg_attribute AS n ON n.attrelid = c.oid AND n.attname = 'namespace'
                      JOIN pg_catalog.pg_attribute AS s ON s.attrelid = c.oid AND s.attname = 'scope'
                      JOIN pg_catalog.pg_attribute AS q ON q.attrelid = c.oid AND q.attname = 'sequence'
                      JOIN pg_catalog.pg_attribute AS b ON b.attrelid = c.oid AND b.attname = 'payload_bytes'
                      JOIN pg_catalog.pg_attribute AS d ON d.attrelid = c.oid AND d.attname = 'digest'
                      JOIN pg_catalog.pg_opclass AS text_ops ON text_ops.oid = i.indclass[0]
                      JOIN pg_catalog.pg_opclass AS seq_ops ON seq_ops.oid = i.indclass[2]
                      WHERE i.indrelid = c.oid AND i.indisprimary AND i.indisvalid
                        AND i.indisready AND i.indimmediate AND i.indnkeyatts = 3 AND i.indnatts = 5
                        AND am.amname = 'btree' AND i.indpred IS NULL
                        AND i.indkey[0] = n.attnum AND i.indkey[1] = s.attnum AND i.indkey[2] = q.attnum
                        AND i.indkey[3] = b.attnum AND i.indkey[4] = d.attnum
                        AND i.indcollation[0] = n.attcollation AND i.indcollation[1] = s.attcollation
                        AND i.indoption[0] = 0 AND i.indoption[1] = 0 AND i.indoption[2] = 0
                        AND i.indclass[1] = text_ops.oid
                        AND text_ops.opcnamespace = 'pg_catalog'::regnamespace
                        AND text_ops.opcname = 'text_ops'
                        AND seq_ops.opcnamespace = 'pg_catalog'::regnamespace
                        AND seq_ops.opcname = 'int8_ops'
                  )
           FROM pg_catalog.pg_class AS c
           WHERE c.relnamespace = $1::integer::oid AND c.relname = 'uigram_records_queue'"#,
    )
}

pub(super) fn queue_join(entries: &str, gate: &str) -> String {
    // Measure from the covering index before touching bodies; only aggregate
    // a bounded reply. The generated digest cannot disagree with the prefix,
    // and Rust verifies that prefix against the checksummed body and sequence.
    format!(
        "LEFT JOIN LATERAL (
             SELECT bodies.sequences, bodies.payloads
             FROM LATERAL (
                 SELECT COALESCE(pg_catalog.sum(
                     e.payload_bytes OPERATOR(pg_catalog.+) {QUEUE_ROW_BYTES}
                 ), 0) AS bytes
                 FROM {entries} AS e
                 WHERE ({gate}) AND e.namespace OPERATOR(pg_catalog.=) r.namespace
                   AND e.scope OPERATOR(pg_catalog.=) r.scope
             ) AS measured
             CROSS JOIN LATERAL (
                 SELECT COALESCE(pg_catalog.array_agg(e.sequence ORDER BY e.sequence),
                                 ARRAY[]::pg_catalog.int8[]) AS sequences,
                        COALESCE(pg_catalog.array_agg(e.payload ORDER BY e.sequence),
                                 ARRAY[]::pg_catalog.bytea[]) AS payloads
                 FROM {entries} AS e
                 WHERE measured.bytes OPERATOR(pg_catalog.=) r.queue_bytes
                   AND ({gate}) AND e.namespace OPERATOR(pg_catalog.=) r.namespace
                   AND e.scope OPERATOR(pg_catalog.=) r.scope
             ) AS bodies
             WHERE ({gate}) AND measured.bytes OPERATOR(pg_catalog.=) r.queue_bytes
         ) AS queue ON true"
    )
}

/// Read an unsigned little-endian word from a bounded `bytea` projection.
pub(super) fn le_u32_sql(bytes: &str, offset: usize) -> String {
    [0, 1, 2, 3]
        .map(|byte| {
            format!(
                "(pg_catalog.get_byte({bytes}, {})::pg_catalog.int8 OPERATOR(pg_catalog.*) {})",
                offset + byte,
                1u32 << (8 * byte)
            )
        })
        .join(" OPERATOR(pg_catalog.+) ")
}

pub(super) fn head_query(
    table: &str,
    entries: &str,
    bounded_control: &str,
    gate: &str,
) -> Arc<String> {
    let entry_key = "e.namespace OPERATOR(pg_catalog.=) r.namespace
                     AND e.scope OPERATOR(pg_catalog.=) r.scope";
    let fixed = parts::INBOX_CORE_FIXED_BYTES;
    let word_at = parts::INBOX_HEAD_SIZE_OFFSET + 1;
    let kind_at = parts::INBOX_HEAD_JOB_OFFSET - parts::INBOX_HEAD_SIZE_OFFSET;
    let word_bytes = kind_at + 1;
    let head_len = le_u32_sql("meta.word", 0);
    let core_len = le_u32_sql(
        "meta.word",
        parts::INBOX_CORE_SIZE_OFFSET - parts::INBOX_HEAD_SIZE_OFFSET,
    );
    // The manifest is covered by the primary index. Only fetch a body if
    // the measured bytes agree with the bounded record's byte accounting.
    Arc::new(format!(
        "SELECT r.cas_version, {bounded_control},
                CASE WHEN claim.len OPERATOR(pg_catalog.>=) {fixed}
                       AND claim.len OPERATOR(pg_catalog.<=) meta.total
                     THEN pg_catalog.substr(r.inbox_meta, 1, claim.len::pg_catalog.int4) END,
                r.ready_at, queue.count, queue.last, queue.sequence, queue.payload, meta.total
         FROM {table} AS r
         LEFT JOIN LATERAL (
             SELECT CASE WHEN {gate} THEN pg_catalog.octet_length(r.inbox_meta) END AS total,
                    CASE WHEN ({gate}) AND pg_catalog.octet_length(r.inbox_meta) OPERATOR(pg_catalog.>=) {fixed}
                         THEN pg_catalog.substr(r.inbox_meta, {word_at}, {word_bytes}) END AS word
             OFFSET 0
         ) AS meta ON true
         LEFT JOIN LATERAL (
             SELECT CASE WHEN pg_catalog.get_byte(meta.word, {kind_at}) OPERATOR(pg_catalog.=) 1
                         THEN {core_len} ELSE {head_len} END AS len
             OFFSET 0
         ) AS claim ON true
         LEFT JOIN LATERAL (
             SELECT measured.count, measured.last, head.sequence, head.payload
             FROM LATERAL (
                 SELECT pg_catalog.count(*) AS count, pg_catalog.max(e.sequence) AS last,
                        COALESCE(pg_catalog.sum(
                            e.payload_bytes OPERATOR(pg_catalog.+) {QUEUE_ROW_BYTES}
                        ), 0) AS bytes
                 FROM {entries} AS e WHERE ({gate}) AND {entry_key}
             ) AS measured
             LEFT JOIN LATERAL (
                 SELECT e.sequence, e.payload FROM {entries} AS e
                 WHERE ({gate}) AND measured.bytes OPERATOR(pg_catalog.=) r.queue_bytes
                   AND {entry_key}
                 ORDER BY e.sequence LIMIT 1
             ) AS head ON true
             WHERE ({gate}) AND measured.bytes OPERATOR(pg_catalog.=) r.queue_bytes
         ) AS queue ON true
         WHERE {POINT_KEY}"
    ))
}

pub(super) fn completion_query(
    table: &str,
    entries: &str,
    bounded_control: &str,
    gate: &str,
) -> Arc<String> {
    let entry_key = "e.namespace OPERATOR(pg_catalog.=) r.namespace
                     AND e.scope OPERATOR(pg_catalog.=) r.scope";
    let [domain0, domain1] = parts::QUEUE_ENTRY_DOMAIN;
    let body_start = DIGEST_LEN + 1;
    let sign_mask = i64::MIN;
    // Measure lengths from the covering index before fetching bodies. Only
    // the first two entries are needed in Rust. PostgreSQL checks each tail
    // body using the same scope, domain and unsigned sequence as the codec.
    Arc::new(format!(
        "SELECT r.cas_version, {bounded_control},
                CASE WHEN queue.count IS NOT NULL THEN r.inbox_meta END,
                r.ready_at,
                CASE WHEN queue.count IS NOT NULL THEN r.queue_bytes END,
                CASE WHEN queue.count IS NOT NULL THEN pg_catalog.octet_length(r.state) END,
                CASE WHEN queue.count IS NOT NULL THEN pg_catalog.octet_length(r.handoff) END,
                queue.count, queue.last,
                queue.head_sequence, queue.head_payload, queue.next_sequence, queue.next_payload,
                CASE WHEN queue.count IS NOT NULL THEN {ROW_WITNESS_SQL} END
         FROM {table} AS r
         LEFT JOIN LATERAL (
             SELECT measured.count, measured.last, head.sequence AS head_sequence,
                    head.payload AS head_payload, successor.sequence AS next_sequence,
                    successor.payload AS next_payload
             FROM LATERAL (
                 SELECT pg_catalog.count(*) AS count, pg_catalog.max(e.sequence) AS last,
                        COALESCE(pg_catalog.sum(
                           e.payload_bytes OPERATOR(pg_catalog.+) {QUEUE_ROW_BYTES}
                        ), 0) AS bytes
                 FROM {entries} AS e WHERE ({gate}) AND {entry_key}
             ) AS measured
             LEFT JOIN LATERAL (
                 SELECT e.sequence, e.payload FROM {entries} AS e
                 WHERE ({gate}) AND measured.bytes OPERATOR(pg_catalog.=) r.queue_bytes
                   AND {entry_key}
                 ORDER BY e.sequence LIMIT 1
             ) AS head ON true
             LEFT JOIN LATERAL (
                 SELECT e.sequence, e.payload FROM {entries} AS e
                 WHERE ({gate}) AND measured.bytes OPERATOR(pg_catalog.=) r.queue_bytes
                   AND {entry_key} AND e.sequence OPERATOR(pg_catalog.>) head.sequence
                 ORDER BY e.sequence LIMIT 1
             ) AS successor ON true
             WHERE CASE WHEN ({gate}) AND measured.bytes OPERATOR(pg_catalog.=) r.queue_bytes THEN
                 NOT EXISTS (
                     SELECT 1 FROM {entries} AS e
                     WHERE {entry_key} AND e.sequence OPERATOR(pg_catalog.>) successor.sequence
                       AND e.digest OPERATOR(pg_catalog.<>) pg_catalog.sha256(
                           pg_catalog.convert_to(r.scope, 'UTF8')
                           OPERATOR(pg_catalog.||) pg_catalog.decode('{domain0:02x}{domain1:02x}', 'hex')
                           OPERATOR(pg_catalog.||) pg_catalog.int8send(
                               e.sequence OPERATOR(pg_catalog.#) '{sign_mask}'::pg_catalog.int8)
                           OPERATOR(pg_catalog.||) pg_catalog.substr(e.payload, {body_start})
                       )
                 )
             ELSE false END
         ) AS queue ON true
         WHERE {POINT_KEY}"
    ))
}

pub(super) fn decode_head(
    row: &PgRow,
    key: &str,
    scope: &Scope,
    control: RecordControl,
    budget: StorageBudget,
) -> Result<InboxHeadRow, StoreError> {
    // A failed measurement has a NULL count; a valid empty queue counts zero.
    let count: Option<i64> = row.try_get(4).map_err(row_error)?;
    let count = count
        .and_then(|count| usize::try_from(count).ok())
        .ok_or_else(stored_length_error)?;
    let last = row
        .try_get::<Option<i64>, _>(5)
        .map_err(row_error)?
        .map(decode_u64);
    let head = match (
        row.try_get(6).map_err(row_error)?,
        row.try_get(7).map_err(row_error)?,
    ) {
        (Some(sequence), Some(payload)) => Some((decode_u64(sequence), payload)),
        (None, None) => None,
        _ => return Err(stored_length_error()),
    };
    parts::decode_inbox_head(
        key,
        scope,
        control,
        (
            row.try_get::<Option<&[u8]>, _>(2)
                .map_err(row_error)?
                .ok_or_else(stored_length_error)?,
            usize::try_from(row.try_get::<i32, _>(8).map_err(row_error)?)
                .map_err(|_| stored_length_error())?,
        ),
        (count, last),
        head,
        &|| budget.check(),
    )
}

// SQLx's Vec<T> decoder requires owned array elements. Read these known
// pg_catalog binary array types in place to avoid copying event payloads.
struct QueueArray<'a, T>(&'a [u8], PhantomData<T>);

impl<T> Type<Postgres> for QueueArray<'_, T>
where
    Vec<T>: Type<Postgres>,
{
    fn type_info() -> PgTypeInfo {
        <Vec<T> as Type<Postgres>>::type_info()
    }
}

impl<'a, T> Decode<'a, Postgres> for QueueArray<'a, T> {
    fn decode(value: PgValueRef<'a>) -> Result<Self, BoxDynError> {
        if value.format() != PgValueFormat::Binary {
            return Err(stored_length_error().into());
        }
        Ok(Self(value.as_bytes()?, PhantomData))
    }
}

fn array_word(bytes: &mut &[u8]) -> Result<i32, StoreError> {
    let (word, rest) = bytes.split_first_chunk().ok_or_else(stored_length_error)?;
    *bytes = rest;
    Ok(i32::from_be_bytes(*word))
}

impl<'a, T: Type<Postgres>> QueueArray<'a, T> {
    fn elements(mut self) -> Result<(usize, &'a [u8]), StoreError> {
        let dimensions = array_word(&mut self.0)?;
        let _nulls = array_word(&mut self.0)?;
        let oid = array_word(&mut self.0)? as u32;
        if !T::type_info().oid().is_some_and(|element| element.0 == oid) {
            return Err(stored_length_error());
        }
        match dimensions {
            0 => Ok((0, self.0)),
            1 => {
                let count =
                    usize::try_from(array_word(&mut self.0)?).map_err(|_| stored_length_error())?;
                if array_word(&mut self.0)? != 1 {
                    return Err(stored_length_error());
                }
                Ok((count, self.0))
            }
            _ => Err(stored_length_error()),
        }
    }
}

fn array_element<'a>(bytes: &mut &'a [u8]) -> Result<&'a [u8], StoreError> {
    let len = usize::try_from(array_word(bytes)?).map_err(|_| stored_length_error())?;
    let (value, rest) = bytes
        .split_at_checked(len)
        .ok_or_else(stored_length_error)?;
    *bytes = rest;
    Ok(value)
}

pub(super) fn decode_inbox<'scope>(
    row: &PgRow,
    key: &str,
    scope: &'scope Scope,
    control: InboxControl,
    metadata: usize,
    arrays: usize,
) -> Result<parts::DecodedInbox<'scope>, StoreError> {
    let mut inbox = parts::InboxRows::new(
        key,
        scope,
        row.try_get(metadata).map_err(row_error)?,
        control,
    )?;
    visit_queue_arrays(row, arrays, |sequence, bytes| inbox.push(sequence, bytes))?;
    inbox.finish()
}

fn visit_queue_arrays(
    row: &PgRow,
    arrays: usize,
    mut push: impl FnMut(u64, &[u8]) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let (count, mut sequences) = row
        .try_get::<QueueArray<'_, i64>, _>(arrays)
        .map_err(row_error)?
        .elements()?;
    let (payload_count, mut payloads) = row
        .try_get::<QueueArray<'_, Vec<u8>>, _>(arrays + 1)
        .map_err(row_error)?
        .elements()?;
    if count != payload_count {
        return Err(stored_length_error());
    }
    for _ in 0..count {
        let bytes = array_element(&mut sequences)?
            .try_into()
            .map_err(|_| stored_length_error())?;
        push(
            decode_u64(i64::from_be_bytes(bytes)),
            array_element(&mut payloads)?,
        )?;
    }
    if !sequences.is_empty() || !payloads.is_empty() {
        return Err(stored_length_error());
    }
    Ok(())
}

pub(super) struct QueueQueries {
    lock_scope: Arc<String>,
    pub(super) manifest: Arc<String>,
    delete: Arc<String>,
    upsert: Arc<String>,
    update: Arc<String>,
    complete: Arc<String>,
    insert: Arc<String>,
    insert_guard: Arc<String>,
}

impl QueueQueries {
    pub(super) fn new(
        table: &str,
        primary_key: &str,
        entries: &str,
        bounded_control: &str,
        stored_fits: &str,
    ) -> Self {
        let (update_clock, update_live) = write_guard(10);
        let (complete_clock, complete_live) = write_guard(8);
        let (insert_clock, insert_live) = write_guard(1);
        Self {
            lock_scope: Arc::new(format!(
                "SELECT {bounded_control}, r.ready_at, {stored_fits}, r.queue_bytes,
                        pg_catalog.octet_length(r.state), pg_catalog.octet_length(r.handoff),
                        CASE WHEN $4::pg_catalog.bytea IS NOT NULL AND {stored_fits}
                                  AND {bounded_control} OPERATOR(pg_catalog.=) $5
                             THEN r.handoff OPERATOR(pg_catalog.=) $4 ELSE true END,
                        pg_catalog.octet_length(r.inbox_meta),
                        CASE WHEN $6::pg_catalog.bytea IS NOT NULL
                             THEN ({ROW_WITNESS_SQL}) OPERATOR(pg_catalog.=) $6 ELSE true END
                 FROM {table} AS r WHERE {POINT_KEY} AND r.cas_version OPERATOR(pg_catalog.=) $3
                 FOR UPDATE"
            )),
            manifest: Arc::new(format!(
                "SELECT e.sequence, e.payload_bytes, e.digest
                 FROM {entries} AS e
                 WHERE e.namespace OPERATOR(pg_catalog.=) $1 AND e.scope OPERATOR(pg_catalog.=) $2
                 ORDER BY e.sequence LIMIT $3"
            )),
            delete: Arc::new(format!(
                "DELETE FROM {entries} AS e
                 WHERE e.namespace OPERATOR(pg_catalog.=) $1 AND e.scope OPERATOR(pg_catalog.=) $2
                   AND e.sequence OPERATOR(pg_catalog.=) ANY($3)"
            )),
            upsert: Arc::new(format!(
                "INSERT INTO {entries} (namespace, scope, sequence, payload)
                 SELECT $1, $2, changed.sequence, changed.payload
                 FROM ROWS FROM (pg_catalog.unnest($3::pg_catalog.int8[]),
                                 pg_catalog.unnest($4::pg_catalog.bytea[])) AS changed(sequence, payload)
                 WHERE true
                 ON CONFLICT (namespace, scope, sequence) DO UPDATE
                     SET payload = EXCLUDED.payload"
            )),
            update: Arc::new(format!(
                "WITH sampled AS MATERIALIZED (SELECT {update_clock} AS now_ms),
                      checked AS MATERIALIZED (SELECT {update_live} AS live FROM sampled),
                      written AS (
                          UPDATE {table} AS r SET cas_version = $3, control = $4,
                              inbox_meta = $5, queue_bytes = $6, state = COALESCE($7, r.state),
                              handoff = COALESCE($8, r.handoff), ready_at = $9
                          FROM checked WHERE {POINT_KEY} AND checked.live RETURNING true
                      )
                 SELECT EXISTS (SELECT 1 FROM written), checked.live FROM checked"
            )),
            // Fail before scanning the suffix if the lease expired while
            // waiting for the scope lock. The final sample follows the
            // witnessed delete and metadata reconstruction.
            complete: Arc::new(format!(
                "WITH started AS MATERIALIZED (SELECT {complete_clock} AS now_ms),
                  initial AS MATERIALIZED (SELECT {complete_live} AS live FROM started),
                  retained AS (
                      SELECT pg_catalog.count(*) AS count,
                             COALESCE(pg_catalog.sum(e.payload_bytes
                                 OPERATOR(pg_catalog.+) {QUEUE_ROW_BYTES}), 0) AS bytes,
                             pg_catalog.min(e.sequence) AS first, pg_catalog.max(e.sequence) AS last
                      FROM {entries} AS e
                      WHERE (SELECT live FROM initial)
                        AND e.namespace OPERATOR(pg_catalog.=) $1 AND e.scope OPERATOR(pg_catalog.=) $2
                        AND e.sequence OPERATOR(pg_catalog.<>) $10
                  ), removed AS (
                      DELETE FROM {entries} AS e USING retained
                      WHERE (SELECT live FROM initial)
                        AND retained.count OPERATOR(pg_catalog.=) $13
                        AND retained.bytes OPERATOR(pg_catalog.=) $6
                        AND (retained.first OPERATOR(pg_catalog.=) $14::pg_catalog.int8
                             OR retained.first IS NULL AND $14 IS NULL)
                        AND (retained.last OPERATOR(pg_catalog.=) $15::pg_catalog.int8
                             OR retained.last IS NULL AND $15 IS NULL)
                        AND e.namespace OPERATOR(pg_catalog.=) $1 AND e.scope OPERATOR(pg_catalog.=) $2
                        AND e.sequence OPERATOR(pg_catalog.=) $10
                        AND e.payload_bytes OPERATOR(pg_catalog.=) $11
                        AND e.digest OPERATOR(pg_catalog.=) $12
                      RETURNING true
                  ), replacement AS MATERIALIZED (
                      SELECT CASE WHEN $16::pg_catalog.int4 IS NULL THEN $5::pg_catalog.bytea
                             ELSE (
                                 SELECT CASE WHEN $19::pg_catalog.int4 IS NULL THEN first_patch.metadata
                                             ELSE pg_catalog.overlay(
                                                 first_patch.metadata,
                                                 pg_catalog.substr(r.inbox_meta, $19, $20::pg_catalog.int4),
                                                 $21::pg_catalog.int4, 0)
                                             END
                                 FROM {table} AS r
                                 CROSS JOIN LATERAL (
                                     SELECT pg_catalog.overlay(
                                         $5, pg_catalog.substr(r.inbox_meta, $16, $17::pg_catalog.int4),
                                         $18::pg_catalog.int4, 0) AS metadata
                                 ) AS first_patch
                                 WHERE {POINT_KEY}
                             )
                             END AS metadata FROM removed
                  ), sampled AS MATERIALIZED (SELECT {complete_clock} AS now_ms FROM replacement),
                     checked AS MATERIALIZED (SELECT {complete_live} AS live FROM sampled),
                     written AS (
                         UPDATE {table} AS r SET cas_version = $3, control = $4,
                             inbox_meta = replacement.metadata, queue_bytes = $6, ready_at = $7
                         FROM checked, replacement WHERE {POINT_KEY} AND checked.live RETURNING true
                     )
                 SELECT EXISTS (SELECT 1 FROM written), (SELECT live FROM checked),
                        EXISTS (SELECT 1 FROM removed), (SELECT live FROM initial)"
            )),
            insert: Arc::new(format!(
                "INSERT INTO {table} (namespace, scope, cas_version, control, inbox_meta, queue_bytes,
                                     state, handoff, ready_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                 ON CONFLICT ON CONSTRAINT {primary_key} DO NOTHING"
            )),
            insert_guard: Arc::new(format!(
                "WITH sampled AS MATERIALIZED (SELECT {insert_clock} AS now_ms)
                 SELECT {insert_live} FROM sampled"
            )),
        }
    }
}

pub(super) enum HandoffWrite<'a> {
    Keep,
    Retain(&'a Metadata),
    Insert(&'a Metadata),
    Install {
        prior: &'a Metadata,
        next: &'a Metadata,
    },
}

impl HandoffWrite<'_> {
    fn prior(&self) -> Option<&Metadata> {
        match self {
            Self::Keep | Self::Insert(_) => None,
            Self::Retain(prior) | Self::Install { prior, .. } => Some(prior),
        }
    }

    fn next(&self) -> Option<&Metadata> {
        match self {
            Self::Insert(next) | Self::Install { next, .. } => Some(next),
            Self::Keep | Self::Retain(_) => None,
        }
    }

    fn different(&self) -> StoreError {
        match self {
            Self::Retain(_) => handoff_replacement_error(),
            Self::Keep | Self::Insert(_) | Self::Install { .. } => handoff_snapshot_error(),
        }
    }
}

pub(super) struct InboxWrite<'a> {
    pub(super) inbox: &'a Partition,
    pub(super) state: Option<&'a State>,
    pub(super) handoff: HandoffWrite<'a>,
}

pub(in crate::store) struct CompletionPlan {
    key: String,
    budget: StorageBudget,
    expected: RecordControl,
    next: RecordControl,
    pub(super) guards: WriteGuards,
    // State, handoff and old inbox metadata lengths from the witnessed row.
    lengths: [usize; 3],
    queue_bytes: usize,
    count: usize,
    remaining_last: Option<i64>,
    head: ManifestRow,
    row_witness: [u8; ROW_WITNESS_BYTES],
    pub(super) metadata: Vec<u8>,
    retained_jobs: parts::JobSplices,
}

enum QueueWrite<'a> {
    Full {
        key: &'a str,
        controls: &'a (Option<RecordControl>, RecordControl),
        guards: WriteGuards,
        write: InboxWrite<'a>,
    },
    Complete(&'a CompletionPlan),
}

#[derive(Default)]
struct QueueDelta {
    removed: Vec<i64>,
    changed: Vec<i64>,
    payloads: Vec<Vec<u8>>,
    bytes: usize,
}

struct ManifestRow {
    sequence: i64,
    bytes: usize,
    digest: [u8; DIGEST_LEN],
}

impl ManifestRow {
    fn decode(row: PgRow) -> Result<Self, StoreError> {
        let payload_bytes: i32 = row.try_get(1).map_err(row_error)?;
        let digest: &[u8] = row.try_get(2).map_err(row_error)?;
        Ok(Self {
            sequence: row.try_get(0).map_err(row_error)?,
            bytes: usize::try_from(payload_bytes)
                .ok()
                .filter(|&bytes| bytes > DIGEST_LEN)
                .ok_or_else(stored_length_error)?
                + QUEUE_ROW_BYTES,
            digest: digest.try_into().map_err(|_| stored_length_error())?,
        })
    }
}

impl QueueDelta {
    fn plan(
        key: &str,
        old: Vec<ManifestRow>,
        inbox: &Partition,
        limit: usize,
    ) -> Result<Self, StoreError> {
        let mut result = Self::default();
        let mut old = old.into_iter().peekable();
        let mut payload = Vec::new();
        for entry in &inbox.queue {
            let sequence = encode_u64(entry.sequence);
            while old.peek().is_some_and(|row| row.sequence < sequence) {
                result
                    .removed
                    .push(old.next().expect("peeked row").sequence);
            }
            let remaining = limit
                .checked_sub(result.bytes + QUEUE_ROW_BYTES)
                .ok_or(StoreError::RecordCapacity)?;
            let prior = old.next_if(|row| row.sequence == sequence);
            if let Some(prior) = &prior
                && let Some((size, digest)) = parts::queue_entry_witness(entry)
                && size + QUEUE_ROW_BYTES == prior.bytes
                && digest == &prior.digest
            {
                if size > remaining {
                    return Err(StoreError::RecordCapacity);
                }
                result.bytes += prior.bytes;
                continue;
            }
            parts::encode_queue_entry(key, entry, &mut payload, remaining)?;
            let bytes = payload.len() + QUEUE_ROW_BYTES;
            result.bytes += bytes;
            if prior.is_some_and(|prior| prior.bytes == bytes && payload.starts_with(&prior.digest))
            {
                payload.clear();
            } else {
                result.changed.push(sequence);
                result.payloads.push(std::mem::take(&mut payload));
            }
        }
        result.removed.extend(old.map(|row| row.sequence));
        Ok(result)
    }
}

#[derive(Debug)]
enum TransactionError {
    Store(StoreError),
    Undrained(StoreError),
    Sql(sqlx::Error),
}

impl From<StoreError> for TransactionError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<sqlx::Error> for TransactionError {
    fn from(error: sqlx::Error) -> Self {
        Self::Sql(error)
    }
}

impl PostgresStore {
    pub(super) async fn write_native_inbox(
        &self,
        key: &str,
        expected: Option<RecordControl>,
        next: RecordControl,
        guards: WriteGuards,
        write: InboxWrite<'_>,
    ) -> Result<bool, StoreError> {
        let controls = (expected, next);
        self.request(|request| {
            self.run_inbox_transaction(
                request,
                QueueWrite::Full {
                    key,
                    controls: &controls,
                    guards,
                    write,
                },
            )
        })
        .await
    }

    pub(super) async fn read_completion(
        &self,
        key: &str,
        fence: EventFence,
        sample_cutoff: impl FnOnce() -> u64 + Send,
        budget: StorageBudget,
    ) -> Result<(u64, Option<PgRow>), StoreError> {
        PgRequest::run(&self.pool, budget, |mut request| async move {
            let position = parts::completion_position(fence);
            // Pool contention can consume the rest of a lease without
            // consuming the storage request budget.
            let now_ms = sample_cutoff();
            let cutoff = now_ms.to_be_bytes();
            let result = sqlx::query(AssertSqlSafe(Arc::clone(&self.load_inbox_completion)))
                .bind(&self.namespace)
                .bind(key)
                .bind(position.as_slice())
                .bind(fence.token.owner.as_bytes().as_slice())
                .bind(cutoff.as_slice())
                .fetch_optional(request.start()?)
                .await;
            Ok((now_ms, request.settle(result).map_err(db_error)?))
        })
        .await
    }

    pub(in crate::store) async fn prepare_completion(
        &self,
        scope: &Scope,
        fence: EventFence,
        clock: &Clock,
        budget: StorageBudget,
        retention: ReceiptRetention,
    ) -> Result<((InboxControl, u64), CompletionPlan), StoreError> {
        let key = key_with_limit(scope, self.max_scope_key_bytes)?;
        let request_budget = self.request_budget(Some(budget))?;
        let (read_started_ms, row) = self
            .read_completion(&key, fence, || clock.now(), request_budget)
            .await?;
        let row = row.ok_or(StoreError::LeaseLost)?;
        request_budget.check()?;
        let expected = decode_indexed_control(&key, &row, row.try_get(0).map_err(row_error)?, 3)?;
        let (deadline, now) = expected
            .inbox
            .completion_deadline(fence, read_started_ms, clock)?;
        let check_work = || {
            request_budget.check()?;
            deadline.check_completion_snapshot(Instant::now())
        };
        let metadata: &[u8] = row.try_get(2).map_err(row_error)?;
        let row_witness = row
            .try_get::<&[u8], _>(13)
            .map_err(row_error)?
            .try_into()
            .map_err(|_| stored_length_error())?;
        let fragment_len = |column| -> Result<usize, StoreError> {
            let len: i32 = row.try_get(column).map_err(row_error)?;
            usize::try_from(len).map_err(|_| stored_length_error())
        };
        let lengths = [fragment_len(5)?, fragment_len(6)?, metadata.len()];
        let queue_bytes = usize::try_from(row.try_get::<i64, _>(4).map_err(row_error)?)
            .map_err(|_| stored_length_error())?;
        let count = usize::try_from(row.try_get::<i64, _>(7).map_err(row_error)?)
            .map_err(|_| stored_length_error())?;
        let last: i64 = row.try_get(8).map_err(row_error)?;
        let sequence: i64 = row.try_get(9).map_err(row_error)?;
        let body: &[u8] = row.try_get(10).map_err(row_error)?;
        let mut rows =
            parts::CompletionRows::new(&key, scope, metadata, expected.inbox, check_work)?;
        rows.push(decode_u64(sequence), body, check_work)?;
        let head = ManifestRow {
            sequence,
            bytes: body.len() + QUEUE_ROW_BYTES,
            digest: body[..DIGEST_LEN]
                .try_into()
                .expect("verified queue digest"),
        };
        match (
            row.try_get(11).map_err(row_error)?,
            row.try_get(12).map_err(row_error)?,
        ) {
            (Some(sequence), Some(body)) => rows.push(decode_u64(sequence), body, check_work)?,
            (None, None) => {}
            _ => return Err(stored_length_error()),
        }
        rows.confirm_tail(count, decode_u64(last))?;
        request_budget.check()?;
        deadline.check_completion_snapshot(Instant::now())?;
        let limit = self.bind_value_budget(key.len())? - CONTROL_BYTES - QUEUE_ARRAY_BYTES;
        let remaining_queue = queue_bytes
            .checked_sub(head.bytes)
            .ok_or_else(stored_length_error)?;
        let remaining = limit
            .checked_sub(remaining_queue + lengths[0] + lengths[1])
            .ok_or_else(stored_length_error)?;
        let mut metadata = Vec::new();
        let (inbox, retained_jobs) =
            rows.finish_retaining_jobs(now, retention, &mut metadata, remaining, check_work)?;
        drop(row);
        request_budget.check()?;
        deadline.check_completion_snapshot(Instant::now())?;
        let next = RecordControl {
            version: advance_version(expected.version)?,
            inbox,
            ..expected
        };
        let guards = WriteGuards::for_inbox(expected.inbox, next.inbox, Some(deadline));
        Ok((
            (inbox, now),
            CompletionPlan {
                key,
                budget,
                expected,
                next,
                guards,
                lengths,
                queue_bytes,
                count,
                remaining_last: (count > 1).then_some(last),
                head,
                row_witness,
                metadata,
                retained_jobs,
            },
        ))
    }

    pub(in crate::store) async fn commit_completion(
        &self,
        completion: CompletionPlan,
    ) -> Result<bool, StoreError> {
        let budget = self.request_budget(Some(completion.budget))?;
        PgRequest::run(&self.pool, budget, |request| {
            self.run_inbox_transaction(request, QueueWrite::Complete(&completion))
        })
        .await
    }

    async fn run_inbox_transaction(
        &self,
        mut request: PgRequest,
        write: QueueWrite<'_>,
    ) -> Result<bool, StoreError> {
        let budget = request.budget;
        let mut retried = false;
        loop {
            let mut transaction = request
                .start()?
                .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
                .await
                .map_err(db_error)?;
            let result = match &write {
                QueueWrite::Full {
                    key,
                    controls,
                    guards,
                    write,
                } => {
                    self.write_inbox_transaction(
                        &mut transaction,
                        budget,
                        key,
                        **controls,
                        *guards,
                        write,
                    )
                    .await
                }
                QueueWrite::Complete(completion) => {
                    self.complete_inbox_transaction(&mut transaction, budget, completion)
                        .await
                }
            };
            let result = match result {
                Ok(true) => {
                    // Do not send COMMIT when the request already expired.
                    budget.check()?;
                    transaction
                        .commit()
                        .await
                        .map(|()| true)
                        .map_err(TransactionError::Sql)
                }
                result => {
                    // With no COMMIT dispatched, dropping queues a rollback.
                    drop(transaction);
                    result
                }
            };
            match result {
                Ok(written) => {
                    request.in_flight = false;
                    return Ok(written);
                }
                Err(TransactionError::Store(error)) => {
                    request.in_flight = false;
                    return Err(error);
                }
                Err(TransactionError::Undrained(error)) => return Err(error),
                Err(TransactionError::Sql(error)) => {
                    let error = request.settle::<()>(Err(error)).expect_err("SQL error");
                    if retry_aborted(&error, retried, budget) {
                        retried = true;
                    } else {
                        return Err(write_error(error));
                    }
                }
            }
        }
    }

    async fn write_inbox_transaction(
        &self,
        transaction: &mut sqlx::Transaction<'_, Postgres>,
        budget: StorageBudget,
        key: &str,
        controls: (Option<RecordControl>, RecordControl),
        guards: WriteGuards,
        write: &InboxWrite<'_>,
    ) -> Result<bool, TransactionError> {
        let (expected, next) = controls;
        let limit = self.bind_value_budget(key.len())? - CONTROL_BYTES - QUEUE_ARRAY_BYTES;
        let (old, retained_bytes) = if let Some(expected) = expected {
            let Some(row) = self
                .lock_inbox_scope(
                    transaction,
                    budget,
                    key,
                    expected,
                    write.handoff.prior(),
                    None,
                )
                .await?
            else {
                return Ok(false);
            };
            if !row.try_get::<bool, _>(6).map_err(row_error)? {
                return Err(write.handoff.different().into());
            }
            let queue_bytes: i64 = row.try_get(3).map_err(row_error)?;
            // Keep this in its own Read Committed statement: locking may
            // return a newer scope version than its statement snapshot can
            // see in the queue table.
            let old = self
                .locked_manifest(transaction, budget, key, queue_bytes, expected.inbox.head)
                .await?;
            let mut retained = 0;
            if write.state.is_none() {
                retained += row.try_get::<i32, _>(4).map_err(row_error)? as usize;
            }
            if write.handoff.next().is_none() {
                retained += row.try_get::<i32, _>(5).map_err(row_error)? as usize;
            }
            (old, retained)
        } else {
            (Vec::new(), 0)
        };

        // Encode the scope bodies and queue under one logical record budget.
        // Only changed immutable rows need a separate write bind.
        let remaining = Cell::new(limit - retained_bytes);
        let args = (|| {
            let mut args = PgArguments::default();
            args.add(&self.namespace).map_err(bind_error)?;
            args.add(key).map_err(bind_error)?;
            args.add(encode_u64(next.version)).map_err(bind_error)?;
            args.add(next.encode(key).as_slice()).map_err(bind_error)?;
            bind_fragment(&mut args, &remaining, |out, limit| {
                parts::encode_inbox_metadata(key, write.inbox, out, limit)
            })?;
            let delta = QueueDelta::plan(key, old, write.inbox, remaining.get())?;
            remaining.set(remaining.get() - delta.bytes);
            args.add(delta.bytes as i64).map_err(bind_error)?;
            if let Some(state) = write.state {
                bind_part(&mut args, key, Part::State, state, &remaining)?;
            } else {
                args.add(None::<&[u8]>).map_err(bind_error)?;
            }
            if let Some(handoff) = write.handoff.next() {
                bind_part(&mut args, key, Part::Handoff, handoff, &remaining)?;
            } else {
                args.add(None::<&[u8]>).map_err(bind_error)?;
            }
            args.add(next.ready_at_ms().map(encode_u64))
                .map_err(bind_error)?;
            Ok((args, delta))
        })();
        let (args, delta) = match args {
            Ok(bound) => bound,
            Err(StoreError::RecordCapacity) if expected.is_none() => {
                budget.check()?;
                let exists: Option<bool> =
                    sqlx::query_scalar(AssertSqlSafe(Arc::clone(&self.load_insert_probe)))
                        .bind(&self.namespace)
                        .bind(key)
                        .fetch_optional(&mut **transaction)
                        .await?;
                return if exists.is_some() {
                    Ok(false)
                } else {
                    Err(StoreError::RecordCapacity.into())
                };
            }
            Err(error) => return Err(error.into()),
        };
        if expected.is_none() {
            budget.check()?;
            let inserted = sqlx::query_with(AssertSqlSafe(Arc::clone(&self.queue.insert)), args)
                .execute(&mut **transaction)
                .await?;
            if !cas_rows_affected(inserted.rows_affected())? {
                return Ok(false);
            }
            self.locked_manifest(transaction, budget, key, 0, None)
                .await?;
            self.apply_queue_delta(transaction, budget, key, delta)
                .await?;
            if guards.is_guarded() {
                let mut args = PgArguments::default();
                guards.bind(&mut args)?;
                budget.check()?;
                let row =
                    sqlx::query_with(AssertSqlSafe(Arc::clone(&self.queue.insert_guard)), args)
                        .fetch_one(&mut **transaction)
                        .await?;
                if row.try_get::<Option<bool>, _>(0).map_err(row_error)? != Some(true) {
                    return Err(guards
                        .rejection(&row, 0, "PostgreSQL rejected a guarded insert")
                        .into());
                }
            }
            return Ok(true);
        }

        self.apply_queue_delta(transaction, budget, key, delta)
            .await?;
        self.update_locked_inbox(transaction, budget, args, guards)
            .await
    }

    async fn lock_inbox_scope(
        &self,
        transaction: &mut sqlx::Transaction<'_, Postgres>,
        budget: StorageBudget,
        key: &str,
        expected: RecordControl,
        prior_handoff: Option<&Metadata>,
        row_witness: Option<&[u8; ROW_WITNESS_BYTES]>,
    ) -> Result<Option<PgRow>, TransactionError> {
        let mut args = PgArguments::default();
        args.add(&self.namespace).map_err(bind_error)?;
        args.add(key).map_err(bind_error)?;
        let version = encode_u64(expected.version);
        args.add(version).map_err(bind_error)?;
        if let Some(prior) = prior_handoff {
            let limit = self.bind_value_budget(key.len())? - CONTROL_BYTES - QUEUE_ARRAY_BYTES;
            match bind_part(&mut args, key, Part::Handoff, prior, &Cell::new(limit)) {
                Ok(()) => {}
                Err(StoreError::RecordCapacity) => args.add(&[] as &[u8]).map_err(bind_error)?,
                Err(error) => return Err(error.into()),
            }
        } else {
            args.add(None::<&[u8]>).map_err(bind_error)?;
        }
        let expected_bytes = expected.encode(key);
        args.add(expected_bytes.as_slice()).map_err(bind_error)?;
        args.add(row_witness.map(|witness| witness.as_slice()))
            .map_err(bind_error)?;
        budget.check()?;
        let Some(row) = sqlx::query_with(AssertSqlSafe(Arc::clone(&self.queue.lock_scope)), args)
            .fetch_optional(&mut **transaction)
            .await?
        else {
            return Ok(None);
        };
        let control_bytes: &[u8] = row.try_get(0).map_err(row_error)?;
        let control = decode_control(key, version, control_bytes)?;
        if !row.try_get::<bool, _>(2).map_err(row_error)? {
            return Err(stored_length_error().into());
        }
        control.check_ready_at(row_ready_at(&row, 1)?)?;
        let same_tuple: bool = row.try_get(8).map_err(row_error)?;
        Ok((same_tuple && control_bytes == expected_bytes.as_slice()).then_some(row))
    }

    async fn complete_inbox_transaction(
        &self,
        transaction: &mut sqlx::Transaction<'_, Postgres>,
        budget: StorageBudget,
        completion: &CompletionPlan,
    ) -> Result<bool, TransactionError> {
        let CompletionPlan {
            key,
            expected,
            next,
            guards,
            lengths,
            queue_bytes,
            count,
            remaining_last,
            head,
            row_witness,
            metadata,
            retained_jobs,
            ..
        } = completion;
        let Some(row) = self
            .lock_inbox_scope(transaction, budget, key, *expected, None, Some(row_witness))
            .await?
        else {
            return Ok(false);
        };
        let stored_lengths = [
            row.try_get::<i32, _>(4).map_err(row_error)? as usize,
            row.try_get::<i32, _>(5).map_err(row_error)? as usize,
            row.try_get::<i32, _>(7).map_err(row_error)? as usize,
        ];
        if &stored_lengths != lengths
            || row.try_get::<i64, _>(3).map_err(row_error)? != *queue_bytes as i64
        {
            return Err(stored_length_error().into());
        }
        let remaining_queue = queue_bytes - head.bytes;
        let limit = self.bind_value_budget(key.len())? - CONTROL_BYTES - QUEUE_ARRAY_BYTES;
        let jobs_bytes: usize = retained_jobs
            .iter()
            .flatten()
            .map(|(source, _)| source.len())
            .sum();
        if stored_lengths[0] + stored_lengths[1] + metadata.len() + jobs_bytes + remaining_queue
            > limit
        {
            return Err(StoreError::RecordCapacity.into());
        }
        let mut args = PgArguments::default();
        args.add(&self.namespace).map_err(bind_error)?;
        args.add(key.as_str()).map_err(bind_error)?;
        args.add(encode_u64(next.version)).map_err(bind_error)?;
        args.add(next.encode(key).as_slice()).map_err(bind_error)?;
        args.add(metadata.as_slice()).map_err(bind_error)?;
        args.add(remaining_queue as i64).map_err(bind_error)?;
        args.add(next.ready_at_ms().map(encode_u64))
            .map_err(bind_error)?;
        guards.bind(&mut args)?;
        args.add(head.sequence).map_err(bind_error)?;
        args.add((head.bytes - QUEUE_ROW_BYTES) as i32)
            .map_err(bind_error)?;
        args.add(head.digest.as_slice()).map_err(bind_error)?;
        args.add((*count - 1) as i64).map_err(bind_error)?;
        args.add(next.inbox.head.map(|head| encode_u64(head.sequence)))
            .map_err(bind_error)?;
        args.add(*remaining_last).map_err(bind_error)?;
        // overlay copies its input. Insert the smaller retained slice first
        // to minimize the intermediate, regardless of its location.
        let [mut first, mut second] = retained_jobs.each_ref().map(Option::as_ref);
        if let (Some((left, _)), Some((right, _))) = (first, second)
            && left.len() > right.len()
        {
            std::mem::swap(&mut first, &mut second);
        }
        for (splice, prior) in [(first, None), (second, first)] {
            let (source_at, source_len, insert_at) = if let Some((source, insert_at)) = splice {
                let shift = prior
                    .filter(|(_, at)| at <= insert_at)
                    .map_or(0, |(range, _)| range.len());
                // PostgreSQL uses one-based bytea offsets. The record limit
                // already bounds both the source and reconstructed bytes.
                (
                    Some((source.start + 1) as i32),
                    Some(source.len() as i32),
                    Some((*insert_at + shift + 1) as i32),
                )
            } else {
                (None, None, None)
            };
            args.add(source_at).map_err(bind_error)?;
            args.add(source_len).map_err(bind_error)?;
            args.add(insert_at).map_err(bind_error)?;
        }
        budget.check()?;
        let row = sqlx::query_with(AssertSqlSafe(Arc::clone(&self.queue.complete)), args)
            .fetch_one(&mut **transaction)
            .await?;
        if row.try_get::<Option<bool>, _>(3).map_err(row_error)? != Some(true) {
            return Err(guards
                .rejection(&row, 3, "PostgreSQL did not start its locked completion")
                .into());
        }
        if !row.try_get::<bool, _>(2).map_err(row_error)? {
            return Err(stored_length_error().into());
        }
        if !row.try_get::<bool, _>(0).map_err(row_error)? {
            return Err(guards
                .rejection(&row, 1, "PostgreSQL did not complete its locked inbox")
                .into());
        }
        Ok(true)
    }

    async fn update_locked_inbox(
        &self,
        transaction: &mut sqlx::Transaction<'_, Postgres>,
        budget: StorageBudget,
        mut args: PgArguments,
        guards: WriteGuards,
    ) -> Result<bool, TransactionError> {
        guards.bind(&mut args)?;
        // Sample PostgreSQL's clock after the scope lock and any wait for
        // entry writes. Time rejection rolls back all entry effects.
        budget.check()?;
        let row = sqlx::query_with(AssertSqlSafe(Arc::clone(&self.queue.update)), args)
            .fetch_one(&mut **transaction)
            .await?;
        if !row.try_get::<bool, _>(0).map_err(row_error)? {
            return Err(guards
                .rejection(&row, 1, "PostgreSQL did not update its locked inbox")
                .into());
        }
        Ok(true)
    }

    async fn locked_manifest(
        &self,
        transaction: &mut sqlx::Transaction<'_, Postgres>,
        budget: StorageBudget,
        key: &str,
        bytes: i64,
        head: Option<InboxHead>,
    ) -> Result<Vec<ManifestRow>, TransactionError> {
        let limit = bytes / (DIGEST_LEN + QUEUE_ROW_BYTES + 1) as i64 + 1;
        budget.check()?;
        let rows = sqlx::query(AssertSqlSafe(Arc::clone(&self.queue.manifest)))
            .bind(&self.namespace)
            .bind(key)
            .bind(limit)
            .fetch(&mut **transaction);
        let mut rows = rows;
        let mut manifest = Vec::new();
        let mut total = 0i64;
        let mut previous = None;
        while let Some(row) = rows.try_next().await? {
            let row = ManifestRow::decode(row).map_err(TransactionError::Undrained)?;
            total += row.bytes as i64;
            if total > bytes || previous.is_some_and(|prior| row.sequence <= prior) {
                // Stop on corruption without returning a connection that is
                // still receiving rows to the pool.
                return Err(TransactionError::Undrained(stored_length_error()));
            }
            previous = Some(row.sequence);
            manifest.push(row);
        }
        if total != bytes
            || manifest.first().map(|row| decode_u64(row.sequence))
                != head.map(|head| head.sequence)
        {
            return Err(stored_length_error().into());
        }
        Ok(manifest)
    }

    async fn apply_queue_delta(
        &self,
        transaction: &mut sqlx::Transaction<'_, Postgres>,
        budget: StorageBudget,
        key: &str,
        delta: QueueDelta,
    ) -> Result<(), TransactionError> {
        let QueueDelta {
            removed,
            changed,
            payloads,
            ..
        } = delta;
        if !removed.is_empty() {
            budget.check()?;
            let result = sqlx::query(AssertSqlSafe(Arc::clone(&self.queue.delete)))
                .bind(&self.namespace)
                .bind(key)
                .bind(removed.as_slice())
                .execute(&mut **transaction)
                .await?;
            if result.rows_affected() != removed.len() as u64 {
                return Err(stored_length_error().into());
            }
        }
        if !changed.is_empty() {
            let args = sqlx::query(AssertSqlSafe(Arc::clone(&self.queue.upsert)))
                .bind(&self.namespace)
                .bind(key)
                .bind(changed.as_slice())
                .bind(payloads.as_slice());
            drop(payloads);
            budget.check()?;
            let result = args.execute(&mut **transaction).await?;
            if result.rows_affected() != changed.len() as u64 {
                return Err(stored_length_error().into());
            }
        }
        Ok(())
    }
}
