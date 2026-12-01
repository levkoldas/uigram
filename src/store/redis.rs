//! Redis CAS keeps scope metadata in a namespace hash and queue bodies in indexed per-scope hashes.
//! Durability depends on Redis persistence, replication and no-eviction settings.
use std::sync::{
    LazyLock,
    atomic::{AtomicBool, Ordering},
};

use super::{
    parts::{self, Part},
    *,
};
use crate::lifecycle::handoff::handoff_job_limit;
use async_trait::async_trait;
use deadpool_redis::{
    Config, Connection, HookError, Pool, PoolConfig, PoolError, Runtime,
    redis::{self, RedisWrite, Script, Value},
};

// Redis defaults: 512 MiB per RESP bulk string and 1 GiB for the input buffer.
const MAX_BULK_BYTES: usize = 512 * 1024 * 1024;
const MAX_QUERY_BYTES: usize = 2 * MAX_BULK_BYTES - 1;
// A 1,024-row scan returns at most about 4 MiB of keys, even for ready
// members with an eight-byte deadline prefix.
const MAX_SCOPE_KEY_BYTES: usize = 4096;
// A bulk string at the maximum length has 14 framing bytes. This also
// covers the array header and lets us budget without formatting lengths.
const RESP_FRAME_BYTES: usize = 16;
const VERSION_DIGITS: usize = 20;
const STATE_INBOX_MODE: &str = "state_inbox";
const STATE_HANDOFF_MODE: &str = "state_handoff";
const DEFAULT_POOL_TIMEOUT: Duration = Duration::from_secs(5);
const OPEN_TIMEOUT: &str = "Redis store opening timed out";
const REQUEST_TIMEOUT: &str = "Redis store request timed out";

const CAS_SOURCE: &str = concat!(
    include_str!("redis/common.lua"),
    include_str!("redis/cas.lua")
);
static CAS: LazyLock<Script> = LazyLock::new(|| Script::new(CAS_SOURCE));

const READ_SOURCE: &str = concat!(
    "#!lua flags=no-writes\n",
    include_str!("redis/common.lua"),
    include_str!("redis/read.lua"),
);
static READ: LazyLock<Script> = LazyLock::new(|| Script::new(READ_SOURCE));

mod queue;

#[derive(Clone, Copy)]
enum Operation {
    Open(StorageBudget),
    Read,
    Cas(WriteGuards),
}

enum Payload<'a> {
    Full(&'a Record),
    State(&'a State, Option<&'a Partition>),
    Inbox(&'a Partition),
    Handoff(&'a Metadata),
    HandoffInstall(&'a State, Option<&'a Partition>, &'a Metadata),
}

pub(super) struct CompletionPlan {
    key: String,
    budget: StorageBudget,
    expected: RecordControl,
    next: RecordControl,
    guards: WriteGuards,
    queue: queue::Completion,
}

/// Redis-backed records. Requires Redis 7.0 or a compatible server (such as
/// Valkey) for read-only scripts and ACL preflight. Restricted ACLs must
/// allow `EVALSHA_RO`, `EVAL_RO`, `EVALSHA` and `EVAL`, the scripts' reads
/// and writes on the namespace keys, including `<records key>:queue:<scope key>`
/// hashes and `<records key>:queue-order:<scope key>` sorted sets, and allow
/// `TIME` for expiry-guarded writes.
/// Store keys must not be evicted, and keys and fields must not expire.
/// Canonical scope keys are limited to 4,096 bytes so scan pages stay bounded.
pub struct RedisStore {
    pool: Pool,
    // The empty hash field is reserved; all others are tagged scope keys.
    records: String,
    index: String,
    ready: String,
    cas_cached: AtomicBool,
}

fn db_error(error: impl std::fmt::Display) -> StoreError {
    StoreError::Unavailable(error.to_string())
}

fn inconsistent_namespace() -> StoreError {
    StoreError::Corrupt(
        "Redis record or lexicographic index inconsistent (check persistence and eviction settings)"
            .into(),
    )
}

fn pool_error(error: PoolError) -> StoreError {
    match error {
        PoolError::Backend(error) | PoolError::PostCreateHook(HookError::Backend(error)) => {
            redis_error(error)
        }
        PoolError::Closed => StoreError::Invalid("Redis pool is closed".into()),
        PoolError::NoRuntimeSpecified => {
            StoreError::Invalid("Redis pool requires a runtime".into())
        }
        error => db_error(error),
    }
}

fn redis_error(error: redis::RedisError) -> StoreError {
    let detail = error.detail();
    // Redis can report a subcommand's ACL denial as a generic Lua error
    // rather than the NOPERM used for command and key checks outside Lua.
    let code = match error.code() {
        Some("ERR")
            if detail.is_some_and(|detail| {
                detail.starts_with("ACL failure in script: ")
                    || detail.starts_with("The user executing the script ")
            }) =>
        {
            Some("NOPERM")
        }
        code => code,
    };
    match code {
        Some("NOAUTH" | "WRONGPASS") => StoreError::Invalid("Redis authentication failed".into()),
        Some("UIGRAM_UNSUPPORTED") => {
            StoreError::Invalid("Uigram requires Redis 7.0 or a compatible server".into())
        }
        Some("ERR")
            if detail.is_some_and(|detail| {
                detail.starts_with("unknown command 'EVALSHA_RO',")
                    || detail.starts_with("unknown command 'EVAL_RO',")
                    || detail.starts_with("unknown command 'EVALSHA',")
                    || detail.starts_with("unknown command 'EVAL',")
                    || detail.starts_with("Unknown Redis command called from script")
                    || detail.starts_with("This Redis command is not allowed from script")
                    || detail.starts_with("Invalid command passed to redis.acl_check_cmd()")
            }) =>
        {
            StoreError::Invalid("Redis server does not support Uigram's script commands".into())
        }
        Some("ERR")
            if matches!(
                detail,
                Some("DB index is out of range" | "SELECT is not allowed in cluster mode")
            ) =>
        {
            StoreError::Invalid("invalid Redis database selection".into())
        }
        Some("ERR") if detail == Some("Protocol error: invalid bulk length") => {
            StoreError::Invalid("Redis rejected a bulk argument length".into())
        }
        Some("CROSSSLOT") => {
            StoreError::Invalid("Redis did not route the record namespace to a single slot".into())
        }
        Some("WRONGTYPE") => {
            StoreError::Corrupt("unexpected Redis record or index key type".into())
        }
        Some("UIGRAM_CORRUPT") => inconsistent_namespace(),
        Some("OOM") => StoreError::Capacity,
        Some("NOPERM") => {
            StoreError::Invalid("Redis store user lacks permission for the operation".into())
        }
        _ if error.kind() == redis::ErrorKind::AuthenticationFailed => {
            StoreError::Invalid("Redis authentication failed".into())
        }
        _ if matches!(
            error.kind(),
            redis::ErrorKind::InvalidClientConfig | redis::ErrorKind::RESP3NotSupported
        ) =>
        {
            StoreError::Invalid("invalid Redis connection configuration".into())
        }
        _ => StoreError::Unavailable("Redis store request failed".into()),
    }
}

fn reply_error() -> StoreError {
    StoreError::Corrupt("invalid Redis record or index reply".into())
}

fn reply_array(value: Value) -> Result<Vec<Value>, StoreError> {
    match value {
        Value::Array(values) => Ok(values),
        _ => Err(reply_error()),
    }
}

fn reply_fields<const N: usize>(value: Value) -> Result<[Value; N], StoreError> {
    reply_array(value)?.try_into().map_err(|_| reply_error())
}

fn reply_key(key: &Value) -> Result<ScopeKeyRef<'_>, StoreError> {
    match key {
        Value::BulkString(bytes) => Ok(ScopeKeyRef::Raw(bytes)),
        _ => Err(reply_error()),
    }
}

fn reply_ready_key(value: &Value) -> Result<(u64, ScopeKeyRef<'_>), StoreError> {
    let Value::BulkString(member) = value else {
        return Err(reply_error());
    };
    let (at_ms, scope) = split_ready_member(member).ok_or_else(reply_error)?;
    Ok((at_ms, ScopeKeyRef::Raw(scope)))
}

fn write_deadline(command: &mut redis::Cmd, deadline: Option<u64>) {
    let bytes = deadline.map(u64::to_be_bytes);
    command.arg(bytes.as_ref().map_or(&[][..], |bytes| bytes.as_slice()));
}

fn write_part(
    command: &mut redis::Cmd,
    encode: impl FnOnce(&mut Vec<u8>, usize) -> Result<(), StoreError>,
    bytes: &mut Vec<u8>,
    limit: usize,
) -> Result<usize, StoreError> {
    encode(bytes, limit.min(MAX_BULK_BYTES))?;
    let length = bytes.len();
    command.arg(bytes.as_slice());
    bytes.clear();
    Ok(length)
}

fn parse_decimal_u64(bytes: &[u8]) -> Option<u64> {
    if bytes.len() > VERSION_DIGITS
        || bytes.starts_with(b"+")
        || (bytes.len() > 1 && bytes[0] == b'0')
    {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

fn decode_control(key: &str, values: [Value; 2]) -> Result<Option<RecordControl>, StoreError> {
    use Value::{Boolean, BulkString, Nil};

    match values {
        // RESP2 and RESP3 represent Lua's missing reply differently.
        [Nil | Boolean(false), Nil | Boolean(false)] => Ok(None),
        [BulkString(version), BulkString(bytes)] => {
            let version = parse_decimal_u64(&version)
                .ok_or_else(|| StoreError::Corrupt("invalid Redis record revision".into()))?;
            let control = RecordControl::decode(key, &bytes)?;
            if version != control.version {
                return Err(StoreError::Corrupt(
                    "Redis revision differs from the record control".into(),
                ));
            }
            Ok(Some(control))
        }
        _ => Err(inconsistent_namespace()),
    }
}

fn decode_state(key: &str, row: Value) -> Result<Option<StateRow>, StoreError> {
    let [version, control, state] = reply_fields(row)?;
    decode_state_payload(key, decode_control(key, [version, control])?, state)
}

fn decode_batched_state(key: &str, _: &Scope, row: Value) -> Result<Option<StateRow>, StoreError> {
    let [version, control, state, deadline] = reply_fields(row)?;
    decode_state_payload(
        key,
        decode_indexed_control(key, [version, control, deadline])?,
        state,
    )
}

fn decode_state_payload(
    key: &str,
    control: Option<RecordControl>,
    state: Value,
) -> Result<Option<StateRow>, StoreError> {
    use Value::{Boolean, BulkString, Nil};

    match (control, state) {
        (None, Nil | Boolean(false)) => Ok(None),
        (Some(control), BulkString(state)) => control
            .restore_state(parts::decode(key, Part::State, &state)?)
            .map(Some),
        _ => Err(inconsistent_namespace()),
    }
}

fn decode_deadline(value: Value) -> Result<Option<u64>, StoreError> {
    match value {
        Value::Nil | Value::Boolean(false) => Ok(None),
        Value::BulkString(bytes) => Ok(Some(u64::from_be_bytes(
            bytes.as_slice().try_into().map_err(|_| reply_error())?,
        ))),
        _ => Err(reply_error()),
    }
}

fn decode_indexed_control(
    key: &str,
    [version, control, deadline]: [Value; 3],
) -> Result<Option<RecordControl>, StoreError> {
    let control = decode_control(key, [version, control])?;
    let deadline = decode_deadline(deadline)?;
    if let Some(control) = control {
        control.check_ready_at(deadline)?;
    } else if deadline.is_some() {
        return Err(inconsistent_namespace());
    }
    Ok(control)
}

fn decode_handoff(
    key: &str,
    scope: &Scope,
    [version, control, handoff, deadline]: [Value; 4],
) -> Result<Option<HandoffRow>, StoreError> {
    use Value::{Boolean, BulkString, Nil};

    match (
        decode_indexed_control(key, [version, control, deadline])?,
        handoff,
    ) {
        (None, Nil | Boolean(false)) => Ok(None),
        (Some(control), BulkString(handoff)) => control
            .restore_handoff(scope, parts::decode(key, Part::Handoff, &handoff)?)
            .map(Some),
        _ => Err(inconsistent_namespace()),
    }
}

fn decode_handoff_destination(
    key: &str,
    scope: &Scope,
    revision: Option<u64>,
    additional_jobs: usize,
    now_ms: u64,
    reply: Value,
) -> Result<Option<HandoffDestinationRow>, StoreError> {
    use Value::{Boolean, BulkString, Nil};

    let [version, control, handoff, deadline, state, inbox] = reply_fields(reply)?;
    let row = decode_handoff(key, scope, [version, control, handoff, deadline])?;
    let (row, state, inbox) = match (row, state, inbox) {
        (None, Nil | Boolean(false), Nil | Boolean(false)) => return Ok(None),
        (Some(row), state, inbox) => (row, state, inbox),
        _ => return Err(inconsistent_namespace()),
    };
    let matches = row
        .control
        .handoff_destination_loads_bodies(revision, additional_jobs, now_ms);
    let (state, inbox) = match (matches, additional_jobs != 0, state, inbox) {
        (false, _, Nil | Boolean(false), Nil | Boolean(false)) => {
            return Ok(Some(HandoffDestinationRow { row, bodies: None }));
        }
        (true, false, BulkString(state), Nil | Boolean(false)) => (state, None),
        (true, true, BulkString(state), inbox @ Value::Array(_)) => (state, Some(inbox)),
        _ => return Err(inconsistent_namespace()),
    };
    let state = row
        .control
        .restore_state(parts::decode(key, Part::State, &state)?)?
        .state;
    let inbox = inbox
        .map(|bytes| {
            let inbox = queue::decode(key, scope, &bytes, row.control.inbox)?;
            row.control.restore_inbox(inbox).map(|row| row.inbox)
        })
        .transpose()?;
    let bodies = Some(HandoffDestinationBodies { state, inbox });
    Ok(Some(HandoffDestinationRow { row, bodies }))
}

fn decode_inbox(key: &str, scope: &Scope, row: Value) -> Result<Option<InboxRow>, StoreError> {
    use Value::{Boolean, Nil};

    let [version, control, inbox, deadline] = reply_fields(row)?;
    match (decode_control(key, [version, control])?, [inbox, deadline]) {
        (None, [Nil | Boolean(false), Nil | Boolean(false)]) => Ok(None),
        (Some(control), [inbox @ Value::Array(_), deadline]) => {
            control.check_ready_at(decode_deadline(deadline)?)?;
            let inbox = queue::decode(key, scope, &inbox, control.inbox)?;
            control.restore_inbox(inbox).map(Some)
        }
        _ => Err(inconsistent_namespace()),
    }
}

fn decode_retired_inbox(
    key: &str,
    scope: &Scope,
    id: OperationId,
    row: Value,
) -> Result<(InboxRow, crate::lifecycle::handoff::Receipt), StoreError> {
    use Value::{Boolean, BulkString, Nil};

    let [version, control, inbox, handoff, deadline] = reply_fields(row)?;
    match (
        decode_control(key, [version, control])?,
        [inbox, handoff, deadline],
    ) {
        (
            None,
            [
                Nil | Boolean(false),
                Nil | Boolean(false),
                Nil | Boolean(false),
            ],
        ) => Err(StoreError::Conflict),
        (
            Some(control),
            [
                inbox @ (Value::Array(_) | Nil | Boolean(false)),
                BulkString(handoff),
                deadline,
            ],
        ) => {
            control.check_ready_at(decode_deadline(deadline)?)?;
            let metadata = parts::decode(key, Part::Handoff, &handoff)?;
            control.restore_retired_inbox(scope, id, metadata, || {
                queue::decode(key, scope, &inbox, control.inbox)
            })
        }
        _ => Err(inconsistent_namespace()),
    }
}

fn decode_record(key: &str, scope: &Scope, row: Value) -> Result<Option<Record>, StoreError> {
    use Value::{Boolean, BulkString, Nil};

    let [version, control, state, inbox, handoff, deadline] = reply_fields(row)?;
    match (
        decode_control(key, [version, control])?,
        [state, inbox, handoff, deadline],
    ) {
        (
            None,
            [
                Nil | Boolean(false),
                Nil | Boolean(false),
                Nil | Boolean(false),
                Nil | Boolean(false),
            ],
        ) => Ok(None),
        (
            Some(control),
            [
                BulkString(state),
                inbox @ Value::Array(_),
                BulkString(handoff),
                deadline,
            ],
        ) if [state.len(), handoff.len()]
            .into_iter()
            .all(|n| n <= MAX_BULK_BYTES)
            && state.len() + handoff.len() <= MAX_QUERY_BYTES =>
        {
            control.check_ready_at(decode_deadline(deadline)?)?;
            let record = control.restore(
                scope,
                parts::decode(key, Part::State, &state)?,
                queue::decode(key, scope, &inbox, control.inbox)?,
                parts::decode(key, Part::Handoff, &handoff)?,
            )?;
            Ok(Some(record))
        }
        _ => Err(inconsistent_namespace()),
    }
}

fn decode_batch_reply<T: Clone>(
    scopes: &[Scope],
    keys: &BatchKeys,
    reply: Value,
    decode: impl Fn(&str, &Scope, Value) -> Result<Option<T>, StoreError>,
) -> Result<Vec<Option<T>>, StoreError> {
    let [status, rows] = reply_fields(reply)?;
    let rows = reply_array(rows)?;
    if rows.len() != keys.count {
        return Err(StoreError::Corrupt(
            "unexpected Redis record batch size".into(),
        ));
    }
    match status {
        Value::Int(0) => {
            for (group, row) in keys.groups().zip(rows) {
                decode_indexed_control(group.key, reply_fields(row)?)?;
            }
            Err(StoreError::BatchCapacity)
        }
        Value::Int(1) => {
            let mut records = keys.empty_records();
            for (group, row) in keys.groups().zip(rows) {
                records[group.index] = decode(group.key, &scopes[group.index], row)?;
            }
            Ok(keys.finish(records))
        }
        _ => Err(reply_error()),
    }
}

fn cas_result(
    key: &str,
    tracks_ready: bool,
    guards: WriteGuards,
    value: Value,
) -> Result<bool, StoreError> {
    match value {
        Value::Array(_) => {
            let ([version, control], deadline) = if tracks_ready {
                let [version, control, deadline] = reply_fields(value)?;
                ([version, control], Some(deadline))
            } else {
                (reply_fields(value)?, None)
            };
            let control =
                decode_control(key, [version, control])?.ok_or_else(inconsistent_namespace)?;
            if let Some(deadline) = deadline {
                control.check_ready_at(decode_deadline(deadline)?)?;
            }
            Ok(false)
        }
        Value::Int(0) => Ok(false),
        Value::Int(1) => Ok(true),
        Value::Int(-1) => Err(inconsistent_namespace()),
        Value::Int(-2) => Err(StoreError::RecordCapacity),
        Value::Int(-3) => Err(guards.expiry_error()),
        Value::Int(-4) => Err(handoff_replacement_error()),
        Value::Int(-5) => Err(handoff_snapshot_error()),
        Value::BulkString(until) => Err(StoreError::Busy {
            until_ms: parse_decimal_u64(&until).ok_or_else(reply_error)?,
        }),
        _ => Err(reply_error()),
    }
}

fn request_budget(pool: &Pool, reason: &'static str) -> Result<StorageBudget, StoreError> {
    // A zero wait is Deadpool's nonblocking checkout mode, not a zero
    // deadline for the rest of the operation.
    let timeout = pool
        .timeouts()
        .wait
        .filter(|timeout| !timeout.is_zero())
        .unwrap_or(DEFAULT_POOL_TIMEOUT);
    StorageBudget::new(timeout, reason)
}

struct ScriptConnection {
    pooled: Option<Connection>,
    discard: bool,
}

impl ScriptConnection {
    async fn reply(&mut self, cmd: &redis::Cmd) -> redis::RedisResult<Value> {
        self.discard = true;
        let result = self
            .pooled
            .as_mut()
            .expect("checked-out Redis connection")
            .send_packed_command(cmd)
            .await;
        self.discard = result
            .as_ref()
            .is_err_and(|error| error.is_timeout() || error.is_unrecoverable_error());
        // These scripts use redis.call: any server error is top-level.
        match result {
            Ok(Value::ServerError(error)) => Err(error.into()),
            other => other,
        }
    }
}

impl Drop for ScriptConnection {
    fn drop(&mut self) {
        if self.discard
            && let Some(connection) = self.pooled.take()
        {
            // An abandoned command may still run. Don't leave its unread
            // reply ahead of the next checkout's recycle probe.
            drop(Connection::take(connection));
        }
    }
}

impl RedisStore {
    /// Open a store with a new pool of capacity `1..=4096`.
    ///
    /// Use [`Self::from_pool`] to supply a caller-configured pool.
    ///
    /// # Errors
    ///
    /// An out-of-range capacity returns [`StoreError::Invalid`] before creating
    /// the pool or connecting.
    pub async fn connect(
        url: &str,
        namespace: &str,
        max_connections: usize,
    ) -> Result<Self, StoreError> {
        validate_pool_capacity(max_connections as u64)?;
        let mut config = Config::from_url(url);
        let mut pool = PoolConfig::new(max_connections);
        pool.timeouts.wait = Some(DEFAULT_POOL_TIMEOUT);
        pool.timeouts.create = Some(DEFAULT_POOL_TIMEOUT);
        config.pool = Some(pool);
        let pool = config
            .create_pool(Some(Runtime::Tokio1))
            .map_err(|_| StoreError::Invalid("invalid Redis connection configuration".into()))?;
        Self::from_pool(pool, namespace).await
    }

    /// Open with a caller-configured pool connected to the Redis writer.
    ///
    /// The pool must have capacity and keep all connections on the same
    /// database. Do not issue `SELECT` on a borrowed connection; the pool
    /// does not reset database selection.
    /// A positive pool wait timeout bounds each operation from checkout through
    /// its reply, including validation at startup. Unset or nonblocking pool
    /// waits use a five-second operation deadline.
    pub async fn from_pool(pool: Pool, namespace: &str) -> Result<Self, StoreError> {
        if namespace.is_empty()
            || namespace.len() > 128
            || !namespace
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
        {
            return Err(StoreError::Invalid(
                "Redis namespace requires 1..=128 letters, digits, hyphens, underscores or dots"
                    .into(),
            ));
        }
        if !pool.is_closed() && pool.status().max_size == 0 {
            return Err(StoreError::Invalid("Redis pool has zero capacity".into()));
        }
        let budget = request_budget(&pool, OPEN_TIMEOUT)?;
        let prefix = format!("uigram:{{{namespace}}}");
        let store = Self {
            pool,
            records: format!("{prefix}:records"),
            index: format!("{prefix}:index"),
            ready: format!("{prefix}:ready"),
            cas_cached: AtomicBool::new(false),
        };
        let sample = store
            .invoke(Operation::Open(budget), "open", |command| {
                command
                    .arg(READ.get_hash())
                    .arg(CAS.get_hash())
                    .arg(CAS_SOURCE);
                Ok(())
            })
            .await?;
        for sample in reply_array(sample)? {
            let [key, row] = reply_fields(sample)?;
            let key = reply_key(&key)?.as_str()?;
            validate_stored_scope_key(key)?;
            decode_indexed_control(key, reply_fields(row)?)?.ok_or_else(inconsistent_namespace)?;
        }
        budget.check()?;
        Ok(store)
    }
    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    fn full_payload_budget(&self, key: &str) -> usize {
        // Full CAS uses 18 fixed arguments, before row deltas and the
        // optional prior handoff. Include the EVAL fallback's script body.
        let script_args = 18;
        let size_limit_digits = MAX_QUERY_BYTES.ilog10() as usize + 1;
        MAX_QUERY_BYTES
            - (7 + script_args) * RESP_FRAME_BYTES
            - "EVALSHA".len()
            - CAS_SOURCE.len()
            - 1
            - self.records.len()
            - self.index.len()
            - self.ready.len()
            - STATE_HANDOFF_MODE.len()
            - key.len()
            - (4 * VERSION_DIGITS + 3 * size_limit_digits)
            - 2 * parts::CONTROL_LEN
            - 2 * DEADLINE_BYTES
            - queue::OBSERVATION_BYTES
    }

    fn command(&self, verb: &str, script: &str, operation: Operation, mode: &str) -> redis::Cmd {
        // Write arguments directly into the command. ScriptInvocation would
        // stage a second argument buffer, including the full CAS payload.
        let mut command = redis::cmd(verb);
        command
            .arg(script)
            .arg(3)
            .arg(&self.records)
            .arg(&self.index)
            .arg(&self.ready)
            .arg(mode);
        if let Operation::Cas(guards) = operation {
            if let Some(expires_at_ms) = guards.expires_at_ms() {
                command.arg(expires_at_ms);
            } else {
                command.arg("");
            }
            if let Some(not_before_ms) = guards.not_before_ms {
                command.arg(not_before_ms);
            } else {
                command.arg("");
            }
        } else {
            command
                .arg(MAX_SCOPE_KEY_BYTES)
                .arg(parts::CONTROL_LEN)
                .arg(MAX_BULK_BYTES)
                .arg(parts::DIGEST_LEN);
        }
        command
    }

    async fn invoke(
        &self,
        operation: Operation,
        mode: &str,
        args: impl Fn(&mut redis::Cmd) -> Result<(), StoreError>,
    ) -> Result<Value, StoreError> {
        self.invoke_with(operation, |verb, script| {
            let mut command = self.command(verb, script, operation, mode);
            args(&mut command)?;
            Ok(command)
        })
        .await
    }

    async fn invoke_with(
        &self,
        operation: Operation,
        build: impl FnMut(&str, &str) -> Result<redis::Cmd, StoreError>,
    ) -> Result<Value, StoreError> {
        let budget = match operation {
            Operation::Open(budget) => budget,
            _ => request_budget(&self.pool, REQUEST_TIMEOUT)?,
        };
        self.invoke_with_budget(operation, budget, build).await
    }

    async fn invoke_with_budget(
        &self,
        operation: Operation,
        budget: StorageBudget,
        mut build: impl FnMut(&str, &str) -> Result<redis::Cmd, StoreError>,
    ) -> Result<Value, StoreError> {
        let work = async {
            // Only checked-out connections may allocate an encoded write.
            let mut connection = ScriptConnection {
                pooled: Some(self.pool.get().await.map_err(pool_error)?),
                discard: false,
            };
            budget.check()?;
            let (verb, script, source_fallback) = match operation {
                // Opening always needs the validation script. Send its source up
                // front so a fresh server needs only one validation request.
                Operation::Open(_) => ("EVAL_RO", READ_SOURCE, None),
                Operation::Read => (
                    "EVALSHA_RO",
                    READ.get_hash(),
                    Some(("EVAL_RO", READ_SOURCE)),
                ),
                // Do not send a full replacement with an untested script SHA.
                Operation::Cas(_) if !self.cas_cached.load(Ordering::Relaxed) => {
                    ("EVAL", CAS_SOURCE, None)
                }
                Operation::Cas(_) => ("EVALSHA", CAS.get_hash(), Some(("EVAL", CAS_SOURCE))),
            };
            let mut refresh_cache =
                matches!(operation, Operation::Cas(_)) && source_fallback.is_none();
            let command = build(verb, script)?;
            budget.check()?;
            let result = match (connection.reply(&command).await, source_fallback) {
                (Err(error), Some((source_verb, source)))
                    if error.kind()
                        == redis::ErrorKind::Server(redis::ServerErrorKind::NoScript) =>
                {
                    if matches!(operation, Operation::Cas(_)) {
                        self.cas_cached.store(false, Ordering::Relaxed);
                        refresh_cache = true;
                    }
                    // NOSCRIPT proves the command did not execute; do not retry an
                    // ambiguous connection error from a potentially committed CAS.
                    // Run the source directly, without a separate cache load that
                    // can be invalidated before the next request.
                    drop(command);
                    budget.check()?;
                    let retry = build(source_verb, source)?;
                    budget.check()?;
                    connection.reply(&retry).await
                }
                (result, _) => result,
            };
            if refresh_cache && result.is_ok() {
                self.cas_cached.store(true, Ordering::Relaxed);
            }
            result.map_err(redis_error)
        };
        budget.acknowledge(work).await
    }

    async fn read_point(&self, mode: &str, key: &str) -> Result<Value, StoreError> {
        self.invoke(Operation::Read, mode, |command| {
            command.arg(key);
            Ok(())
        })
        .await
    }

    async fn load_key(&self, key: &str, scope: &Scope) -> Result<Option<Record>, StoreError> {
        decode_record(key, scope, self.read_point("point", key).await?)
    }

    async fn load_control_key(&self, key: &str) -> Result<Option<RecordControl>, StoreError> {
        decode_control(key, reply_fields(self.read_point("control", key).await?)?)
    }

    async fn read_head(
        &self,
        key: &str,
        now_ms: u64,
        max_attempts: Option<u32>,
        budget: StorageBudget,
    ) -> Result<(Option<RecordControl>, Value), StoreError> {
        let [version, control, inbox, deadline] = reply_fields(
            self.invoke_with_budget(Operation::Read, budget, |verb, script| {
                let mut command = self.command(verb, script, Operation::Read, "inbox_head");
                command
                    .arg(key)
                    .arg(parts::CONTROL_FLAGS_OFFSET + 1)
                    .arg(parts::FROZEN_FLAG)
                    .arg(parts::CONTROL_INBOX_FLAGS_OFFSET + 1)
                    .arg(parts::CLAIM_HEAD_FLAGS)
                    .arg(parts::CONTROL_HEAD_DUE_OFFSET + 1)
                    .arg(parts::CONTROL_INBOX_EXPIRY_OFFSET + 1)
                    .arg(now_ms.to_be_bytes().as_slice())
                    .arg(parts::INBOX_CORE_FIXED_BYTES)
                    .arg(parts::INBOX_HEAD_SIZE_OFFSET + 1)
                    .arg(parts::INBOX_CORE_SIZE_OFFSET + 1)
                    .arg(parts::INBOX_HEAD_JOB_OFFSET + 1)
                    .arg(parts::CONTROL_HEAD_ATTEMPTS_OFFSET + 1)
                    .arg(max_attempts.map_or(-1, i64::from));
                Ok(command)
            })
            .await?,
        )?;
        budget.check()?;
        Ok((
            decode_indexed_control(key, [version, control, deadline])?,
            inbox,
        ))
    }

    async fn read_head_tail(
        &self,
        key: &str,
        version: u64,
        control: &[u8],
        snapshot: &queue::HeadSnapshot,
        budget: StorageBudget,
    ) -> Result<Value, StoreError> {
        self.invoke_with_budget(Operation::Read, budget, |verb, script| {
            let mut command = self.command(verb, script, Operation::Read, "inbox_head_tail");
            command.arg(key).arg(version).arg(control);
            snapshot.bind_tail(&mut command);
            Ok(command)
        })
        .await
    }

    async fn read_completion(
        &self,
        key: &str,
        fence: EventFence,
        mut sample_cutoff: impl FnMut() -> u64 + Send,
        budget: StorageBudget,
    ) -> Result<(u64, Value), StoreError> {
        let operation = Operation::Read;
        let mut dispatched_at = None;
        let reply = self
            .invoke_with_budget(operation, budget, |verb, script| {
                // The builder runs after checkout and again after NOSCRIPT.
                // Interpret the reply using the same cutoff as the command sent.
                let now_ms = sample_cutoff();
                dispatched_at = Some(now_ms);
                let mut command = self.command(verb, script, operation, "inbox_completion");
                command
                    .arg(key)
                    .arg(parts::CONTROL_INBOX_POSITION_OFFSET + 1)
                    .arg(parts::completion_position(fence).as_slice())
                    .arg(parts::CONTROL_INBOX_OWNER_OFFSET + 1)
                    .arg(fence.token.owner.as_bytes().as_slice())
                    .arg(parts::CONTROL_INBOX_EXPIRY_OFFSET + 1)
                    .arg(now_ms.to_be_bytes().as_slice())
                    .arg(parts::CONTROL_INBOX_FLAGS_OFFSET + 1)
                    .arg(parts::INBOX_LEASE_FLAG);
                Ok(command)
            })
            .await?;
        Ok((
            dispatched_at.expect("successful completion read was dispatched"),
            reply,
        ))
    }

    async fn read_completion_tail(
        &self,
        key: &str,
        version: u64,
        control: &[u8],
        snapshot: &queue::CompletionSnapshot,
        mut sample_cutoff: impl FnMut() -> Result<u64, StoreError> + Send,
        budget: StorageBudget,
    ) -> Result<Value, StoreError> {
        let operation = Operation::Read;
        self.invoke_with_budget(operation, budget, |verb, script| {
            let now_ms = sample_cutoff()?;
            let mut command = self.command(verb, script, operation, "inbox_completion_tail");
            command.arg(key).arg(version).arg(control);
            snapshot.bind_tail(&mut command);
            command
                .arg(parts::CONTROL_INBOX_EXPIRY_OFFSET + 1)
                .arg(now_ms.to_be_bytes().as_slice());
            Ok(command)
        })
        .await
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
        let budget = request_budget(&self.pool, REQUEST_TIMEOUT)?.limit(Some(budget));
        let (read_started_ms, reply) = self
            .read_completion(&key, fence, || clock.now(), budget)
            .await?;
        budget.check()?;
        let [version, control, inbox, deadline] = reply_fields(reply)?;
        let expected = decode_indexed_control(&key, [version, control, deadline])?
            .ok_or(StoreError::LeaseLost)?;
        let (deadline, now) = expected
            .inbox
            .completion_deadline(fence, read_started_ms, clock)?;
        let check_work = || {
            budget.check()?;
            deadline.check_completion_snapshot(Instant::now())
        };
        let mut snapshot = queue::CompletionSnapshot::decode(inbox)?;
        if snapshot.needs_tail() {
            let bytes = expected.encode(&key);
            while snapshot.needs_tail() {
                deadline.check_completion_snapshot(Instant::now())?;
                let page = self
                    .read_completion_tail(
                        &key,
                        expected.version,
                        &bytes,
                        &snapshot,
                        || {
                            let page_start = Instant::now();
                            deadline.check_completion_snapshot(page_start)?;
                            Ok(clock.now_at(page_start))
                        },
                        budget,
                    )
                    .await?;
                budget.check()?;
                snapshot.advance(&key, page, check_work).await?;
            }
        }
        deadline.check_completion_snapshot(Instant::now())?;
        let (inbox, queue) = queue::Completion::prepare(
            &key,
            scope,
            snapshot,
            expected.inbox,
            (now, retention),
            self.full_payload_budget(&key),
            check_work,
        )?;
        budget.check()?;
        deadline.check_completion_snapshot(Instant::now())?;
        let next = RecordControl {
            version: advance_version(expected.version)?,
            inbox,
            ..expected
        };
        let guards = WriteGuards::for_inbox(expected.inbox, inbox, Some(deadline));
        Ok((
            (inbox, now),
            CompletionPlan {
                key,
                budget,
                expected,
                next,
                guards,
                queue,
            },
        ))
    }

    pub(super) async fn commit_completion(
        &self,
        completion: CompletionPlan,
    ) -> Result<bool, StoreError> {
        let CompletionPlan {
            key,
            budget,
            expected,
            next,
            guards,
            queue,
        } = completion;
        let operation = Operation::Cas(guards);
        let expected_bytes = expected.encode(&key);
        let next_bytes = next.encode(&key);
        let payload_limit = self.full_payload_budget(&key);
        let result = self
            .invoke_with_budget(operation, budget, |verb, script| {
                let mut command = self.command(verb, script, operation, "complete");
                command
                    .arg(&key)
                    .arg(expected.version)
                    .arg(expected_bytes.as_slice())
                    .arg(next.version)
                    .arg(next_bytes.as_slice());
                queue.bind_guard(&mut command);
                command
                    .arg(MAX_BULK_BYTES)
                    .arg(payload_limit)
                    .arg(parts::DIGEST_LEN);
                write_deadline(&mut command, expected.ready_at_ms());
                write_deadline(&mut command, next.ready_at_ms());
                queue.bind_delta(&mut command);
                Ok(command)
            })
            .await?;
        cas_result(&key, true, guards, result)
    }

    async fn payload_cas(
        &self,
        key: &str,
        (expected, next): (Option<RecordControl>, RecordControl),
        guards: WriteGuards,
        payload: Payload<'_>,
        prior_handoff: Option<&Metadata>,
    ) -> Result<bool, StoreError> {
        let (mode, state, inbox, handoff) = match payload {
            Payload::Full(record) => (
                "full",
                Some(&record.state),
                Some(&record.inbox),
                Some(&record.handoff),
            ),
            Payload::State(state, None) => ("state", Some(state), None, None),
            Payload::State(state, inbox) => (STATE_INBOX_MODE, Some(state), inbox, None),
            Payload::Inbox(inbox) => ("inbox", None, Some(inbox), None),
            Payload::Handoff(handoff) => ("handoff", None, None, Some(handoff)),
            Payload::HandoffInstall(state, None, handoff) => {
                (STATE_HANDOFF_MODE, Some(state), None, Some(handoff))
            }
            Payload::HandoffInstall(state, inbox, handoff) => {
                ("install", Some(state), inbox, Some(handoff))
            }
        };
        let expected_bytes = expected.map(|control| control.encode(key));
        let control = next.encode(key);
        let payload_limit = self.full_payload_budget(key);
        let budget = request_budget(&self.pool, REQUEST_TIMEOUT)?;
        // Observe the exact expected snapshot before computing the row delta.
        // The write script rechecks control, metadata and each changed row.
        let observation =
            if let (Some(expected), Some(bytes), Some(_)) = (expected, &expected_bytes, inbox) {
                let operation = Operation::Read;
                let value = self
                    .invoke_with_budget(operation, budget, |verb, script| {
                        let mut command = self.command(verb, script, operation, "observe");
                        command.arg(key).arg(expected.version).arg(bytes.as_slice());
                        Ok(command)
                    })
                    .await?;
                if matches!(value, Value::Int(0))
                    || matches!(&value, Value::Array(fields) if fields.len() == 3)
                {
                    return cas_result(key, true, guards, value);
                }
                let [version, control, inbox, deadline] = reply_fields(value)?;
                if decode_control(key, [version, control])? != Some(expected) {
                    return Err(inconsistent_namespace());
                }
                expected.check_ready_at(decode_deadline(deadline)?)?;
                Some(queue::Observation::decode(key, inbox, expected.inbox)?)
            } else {
                None
            };
        let observed = observation.as_ref();
        let operation = Operation::Cas(guards);
        let mut wire_budget = payload_limit;
        if prior_handoff.is_some() {
            // Reserve the additional bulk argument without shrinking the
            // resulting record's budget for a frame that is never written.
            wire_budget -= RESP_FRAME_BYTES;
        }
        let bind_payload = |command: &mut redis::Cmd, mut remaining| {
            let mut bytes = Vec::new();
            if let Some(state) = state {
                remaining -= write_part(
                    command,
                    |bytes, limit| parts::encode(key, Part::State, state, bytes, limit),
                    &mut bytes,
                    remaining,
                )?;
            }
            if let Some(inbox) = inbox {
                remaining -= write_part(
                    command,
                    |bytes, limit| parts::encode_inbox_metadata(key, inbox, bytes, limit),
                    &mut bytes,
                    remaining,
                )?;
            }
            if let Some(handoff) = handoff {
                remaining -= write_part(
                    command,
                    |bytes, limit| parts::encode(key, Part::Handoff, handoff, bytes, limit),
                    &mut bytes,
                    remaining,
                )?;
            }
            if let Some(inbox) = inbox {
                queue::bind_delta(command, key, inbox, observed, &mut bytes, remaining)?;
            }
            Ok(())
        };
        let mut body_omitted = false;
        let result = self
            .invoke_with_budget(operation, budget, |verb, script| {
                let mut prior = Vec::new();
                if let Some(handoff) = prior_handoff {
                    match parts::encode(
                        key,
                        Part::Handoff,
                        handoff,
                        &mut prior,
                        wire_budget.min(MAX_BULK_BYTES),
                    ) {
                        Ok(()) => {}
                        Err(StoreError::RecordCapacity) => {
                            // An oversized prior cannot match a valid stored
                            // frame. Send an empty guard, never any write bodies.
                            prior.clear();
                            body_omitted = true;
                        }
                        Err(error) => return Err(error),
                    }
                }
                let guards = || {
                    let mut command = self.command(verb, script, operation, mode);
                    command.arg(key);
                    if let (Some(expected), Some(bytes)) = (expected, &expected_bytes) {
                        command.arg(expected.version).arg(bytes.as_slice());
                    } else {
                        command.arg("").arg("");
                    }
                    command.arg(next.version).arg(control.as_slice());
                    if inbox.is_some() {
                        queue::bind_guard(&mut command, observed);
                    }
                    command
                        .arg(MAX_BULK_BYTES)
                        .arg(payload_limit)
                        .arg(parts::DIGEST_LEN);
                    if mode != "state" {
                        write_deadline(&mut command, expected.and_then(RecordControl::ready_at_ms));
                        write_deadline(&mut command, next.ready_at_ms());
                    }
                    if prior_handoff.is_some() {
                        command.arg(prior.as_slice());
                    }
                    command
                };
                let mut command = guards();
                if !body_omitted {
                    match bind_payload(&mut command, wire_budget - prior.len()) {
                        Ok(()) => {}
                        Err(StoreError::RecordCapacity) => {
                            // The partially built command was never sent. Drop
                            // its bodies and probe atomically on this checkout.
                            drop(command);
                            body_omitted = true;
                            command = guards();
                        }
                        Err(error) => return Err(error),
                    }
                }
                Ok(command)
            })
            .await?;
        cas_result(key, mode != "state", guards, result)
    }

    async fn read_batch<T: Clone>(
        &self,
        scopes: &[Scope],
        mode: &str,
        decode: fn(&str, &Scope, Value) -> Result<Option<T>, StoreError>,
    ) -> Result<Vec<Option<T>>, StoreError> {
        let keys = BatchKeys::with_limit(scopes, MAX_SCOPE_KEY_BYTES, MAX_QUERY_BYTES)?;
        let reply = self
            .invoke(Operation::Read, mode, |command| {
                // Use the request ceiling for aggregate returned bodies.
                command.arg(MAX_QUERY_BYTES);
                for group in keys.groups() {
                    command
                        .arg(group.key)
                        .arg(1 + group.duplicates.count_ones());
                }
                Ok(())
            })
            .await?;
        decode_batch_reply(scopes, &keys, reply, decode)
    }
}

#[async_trait]
impl Store for RedisStore {
    async fn load(&self, scope: &Scope) -> Result<Option<Record>, StoreError> {
        self.load_key(&key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?, scope)
            .await
    }

    async fn load_if_changed(
        &self,
        scope: &Scope,
        known: Option<u64>,
    ) -> Result<RecordUpdate, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let row = self
            .invoke(Operation::Read, "point", |command| {
                command.arg(&key);
                if let Some(version) = known {
                    command.arg(version);
                } else {
                    command.arg("");
                }
                Ok(())
            })
            .await?;
        if matches!(&row, Value::Array(fields) if fields.len() == 2) {
            let control = decode_control(&key, reply_fields(row)?)?;
            if control.map(|control| control.version) != known {
                return Err(inconsistent_namespace());
            }
            Ok(RecordUpdate::Unchanged)
        } else {
            Ok(RecordUpdate::Changed(decode_record(&key, scope, row)?))
        }
    }

    async fn load_handoff(&self, scope: &Scope) -> Result<Option<HandoffRow>, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        decode_handoff(
            &key,
            scope,
            reply_fields(self.read_point("handoff", &key).await?)?,
        )
    }

    async fn load_handoff_destination(
        &self,
        scope: &Scope,
        revision: Option<u64>,
        additional_jobs: usize,
        now_ms: u64,
    ) -> Result<Option<HandoffDestinationRow>, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let revision_bytes = revision.map(u64::to_le_bytes);
        // -1 requests state only; -2 cannot pass the capacity check.
        let job_limit = if additional_jobs == 0 {
            -1
        } else {
            handoff_job_limit(additional_jobs).map_or(-2, i32::from)
        };
        let result = self
            .invoke(Operation::Read, "handoff_destination", |command| {
                command
                    .arg(&key)
                    .arg(parts::CONTROL_FLAGS_OFFSET + 1)
                    .arg(parts::DESTINATION_BLOCKED_FLAGS)
                    .arg(parts::CONTROL_STATE_REVISION_OFFSET + 1)
                    .arg(
                        revision_bytes
                            .as_ref()
                            .map_or(&[][..], |bytes| bytes.as_slice()),
                    )
                    .arg(job_limit)
                    .arg(parts::CONTROL_RENDER_EXPIRY_OFFSET + 1)
                    .arg(parts::CONTROL_INBOX_EXPIRY_OFFSET + 1)
                    .arg(now_ms.to_be_bytes().as_slice())
                    .arg(parts::CONTROL_INBOX_JOB_COUNT_OFFSET + 1);
                Ok(())
            })
            .await?;
        decode_handoff_destination(&key, scope, revision, additional_jobs, now_ms, result)
    }

    async fn load_state(&self, scope: &Scope) -> Result<Option<StateRow>, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        decode_state(&key, self.read_point("state", &key).await?)
    }

    async fn load_states(&self, scopes: &[Scope]) -> Result<Vec<Option<StateRow>>, StoreError> {
        // A single state bulk string always fits below the aggregate reply limit.
        self.read_batch(scopes, "states", decode_batched_state)
            .await
    }

    async fn load_batch(&self, scopes: &[Scope]) -> Result<Vec<Option<Record>>, StoreError> {
        if let [scope] = scopes {
            return Ok(vec![self.load(scope).await?]);
        }
        self.read_batch(scopes, "batch", decode_record).await
    }

    async fn load_inboxes(&self, scopes: &[Scope]) -> Result<Vec<Option<InboxRow>>, StoreError> {
        if let [scope] = scopes {
            let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
            let row = self.read_point("inbox", &key).await?;
            return Ok(vec![decode_inbox(&key, scope, row)?]);
        }
        self.read_batch(scopes, "inboxes", decode_inbox).await
    }

    async fn load_inbox_head(
        &self,
        scope: &Scope,
        now_ms: u64,
        max_attempts: Option<u32>,
        budget: StorageBudget,
    ) -> Result<Option<InboxHeadRow>, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let budget = request_budget(&self.pool, REQUEST_TIMEOUT)?.limit(Some(budget));
        'snapshot: for _ in 0..64 {
            let (control, inbox) = self.read_head(&key, now_ms, max_attempts, budget).await?;
            return match (control, inbox) {
                (None, Value::Nil | Value::Boolean(false)) => Ok(None),
                (Some(control), inbox) if control.needs_claim_head(now_ms, max_attempts) => {
                    let mut snapshot = queue::HeadSnapshot::decode(inbox)?;
                    if snapshot.needs_tail() {
                        let bytes = control.encode(&key);
                        while snapshot.needs_tail() {
                            let page = self
                                .read_head_tail(&key, control.version, &bytes, &snapshot, budget)
                                .await?;
                            budget.check()?;
                            match snapshot.advance(page) {
                                Ok(()) => {}
                                Err(StoreError::Conflict) => continue 'snapshot,
                                Err(error) => return Err(error),
                            }
                        }
                    }
                    snapshot.finish(&key, scope, control, budget).map(Some)
                }
                (Some(control), Value::Nil | Value::Boolean(false)) => Ok(Some(InboxHeadRow {
                    control,
                    entry: None,
                })),
                _ => Err(inconsistent_namespace()),
            };
        }
        Err(StoreError::Conflict)
    }

    async fn load_retired_inbox(
        &self,
        scope: &Scope,
        handoff: OperationId,
    ) -> Result<(InboxRow, crate::lifecycle::handoff::Receipt), StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let row = self
            .invoke(Operation::Read, "retired", |command| {
                command
                    .arg(&key)
                    .arg(parts::CONTROL_FLAGS_OFFSET + 1)
                    .arg(parts::HANDOFF_STATE_FLAGS)
                    .arg(parts::FROZEN_FLAG);
                Ok(())
            })
            .await?;
        decode_retired_inbox(&key, scope, handoff, row)
    }

    async fn compare_exchange(
        &self,
        scope: &Scope,
        expected: Option<RecordControl>,
        next: &Record,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let next_control = next.validated_control(scope)?;
        validate_cas(expected, next_control)?;
        let guards = WriteGuards::for_full(expected, next_control, deadline);
        self.payload_cas(
            &key,
            (expected, next_control),
            guards,
            Payload::Full(next),
            None,
        )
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
        let guards = WriteGuards::for_inbox(expected.inbox, control.inbox, deadline);
        self.payload_cas(
            &key,
            (Some(expected), control),
            guards,
            Payload::Inbox(inbox),
            None,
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
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let next = validate_handoff_cas(scope, expected, &handoff)?;
        self.payload_cas(
            &key,
            (Some(expected.control), next),
            WriteGuards::for_full(Some(expected.control), next, deadline),
            Payload::Handoff(&handoff),
            Some(&expected.handoff),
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
        self.payload_cas(
            &key,
            (Some(expected.control), next),
            WriteGuards::for_full(Some(expected.control), next, deadline),
            Payload::HandoffInstall(&state, inbox.as_ref(), &handoff),
            Some(&expected.handoff),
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
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let control = validate_state_cas(scope, expected, next, inbox)?;
        let guards = WriteGuards::for_state(expected, control, deadline);
        self.payload_cas(
            &key,
            (Some(expected), control),
            guards,
            Payload::State(&next.state, inbox),
            None,
        )
        .await
    }

    async fn load_control(&self, scope: &Scope) -> Result<Option<RecordControl>, StoreError> {
        self.load_control_key(&key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?)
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
        let key = key_with_limit(scope, MAX_SCOPE_KEY_BYTES)?;
        let mode = match mutation {
            LeaseMutation::Render => "lease",
            LeaseMutation::Inbox => "inbox_lease",
        };
        let guards = WriteGuards::for_lease(mutation, expected, next, deadline);
        let result = self
            .invoke(Operation::Cas(guards), mode, |command| {
                command
                    .arg(&key)
                    .arg(expected.version)
                    .arg(expected.encode(&key).as_slice())
                    .arg(next.version)
                    .arg(next.encode(&key).as_slice());
                if let LeaseMutation::Inbox = mutation {
                    write_deadline(command, expected.ready_at_ms());
                    write_deadline(command, next.ready_at_ms());
                }
                Ok(())
            })
            .await?;
        cas_result(
            &key,
            matches!(mutation, LeaseMutation::Inbox),
            guards,
            result,
        )
    }

    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Page, StoreError> {
        validate_page(limit)?;
        validate_scan_cursor(after, MAX_SCOPE_KEY_BYTES)?;
        // Read the page and check its membership and namespace counts against
        // the same snapshot, without fetching record bodies.
        let reply = self
            .invoke(Operation::Read, "scan", |command| {
                if let Some(cursor) = after {
                    command.write_arg_fmt(format_args!("({cursor}"));
                } else {
                    command.arg("-");
                }
                command.arg(limit);
                Ok(())
            })
            .await?;
        let keys = reply_array(reply)?;
        if keys.len() > limit {
            return Err(reply_error());
        }
        let mut page = PageBuilder::new(ScanBounds::new(after, limit), keys.len(), reply_key);
        for key in keys {
            page.push(key)?;
        }
        Ok(page.finish())
    }

    async fn scan_ready(
        &self,
        after: Option<&ReadyCursor>,
        now_ms: u64,
        limit: usize,
    ) -> Result<ReadyPage, StoreError> {
        validate_page(limit)?;
        validate_scan_cursor(after.and_then(ReadyCursor::scope_key), MAX_SCOPE_KEY_BYTES)?;
        let reply = self
            .invoke(Operation::Read, "ready", |command| {
                if first_ready_row_only(after, now_ms, limit) {
                    command.arg("");
                } else if let Some(successor) = now_ms.checked_add(1) {
                    command.arg(successor.to_be_bytes().as_slice());
                } else {
                    // All deadlines are due at u64::MAX.
                    command.arg("+");
                }
                command.arg(limit);
                if let Some(cursor) = after {
                    command.arg(cursor.at_ms.to_be_bytes().as_slice());
                    if let Some(key) = cursor.scope_key() {
                        command.arg(key);
                    }
                }
                Ok(())
            })
            .await?;
        let members = reply_array(reply)?;
        if members.len() > limit {
            return Err(reply_error());
        }
        let mut page = ReadyPageBuilder::new(after.cloned(), now_ms, limit, reply_ready_key)?;
        for row in members {
            let [member, version, control] = reply_fields(row)?;
            page.push(member, |_, at_ms, key| {
                let control =
                    decode_control(key, [version, control])?.ok_or_else(inconsistent_namespace)?;
                control.check_ready_at(Some(at_ms))?;
                Ok(control.inbox)
            })?;
        }
        Ok(page.finish())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{BotId, Target, UserId};
    use crate::scheduler::{DEFAULT_JOBS_PER_SCOPE, Job, JobId, Schedule};

    #[tokio::test]
    async fn opening_is_bounded_when_a_socket_accepts_but_never_replies() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = Config::from_url(format!("redis://{}/", listener.local_addr().unwrap()));
        let mut settings = PoolConfig::new(1);
        settings.timeouts.wait = Some(Duration::from_millis(25));
        config.pool = Some(settings);
        let pool = config.create_pool(Some(Runtime::Tokio1)).unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            RedisStore::from_pool(pool, "stalled"),
        )
        .await
        .expect("opening should stop on its own deadline");
        assert!(matches!(result, Err(StoreError::Unavailable(reason)) if reason == OPEN_TIMEOUT));
    }

    #[tokio::test]
    async fn unfinished_requests_discard_the_connection_on_timeout_or_cancellation() {
        use tokio::{
            io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
            net::{TcpListener, TcpStream},
            sync::oneshot,
        };

        async fn command(stream: &mut BufReader<TcpStream>) -> Vec<Vec<u8>> {
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            assert!(line.starts_with('*'));
            let count = line.trim_end()[1..].parse().unwrap();
            let mut args = Vec::with_capacity(count);
            for _ in 0..count {
                line.clear();
                stream.read_line(&mut line).await.unwrap();
                assert!(line.starts_with('$'));
                let size: usize = line.trim_end()[1..].parse().unwrap();
                let mut arg = vec![0; size + 2];
                stream.read_exact(&mut arg).await.unwrap();
                assert_eq!(&arg[size..], b"\r\n");
                arg.truncate(size);
                args.push(arg);
            }
            args
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            for cancelled in [false, true] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut config = Config::from_url(format!("redis://{}/", listener.local_addr().unwrap()));
                let mut settings = PoolConfig::new(1);
                settings.timeouts.wait = Some(if cancelled { Duration::ZERO } else { Duration::from_millis(250) });
                config.pool = Some(settings);
                let pool = config.create_pool(Some(Runtime::Tokio1)).unwrap();
                let (sent, seen) = oneshot::channel();
                let server = async {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut stream = BufReader::new(stream);
                    loop {
                        let args = command(&mut stream).await;
                        if args[0] == b"EVAL_RO" {
                            stream.write_all(b"*0\r\n").await.unwrap();
                            break;
                        }
                        assert_eq!(args[0], b"CLIENT");
                        stream.write_all(b"+OK\r\n").await.unwrap();
                    }
                    assert_eq!(command(&mut stream).await[0], b"UNWATCH");
                    let ping = command(&mut stream).await;
                    assert_eq!(ping[0], b"PING");
                    stream.write_all(b"+OK\r\n+").await.unwrap();
                    stream.write_all(&ping[1]).await.unwrap();
                    stream.write_all(b"\r\n").await.unwrap();
                    assert_eq!(command(&mut stream).await[0], b"EVALSHA_RO");
                    stream.write_all(b"-NOSCRIPT missing script\r\n").await.unwrap();
                    assert_eq!(command(&mut stream).await[0], b"EVAL_RO");
                    sent.send(()).unwrap();
                    assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
                };
                let test = async {
                    let store = RedisStore::from_pool(pool.clone(), "unfinished").await.unwrap();
                    let scope = Scope::private(BotId(1), UserId(2));
                    {
                        let request = std::pin::pin!(store.load_state(&scope));
                        if cancelled {
                            tokio::select! {
                                seen = seen => seen.unwrap(),
                                _ = request => panic!("Redis returned a reply that was never sent"),
                            }
                        } else {
                            assert!(matches!(request.await, Err(StoreError::Unavailable(reason)) if reason == REQUEST_TIMEOUT));
                            seen.await.unwrap();
                        }
                    }
                    assert_eq!(pool.status().size, 0);
                };
                tokio::join!(server, test);
            }
        })
        .await
        .expect("stalled requests must release their pool slot and close the socket");
    }

    #[test]
    fn inline_keys_respect_the_encoded_limit_in_point_and_batch_paths() {
        let mut scope = Scope::private(BotId(1), UserId(2));
        scope.viewport = "v".into();
        // The canonical prefix is nine bytes; this ID encodes to 4,087 bytes.
        scope.target = Target::Inline {
            id: "x".repeat(3_065),
        };
        let key = key_with_limit(&scope, MAX_SCOPE_KEY_BYTES).unwrap();
        assert_eq!(key.len(), MAX_SCOPE_KEY_BYTES);
        assert_eq!(key, scope.storage_key());
        assert!(
            BatchKeys::with_limit(
                std::slice::from_ref(&scope),
                MAX_SCOPE_KEY_BYTES,
                MAX_QUERY_BYTES
            )
            .is_ok()
        );

        scope.target = Target::Inline {
            id: "x".repeat(3_066),
        };
        assert!(matches!(
            key_with_limit(&scope, MAX_SCOPE_KEY_BYTES),
            Err(StoreError::Invalid(_))
        ));
        assert!(matches!(
            BatchKeys::with_limit(
                &[Scope::private(BotId(1), UserId(3)), scope],
                MAX_SCOPE_KEY_BYTES,
                MAX_QUERY_BYTES,
            ),
            Err(StoreError::Invalid(_))
        ));
    }

    #[test]
    fn business_identifier_respects_the_exact_encoded_limit() {
        let mut scope = Scope::private(BotId(1), UserId(2));
        let Target::Chat {
            business_connection,
            ..
        } = &mut scope.target
        else {
            unreachable!("private scope must have a chat target");
        };
        // The canonical chat prefix is 22 bytes; 3,055 bytes encode to 4,074.
        *business_connection = Some("x".repeat(3_055));
        assert_eq!(
            key_with_limit(&scope, MAX_SCOPE_KEY_BYTES).unwrap().len(),
            MAX_SCOPE_KEY_BYTES
        );
        let Target::Chat {
            business_connection: Some(id),
            ..
        } = &mut scope.target
        else {
            unreachable!("scope has a business ID");
        };
        id.push('x');
        assert!(matches!(
            key_with_limit(&scope, MAX_SCOPE_KEY_BYTES),
            Err(StoreError::Invalid(_))
        ));
    }

    #[test]
    fn oversized_batch_validates_control_and_deadline_before_rejecting() {
        let scopes = [1, 2].map(|id| Scope::private(BotId(1), UserId(id)));
        let keys = BatchKeys::with_limit(&scopes, MAX_SCOPE_KEY_BYTES, MAX_QUERY_BYTES).unwrap();
        let mut groups = keys.groups();
        let first = groups.next().unwrap();
        let later = groups.next().unwrap();
        let control = RecordControl {
            version: 1,
            inbox: InboxControl {
                job_count: 1,
                next_schedule_at: Some(u64::MAX),
                ..InboxControl::default()
            },
            ..RecordControl::default()
        };
        let row = |bytes: &[u8], deadline| {
            Value::Array(vec![
                Value::BulkString(b"1".to_vec()),
                Value::BulkString(bytes.to_vec()),
                deadline,
            ])
        };
        let reject = |later| {
            let first = row(
                &control.encode(first.key),
                Value::BulkString(u64::MAX.to_be_bytes().to_vec()),
            );
            decode_batch_reply(
                &scopes,
                &keys,
                Value::Array(vec![Value::Int(0), Value::Array(vec![first, later])]),
                decode_record,
            )
        };
        let mut later = control.encode(later.key);
        let deadline = || Value::BulkString(u64::MAX.to_be_bytes().to_vec());
        assert!(matches!(
            reject(row(&later, deadline())),
            Err(StoreError::BatchCapacity)
        ));
        assert!(matches!(
            reject(row(&later, Value::Nil)),
            Err(StoreError::Corrupt(_))
        ));
        later[0] ^= 1;
        assert!(matches!(
            reject(row(&later, deadline())),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[test]
    fn state_batch_restores_duplicates_and_checks_readiness() {
        let present = Scope::private(BotId(1), UserId(3));
        let missing = Scope::private(BotId(1), UserId(2));
        let scopes = [present.clone(), missing, present];
        let keys = BatchKeys::with_limit(&scopes, MAX_SCOPE_KEY_BYTES, MAX_QUERY_BYTES).unwrap();
        let control = RecordControl {
            version: 7,
            inbox: InboxControl {
                job_count: 1,
                next_schedule_at: Some(42),
                ..InboxControl::default()
            },
            ..RecordControl::default()
        };
        let decode = |deadline: Value| {
            let rows = keys
                .groups()
                .map(|group| {
                    if group.index == 1 {
                        return Value::Array(vec![Value::Nil; 4]);
                    }
                    let mut state = Vec::new();
                    parts::encode(group.key, Part::State, &State::default(), &mut state, 4096)
                        .unwrap();
                    Value::Array(vec![
                        Value::BulkString(b"7".to_vec()),
                        Value::BulkString(control.encode(group.key).to_vec()),
                        Value::BulkString(state),
                        deadline.clone(),
                    ])
                })
                .collect();
            decode_batch_reply(
                &scopes,
                &keys,
                Value::Array(vec![Value::Int(1), Value::Array(rows)]),
                decode_batched_state,
            )
        };
        let rows = decode(Value::BulkString(42u64.to_be_bytes().to_vec())).unwrap();
        assert_eq!(
            rows.into_iter()
                .map(|row| row.map(|row| row.control.version))
                .collect::<Vec<_>>(),
            [Some(7), None, Some(7)]
        );
        assert!(matches!(decode(Value::Nil), Err(StoreError::Corrupt(_))));
    }

    #[test]
    fn handoff_projection_requires_matching_readiness() {
        let scope = Scope::private(BotId(1), UserId(2));
        let key = scope.storage_key();
        let missing =
            |deadline| decode_handoff(&key, &scope, [Value::Nil, Value::Nil, Value::Nil, deadline]);
        let deadline = || Value::BulkString(42u64.to_be_bytes().to_vec());
        assert!(matches!(missing(Value::Nil), Ok(None)));
        assert!(matches!(missing(deadline()), Err(StoreError::Corrupt(_))));

        let present = |schedule: Option<u64>, indexed| {
            let control = RecordControl {
                version: 7,
                inbox: InboxControl {
                    job_count: u64::from(schedule.is_some()),
                    next_schedule_at: schedule,
                    ..InboxControl::default()
                },
                ..RecordControl::default()
            };
            let mut handoff = Vec::new();
            parts::encode(
                &key,
                Part::Handoff,
                &Metadata::default(),
                &mut handoff,
                4096,
            )
            .unwrap();
            decode_handoff(
                &key,
                &scope,
                [
                    Value::BulkString(b"7".to_vec()),
                    Value::BulkString(control.encode(&key).to_vec()),
                    Value::BulkString(handoff),
                    indexed,
                ],
            )
        };
        assert!(matches!(present(None, Value::Nil), Ok(Some(_))));
        assert!(matches!(present(Some(42), deadline()), Ok(Some(_))));
        assert!(matches!(
            present(None, deadline()),
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            present(Some(42), Value::Nil),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[test]
    fn handoff_destination_rejects_unexpected_or_missing_bodies() {
        let scope = Scope::private(BotId(1), UserId(2));
        let key = scope.storage_key();
        let control = RecordControl {
            version: 7,
            state_revision: u64::MAX,
            ..RecordControl::default()
        };
        let mut handoff = Vec::new();
        parts::encode(
            &key,
            Part::Handoff,
            &Metadata::default(),
            &mut handoff,
            4096,
        )
        .unwrap();
        let mut state = Vec::new();
        parts::encode(&key, Part::State, &State::default(), &mut state, 4096).unwrap();
        let mut inbox = Vec::new();
        parts::encode_inbox_metadata(&key, &Partition::default(), &mut inbox, 4096).unwrap();
        let decode_at =
            |control: RecordControl, revision, additional_jobs, now_ms, state, inbox| {
                decode_handoff_destination(
                    &key,
                    &scope,
                    revision,
                    additional_jobs,
                    now_ms,
                    Value::Array(vec![
                        Value::BulkString(b"7".to_vec()),
                        Value::BulkString(control.encode(&key).to_vec()),
                        Value::BulkString(handoff.clone()),
                        control.ready_at_ms().map_or(Value::Nil, |deadline| {
                            Value::BulkString(deadline.to_be_bytes().to_vec())
                        }),
                        state,
                        inbox,
                    ]),
                )
            };
        let decode = |control, revision, additional_jobs, state, inbox| {
            decode_at(control, revision, additional_jobs, 0, state, inbox)
        };
        let state = || Value::BulkString(state.clone());
        let inbox = || Value::Array(vec![Value::BulkString(inbox.clone()), Value::Array(vec![])]);
        let matching = Some(u64::MAX);
        let stale = Some(u64::MAX - 1);
        assert!(
            decode(control, stale, 1, Value::Nil, Value::Nil)
                .unwrap()
                .unwrap()
                .bodies
                .is_none()
        );
        assert!(
            decode(control, matching, 0, state(), Value::Nil)
                .unwrap()
                .unwrap()
                .bodies
                .is_some_and(|bodies| bodies.inbox.is_none())
        );
        for (revision, additional_jobs, state, inbox) in [
            (None, 0, state(), Value::Nil),
            (stale, 0, state(), Value::Nil),
            (matching, 0, Value::Nil, Value::Nil),
            (matching, 1, state(), Value::Nil),
            (matching, 0, state(), Value::BulkString(vec![])),
        ] {
            assert!(matches!(
                decode(control, revision, additional_jobs, state, inbox),
                Err(StoreError::Corrupt(_))
            ));
        }

        let blocked = RecordControl {
            handoff_readiness: HandoffReadiness::Blocked,
            ..control
        };
        let row = decode(blocked, matching, 1, Value::Nil, Value::Nil)
            .unwrap()
            .unwrap();
        assert_eq!(row.row.control.handoff_readiness, HandoffReadiness::Blocked);
        assert!(row.bodies.is_none());
        assert!(matches!(
            decode(blocked, matching, 0, state(), Value::Nil),
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            decode(blocked, matching, 1, state(), inbox()),
            Err(StoreError::Corrupt(_))
        ));

        let expiry = (1u64 << 63) + 1;
        let lease = Some(Lease {
            token: LeaseToken {
                owner: uuid::Uuid::nil(),
                fence: 1,
            },
            expires_at_ms: expiry,
        });
        for leased in [
            RecordControl {
                fence: 1,
                lease,
                ..control
            },
            RecordControl {
                inbox: InboxControl {
                    fence: 1,
                    lease,
                    head: Some(InboxHead {
                        sequence: 0,
                        active: true,
                        priority: Priority::Normal,
                        attempts: 1,
                    }),
                    head_due_at: Some(0),
                    ..InboxControl::default()
                },
                ..control
            },
        ] {
            assert!(
                decode_at(leased, matching, 0, expiry - 1, Value::Nil, Value::Nil)
                    .unwrap()
                    .unwrap()
                    .bodies
                    .is_none()
            );
            assert!(matches!(
                decode_at(leased, matching, 0, expiry - 1, state(), Value::Nil),
                Err(StoreError::Corrupt(_))
            ));
            assert!(
                decode_at(leased, matching, 0, expiry, state(), Value::Nil)
                    .unwrap()
                    .unwrap()
                    .bodies
                    .is_some()
            );
        }

        let mut partition = Partition::default();
        let id = JobId("one".into());
        let job = Job::scheduled(&Schedule::once_with_token(
            id.clone(),
            uuid::Uuid::from_u128(1),
            "work".into(),
            serde_json::Value::Null,
            42,
        ));
        partition.jobs.insert(id.clone(), job.clone());
        let mut queue = Vec::new();
        parts::encode_inbox_metadata(&key, &partition, &mut queue, 4096).unwrap();
        let queue = || Value::Array(vec![Value::BulkString(queue.clone()), Value::Array(vec![])]);
        let scheduled = RecordControl {
            inbox: InboxControl::validated(&scope, InboxView::from(&partition)).unwrap(),
            ..control
        };
        let exact = DEFAULT_JOBS_PER_SCOPE - 1;
        let bodies = decode(scheduled, matching, exact, state(), queue())
            .unwrap()
            .unwrap()
            .bodies
            .unwrap();
        assert_eq!(bodies.inbox.unwrap().jobs.get(&id), Some(&job));
        assert!(matches!(
            decode(scheduled, matching, exact, Value::Nil, Value::Nil),
            Err(StoreError::Corrupt(_))
        ));
        for additional_jobs in [exact + 1, usize::MAX] {
            assert!(
                decode(scheduled, matching, additional_jobs, Value::Nil, Value::Nil)
                    .unwrap()
                    .unwrap()
                    .bodies
                    .is_none()
            );
            assert!(matches!(
                decode(scheduled, matching, additional_jobs, state(), queue()),
                Err(StoreError::Corrupt(_))
            ));
        }

        // The checksummed control and work index agree with each other, but
        // not with the readiness derived from this checksummed inbox.
        let stale_schedule = RecordControl {
            inbox: InboxControl {
                next_schedule_at: Some(43),
                ..scheduled.inbox
            },
            ..scheduled
        };
        assert!(matches!(
            decode(stale_schedule, matching, exact, state(), queue()),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[test]
    fn cas_distinguishes_conflict_corruption_capacity_and_expiry() {
        let guards = WriteGuards {
            expiry: Some((100, WriteExpiry::Lease)),
            ..Default::default()
        };
        let classify = |code| cas_result("key", false, guards, Value::Int(code));
        assert_eq!(classify(0), Ok(false));
        assert!(matches!(classify(-1), Err(StoreError::Corrupt(_))));
        assert_eq!(classify(-2), Err(StoreError::RecordCapacity));
        assert_eq!(classify(-3), Err(StoreError::LeaseLost));
        assert_eq!(classify(-4), Err(handoff_replacement_error()));
        assert_eq!(classify(-5), Err(handoff_snapshot_error()));
        assert_eq!(
            cas_result(
                "key",
                false,
                WriteGuards {
                    expiry: Some((100, WriteExpiry::Proposal)),
                    ..guards
                },
                Value::Int(-3)
            ),
            Err(StoreError::ProposalExpired)
        );
    }

    #[test]
    fn cas_miss_requires_valid_control_and_tracked_ready_deadline() {
        let key = Scope::private(BotId(1), UserId(2)).storage_key();
        let current = RecordControl {
            version: 7,
            ..RecordControl::default()
        }
        .encode(&key);
        let classify = |version: &[u8], control: &[u8], deadline: Option<Value>| {
            let tracks_ready = deadline.is_some();
            let mut row = vec![
                Value::BulkString(version.to_vec()),
                Value::BulkString(control.to_vec()),
            ];
            row.extend(deadline);
            cas_result(
                &key,
                tracks_ready,
                WriteGuards::default(),
                Value::Array(row),
            )
        };
        assert_eq!(classify(b"7", &current, None), Ok(false));
        assert_eq!(classify(b"7", &current, Some(Value::Nil)), Ok(false));
        let mut bad_checksum = current;
        bad_checksum[0] ^= 1;
        for reply in [
            classify(b"7", &bad_checksum, None),
            classify(b"7", &bad_checksum, Some(Value::Nil)),
            classify(b"8", &current, None),
            classify(
                b"7",
                &current,
                Some(Value::BulkString(vec![0; DEADLINE_BYTES])),
            ),
        ] {
            assert!(matches!(reply, Err(StoreError::Corrupt(_))));
        }
    }

    #[test]
    fn cas_decodes_busy_expiry_without_losing_precision() {
        assert_eq!(
            cas_result(
                "key",
                false,
                WriteGuards::default(),
                Value::BulkString(b"18446744073709551615".to_vec()),
            ),
            Err(StoreError::Busy { until_ms: u64::MAX })
        );
        assert!(matches!(
            cas_result(
                "key",
                false,
                WriteGuards::default(),
                Value::BulkString(b"18446744073709551616".to_vec()),
            ),
            Err(StoreError::Corrupt(_))
        ));
    }
}
