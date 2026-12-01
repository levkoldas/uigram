use super::*;

// Includes sequence, guard and RESP framing, and matches common.lua. Charge
// this against both the persisted record's reply ceiling and the CAS request.
const ROW_OVERHEAD: usize = 112;
const METADATA_GUARD_LEN: usize = 40;
const SUMMARY_LIMIT: usize = 24;
pub(super) const OBSERVATION_BYTES: usize = METADATA_GUARD_LEN + SUMMARY_LIMIT;

fn bulk(value: &Value) -> Result<&[u8], StoreError> {
    match value {
        Value::BulkString(bytes) if bytes.len() <= MAX_BULK_BYTES => Ok(bytes),
        _ => Err(reply_error()),
    }
}

fn sequence(value: &Value) -> Result<u64, StoreError> {
    Ok(u64::from_be_bytes(
        bulk(value)?.try_into().map_err(|_| reply_error())?,
    ))
}

fn decode_row(row: &Value) -> Result<(u64, &[u8]), StoreError> {
    let Value::Array(fields) = row else {
        return Err(reply_error());
    };
    let [at, body] = fields.as_slice() else {
        return Err(reply_error());
    };
    Ok((sequence(at)?, bulk(body)?))
}

pub(super) fn decode<'scope>(
    key: &str,
    scope: &'scope Scope,
    value: &Value,
    control: InboxControl,
) -> Result<parts::DecodedInbox<'scope>, StoreError> {
    let Value::Array(fields) = value else {
        return Err(reply_error());
    };
    let [metadata, Value::Array(rows)] = fields.as_slice() else {
        return Err(reply_error());
    };
    parts::decode_inbox_rows(
        key,
        scope,
        bulk(metadata)?,
        control,
        rows.iter().map(decode_row),
    )
}

pub(super) struct HeadSnapshot {
    metadata: Value,
    metadata_bytes: usize,
    entry: Value,
    summary: Vec<u8>,
    scan: QueueProgress,
}

impl HeadSnapshot {
    pub(super) fn decode(value: Value) -> Result<Self, StoreError> {
        let [
            metadata,
            Value::Int(metadata_bytes),
            entry,
            summary,
            count,
            last,
            checked,
            after,
            remaining,
        ] = reply_fields(value)?
        else {
            return Err(reply_error());
        };
        let core_len = bulk(&metadata)?.len();
        let metadata_bytes = usize::try_from(metadata_bytes).map_err(|_| reply_error())?;
        if !(core_len..=MAX_BULK_BYTES).contains(&metadata_bytes) {
            return Err(reply_error());
        }
        let (head, _) = decode_row(&entry)?;
        let scan = QueueProgress::decode([count, last, checked, after, remaining], 1, head)?;
        Ok(Self {
            metadata,
            metadata_bytes,
            entry,
            summary: summary_bytes(summary)?,
            scan,
        })
    }

    pub(super) fn needs_tail(&self) -> bool {
        self.scan.needs_tail()
    }

    pub(super) fn bind_tail(&self, command: &mut redis::Cmd) {
        self.scan.bind_tail(&self.summary, command);
    }

    pub(super) fn advance(&mut self, value: Value) -> Result<(), StoreError> {
        let (scan, body, _) = self.scan.page(value)?;
        if !matches!(body, Value::Nil | Value::Boolean(false)) {
            return Err(reply_error());
        }
        self.scan = scan;
        Ok(())
    }

    pub(super) fn finish(
        self,
        key: &str,
        scope: &Scope,
        control: RecordControl,
        budget: StorageBudget,
    ) -> Result<InboxHeadRow, StoreError> {
        if self.needs_tail() {
            return Err(inconsistent_namespace());
        }
        parts::decode_inbox_head(
            key,
            scope,
            control,
            (bulk(&self.metadata)?, self.metadata_bytes),
            (self.scan.count, Some(self.scan.last)),
            Some(decode_row(&self.entry)?),
            &|| budget.check(),
        )
    }
}

struct ObservedRow {
    sequence: u64,
    len: usize,
    digest: [u8; parts::DIGEST_LEN],
}

struct SnapshotGuard {
    metadata: Vec<u8>,
    summary: Vec<u8>,
}

impl SnapshotGuard {
    fn decode(metadata: Value, summary: Value) -> Result<Self, StoreError> {
        let Value::BulkString(metadata) = metadata else {
            return Err(reply_error());
        };
        if metadata.len() != METADATA_GUARD_LEN {
            return Err(reply_error());
        }
        Ok(Self {
            metadata,
            summary: summary_bytes(summary)?,
        })
    }

    fn bind(&self, command: &mut redis::Cmd) {
        command
            .arg(self.metadata.as_slice())
            .arg(self.summary.as_slice());
    }
}

fn summary_bytes(value: Value) -> Result<Vec<u8>, StoreError> {
    match value {
        Value::BulkString(bytes) if bytes.len() <= SUMMARY_LIMIT => Ok(bytes),
        _ => Err(reply_error()),
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(test, derive(Debug, PartialEq))]
struct QueueProgress {
    count: usize,
    last: u64,
    checked: usize,
    after: u64,
    remaining_bytes: usize,
}

impl QueueProgress {
    fn decode(fields: [Value; 5], prefix: usize, prefix_last: u64) -> Result<Self, StoreError> {
        let [
            Value::Int(count),
            last,
            Value::Int(checked),
            after,
            Value::Int(remaining_bytes),
        ] = fields
        else {
            return Err(reply_error());
        };
        let scan = Self {
            count: usize::try_from(count).map_err(|_| reply_error())?,
            last: sequence(&last)?,
            checked: usize::try_from(checked).map_err(|_| reply_error())?,
            after: sequence(&after)?,
            remaining_bytes: usize::try_from(remaining_bytes).map_err(|_| reply_error())?,
        };
        let additional = scan
            .checked
            .checked_sub(prefix)
            .ok_or_else(inconsistent_namespace)?;
        if (additional == 0 && scan.after != prefix_last)
            || scan
                .after
                .checked_sub(prefix_last)
                .is_none_or(|span| span < additional as u64)
        {
            return Err(inconsistent_namespace());
        }
        scan.validate()?;
        Ok(scan)
    }

    fn validate(self) -> Result<(), StoreError> {
        let Some(remaining) = self.count.checked_sub(self.checked) else {
            return Err(inconsistent_namespace());
        };
        let valid = if remaining == 0 {
            self.after == self.last && self.remaining_bytes == 0
        } else {
            self.remaining_bytes > 0
                && self
                    .last
                    .checked_sub(self.after)
                    .is_some_and(|span| span >= remaining as u64)
        };
        if !valid {
            return Err(inconsistent_namespace());
        }
        Ok(())
    }

    fn needs_tail(self) -> bool {
        self.checked < self.count
    }

    fn bind_tail(self, summary: &[u8], command: &mut redis::Cmd) {
        command
            .arg(summary)
            .arg(self.checked)
            .arg(self.after.to_be_bytes().as_slice())
            .arg(self.remaining_bytes);
    }

    fn page(self, value: Value) -> Result<(Self, Value, usize), StoreError> {
        if matches!(value, Value::Int(0)) {
            return Err(StoreError::Conflict);
        }
        let [Value::Int(processed), last, body, Value::Int(bytes)] = reply_fields(value)? else {
            return Err(reply_error());
        };
        let processed = usize::try_from(processed).map_err(|_| reply_error())?;
        let bytes = usize::try_from(bytes).map_err(|_| reply_error())?;
        let last = sequence(&last)?;
        let checked = self
            .checked
            .checked_add(processed)
            .ok_or_else(inconsistent_namespace)?;
        if processed == 0
            || bytes == 0
            || last
                .checked_sub(self.after)
                .is_none_or(|span| span < processed as u64)
        {
            return Err(inconsistent_namespace());
        }
        let remaining_bytes = self
            .remaining_bytes
            .checked_sub(bytes)
            .ok_or_else(inconsistent_namespace)?;
        let scan = Self {
            checked,
            after: last,
            remaining_bytes,
            ..self
        };
        scan.validate()?;
        Ok((scan, body, bytes))
    }
}

pub(super) struct CompletionSnapshot {
    metadata: Value,
    prefix: Vec<Value>,
    guard: SnapshotGuard,
    scan: QueueProgress,
}

impl CompletionSnapshot {
    pub(super) fn decode(value: Value) -> Result<Self, StoreError> {
        let [
            metadata,
            prefix,
            metadata_guard,
            summary,
            count,
            last,
            checked,
            after,
            remaining,
        ] = reply_fields(value)?;
        let guard = SnapshotGuard::decode(metadata_guard, summary)?;
        let prefix = reply_array(prefix)?;
        let prefix_last = decode_row(prefix.last().ok_or_else(inconsistent_namespace)?)?.0;
        let scan = QueueProgress::decode(
            [count, last, checked, after, remaining],
            prefix.len(),
            prefix_last,
        )?;
        if prefix.len() != scan.count.min(2) {
            return Err(inconsistent_namespace());
        }
        Ok(Self {
            metadata,
            prefix,
            guard,
            scan,
        })
    }

    pub(super) fn needs_tail(&self) -> bool {
        self.scan.needs_tail()
    }

    pub(super) fn bind_tail(&self, command: &mut redis::Cmd) {
        self.scan.bind_tail(&self.guard.summary, command);
    }

    pub(super) async fn advance(
        &mut self,
        key: &str,
        value: Value,
        check_work: impl Fn() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let (scan, body, bytes) = self.scan.page(value)?;
        match body {
            Value::Nil | Value::Boolean(false) => {}
            body if scan.checked - self.scan.checked == 1 => {
                let body = bulk(&body)?;
                if body.len() + ROW_OVERHEAD != bytes {
                    return Err(inconsistent_namespace());
                }
                parts::verify_queue_entry_cooperatively(key, scan.after, body, check_work).await?;
            }
            _ => return Err(reply_error()),
        }
        self.scan = scan;
        Ok(())
    }
}

pub(super) struct Completion {
    guard: SnapshotGuard,
    metadata: Vec<u8>,
    retained_jobs: parts::JobSplices,
    head: ObservedRow,
}

impl Completion {
    pub(super) fn prepare(
        key: &str,
        scope: &Scope,
        snapshot: CompletionSnapshot,
        control: InboxControl,
        (now, retention): (u64, ReceiptRetention),
        payload_limit: usize,
        check_work: impl Fn() -> Result<(), StoreError>,
    ) -> Result<(InboxControl, Self), StoreError> {
        if snapshot.needs_tail() {
            return Err(inconsistent_namespace());
        }
        let CompletionSnapshot {
            metadata,
            prefix,
            guard,
            scan,
        } = snapshot;
        let mut inbox =
            parts::CompletionRows::new(key, scope, bulk(&metadata)?, control, &check_work)?;
        let (head, followers) = prefix.split_first().ok_or_else(inconsistent_namespace)?;
        let (sequence, body) = decode_row(head)?;
        inbox.push(sequence, body, &check_work)?;
        let mut digest = [0; parts::DIGEST_LEN];
        digest.copy_from_slice(&body[..parts::DIGEST_LEN]);
        let head = ObservedRow {
            sequence,
            len: body.len(),
            digest,
        };
        for row in followers {
            let (sequence, body) = decode_row(row)?;
            inbox.push(sequence, body, &check_work)?;
        }
        inbox.confirm_tail(scan.count, scan.last)?;
        // Reserve the one removal's wire framing. CAS checks the total
        // persisted size using the unchanged parts and remaining queue.
        let mut metadata = Vec::new();
        let (next, retained_jobs) = inbox.finish_retaining_jobs(
            now,
            retention,
            &mut metadata,
            (payload_limit - ROW_OVERHEAD).min(MAX_BULK_BYTES),
            check_work,
        )?;
        Ok((
            next,
            Self {
                guard,
                metadata,
                retained_jobs,
                head,
            },
        ))
    }

    pub(super) fn bind_guard(&self, command: &mut redis::Cmd) {
        self.guard.bind(command);
    }

    pub(super) fn bind_delta(&self, command: &mut redis::Cmd) {
        command.arg(self.metadata.as_slice());
        let mut patch = [[0; 4]; 6];
        let mut words = 0;
        for (source, insert_at) in self.retained_jobs.iter().flatten() {
            // The old and new offsets both fit the checked frame's u32 fields.
            let splice =
                [source.start, source.end, *insert_at].map(|offset| (offset as u32).to_le_bytes());
            patch[words..words + 3].copy_from_slice(&splice);
            words += 3;
        }
        command.arg(patch[..words].as_flattened());
        bind_row(command, self.head.sequence, Some(&self.head), &[]);
    }
}

pub(super) struct Observation {
    guard: SnapshotGuard,
    rows: Vec<ObservedRow>,
}

impl Observation {
    pub(super) fn decode(
        key: &str,
        value: Value,
        control: InboxControl,
    ) -> Result<Self, StoreError> {
        let [metadata, rows, metadata_guard, summary] = reply_fields(value)?;
        let guard = SnapshotGuard::decode(metadata_guard, summary)?;
        let rows = reply_array(rows)?;
        if parts::validate_inbox_metadata(key, bulk(&metadata)?, control)? != rows.len() {
            return Err(inconsistent_namespace());
        }
        let rows = rows
            .into_iter()
            .map(|row| {
                let [at, len, digest] = reply_fields(row)?;
                let Value::Int(len) = len else {
                    return Err(reply_error());
                };
                let len = usize::try_from(len).map_err(|_| reply_error())?;
                if len <= parts::DIGEST_LEN || len > MAX_BULK_BYTES {
                    return Err(reply_error());
                }
                Ok(ObservedRow {
                    sequence: sequence(&at)?,
                    len,
                    digest: bulk(&digest)?.try_into().map_err(|_| reply_error())?,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        if rows.first().map(|row| row.sequence) != control.head.map(|head| head.sequence)
            || rows.last().is_some_and(|row| row.sequence == u64::MAX)
            || rows
                .windows(2)
                .any(|rows| rows[0].sequence >= rows[1].sequence)
        {
            return Err(inconsistent_namespace());
        }
        Ok(Self { guard, rows })
    }
}

pub(super) fn bind_guard(command: &mut redis::Cmd, observed: Option<&Observation>) {
    if let Some(observed) = observed {
        observed.guard.bind(command);
    } else {
        command.arg("").arg("");
    }
}

fn bind_row(command: &mut redis::Cmd, sequence: u64, old: Option<&ObservedRow>, body: &[u8]) {
    command.arg(sequence.to_be_bytes().as_slice());
    if let Some(old) = old {
        let mut guard = [0; 4 + parts::DIGEST_LEN];
        // The observed Redis bulk limit fits in four bytes.
        guard[..4].copy_from_slice(&(old.len as u32).to_be_bytes());
        guard[4..].copy_from_slice(&old.digest);
        command.arg(guard.as_slice());
    } else {
        command.arg("");
    }
    command.arg(body);
}

pub(super) fn bind_delta(
    command: &mut redis::Cmd,
    key: &str,
    inbox: &Partition,
    observed: Option<&Observation>,
    bytes: &mut Vec<u8>,
    mut remaining: usize,
) -> Result<(), StoreError> {
    let mut prior = observed
        .map_or(&[][..], |observed| observed.rows.as_slice())
        .iter()
        .peekable();
    let mut append = |sequence: u64, old: Option<&ObservedRow>, body: &[u8]| {
        remaining = remaining
            .checked_sub(ROW_OVERHEAD + body.len())
            .ok_or(StoreError::RecordCapacity)?;
        bind_row(command, sequence, old, body);
        Ok::<_, StoreError>(())
    };
    for entry in &inbox.queue {
        while let Some(old) = prior.next_if(|old| old.sequence < entry.sequence) {
            append(old.sequence, Some(old), &[])?;
        }
        let old = prior.next_if(|old| old.sequence == entry.sequence);
        if let Some(old) = old
            && parts::queue_entry_witness(entry) == Some((old.len, &old.digest))
        {
            continue;
        }
        bytes.clear();
        parts::encode_queue_entry(key, entry, bytes, MAX_BULK_BYTES)?;
        if let Some(old) = old
            && old.len == bytes.len()
            && bytes.starts_with(&old.digest)
        {
            continue;
        }
        append(entry.sequence, old, bytes)?;
    }
    for old in prior {
        append(old.sequence, Some(old), &[])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::{Envelope, Event, EventId};

    fn partition(scope: &Scope) -> Partition {
        partition_with_sequences(scope, [(1_u64 << 63) - 1, u64::MAX - 1])
    }

    fn partition_with_sequences(
        scope: &Scope,
        sequences: impl IntoIterator<Item = u64>,
    ) -> Partition {
        let queue = sequences
            .into_iter()
            .map(|sequence| {
                Entry::pending(
                    sequence,
                    Envelope {
                        id: EventId(sequence.to_string()),
                        scope: scope.clone(),
                        actor: None,
                        actor_language_code: None,
                        received_at_ms: 0,
                        event: Event::Internal {
                            name: "event".into(),
                            payload: serde_json::Value::Null.into(),
                        },
                        message_metadata: None,
                        raw: None,
                    },
                    None,
                )
            })
            .collect();
        Partition {
            next_sequence: u64::MAX,
            queue,
            ..Partition::default()
        }
    }

    fn payload(key: &str, inbox: &Partition, observe: bool) -> Value {
        let mut metadata = Vec::new();
        parts::encode_inbox_metadata(key, inbox, &mut metadata, 4096).unwrap();
        let rows = inbox
            .queue
            .iter()
            .map(|entry| {
                let mut body = Vec::new();
                parts::encode_queue_entry(key, entry, &mut body, 4096).unwrap();
                let mut row = vec![Value::BulkString(entry.sequence.to_be_bytes().to_vec())];
                if observe {
                    row.push(Value::Int(body.len() as i64));
                    row.push(Value::BulkString(body[..parts::DIGEST_LEN].to_vec()));
                } else {
                    row.push(Value::BulkString(body));
                }
                Value::Array(row)
            })
            .collect();
        let mut fields = vec![Value::BulkString(metadata), Value::Array(rows)];
        if observe {
            fields.push(Value::BulkString(vec![b'b'; METADATA_GUARD_LEN]));
            fields.push(Value::BulkString(b"2:512".to_vec()));
        }
        Value::Array(fields)
    }

    #[test]
    fn claim_retains_payloads_and_settlement_only_charges_the_deleted_head() {
        let scope = Scope::private(BotId(1), UserId(2));
        let key = scope.storage_key();
        let inbox = partition(&scope);
        let control = InboxControl::validated(&scope, (&inbox).into()).unwrap();
        let prior = Observation::decode(&key, payload(&key, &inbox, true), control).unwrap();
        let mut inbox = RecordControl {
            inbox: control,
            ..RecordControl::default()
        }
        .restore_inbox(decode(&key, &scope, &payload(&key, &inbox, false), control).unwrap())
        .unwrap()
        .inbox;
        let mut bytes = Vec::new();
        let delta = |inbox: &Partition, bytes: &mut Vec<u8>, limit| {
            bind_delta(
                &mut redis::cmd("EVAL"),
                &key,
                inbox,
                Some(&prior),
                bytes,
                limit,
            )
        };
        inbox.head_attempts = 1;
        assert_eq!(delta(&inbox, &mut bytes, 0), Ok(()));
        inbox.pop_head();
        assert_eq!(
            delta(&inbox, &mut bytes, ROW_OVERHEAD - 1),
            Err(StoreError::RecordCapacity)
        );
        assert_eq!(delta(&inbox, &mut bytes, ROW_OVERHEAD), Ok(()));
        Arc::make_mut(&mut inbox.queue[0].envelope).received_at_ms += 1;
        assert_eq!(
            delta(&inbox, &mut bytes, ROW_OVERHEAD),
            Err(StoreError::RecordCapacity)
        );
    }

    #[test]
    fn native_reply_rejects_a_payload_moved_to_another_sequence() {
        let scope = Scope::private(BotId(1), UserId(2));
        let key = scope.storage_key();
        let inbox = partition(&scope);
        let control = InboxControl::validated(&scope, (&inbox).into()).unwrap();
        let Value::Array(mut fields) = payload(&key, &inbox, false) else {
            unreachable!()
        };
        let Value::Array(rows) = &mut fields[1] else {
            unreachable!()
        };
        let (first, tail) = rows.split_at_mut(1);
        let (Value::Array(first), Value::Array(second)) = (&mut first[0], &mut tail[0]) else {
            unreachable!()
        };
        std::mem::swap(&mut first[1], &mut second[1]);
        assert!(matches!(
            decode(&key, &scope, &Value::Array(fields), control),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[test]
    fn compact_observation_cannot_omit_a_follower() {
        let scope = Scope::private(BotId(1), UserId(2));
        let key = scope.storage_key();
        let inbox = partition(&scope);
        let control = InboxControl::validated(&scope, (&inbox).into()).unwrap();
        let Value::Array(mut fields) = payload(&key, &inbox, true) else {
            unreachable!()
        };
        let Value::Array(rows) = &mut fields[1] else {
            unreachable!()
        };
        rows.pop();
        assert!(matches!(
            Observation::decode(&key, Value::Array(fields), control),
            Err(StoreError::Corrupt(_))
        ));
    }

    async fn fixture() -> (RedisStore, String) {
        let url = std::env::var("UIGRAM_REDIS_TEST_URL").unwrap();
        let namespace = uuid::Uuid::new_v4().to_string();
        let store = RedisStore::connect(&url, &namespace, 4).await.unwrap();
        (store, namespace)
    }

    #[tokio::test]
    #[ignore = "requires a private Redis fixture in UIGRAM_REDIS_TEST_URL"]
    async fn completion_pages_verification_and_never_fetches_bounded_followers() {
        use crate::inbox::Inbox;
        use crate::scheduler::{Job, JobId, Schedule};

        let (store, _) = fixture().await;
        let store = Arc::new(store);
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let start = (1_u64 << 63) - 2;
        let mib = 1024 * 1024;
        let exhaust_pool = async || {
            let count = store.pool().status().max_size;
            let mut connections = Vec::with_capacity(count);
            for _ in 0..count {
                connections.push(store.pool().get().await.unwrap());
            }
            connections
        };
        for (user, count, sizes, initial, pages) in [
            (1, 4, [0, 128 * 1024], 4, &[][..]),
            (2, 4, [3 * mib, 3 * mib], 3, &[(1, 0)][..]),
            (3, 133, [0, 5 * mib], 130, &[(2, 0), (1, 5 * mib)][..]),
            (4, 4, [5 * mib, 0], 2, &[(1, 5 * mib), (1, 0)][..]),
        ] {
            let scope = Scope::private(BotId(1), UserId(user));
            let key = scope.storage_key();
            let queue = format!("{}:queue:{key}", store.records);
            let end = start + count as u64;
            let mut record = Record {
                inbox: partition_with_sequences(&scope, start..end),
                ..Record::default()
            };
            let retained = (user == 1).then(|| {
                let id = JobId("future".into());
                let schedule = Schedule::once(
                    id.clone(),
                    "later".into(),
                    serde_json::Value::String("s".repeat(512 * 1024)),
                    u64::MAX,
                );
                let job = Job::scheduled(&schedule);
                record.inbox.queue[0].not_before_ms = 1;
                record.inbox.jobs.insert(id.clone(), job.clone());
                (id, job)
            });
            for (index, size) in [(2, sizes[0]), (count - 1, sizes[1])] {
                let entry = &mut record.inbox.queue[index];
                Arc::make_mut(&mut entry.envelope).event = Event::Internal {
                    name: "tail".into(),
                    payload: serde_json::Value::String("x".repeat(size)).into(),
                };
            }
            let at = (end - 1).to_be_bytes();
            assert!(
                store
                    .compare_exchange(&scope, None, &record, None)
                    .await
                    .unwrap()
            );
            drop(record);
            let claim = inbox
                .claim(&scope, Duration::from_secs(10))
                .await
                .unwrap()
                .unwrap();
            let mut expected = store.load_control(&scope).await.unwrap().unwrap();
            let budget = request_budget(store.pool(), REQUEST_TIMEOUT).unwrap();
            let fence = claim.fence();
            let expiry = expected.inbox.lease.unwrap().expires_at_ms;
            if user == 1 {
                let assert_skipped = |reply| {
                    let [version, control, body, deadline] = reply_fields(reply).unwrap();
                    assert_eq!(
                        decode_indexed_control(&key, [version, control, deadline]).unwrap(),
                        Some(expected)
                    );
                    assert!(matches!(body, Value::Nil | Value::Boolean(false)));
                };
                for rejected in parts::mismatched_completion_fences(fence) {
                    let (_, reply) = store
                        .read_completion(&key, rejected, || expiry - 1, budget)
                        .await
                        .unwrap();
                    assert_skipped(reply);
                }
                let (cutoff, reply) =
                    parts::expire_during_checkout(exhaust_pool().await, expiry, async |now| {
                        store
                            .read_completion(&key, fence, || now.load(Ordering::Relaxed), budget)
                            .await
                            .unwrap()
                    })
                    .await;
                assert_eq!(cutoff, expiry);
                assert_skipped(reply);
            }
            let read_snapshot = async || {
                let (_, reply) = store
                    .read_completion(&key, fence, || expiry - 1, budget)
                    .await
                    .unwrap();
                let [_, _, value, _] = reply_fields(reply).unwrap();
                CompletionSnapshot::decode(value).unwrap()
            };
            let mut snapshot = read_snapshot().await;
            assert_eq!(snapshot.scan.count, count);
            assert_eq!(snapshot.scan.last, end - 1);
            assert_eq!(snapshot.scan.checked, initial);
            assert_eq!(snapshot.prefix.len(), 2);
            let bytes: usize = snapshot
                .prefix
                .iter()
                .map(|row| decode_row(row).unwrap().1.len())
                .sum();
            assert!(bytes < 4096, "completion transferred {bytes} prefix bytes");
            for &(rows, transferred) in pages {
                let checked = snapshot.scan.checked;
                let control = expected.encode(&key);
                let fetch_page = async |snapshot: &CompletionSnapshot| {
                    store
                        .read_completion_tail(
                            &key,
                            expected.version,
                            &control,
                            snapshot,
                            || Ok(expiry - 1),
                            budget,
                        )
                        .await
                        .unwrap()
                };
                let mut reply = fetch_page(&snapshot).await;
                let Value::Array(fields) = &reply else {
                    panic!("expected a verification page")
                };
                if transferred > 0 {
                    assert!(bulk(&fields[2]).unwrap().len() > transferred);
                } else {
                    assert!(matches!(fields[2], Value::Nil | Value::Boolean(false)));
                }
                if user == 4 && transferred > 0 {
                    use std::{cell::Cell, future::poll_fn, task::Poll};

                    let progress = snapshot.scan;
                    let work_budget = Cell::new(budget);
                    let timeout = "oversized follower verification expired";
                    {
                        let mut verify = std::pin::pin!(
                            snapshot.advance(&key, reply, || { work_budget.get().check() })
                        );
                        poll_fn(|cx| {
                            assert!(verify.as_mut().poll(cx).is_pending());
                            Poll::Ready(())
                        })
                        .await;
                        work_budget.set(StorageBudget::until(Instant::now(), timeout));
                        assert_eq!(verify.await, Err(StoreError::Unavailable(timeout.into())));
                    }
                    assert_eq!(snapshot.scan, progress);
                    reply = fetch_page(&snapshot).await;
                }
                snapshot
                    .advance(&key, reply, || budget.check())
                    .await
                    .unwrap();
                assert_eq!(snapshot.scan.checked, checked + rows);
            }
            assert!(!snapshot.needs_tail());

            if user == 2 {
                let mut stale = read_snapshot().await;
                let control = expected.encode(&key);
                assert!(stale.needs_tail());
                let expired =
                    parts::expire_during_checkout(exhaust_pool().await, expiry, async |now| {
                        store
                            .read_completion_tail(
                                &key,
                                expected.version,
                                &control,
                                &stale,
                                || Ok(now.load(Ordering::Relaxed)),
                                budget,
                            )
                            .await
                            .unwrap()
                    })
                    .await;
                assert_eq!(
                    stale.advance(&key, expired, || budget.check()).await,
                    Err(StoreError::Conflict)
                );
                inbox.renew(&claim, Duration::from_secs(15)).await.unwrap();
                let reply = store
                    .read_completion_tail(
                        &key,
                        expected.version,
                        &control,
                        &stale,
                        || Ok(expiry - 1),
                        budget,
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    stale.advance(&key, reply, || budget.check()).await,
                    Err(StoreError::Conflict)
                );
                expected = store.load_control(&scope).await.unwrap().unwrap();
            }

            let mut connection = store.pool().get().await.unwrap();
            if user == 2 {
                // The frame checksums and row count all still match. The
                // final page must reject both missing and surplus bytes.
                let field = format!("q{key}");
                let summary = std::str::from_utf8(&snapshot.guard.summary).unwrap();
                let (rows, size) = summary.split_once(':').unwrap();
                let size: usize = size.parse().unwrap();
                let write_summary = async |connection: &mut Connection, summary: &str| {
                    assert_eq!(
                        connection
                            .send_packed_command(
                                redis::cmd("HSET")
                                    .arg(&store.records)
                                    .arg(&field)
                                    .arg(summary)
                            )
                            .await
                            .unwrap(),
                        Value::Int(0)
                    );
                };
                for size in [size - 1, size + 1] {
                    write_summary(&mut connection, &format!("{rows}:{size}")).await;
                    assert!(matches!(
                        inbox.complete(&claim).await,
                        Err(StoreError::Corrupt(_))
                    ));
                    assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
                }
                write_summary(&mut connection, summary).await;
            }
            if user == 1 {
                // The bounded batch must reject a descriptor with excess
                // bytes even when its digest, witness and body still match.
                let descriptor = [b"w", at.as_slice()].concat();
                let Value::BulkString(mut value) = connection
                    .send_packed_command(redis::cmd("HGET").arg(&queue).arg(&descriptor))
                    .await
                    .unwrap()
                else {
                    panic!("missing tail descriptor");
                };
                let write_descriptor = async |connection: &mut Connection, bytes: &[u8]| {
                    assert_eq!(
                        connection
                            .send_packed_command(
                                redis::cmd("HSET").arg(&queue).arg(&descriptor).arg(bytes)
                            )
                            .await
                            .unwrap(),
                        Value::Int(0)
                    );
                };
                value.push(0);
                write_descriptor(&mut connection, &value).await;
                assert!(matches!(
                    inbox.complete(&claim).await,
                    Err(StoreError::Corrupt(_))
                ));
                assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
                write_descriptor(&mut connection, &value[..value.len() - 1]).await;
            }
            let Value::BulkString(mut body) = connection
                .send_packed_command(redis::cmd("HGET").arg(&queue).arg(at.as_slice()))
                .await
                .unwrap()
            else {
                panic!("missing tail");
            };
            let write_tail = async |connection: &mut Connection, body: &[u8]| {
                assert_eq!(
                    connection
                        .send_packed_command(
                            redis::cmd("HSET").arg(&queue).arg(at.as_slice()).arg(body)
                        )
                        .await
                        .unwrap(),
                    Value::Int(0)
                );
            };
            *body.last_mut().unwrap() ^= 1;
            write_tail(&mut connection, &body).await;
            let mut stale = claim.clone();
            stale.token.fence += 1;
            assert_eq!(inbox.complete(&stale).await, Err(StoreError::LeaseLost));
            assert!(matches!(
                inbox.complete(&claim).await,
                Err(StoreError::Corrupt(_))
            ));
            assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));

            *body.last_mut().unwrap() ^= 1;
            write_tail(&mut connection, &body).await;

            if sizes.into_iter().all(|bytes| bytes <= 4 * mib) {
                // Moving the frame and its whole descriptor together must
                // still fail: the witness binds the original queue address.
                let swap_tail = async |connection: &mut Connection| {
                    let script = "local key, a, b = KEYS[1], ARGV[1], ARGV[2]
                        local rows = redis.call('HMGET', key, a, 'w' .. a, b, 'w' .. b)
                        return redis.call('HSET', key, a, rows[3], 'w' .. a, rows[4],
                            b, rows[1], 'w' .. b, rows[2])";
                    assert_eq!(
                        connection
                            .send_packed_command(
                                redis::cmd("EVAL")
                                    .arg(script)
                                    .arg(1)
                                    .arg(&queue)
                                    .arg((start + 2).to_be_bytes().as_slice())
                                    .arg(at.as_slice())
                            )
                            .await
                            .unwrap(),
                        Value::Int(0)
                    );
                };
                swap_tail(&mut connection).await;
                assert!(matches!(
                    inbox.complete(&claim).await,
                    Err(StoreError::Corrupt(_))
                ));
                assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
                swap_tail(&mut connection).await;
            }
            if retained.is_some() {
                let (_, plan) = store
                    .prepare_completion(
                        &scope,
                        fence,
                        &Clock::new(),
                        budget,
                        ReceiptRetention::for_config(&Default::default()),
                    )
                    .await
                    .unwrap();
                assert!(plan.queue.metadata.len() < 1024);
                let (_, mut expired) = store
                    .prepare_completion(
                        &scope,
                        fence,
                        &Clock::new(),
                        budget,
                        ReceiptRetention::for_config(&Default::default()),
                    )
                    .await
                    .unwrap();
                expired.guards.expiry = Some((0, crate::store::WriteExpiry::Lease));
                let field = format!("e{key}");
                let Value::BulkString(mut metadata) = connection
                    .send_packed_command(redis::cmd("HGET").arg(&store.records).arg(&field))
                    .await
                    .unwrap()
                else {
                    panic!("missing inbox metadata");
                };
                assert!(metadata.len() > 512 * 1024);
                let write_metadata = async |connection: &mut Connection, bytes: &[u8]| {
                    assert_eq!(
                        connection
                            .send_packed_command(
                                redis::cmd("HSET")
                                    .arg(&store.records)
                                    .arg(&field)
                                    .arg(bytes)
                            )
                            .await
                            .unwrap(),
                        Value::Int(0),
                    );
                };
                // A retained slice must never be taken from a different
                // body, even if the control, length and framed digest match.
                *metadata.last_mut().unwrap() ^= 1;
                write_metadata(&mut connection, &metadata).await;
                assert_eq!(
                    store.commit_completion(expired).await,
                    Err(StoreError::LeaseLost)
                );
                assert!(matches!(
                    store.commit_completion(plan).await,
                    Err(StoreError::Corrupt(_))
                ));
                assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
                *metadata.last_mut().unwrap() ^= 1;
                write_metadata(&mut connection, &metadata).await;
            }
            drop(connection);
            inbox.complete(&claim).await.unwrap();
            let current = inbox.inspect(&scope).await.unwrap();
            assert_eq!(current.receipts.back().unwrap().sequence, start);
            assert!(
                current
                    .queue
                    .iter()
                    .map(|entry| entry.sequence)
                    .eq(start + 1..end)
            );
            assert!(current.lease.is_none());
            if let Some((id, job)) = retained {
                assert_eq!(current.jobs[&id], job);
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires a private Redis fixture in UIGRAM_REDIS_TEST_URL"]
    async fn redis_queue_orders_unsigned_sequences_across_read_pages() {
        let (store, _) = fixture().await;
        let scope = Scope::private(BotId(1), UserId(2));
        let start = (1u64 << 53) - 1;
        let sequences = || (start..start + 130).chain([1u64 << 63, u64::MAX - 1]);
        let mut record = Record {
            inbox: partition_with_sequences(&scope, sequences()),
            ..Record::default()
        };
        record.inbox.draft_stops = (1..=512)
            .map(|draft_id| crate::inbox::DraftStop {
                draft_id,
                received_at_ms: 0,
            })
            .collect();
        let id = crate::scheduler::JobId("future".into());
        record.inbox.jobs.insert(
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
                .compare_exchange(&scope, None, &record, None)
                .await
                .unwrap()
        );
        let (ready, _) = store.scan_ready(None, 0, 1).await.unwrap().into_parts();
        assert_eq!(ready.as_slice(), std::slice::from_ref(&scope));
        let key = scope.storage_key();
        let budget = test_claim_budget();
        let (control, raw) = store.read_head(&key, u64::MAX, None, budget).await.unwrap();
        let expected = control.unwrap();
        let mut snapshot = HeadSnapshot::decode(raw).unwrap();
        assert_eq!(
            bulk(&snapshot.metadata).unwrap().len(),
            parts::INBOX_CORE_FIXED_BYTES
        );
        assert!(snapshot.metadata_bytes > parts::INBOX_CORE_FIXED_BYTES + 512 * 16 + 32 * 1024);
        assert_eq!(snapshot.scan.checked, 128);
        let control_bytes = expected.encode(&key);
        let tail = async |snapshot: &HeadSnapshot| {
            store
                .read_head_tail(&key, expected.version, &control_bytes, snapshot, budget)
                .await
        };
        let page = tail(&snapshot).await.unwrap();
        assert!(matches!(
            reply_fields(page).unwrap(),
            [
                Value::Int(4),
                _,
                Value::Nil | Value::Boolean(false),
                Value::Int(_)
            ]
        ));

        // Keep the native field count unchanged, but damage a descriptor
        // beyond the first page. Only the continuation should reject it.
        let queue = format!("{}:queue:{key}", store.records);
        let mut witness = [b'w'; 9];
        witness[1..].copy_from_slice(&(u64::MAX - 1).to_be_bytes());
        let mut connection = store.pool().get().await.unwrap();
        let Value::BulkString(mut descriptor) = connection
            .send_packed_command(redis::cmd("HGET").arg(&queue).arg(witness.as_slice()))
            .await
            .unwrap()
        else {
            panic!("missing tail descriptor");
        };
        let set_descriptor = async |connection: &mut Connection, value: &[u8]| {
            connection
                .send_packed_command(
                    redis::cmd("HSET")
                        .arg(&queue)
                        .arg(witness.as_slice())
                        .arg(value),
                )
                .await
                .unwrap()
        };
        descriptor.push(0);
        assert_eq!(
            set_descriptor(&mut connection, &descriptor).await,
            Value::Int(0)
        );
        assert!(store.read_head(&key, u64::MAX, None, budget).await.is_ok());
        assert!(matches!(
            store.load_inbox_head(&scope, u64::MAX, None, budget).await,
            Err(StoreError::Corrupt(_))
        ));
        descriptor.pop().unwrap();
        assert_eq!(
            set_descriptor(&mut connection, &descriptor).await,
            Value::Int(0)
        );
        drop(connection);

        let head = store
            .load_inbox_head(&scope, u64::MAX, None, test_claim_budget())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head.entry.unwrap().sequence, start);
        let loaded = store.load(&scope).await.unwrap().unwrap();
        let control = loaded.control();
        let mut inbox = loaded.inbox;
        assert!(inbox.queue.iter().map(|row| row.sequence).eq(sequences()));

        inbox.pop_head().unwrap();
        Arc::make_mut(&mut inbox.queue[0].envelope).received_at_ms = 99;
        assert!(
            store
                .compare_exchange_inbox(&scope, control, &inbox, None)
                .await
                .unwrap()
        );
        assert_eq!(
            snapshot.advance(tail(&snapshot).await.unwrap()),
            Err(StoreError::Conflict)
        );
        let new_head = store
            .load_inbox_head(&scope, u64::MAX, None, budget)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(new_head.entry.unwrap().sequence, start + 1);
        let row = store
            .load_inboxes(&[scope])
            .await
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
        assert!(
            row.inbox
                .queue
                .iter()
                .map(|row| row.sequence)
                .eq(sequences().skip(1))
        );
        assert_eq!(row.inbox.queue[0].envelope.received_at_ms, 99);
    }

    #[tokio::test]
    #[ignore = "requires a private Redis fixture in UIGRAM_REDIS_TEST_URL"]
    async fn redis_queue_rejects_independent_order_corruption() {
        let (store, _) = fixture().await;
        let scope = Scope::private(BotId(1), UserId(2));
        let record = Record {
            inbox: partition(&scope),
            ..Record::default()
        };
        assert!(
            store
                .compare_exchange(&scope, None, &record, None)
                .await
                .unwrap()
        );
        let control = record.control();
        let order = format!("{}:queue-order:{}", store.records, scope.storage_key());
        let follower = record.inbox.queue[1].sequence;
        let substitute = (follower - 1).to_be_bytes();
        let follower = follower.to_be_bytes();
        let mut connection = store.pool().get().await.unwrap();
        let assert_corrupt = async || {
            assert!(matches!(
                store.load(&scope).await,
                Err(StoreError::Corrupt(_))
            ));
            assert!(matches!(
                store
                    .load_inbox_head(&scope, u64::MAX, None, test_claim_budget())
                    .await,
                Err(StoreError::Corrupt(_))
            ));
            assert!(matches!(
                store
                    .compare_exchange_inbox(&scope, control, &record.inbox, None)
                    .await,
                Err(StoreError::Corrupt(_))
            ));
        };
        async fn mutate(connection: &mut Connection, command: &redis::Cmd, expected: i64) {
            assert!(matches!(
                connection.send_packed_command(command).await.unwrap(),
                Value::Int(changed) if changed == expected
            ));
        }

        mutate(
            &mut connection,
            redis::cmd("ZREM").arg(&order).arg(follower.as_slice()),
            1,
        )
        .await;
        assert_corrupt().await;
        // The counts still match after substituting a validly sized member
        // with neither a body nor a digest.
        mutate(
            &mut connection,
            redis::cmd("ZADD")
                .arg(&order)
                .arg(0)
                .arg(substitute.as_slice()),
            1,
        )
        .await;
        assert_corrupt().await;
        mutate(
            &mut connection,
            redis::cmd("ZREM").arg(&order).arg(substitute.as_slice()),
            1,
        )
        .await;
        mutate(
            &mut connection,
            redis::cmd("ZADD")
                .arg(&order)
                .arg(1)
                .arg(follower.as_slice()),
            1,
        )
        .await;
        assert_corrupt().await;

        mutate(
            &mut connection,
            redis::cmd("ZADD")
                .arg(&order)
                .arg(0)
                .arg(follower.as_slice()),
            0,
        )
        .await;
        mutate(
            &mut connection,
            redis::cmd("PEXPIRE").arg(&order).arg(60_000),
            1,
        )
        .await;
        assert_corrupt().await;
        mutate(&mut connection, redis::cmd("PERSIST").arg(&order), 1).await;
        assert_eq!(
            store.load(&scope).await.unwrap().unwrap().control(),
            control
        );

        // Change a follower's body without changing its length or stored
        // digest. Head reads validate the native shape, not follower contents.
        let queue = format!("{}:queue:{}", store.records, scope.storage_key());
        let Value::BulkString(mut body) = connection
            .send_packed_command(redis::cmd("HGET").arg(&queue).arg(follower.as_slice()))
            .await
            .unwrap()
        else {
            panic!("follower body missing");
        };
        body[0] ^= 1;
        mutate(
            &mut connection,
            redis::cmd("HSET")
                .arg(&queue)
                .arg(follower.as_slice())
                .arg(&body),
            0,
        )
        .await;
        let head = store
            .load_inbox_head(&scope, u64::MAX, None, test_claim_budget())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head.control, control);
        assert_eq!(head.entry.unwrap().sequence, record.inbox.queue[0].sequence);
        assert!(matches!(
            store.load(&scope).await,
            Err(StoreError::Corrupt(_))
        ));

        mutate(&mut connection, redis::cmd("DEL").arg(&order), 1).await;
        mutate(
            &mut connection,
            redis::cmd("HSET").arg(&order).arg("field").arg("value"),
            1,
        )
        .await;
        assert_corrupt().await;
    }

    #[tokio::test]
    #[ignore = "requires a private Redis fixture in UIGRAM_REDIS_TEST_URL"]
    async fn redis_queue_rejects_legacy_metadata_field_on_empty_queue_at_open() {
        let (store, namespace) = fixture().await;
        let scope = Scope::private(BotId(1), UserId(2));
        assert!(
            store
                .compare_exchange(&scope, None, &Record::default(), None)
                .await
                .unwrap()
        );
        let store = RedisStore::from_pool(store.pool().clone(), &namespace)
            .await
            .unwrap();
        // Reproduce the legacy field layout without changing namespace
        // counts. An empty queue cannot distinguish the layouts on its own.
        let mut connection = store.pool().get().await.unwrap();
        let move_field = "
            local key, scope = KEYS[1], ARGV[1]
            local metadata = redis.call('HGET', key, 'e' .. scope)
            redis.call('HSET', key, 'm' .. scope, metadata)
            return redis.call('HDEL', key, 'e' .. scope)
        ";
        assert!(matches!(
            connection
                .send_packed_command(
                    redis::cmd("EVAL")
                        .arg(move_field)
                        .arg(1)
                        .arg(&store.records)
                        .arg(scope.storage_key())
                )
                .await
                .unwrap(),
            Value::Int(1)
        ));
        assert!(matches!(
            RedisStore::from_pool(store.pool().clone(), &namespace).await,
            Err(StoreError::Corrupt(_))
        ));
    }
}
