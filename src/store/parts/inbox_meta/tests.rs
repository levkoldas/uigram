use super::*;
use crate::event::{Envelope, Event};
use crate::model::{BotId, UserId};
use crate::scheduler::Schedule;

#[test]
fn head_metadata_preserves_draft_and_checkpoint_and_rejects_partial_writes() {
    let scope = Scope::private(BotId(1), UserId(2));
    let key = scope.storage_key();
    let mut checkpoint = [0; Checkpoint::DURABLE_BYTES];
    checkpoint[0] = 1;
    for (out, value) in checkpoint[1..]
        .as_chunks_mut::<8>()
        .0
        .iter_mut()
        .zip([5_u64, 3, 17, 8])
    {
        *out = value.to_le_bytes();
    }
    let checkpoint = Checkpoint::from_durable_fields(&checkpoint).unwrap();
    let mut head = Entry::pending(
        0,
        Envelope {
            id: EventId("pending".into()),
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
    );
    head.status = EntryStatus::Held;
    head.not_before_ms = u64::MAX;
    head.last_error = Some("⏸".into());
    head.draft = Some(Attempt {
        id: NonZeroI64::new(i64::MIN).unwrap(),
        generation: 3,
        stopped: true,
    });
    head.stream_frame = Some(checkpoint);
    let inbox = Partition {
        next_sequence: 1,
        head_attempts: u32::MAX,
        queue: [head].into(),
        ..Partition::default()
    };
    let expected = &inbox.queue[0];
    let control = InboxControl::from(&inbox);
    let mut metadata = vec![0x31];
    encode_inbox_metadata(&key, &inbox, &mut metadata, 4096).unwrap();
    let size = metadata.len() - 1;
    assert_eq!(metadata[0], 0x31);
    let frame = Frame::read(&key, &metadata[1..], control).unwrap();
    let mut payload = Vec::new();
    super::super::encode_queue_entry(&key, expected, &mut payload, 4096).unwrap();
    let mut reader = super::super::InboxRows::new(&key, &scope, &metadata[1..], control).unwrap();
    reader.push(0, &payload).unwrap();
    let restored = reader.finish().unwrap().partition;
    assert_eq!(restored.head_attempts, u32::MAX);
    let restored = &restored.queue[0];
    assert_eq!(restored.status, expected.status);
    assert_eq!(restored.not_before_ms, expected.not_before_ms);
    assert_eq!(restored.last_error, expected.last_error);
    assert_eq!(restored.draft, expected.draft);
    assert_eq!(restored.stream_frame, expected.stream_frame);

    let mut bad_flags = frame.core.header.execution.to_vec();
    bad_flags[0] |= 128;
    let mut bad_draft = frame.core.header.execution.to_vec();
    bad_draft[0] &= !HEAD_DRAFT;
    let mut bad_checkpoint = frame.core.header.execution.to_vec();
    bad_checkpoint[HEAD_FIXED_BYTES + 16] = 2;
    let mut bad_reason = frame.core.header.execution.to_vec();
    *bad_reason.last_mut().unwrap() = 255;
    for bad in [
        &bad_flags[..],
        &bad_draft,
        &bad_checkpoint,
        &bad_reason,
        &frame.core.header.execution[..HEAD_FIXED_BYTES],
    ] {
        let invalid = encode_metadata_fixture(&key, 1, 1, [bad, b"", b"", b""]);
        assert!(matches!(
            decode_inbox_metadata(&key, &invalid, control),
            Err(StoreError::Corrupt(_))
        ));
    }
    let mut short = vec![0x31];
    assert_eq!(
        encode_inbox_metadata(&key, &inbox, &mut short, size - 1),
        Err(StoreError::RecordCapacity)
    );
    assert_eq!(short, [0x31]);
    encode_inbox_metadata(&key, &inbox, &mut short, size).unwrap();
    assert_eq!(short, metadata);
}

#[test]
fn claim_header_checks_its_contents_and_section_lengths_without_hashing_the_suffix() {
    let key = Scope::private(BotId(1), UserId(2)).storage_key();
    let job_id = JobId("future".into());
    let schedule = Schedule::once(
        job_id.clone(),
        "later".into(),
        serde_json::Value::Null,
        u64::MAX,
    );
    let inbox = Partition {
        next_sequence: 1,
        draft_stops: [DraftStop {
            draft_id: 8,
            received_at_ms: 1,
        }]
        .into(),
        jobs: [(job_id, Job::scheduled(&schedule))].into(),
        ..Partition::default()
    };
    let control = InboxControl::from(&inbox);
    let mut bytes = Vec::new();
    encode_inbox_metadata(&key, &inbox, &mut bytes, 4096).unwrap();
    let len = inbox_claim_prefix(&bytes).unwrap().len();
    let read_core = |bytes: &[u8], total| {
        InboxHeader::read(&bytes[..len], total, control, &|tag, body| {
            Ok(digest(&key, tag, body))
        })
        .map(|core| core.next_sequence)
    };
    assert_eq!(read_core(&bytes, bytes.len()), Ok(1));

    *bytes.last_mut().unwrap() ^= 1;
    assert_eq!(read_core(&bytes, bytes.len()), Ok(1));
    assert!(matches!(
        Frame::read(&key, &bytes, control),
        Err(StoreError::Corrupt(_))
    ));
    assert!(matches!(
        read_core(&bytes, bytes.len() - 1),
        Err(StoreError::Corrupt(_))
    ));
    assert!(matches!(
        read_core(&bytes, bytes.len() + 1),
        Err(StoreError::Corrupt(_))
    ));
    *bytes.last_mut().unwrap() ^= 1;
    bytes[len] ^= 1;
    assert_eq!(read_core(&bytes, bytes.len()), Ok(1));
    assert!(matches!(
        Frame::read(&key, &bytes, control),
        Err(StoreError::Corrupt(_))
    ));
    bytes[len] ^= 1;
    bytes[HISTORY_DIGEST_OFFSET] ^= 1;
    assert!(matches!(
        read_core(&bytes, bytes.len()),
        Err(StoreError::Corrupt(_))
    ));
}

#[test]
fn metadata_checksum_can_stop_mid_frame_without_publishing_a_partial_append() {
    use std::cell::Cell;

    let key = Scope::private(BotId(1), UserId(2)).storage_key();
    let stops = (1..=HASH_SLICE as i64 / DRAFT_STOP_BYTES as i64 + 1)
        .map(|draft_id| DraftStop {
            draft_id,
            received_at_ms: 1,
        })
        .collect::<VecDeque<_>>();
    let inbox = Partition {
        next_sequence: stops.len() as u64,
        draft_stops: stops,
        ..Partition::default()
    };
    let limit = 2 * HASH_SLICE;
    let mut encoded = Vec::new();
    encode_inbox_metadata(&key, &inbox, &mut encoded, limit).unwrap();
    let control = InboxControl::from(&inbox);
    let checkpoints = Cell::new(0);
    let stop_at = |target| {
        let checkpoints = &checkpoints;
        move || {
            let n = checkpoints.get() + 1;
            checkpoints.set(n);
            if n == target {
                Err(StoreError::Conflict)
            } else {
                Ok(())
            }
        }
    };
    assert!(matches!(
        Frame::read_interruptible(&key, &encoded, control, &stop_at(5)),
        Err(StoreError::Conflict)
    ));
    assert_eq!(
        Frame::read_interruptible(&key, &encoded, control, &|| Ok(()))
            .unwrap()
            .stops
            .len(),
        inbox.draft_stops.len()
    );

    let mut appended = vec![0x41];
    checkpoints.set(0);
    let result = append_frame(
        inbox.next_sequence,
        (0, false),
        &mut appended,
        limit,
        |tag, body| digest_chunks(fragment_hasher(&key, tag), body, stop_at(2)),
        |body| write_stops(&mut body.bytes(), &inbox.draft_stops),
    );
    assert_eq!(result, Err(StoreError::Conflict));
    assert_eq!(appended, [0x41]);
    append_frame(
        inbox.next_sequence,
        (0, false),
        &mut appended,
        limit,
        |tag, body| digest_chunks(fragment_hasher(&key, tag), body, || Ok(())),
        |body| write_stops(&mut body.bytes(), &inbox.draft_stops),
    )
    .unwrap();
    assert_eq!(&appended[1..], encoded);

    // Even a scan whose stops are all expired is interruptible.
    let frame = Frame::read(&key, &encoded, control).unwrap();
    let mut discarded = Vec::new();
    assert_eq!(
        frame.write_retained_stops(
            &mut BoundedBuffer::new(&mut discarded, limit),
            Some(1),
            inbox.draft_stops.len(),
            &|| Err(StoreError::Conflict),
        ),
        Err(StoreError::Conflict)
    );
    assert!(discarded.is_empty());
}

#[test]
fn retained_history_can_stop_during_validation_or_copy_without_publishing_bytes() {
    use std::cell::Cell;

    let key = Scope::private(BotId(1), UserId(2)).storage_key();
    let count = HASH_SLICE / 256 + 16;
    let mut inbox = Partition {
        next_sequence: count as u64,
        ..Partition::default()
    };
    let id = EventId(format!("{}é", "x".repeat(254)));
    for sequence in 0..count as u64 {
        inbox
            .receipts
            .push(Receipt {
                id: id.clone(),
                sequence,
                finished_at_ms: 1,
                outcome: ReceiptOutcome::Completed,
            })
            .unwrap();
    }
    let limit = 2 * HASH_SLICE;
    let mut encoded = Vec::new();
    encode_inbox_metadata(&key, &inbox, &mut encoded, limit).unwrap();
    let control = InboxControl::from(&inbox);
    let frame = Frame::read(&key, &encoded, control).unwrap();
    let copy = |out: &mut Vec<u8>, limit, check_work: &dyn Fn() -> Result<(), StoreError>| {
        let retained = frame
            .retained_receipts(None, count, &|| Ok(()))
            .unwrap()
            .unwrap();
        append_frame(
            inbox.next_sequence,
            (0, false),
            out,
            limit,
            |tag, body| Ok(digest(&key, tag, body)),
            |writer| {
                retained.write(&mut writer.bytes(), &check_work)?;
                writer.end_section(RECEIPTS_SIZE_OFFSET)
            },
        )
    };

    let mut output = vec![0x41];
    let calls = Cell::new(0);
    assert_eq!(
        copy(&mut output, limit, &|| {
            calls.set(calls.get() + 1);
            if calls.get() == 2 {
                Err(StoreError::Conflict)
            } else {
                Ok(())
            }
        }),
        Err(StoreError::Conflict)
    );
    assert_eq!(output, [0x41]);
    assert_eq!(
        copy(&mut output, HASH_SLICE, &|| Ok(())),
        Err(StoreError::RecordCapacity)
    );
    assert_eq!(output, [0x41]);
    copy(&mut output, limit, &|| Ok(())).unwrap();
    assert_eq!(&output[1..], encoded);

    // A cancelled scan must stop before reaching this late invalid ID;
    // without cancellation the same history must still fail validation.
    *encoded.last_mut().unwrap() = 0xff;
    seal_metadata(&mut encoded, JobSection::default(), &|tag, body| {
        Ok(digest(&key, tag, body))
    })
    .unwrap();
    let damaged = Frame::read(&key, &encoded, control).unwrap();
    assert!(matches!(
        damaged.retained_receipts(None, 0, &|| Err(StoreError::Conflict)),
        Err(StoreError::Conflict)
    ));
    assert!(matches!(
        damaged.retained_receipts(None, 0, &|| Ok(())),
        Err(StoreError::Corrupt(_))
    ));
}

#[test]
fn completion_can_stop_inside_a_single_schedule_payload() {
    use crate::scheduler::Schedule;

    let scope = Scope::private(BotId(1), UserId(2));
    let key = scope.storage_key();
    let id = JobId("wide".into());
    let schedule = Schedule::once(
        id.clone(),
        "work".into(),
        serde_json::Value::Array(vec![serde_json::Value::Null; HASH_SLICE + 128]),
        100,
    );
    let mut inbox = Partition {
        jobs: [(id, Job::scheduled(&schedule))].into(),
        ..Partition::default()
    };
    let control = InboxControl::from(&inbox);
    let mut metadata = Vec::new();
    encode_inbox_metadata(&key, &inbox, &mut metadata, 2 * HASH_SLICE).unwrap();
    let frame = Frame::read(&key, &metadata, control).unwrap();
    assert_eq!(
        frame.core.validate_ordinary_jobs(1, &|| Ok(())),
        Ok(Some(100))
    );

    // The last value is malformed, but a completion that runs out of time
    // must be able to stop before even reaching it (there is only one job).
    *metadata.last_mut().unwrap() = rmp::Marker::Reserved.to_u8();
    seal_metadata(&mut metadata, JobSection::default(), &|tag, body| {
        Ok(digest(&key, tag, body))
    })
    .unwrap();
    let frame = Frame::read(&key, &metadata, control).unwrap();
    assert_eq!(
        frame
            .core
            .validate_ordinary_jobs(1, &|| Err(StoreError::LeaseLost)),
        Err(StoreError::LeaseLost)
    );
    assert!(matches!(
        frame.core.validate_ordinary_jobs(1, &|| Ok(())),
        Err(StoreError::Corrupt(_))
    ));

    // An invalid phase/error combination is rejected before looking at the
    // large payload, rather than overrunning the budget on work we cannot use.
    inbox.jobs.values_mut().next().unwrap().last_error = Some("unexpected".into());
    metadata.clear();
    encode_inbox_metadata(&key, &inbox, &mut metadata, 2 * HASH_SLICE).unwrap();
    let frame = Frame::read(&key, &metadata, control).unwrap();
    assert!(matches!(
        frame
            .core
            .validate_ordinary_jobs(1, &|| Err(StoreError::LeaseLost)),
        Err(StoreError::Corrupt(_))
    ));
}

#[test]
fn native_reads_can_stop_while_decoding_a_verified_head_or_successor() {
    use super::super::{CompletionRows, encode_queue_entry, queue_entry_digest};

    let scope = Scope::private(BotId(1), UserId(2));
    let key = scope.storage_key();
    let limit = 2 * HASH_SLICE;
    let entry = |sequence, payload| {
        Entry::pending(
            sequence,
            Envelope {
                id: EventId(format!("event{sequence}")),
                scope: scope.clone(),
                actor: None,
                actor_language_code: None,
                received_at_ms: 1,
                event: Event::Internal {
                    name: "work".into(),
                    payload,
                },
                message_metadata: None,
                raw: None,
            },
            None,
        )
    };
    for sequence in [0, 1] {
        let inbox = Partition {
            next_sequence: sequence + 1,
            queue: (0..sequence)
                .map(|seq| entry(seq, serde_json::Value::Null.into()))
                .chain(std::iter::once(entry(
                    sequence,
                    serde_json::Value::Array(vec![serde_json::Value::Null; HASH_SLICE + 128])
                        .into(),
                )))
                .collect(),
            ..Partition::default()
        };
        let control = InboxControl::from(&inbox);
        let mut metadata = Vec::new();
        encode_inbox_metadata(&key, &inbox, &mut metadata, limit).unwrap();
        let mut head = Vec::new();
        if sequence == 1 {
            encode_queue_entry(&key, &inbox.queue[0], &mut head, limit).unwrap();
        }
        let mut wide = Vec::new();
        encode_queue_entry(&key, inbox.queue.back().unwrap(), &mut wide, limit).unwrap();
        let push = |wide: &[u8], check: &mut dyn FnMut() -> Result<(), StoreError>| {
            let mut rows = CompletionRows::new(&key, &scope, &metadata, control, || Ok(()))?;
            if sequence == 1 {
                rows.push(0, &head, || Ok(()))?;
            }
            rows.push(sequence, wide, check)
        };
        push(&wide, &mut || Ok(())).unwrap();

        // A valid checksum over a malformed trailing field proves the
        // interruption stops the decode, not just the preceding hash pass.
        *wide.last_mut().unwrap() = rmp::Marker::Reserved.to_u8();
        let (checksum, body) = wide.split_at_mut(DIGEST_LEN);
        checksum.copy_from_slice(&queue_entry_digest(&key, sequence, body));
        let hash_chunks = body.len().div_ceil(HASH_SLICE);
        let mut allowed = hash_chunks + 1;
        assert_eq!(
            push(&wide, &mut || {
                allowed = allowed.checked_sub(1).ok_or(StoreError::LeaseLost)?;
                Ok(())
            }),
            Err(StoreError::LeaseLost)
        );
        assert!(matches!(
            push(&wide, &mut || Ok(())),
            Err(StoreError::Corrupt(_))
        ));

        if sequence == 0 {
            let load = |check: &dyn Fn() -> Result<(), StoreError>| {
                decode_inbox_head(
                    &key,
                    &scope,
                    RecordControl {
                        inbox: control,
                        ..RecordControl::default()
                    },
                    (inbox_claim_prefix(&metadata).unwrap(), metadata.len()),
                    (1, Some(sequence)),
                    Some((sequence, &wide)),
                    &check,
                )
            };
            // Stop before metadata hashing, before head hashing, or inside
            // owned head decoding, before reaching the damaged last token.
            for allowed in [0, 2, hash_chunks + 3] {
                let remaining = std::cell::Cell::new(allowed);
                let stopped = StoreError::Unavailable("test claim read expired".into());
                let result = load(&|| match remaining.get().checked_sub(1) {
                    Some(left) => {
                        remaining.set(left);
                        Ok(())
                    }
                    None => Err(stopped.clone()),
                });
                assert!(matches!(result, Err(error) if error == stopped));
            }
            assert!(matches!(load(&|| Ok(())), Err(StoreError::Corrupt(_))));
        }
    }
}

#[test]
fn completion_validates_internal_event_fields_without_materializing_the_payload() {
    use super::super::{CompletionRows, encode_queue_entry, queue_entry_digest};
    use crate::store::format::INTERNAL_PAYLOAD_DEPTH;

    let scope = Scope::private(BotId(1), UserId(2));
    let key = scope.storage_key();
    let inbox = Partition {
        next_sequence: 1,
        queue: [Entry::pending(
            0,
            Envelope {
                id: EventId("ordinary".into()),
                scope: scope.clone(),
                actor: None,
                actor_language_code: None,
                received_at_ms: 1,
                event: Event::Internal {
                    name: "work".into(),
                    payload: serde_json::Value::Null.into(),
                },
                message_metadata: None,
                raw: None,
            },
            None,
        )]
        .into(),
        ..Partition::default()
    };
    let control = InboxControl::from(&inbox);
    let mut metadata = Vec::new();
    let mut row = Vec::new();
    encode_inbox_metadata(&key, &inbox, &mut metadata, 4096).unwrap();
    encode_queue_entry(&key, &inbox.queue[0], &mut row, 4096).unwrap();
    // Replace the Internal variant's map and preserve the enclosing row shape.
    let original_fields = b"\x82\xa4name\xa4work\xa7payload\xc0";
    let remaining = b"\xc0\xc0\xc0"; // Message metadata, raw update, job reference.
    assert!(row.ends_with(&[original_fields.as_slice(), remaining].concat()));
    let prefix = row.len() - original_fields.len() - remaining.len();
    let mut at_limit = b"\x82\xa4name\xa4work\xa7payload".to_vec();
    at_limit.extend(std::iter::repeat_n(0x91, INTERNAL_PAYLOAD_DEPTH.into()));
    at_limit.push(0xc0);
    let mut too_deep = at_limit.clone();
    too_deep.insert(too_deep.len() - 1, 0x91);
    let mut out = Vec::new();
    for (fields, valid) in [
        (&at_limit[..], true),
        (
            b"\x82\xa7payload\x82\xa1b\x01\xa1a\x02\xa4name\xa4work",
            true,
        ),
        (&too_deep[..], false),
        (b"\x81\xa7payload\xc0", false),
        (b"\x81\xa4name\xa4work", false),
        (b"\x82\xa4name\xc4\x01x\xa7payload\xc0", false),
        (b"\x83\xa4name\xa4work\xa7payload\xc0\xa7payload\xc0", false),
        (
            b"\x82\xa4name\xa4work\xa7payload\x82\xa1x\x01\xa1x\x02",
            false,
        ),
    ] {
        row.truncate(prefix);
        row.extend_from_slice(fields);
        row.extend_from_slice(remaining);
        let (checksum, body) = row.split_at_mut(DIGEST_LEN);
        checksum.copy_from_slice(&queue_entry_digest(&key, 0, body));
        let mut rows = CompletionRows::new(&key, &scope, &metadata, control, || Ok(())).unwrap();
        out.clear();
        let result = rows.push(0, &row, || Ok(())).and_then(|()| {
            rows.finish(
                2,
                ReceiptRetention::for_config(&Default::default()),
                &mut out,
                4096,
                || Ok(()),
            )
        });
        if valid {
            assert!(result.unwrap().head.is_none());
        } else {
            assert!(matches!(result, Err(StoreError::Corrupt(_))));
            assert!(out.is_empty());
        }
    }
}

#[test]
fn completion_requires_the_exact_prefix_but_accepts_sequence_gaps() {
    use super::super::{
        CompletionRows, decode_queue_entry, encode_queue_entry, queue_entry_digest,
    };
    use crate::event::{RawFormat, RawUpdate};

    let scope = Scope::private(BotId(1), UserId(2));
    let key = scope.storage_key();
    let entry = |sequence, id: &str| {
        Entry::pending(
            sequence,
            Envelope {
                id: EventId(id.into()),
                scope: scope.clone(),
                actor: None,
                actor_language_code: None,
                received_at_ms: 1,
                event: Event::Internal {
                    name: "work".into(),
                    payload: serde_json::Value::Null.into(),
                },
                message_metadata: None,
                raw: None,
            },
            None,
        )
    };
    let mut head = entry(7, "head");
    head.not_before_ms = 5;
    let raw_len = HASH_SLICE + 128;
    let mut successor = entry(11, "next");
    Arc::get_mut(&mut successor.envelope).unwrap().raw = Some(RawUpdate {
        format: RawFormat::Mtproto { layer: 200 },
        bytes: vec![0xab; raw_len].into(),
    });
    let job_id = JobId("future".into());
    let future = Job::scheduled(&Schedule::once(
        job_id.clone(),
        "later".into(),
        serde_json::Value::String("j".repeat(HASH_SLICE + 1)),
        u64::MAX,
    ));
    let inbox = Partition {
        next_sequence: 12,
        head_attempts: 5,
        queue: [head, successor].into(),
        jobs: [(job_id, future)].into(),
        draft_stops: [DraftStop {
            draft_id: 1,
            received_at_ms: 5,
        }]
        .into(),
        ..Partition::default()
    };
    let limit = 2 * HASH_SLICE;
    let control = InboxControl::validated(&scope, (&inbox).into()).unwrap();
    let mut metadata = Vec::new();
    encode_inbox_metadata(&key, &inbox, &mut metadata, limit).unwrap();
    let encode = |entry: &Entry| {
        let mut bytes = Vec::new();
        encode_queue_entry(&key, entry, &mut bytes, limit).unwrap();
        bytes
    };
    let head = encode(&inbox.queue[0]);
    let successor = encode(&inbox.queue[1]);
    let duplicate = encode(&entry(11, "head"));
    let loaded = decode_queue_entry(&key, &scope, 11, &successor, false).unwrap();
    assert_eq!(loaded.envelope.raw, inbox.queue[1].envelope.raw);

    // The outer raw blob ends immediately before the absent job reference.
    // A valid row digest must not make an impossible binary length acceptable.
    let mut bad_raw = successor.clone();
    let payload_start = bad_raw.len() - raw_len - 1;
    bad_raw[payload_start - size_of::<u32>()..payload_start]
        .copy_from_slice(&u32::MAX.to_be_bytes());
    let (digest, body) = bad_raw.split_at_mut(DIGEST_LEN);
    digest.copy_from_slice(&queue_entry_digest(&key, 11, body));
    let settle = |prefix: &[(u64, &[u8])], out: &mut Vec<u8>, limit, retain_jobs| {
        let mut rows = CompletionRows::new(&key, &scope, &metadata, control, || Ok(()))?;
        for &(sequence, bytes) in prefix {
            rows.push(sequence, bytes, || Ok(()))?;
        }
        rows.finish_output(
            6,
            ReceiptRetention::for_config(&Default::default()),
            (out, limit, retain_jobs),
            || Ok(()),
        )
    };
    let mut out = vec![0x41];
    for prefix in [
        &[(7, &head[..])][..],
        &[(11, &successor[..])],
        &[(7, &head[..]), (7, &head[..])],
        &[(7, &head[..]), (11, &duplicate[..])],
        &[(7, &head[..]), (11, &bad_raw[..])],
    ] {
        assert!(matches!(
            settle(prefix, &mut out, limit, false),
            Err(StoreError::Corrupt(_))
        ));
        assert_eq!(out, [0x41]);
    }
    let prefix = [(7, head.as_slice()), (11, successor.as_slice())];
    let (next, _) = settle(&prefix, &mut out, limit, false).unwrap();
    let head = next.head.unwrap();
    assert_eq!(
        (head.sequence, head.attempts, next.head_due_at()),
        (11, 0, Some(0))
    );
    let restored = decode_inbox_metadata(&key, &out[1..], next).unwrap();
    let receipt = restored.partition.receipts.back().unwrap();
    assert_eq!((receipt.sequence, receipt.id.0.as_str()), (7, "head"));
    assert_eq!(restored.partition.jobs, inbox.jobs);
    assert_eq!(restored.partition.draft_stops, inbox.draft_stops);

    let exact = out.len() - 1;
    for retain_jobs in [false, true] {
        let mut bounded = vec![0x41];
        assert_eq!(
            settle(&prefix, &mut bounded, exact - 1, retain_jobs),
            Err(StoreError::RecordCapacity)
        );
        assert_eq!(bounded, [0x41]);
        let (next, splices) = settle(&prefix, &mut bounded, exact, retain_jobs).unwrap();
        assert_eq!(bounded.len() < out.len(), retain_jobs);
        let restored = restore_completion(&bounded[1..], &metadata, splices);
        let frame = decode_inbox_metadata(&key, &restored, next).unwrap();
        assert_eq!(frame.partition.jobs, inbox.jobs);
        assert_eq!(frame.partition.draft_stops, inbox.draft_stops);
        assert_eq!(frame.partition.receipts.back().unwrap().sequence, 7);
    }
}

#[test]
fn completion_prunes_durable_history_without_losing_out_of_order_receipts() {
    use super::super::{CompletionRows, encode_queue_entry};
    use crate::inbox::InboxConfig;
    use crate::scheduler::{Phase, Schedule};
    use std::time::Duration;

    let scope = Scope::private(BotId(1), UserId(2));
    let key = scope.storage_key();
    let queued = |sequence| {
        Entry::pending(
            sequence,
            Envelope {
                id: EventId(format!("queued{sequence}")),
                scope: scope.clone(),
                actor: None,
                actor_language_code: None,
                received_at_ms: 99,
                event: Event::Internal {
                    name: "queue".into(),
                    payload: serde_json::Value::Null.into(),
                },
                message_metadata: None,
                raw: None,
            },
            None,
        )
    };
    let mut inbox = Partition {
        next_sequence: 133,
        queue: [queued(131), queued(132)].into(),
        draft_stops: [(1, 91), (2, 90), (-3, 93), (4, 94), (5, 88)]
            .map(|(draft_id, received_at_ms)| DraftStop {
                draft_id,
                received_at_ms,
            })
            .into(),
        ..Partition::default()
    };
    for (sequence, finished_at_ms) in [
        (120, 89),
        (121, 98),
        (125, 99),
        (127, 90),
        (128, 98),
        (129, 100),
        (130, 90),
    ] {
        inbox
            .receipts
            .push(Receipt {
                id: EventId(format!("receipt{sequence}")),
                sequence,
                finished_at_ms,
                outcome: ReceiptOutcome::Discarded,
            })
            .unwrap();
    }
    for (name, due, phase) in [
        ("pending", 333, Phase::Scheduled),
        ("cancelled", 0, Phase::Cancelled),
    ] {
        let id = JobId(name.into());
        let mut job = Job::scheduled(&Schedule::once(
            id.clone(),
            "work".into(),
            serde_json::json!({"nested": [false, -0.0, "text"]}),
            due,
        ));
        job.phase = phase;
        inbox.jobs.insert(id, job);
    }
    let control = InboxControl::validated(&scope, (&inbox).into()).unwrap();
    let mut metadata = Vec::new();
    encode_inbox_metadata(&key, &inbox, &mut metadata, 4096).unwrap();
    let payloads = [&inbox.queue[0], &inbox.queue[1]].map(|entry| {
        let mut bytes = Vec::new();
        encode_queue_entry(&key, entry, &mut bytes, 4096).unwrap();
        bytes
    });
    let settle = |metadata: &[u8],
                  capacity,
                  window,
                  out: &mut Vec<u8>,
                  check: &dyn Fn() -> Result<(), StoreError>| {
        let mut rows = CompletionRows::new(&key, &scope, metadata, control, || Ok(()))?;
        for (entry, payload) in inbox.queue.iter().zip(&payloads) {
            rows.push(entry.sequence, payload, || Ok(()))?;
        }
        let retention = ReceiptRetention::for_config(&InboxConfig {
            receipt_capacity: capacity,
            receipt_retention: Duration::from_millis(window),
            ..InboxConfig::default()
        });
        rows.finish(100, retention, out, 4096, check)
    };
    for (capacity, window, expected, stops) in [
        (3, 10, &[128, 129, 131][..], &[1, -3, 4][..]),
        (3, 101, &[129, 130, 131][..], &[-3, 4, 5][..]),
        (4, 10, &[125, 128, 129, 131][..], &[1, -3, 4][..]),
        (5, 10, &[121, 125, 128, 129, 131][..], &[1, -3, 4][..]),
        (2, 10, &[129, 131][..], &[-3, 4][..]),
        (1, 10, &[131][..], &[4][..]),
        (5, 1, &[129, 131][..], &[][..]),
    ] {
        let mut next = Vec::new();
        let control = settle(&metadata, capacity, window, &mut next, &|| Ok(())).unwrap();
        assert_eq!(control.head.unwrap().sequence, 132);
        assert_eq!(control.job_count, 2);
        assert_eq!(control.next_schedule_at(), Some(333));
        let decoded = decode_inbox_metadata(&key, &next, control).unwrap();
        assert_eq!(decoded.partition.jobs, inbox.jobs);
        assert!(
            decoded
                .partition
                .receipts
                .iter()
                .map(|receipt| receipt.sequence)
                .eq(expected.iter().copied())
        );
        let retained = inbox
            .receipts
            .iter()
            .filter(|receipt| expected.contains(&receipt.sequence));
        assert!(
            decoded
                .partition
                .receipts
                .iter()
                .take(expected.len() - 1)
                .eq(retained)
        );
        let last = decoded.partition.receipts.back().unwrap();
        assert_eq!(
            (&*last.id.0, last.finished_at_ms, last.outcome),
            ("queued131", 100, ReceiptOutcome::Completed)
        );
        assert!(
            decoded.partition.draft_stops.iter().eq(inbox
                .draft_stops
                .iter()
                .filter(|stop| stops.contains(&stop.draft_id)))
        );
    }

    let frame = Frame::read(&key, &metadata, control).unwrap();
    let mut stale = frame.receipt_rows();
    let first = stale.next().unwrap().unwrap();
    let mut last = first.wire;
    while let Some(row) = stale.next().unwrap() {
        last = row.wire;
    }
    let mut next = vec![0x41];
    // An expired prefix ID and expired suffix outcome must both be validated.
    for (index, value) in [
        (first.wire.len() - 1, 0xff),
        (frame.receipts.len() - last.len() + 1, 2),
    ] {
        let mut damaged = frame.receipts.to_vec();
        damaged[index] = value;
        let damaged = encode_metadata_fixture(&key, 133, 2, [b"", frame.core.jobs, &damaged, b""]);
        assert!(matches!(
            settle(&damaged, 1, 10, &mut next, &|| Ok(())),
            Err(StoreError::Corrupt(_))
        ));
        assert_eq!(next, [0x41]);
    }

    // A duplicate in an expired stop must still invalidate the input.
    let mut stops = frame.stops.to_vec();
    stops[1][..8].copy_from_slice(&1_i64.to_le_bytes());
    let damaged = encode_metadata_fixture(
        &key,
        133,
        2,
        [b"", frame.core.jobs, frame.receipts, stops.as_flattened()],
    );
    assert!(matches!(
        settle(&damaged, 1, 10, &mut next, &|| Ok(())),
        Err(StoreError::Corrupt(_))
    ));
    assert_eq!(next, [0x41]);

    // Cancellation during the identity scan also propagates before
    // metadata publication, even if every old stop would be pruned.
    assert_eq!(
        settle(&metadata, 1, 1, &mut next, &|| Err(StoreError::Conflict)),
        Err(StoreError::Conflict)
    );
    assert_eq!(next, [0x41]);
}

#[tokio::test]
async fn scheduled_head_matches_only_its_retained_revision_and_preserves_readiness() {
    use super::super::encode_queue_entry;
    use crate::inbox::Inbox;
    use crate::scheduler::{Phase, Scheduler};
    use crate::store::MemoryStore;

    let scope = Scope::private(BotId(1), UserId(2));
    let key = scope.storage_key();
    let inbox = Inbox::new(Arc::new(MemoryStore::default()), Default::default()).unwrap();
    let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
    let id = JobId("claim".into());
    let unrelated = JobId("later".into());
    let schedule = Schedule::once(
        id.clone(),
        "work".into(),
        serde_json::json!({"offset": -0.0}),
        0,
    );
    scheduler.schedule(&scope, schedule.clone()).await.unwrap();
    scheduler
        .schedule(
            &scope,
            Schedule::once(
                unrelated.clone(),
                "later".into(),
                serde_json::json!({"different": [null, 1]}),
                u64::MAX,
            ),
        )
        .await
        .unwrap();
    inbox.discover(None, 1).await.unwrap();
    let original = inbox.inspect(&scope).await.unwrap();
    let head = original.queue.front().unwrap();
    let sequence = head.sequence;
    let mut payload = Vec::new();
    encode_queue_entry(&key, head, &mut payload, 4096).unwrap();
    let load_wire = |metadata: &[u8], control| {
        decode_inbox_head(
            &key,
            &scope,
            RecordControl {
                inbox: control,
                ..RecordControl::default()
            },
            (inbox_claim_prefix(metadata)?, metadata.len()),
            (1, Some(sequence)),
            Some((sequence, &payload)),
            &|| Ok(()),
        )
    };
    let load = |partition: &Partition, control| {
        let mut metadata = Vec::new();
        encode_inbox_metadata(&key, partition, &mut metadata, 4096)?;
        load_wire(&metadata, control)
    };

    let control = InboxControl::validated(&scope, (&original).into()).unwrap();
    let loaded = load(&original, control).unwrap();
    assert!(loaded.control.inbox.head.unwrap().active);
    assert_eq!(
        loaded.entry.unwrap().job.as_ref().unwrap().token,
        schedule.token
    );
    assert_eq!(loaded.control.inbox.next_schedule_at(), Some(u64::MAX));

    let mut wire = Vec::new();
    encode_inbox_metadata(&key, &original, &mut wire, 4096).unwrap();
    let jobs_start = frame_end(&wire, INBOX_HEAD_SIZE_OFFSET).unwrap();
    wire[jobs_start] ^= 1;
    assert!(matches!(
        load_wire(&wire, control),
        Err(StoreError::Corrupt(_))
    ));
    wire[jobs_start] ^= 1;
    // A checksummed but wrong projection hint must not allow a scheduled
    // occurrence to bypass revision validation.
    wire[INBOX_HEAD_JOB_OFFSET] = 0;
    seal_metadata(&mut wire, JobSection::default(), &|tag, body| {
        Ok(digest(&key, tag, body))
    })
    .unwrap();
    assert!(matches!(
        load_wire(&wire, control),
        Err(StoreError::Corrupt(_))
    ));
    for queued_job_count in [0, 2] {
        assert!(matches!(
            load(
                &original,
                InboxControl {
                    queued_job_count,
                    ..control
                }
            ),
            Err(StoreError::Corrupt(_))
        ));
    }

    let mut cancelled = original.clone();
    cancelled.jobs.get_mut(&id).unwrap().phase = Phase::Cancelled;
    let control = InboxControl::validated(&scope, (&cancelled).into()).unwrap();
    assert!(
        !load(&cancelled, control)
            .unwrap()
            .control
            .inbox
            .head
            .unwrap()
            .active
    );

    let mut superseded = original.clone();
    let replacement = Schedule::once(
        id.clone(),
        "replacement".into(),
        serde_json::Value::Null,
        u64::MAX,
    );
    superseded
        .jobs
        .insert(id.clone(), Job::scheduled(&replacement));
    let control = InboxControl::validated(&scope, (&superseded).into()).unwrap();
    assert!(
        !load(&superseded, control)
            .unwrap()
            .control
            .inbox
            .head
            .unwrap()
            .active
    );
    superseded.jobs.remove(&id);
    let control = InboxControl::validated(&scope, (&superseded).into()).unwrap();
    assert!(
        !load(&superseded, control)
            .unwrap()
            .control
            .inbox
            .head
            .unwrap()
            .active
    );

    let control = InboxControl::validated(&scope, (&original).into()).unwrap();
    let mut mismatch = original.clone();
    mismatch.jobs.get_mut(&id).unwrap().schedule.payload =
        serde_json::json!({"offset": 0.0}).into();
    assert!(matches!(
        load(&mismatch, control),
        Err(StoreError::Corrupt(_))
    ));

    let mut malformed = original.clone();
    malformed.jobs.get_mut(&unrelated).unwrap().last_error =
        Some("invalid for an active schedule".into());
    assert!(matches!(
        load(&malformed, control),
        Err(StoreError::Corrupt(_))
    ));

    let stale = InboxControl {
        next_schedule_at: Some(0),
        ..control
    };
    assert!(matches!(
        load(&original, stale),
        Err(StoreError::Corrupt(_))
    ));
}

fn restore_completion(delta: &[u8], source: &[u8], splices: JobSplices) -> Vec<u8> {
    let mut restored = Vec::new();
    let mut start = 0;
    for (range, insert_at) in splices.into_iter().flatten() {
        restored.extend_from_slice(&delta[start..insert_at]);
        restored.extend_from_slice(&source[range]);
        start = insert_at;
    }
    restored.extend_from_slice(&delta[start..]);
    restored
}

#[tokio::test]
async fn recurring_completion_preserves_retained_jobs_on_both_sides_of_the_updated_row() {
    use super::super::{CompletionRows, encode_queue_entry, queue_entry_digest};
    use crate::{
        inbox::Inbox,
        scheduler::{Recurrence, Schedule, Scheduler, prepare_finish},
        store::MemoryStore,
    };
    use std::num::NonZeroU64;

    let scope = Scope::private(BotId(1), UserId(2));
    let key = scope.storage_key();
    let inbox = Inbox::new(Arc::new(MemoryStore::default()), Default::default()).unwrap();
    let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
    for id in ["a", "b", "c"] {
        let recurring = id == "b";
        let payload = if id == "c" {
            serde_json::Value::String("z".repeat(48 * 1024))
        } else {
            serde_json::json!({"id": id, "data": [-0.0, u64::MAX]})
        };
        let mut schedule = Schedule::once(
            JobId(id.into()),
            "work".into(),
            payload,
            if recurring { 0 } else { u64::MAX },
        );
        if recurring {
            schedule.recurrence = Recurrence::FixedRate(NonZeroU64::MIN);
        }
        scheduler.schedule(&scope, schedule).await.unwrap();
    }
    inbox.discover(None, 1).await.unwrap();
    let mut expected = inbox.inspect(&scope).await.unwrap();
    let head = expected.queue.front().unwrap();
    let sequence = head.sequence;
    let now = head.envelope.received_at_ms;
    let expected_due = now + 1;
    let control = InboxControl::validated(&scope, (&expected).into()).unwrap();
    let limit = HASH_SLICE;
    let mut metadata = Vec::new();
    encode_inbox_metadata(&key, &expected, &mut metadata, limit).unwrap();
    let mut entry = Vec::new();
    encode_queue_entry(&key, head, &mut entry, limit).unwrap();

    let settle = |entry: &[u8], limit, retain_jobs| {
        let mut rows = CompletionRows::new(&key, &scope, &metadata, control, || Ok(()))?;
        rows.push(sequence, entry, || Ok(()))?;
        let mut actual = Vec::new();
        let (next, splices) = rows.finish_output(
            now,
            ReceiptRetention::for_config(&Default::default()),
            (&mut actual, limit, retain_jobs),
            || Ok(()),
        )?;
        Ok::<_, StoreError>((next, actual, splices))
    };
    let (control, actual, _) = settle(&entry, limit, false).unwrap();
    let (patched_control, delta, splices) = settle(&entry, actual.len(), true).unwrap();
    assert_eq!(patched_control, control);
    assert!(actual.len() > 48 * 1024);
    assert!(delta.len() < 1024);
    assert_eq!(restore_completion(&delta, &metadata, splices), actual);
    assert!(matches!(
        settle(&entry, actual.len() - 1, true),
        Err(StoreError::RecordCapacity)
    ));

    let Event::Internal { payload, .. } = &head.envelope.event else {
        panic!("expected a scheduled internal event");
    };
    let mut encoded = Vec::new();
    binary::append(payload, &mut encoded, limit).unwrap();
    let start = entry[DIGEST_LEN..]
        .windows(encoded.len())
        .position(|bytes| bytes == encoded)
        .unwrap()
        + DIGEST_LEN;
    let replace_payload = |payload: &[u8]| {
        let mut row = entry[..start].to_vec();
        row.extend_from_slice(payload);
        row.extend_from_slice(&entry[start + encoded.len()..]);
        let (digest, body) = row.split_at_mut(DIGEST_LEN);
        digest.copy_from_slice(&queue_entry_digest(&key, sequence, body));
        row
    };

    // Object order does not determine equality, but float sign and the
    // integer/float distinction do. All variants have valid row digests.
    let mut reordered = vec![rmp::Marker::FixMap(2).to_u8()];
    for key in ["id", "data"] {
        binary::append(&key, &mut reordered, limit).unwrap();
        binary::append(&payload[key], &mut reordered, limit).unwrap();
    }
    assert_ne!(encoded, reordered);
    assert_eq!(
        settle(&replace_payload(&reordered), limit, false).unwrap(),
        (control, actual.clone(), [None, None])
    );
    for different in [
        serde_json::json!({"id": "b", "data": [0.0, u64::MAX]}),
        serde_json::json!({"id": "b", "data": [-0.0, u64::MAX as f64]}),
    ] {
        let mut bytes = Vec::new();
        binary::append(&different, &mut bytes, limit).unwrap();
        assert!(matches!(
            settle(&replace_payload(&bytes), limit, true),
            Err(StoreError::Corrupt(_))
        ));
    }

    prepare_finish(&mut expected.jobs, head, ReceiptOutcome::Completed, now)
        .unwrap()
        .unwrap()
        .apply();
    let head = expected.pop_head().unwrap();
    expected
        .receipts
        .push(Receipt::for_entry(head, now, ReceiptOutcome::Completed))
        .unwrap();
    let expected_control = InboxControl::validated(&scope, (&expected).into()).unwrap();
    assert_eq!(control.next_schedule_at(), Some(expected_due));
    assert_eq!(control, expected_control);
    metadata.clear();
    encode_inbox_metadata(&key, &expected, &mut metadata, limit).unwrap();
    assert_eq!(actual, metadata);
}
