use std::{
    collections::VecDeque,
    fmt,
    hash::{BuildHasher, RandomState},
    sync::{Arc, LazyLock, OnceLock},
};

use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{Error as _, SeqAccess, Visitor},
    ser::SerializeSeq,
};

use super::{Receipt, valid_event_id};
use crate::{event::EventId, store::StoreError};

const BLOCK_LEN: usize = 64;
static RECEIPT_HASH: LazyLock<RandomState> = LazyLock::new(RandomState::new);

// Four independent 128-bit lanes. This is purely a rejection filter:
// a possible match must still be checked against the complete event ID.
#[derive(Debug, Clone, Default)]
struct Membership([u128; 4]);

impl Membership {
    fn mask(id: &EventId) -> Self {
        let hash = RECEIPT_HASH.hash_one(id);
        Self([0, 7, 14, 21].map(|shift| 1 << ((hash >> shift) & 127)))
    }

    fn from_rows(rows: &VecDeque<Receipt>) -> Self {
        let mut filter = Self::default();
        for row in rows {
            for (word, bit) in filter.0.iter_mut().zip(Self::mask(&row.id).0) {
                *word |= bit;
            }
        }
        filter
    }

    fn may_match(&self, mask: &Self) -> bool {
        self.0
            .iter()
            .zip(&mask.0)
            .all(|(word, bit)| word & bit != 0)
    }
}

/// Retained inbox receipts in causal order, independent of worker clock order.
/// Snapshots share the history; writes copy only the block references and
/// affected blocks. The durable representation is a flat sequence of receipts.
#[derive(Debug, Clone, Default)]
pub struct ReceiptLog(Option<Arc<Blocks>>);

#[derive(Debug, Clone, Default)]
struct Blocks {
    rows: VecDeque<Arc<Block>>,
    len: usize,
    // FIFO usually trims the front block in place. Track the rest separately
    // so those trims don't invalidate the age summary for the entire log.
    follower_earliest: Option<u64>,
}

impl Blocks {
    fn has_expired(&self, cutoff: u64) -> bool {
        self.rows
            .front()
            .is_some_and(|head| head.earliest <= cutoff)
            || self.followers_expired(cutoff)
    }

    fn followers_expired(&self, cutoff: u64) -> bool {
        self.follower_earliest.is_some_and(|time| time <= cutoff)
    }

    fn note_follower_time(&mut self, time: u64) {
        self.follower_earliest = Some(self.follower_earliest.map_or(time, |old| old.min(time)));
    }

    fn push_block(&mut self, block: Block) {
        if !self.rows.is_empty() {
            self.note_follower_time(block.earliest);
        }
        self.rows.push_back(Arc::new(block));
    }

    fn refresh_followers(&mut self) {
        self.follower_earliest = self.rows.iter().skip(1).map(|block| block.earliest).min();
    }
}

#[derive(Debug, Clone)]
struct Block {
    rows: VecDeque<Receipt>,
    earliest: u64,
    latest: u64,
    time_ordered: bool,
    membership: OnceLock<Membership>,
}

impl Block {
    fn new(receipt: Receipt, capacity: usize) -> Self {
        let time = receipt.finished_at_ms;
        let mut rows = VecDeque::with_capacity(capacity);
        rows.push_back(receipt);
        Self {
            rows,
            earliest: time,
            latest: time,
            time_ordered: true,
            membership: OnceLock::new(),
        }
    }

    fn push(&mut self, receipt: Receipt) {
        let time = receipt.finished_at_ms;
        self.time_ordered &= self.latest <= time;
        self.earliest = self.earliest.min(time);
        self.latest = self.latest.max(time);
        self.rows.push_back(receipt);
    }

    fn may_contain(&self, id: &EventId, cache: bool, mask: &mut Option<Membership>) -> bool {
        let filter = if cache && self.rows.len() == BLOCK_LEN {
            Some(
                self.membership
                    .get_or_init(|| Membership::from_rows(&self.rows)),
            )
        } else {
            self.membership.get()
        };
        filter
            .is_none_or(|filter| filter.may_match(mask.get_or_insert_with(|| Membership::mask(id))))
    }

    /// False means the whole block expired. A partially retained block
    /// remains nonempty, with a conservative membership filter.
    fn retain_after(block: &mut Arc<Self>, cutoff: u64, total: &mut usize) -> bool {
        if block.latest <= cutoff {
            *total -= block.rows.len();
            return false;
        }
        if block.earliest <= cutoff {
            let block = Arc::make_mut(block);
            let before = block.rows.len();
            if block.time_ordered {
                let expired = block
                    .rows
                    .partition_point(|row| row.finished_at_ms <= cutoff);
                block.rows.drain(..expired);
            } else {
                block.rows.retain(|row| row.finished_at_ms > cutoff);
            }
            *total -= before - block.rows.len();
            block.refresh_times();
        }
        true
    }

    fn refresh_times(&mut self) {
        if self.time_ordered {
            self.earliest = self
                .rows
                .front()
                .expect("nonempty retained block")
                .finished_at_ms;
            self.latest = self
                .rows
                .back()
                .expect("nonempty retained block")
                .finished_at_ms;
            return;
        }
        let mut earliest = u64::MAX;
        let mut latest = 0;
        let mut previous = 0;
        let mut time_ordered = true;
        for receipt in &self.rows {
            let time = receipt.finished_at_ms;
            earliest = earliest.min(time);
            latest = latest.max(time);
            time_ordered &= previous <= time;
            previous = time;
        }
        self.earliest = earliest;
        self.latest = latest;
        self.time_ordered = time_ordered;
    }
}

impl ReceiptLog {
    pub fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |blocks| blocks.len)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    pub fn front(&self) -> Option<&Receipt> {
        self.0.as_ref()?.rows.front()?.rows.front()
    }

    pub fn back(&self) -> Option<&Receipt> {
        self.0.as_ref()?.rows.back()?.rows.back()
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &Receipt> {
        self.0
            .iter()
            .flat_map(|blocks| blocks.rows.iter().flat_map(|block| block.rows.iter()))
    }

    pub(crate) fn get_sequence(&self, sequence: u64) -> Option<&Receipt> {
        let blocks = &self.0.as_ref()?.rows;
        let index = blocks.partition_point(|block| block.rows.back().unwrap().sequence < sequence);
        let rows = &blocks.get(index)?.rows;
        let index = rows.partition_point(|receipt| receipt.sequence < sequence);
        rows.get(index)
            .filter(|receipt| receipt.sequence == sequence)
    }

    pub(super) fn retained_sequence_of(
        &self,
        id: &EventId,
        cutoff: Option<u64>,
        capacity: usize,
        cache_blocks: bool,
    ) -> Option<u64> {
        let blocks = self.0.as_ref()?;
        let mut mask = None;
        if blocks.len > capacity {
            // Walk back to the FIFO boundary after age filtering. An expired
            // block consumes no capacity; a wholly fresh block can be counted
            // without checking its individual timestamps.
            let mut remaining = capacity;
            let mut matched = None;
            for block in blocks.rows.iter().rev() {
                if remaining == 0 {
                    break;
                }
                if let Some(cutoff) = cutoff.filter(|&cutoff| block.earliest <= cutoff) {
                    if block.latest <= cutoff {
                        continue;
                    }
                    for receipt in block
                        .rows
                        .iter()
                        .rev()
                        .filter(|receipt| receipt.finished_at_ms > cutoff)
                        .take(remaining)
                    {
                        remaining -= 1;
                        if &receipt.id == id {
                            matched = Some(receipt.sequence);
                        }
                    }
                } else {
                    let kept = remaining.min(block.rows.len());
                    remaining -= kept;
                    // This decision may prune the history; use an existing
                    // filter but don't build one for blocks about to change.
                    if block.may_contain(id, false, &mut mask)
                        && let Some(receipt) = block
                            .rows
                            .range(block.rows.len() - kept..)
                            .find(|receipt| &receipt.id == id)
                    {
                        matched = Some(receipt.sequence);
                    }
                }
            }
            return matched;
        }
        blocks.rows.iter().find_map(|block| {
            // Only pinned snapshots will reuse a filter across admissions.
            if cutoff.is_some_and(|cutoff| block.latest <= cutoff)
                || !block.may_contain(id, cache_blocks, &mut mask)
            {
                return None;
            }
            block
                .rows
                .iter()
                .find(|receipt| {
                    &receipt.id == id && cutoff.is_none_or(|cutoff| receipt.finished_at_ms > cutoff)
                })
                .map(|receipt| receipt.sequence)
        })
    }

    pub(crate) fn push(&mut self, receipt: Receipt) -> Result<(), StoreError> {
        validate_append(&receipt, self.back().map(|last| last.sequence))?;
        let blocks = Arc::make_mut(self.0.get_or_insert_with(Arc::default));
        let time = receipt.finished_at_ms;
        if let Some(back) = blocks
            .rows
            .back_mut()
            .filter(|tail| tail.rows.len() < BLOCK_LEN)
        {
            let back = Arc::make_mut(back);
            // Deletions leave a conservative filter, but appending to a
            // reused block must not exclude the new entry.
            back.membership = OnceLock::new();
            back.push(receipt);
            if blocks.rows.len() > 1 {
                blocks.note_follower_time(time);
            }
        } else {
            blocks.push_block(Block::new(receipt, 0));
        }
        blocks.len += 1;
        Ok(())
    }

    pub(super) fn needs_prune(&self, cutoff: Option<u64>, capacity: usize) -> bool {
        self.0.as_ref().is_some_and(|blocks| {
            blocks.len > capacity || cutoff.is_some_and(|cutoff| blocks.has_expired(cutoff))
        })
    }

    pub(super) fn prune(&mut self, cutoff: Option<u64>, capacity: usize) {
        let Some(shared) = &mut self.0 else {
            return;
        };
        let cutoff = cutoff.filter(|&cutoff| shared.has_expired(cutoff));
        if cutoff.is_none() && shared.len <= capacity {
            return;
        }
        if capacity == 0 {
            self.0 = None;
            return;
        }
        let blocks = Arc::make_mut(shared);
        let original_blocks = blocks.rows.len();
        // Expire by age first. Clock skew can make later blocks stale even
        // when the front is fresh. Otherwise only the front needs attention.
        let mut followers_changed = false;
        if let Some(cutoff) = cutoff {
            if blocks.followers_expired(cutoff) {
                followers_changed = true;
                blocks
                    .rows
                    .retain_mut(|block| Block::retain_after(block, cutoff, &mut blocks.len));
            } else if !Block::retain_after(
                blocks.rows.front_mut().expect("nonempty receipt history"),
                cutoff,
                &mut blocks.len,
            ) {
                blocks.rows.pop_front();
            }
        }
        while blocks.len > capacity {
            let excess = blocks.len - capacity;
            let head = blocks
                .rows
                .front_mut()
                .expect("count includes a nonempty head block");
            if excess >= head.rows.len() {
                blocks.len -= head.rows.len();
                blocks.rows.pop_front();
            } else {
                let head = Arc::make_mut(head);
                head.rows.drain(..excess);
                head.refresh_times();
                blocks.len = capacity;
            }
        }
        if blocks.len == 0 {
            self.0 = None;
        } else if followers_changed || blocks.rows.len() != original_blocks {
            blocks.refresh_followers();
        }
    }
}

fn validate_append(receipt: &Receipt, previous: Option<u64>) -> Result<(), StoreError> {
    if !valid_event_id(&receipt.id) {
        return Err(StoreError::Corrupt("invalid inbox receipt identity".into()));
    }
    if previous.is_some_and(|last| last >= receipt.sequence) {
        return Err(StoreError::Corrupt(
            "unordered inbox receipt sequence".into(),
        ));
    }
    Ok(())
}

impl Serialize for ReceiptLog {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.len()))?;
        for receipt in self.iter() {
            seq.serialize_element(receipt)?;
        }
        seq.end()
    }
}

impl<'de> Deserialize<'de> for ReceiptLog {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct ReadReceipts;

        impl<'de> Visitor<'de> for ReadReceipts {
            type Value = ReceiptLog;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an ordered sequence of inbox receipts")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<ReceiptLog, A::Error> {
                let mut builder = ReceiptBuilder::default();
                while let Some(receipt) = seq.next_element()? {
                    builder
                        .push(receipt, seq.size_hint().unwrap_or(0))
                        .map_err(A::Error::custom)?;
                }
                Ok(builder.finish())
            }
        }
        de.deserialize_seq(ReadReceipts)
    }
}

/// Build receipt blocks directly under unique ownership from any checked
/// archive or backend row stream.
#[derive(Default)]
pub(crate) struct ReceiptBuilder {
    blocks: Blocks,
    tail: Option<Block>,
}

impl ReceiptBuilder {
    pub(crate) fn push(
        &mut self,
        receipt: Receipt,
        remaining_hint: usize,
    ) -> Result<(), StoreError> {
        let previous = self.tail.as_ref().and_then(|block| block.rows.back());
        validate_append(&receipt, previous.map(|row| row.sequence))?;
        match &mut self.tail {
            Some(block) if block.rows.len() < BLOCK_LEN => block.push(receipt),
            _ => {
                // Leave room for the next settlement if this is the last block.
                let capacity = remaining_hint.saturating_add(2).min(BLOCK_LEN);
                if let Some(full) = self.tail.replace(Block::new(receipt, capacity)) {
                    self.blocks.push_block(full);
                }
            }
        }
        self.blocks.len += 1;
        Ok(())
    }

    pub(crate) fn finish(mut self) -> ReceiptLog {
        if let Some(block) = self.tail {
            self.blocks.push_block(block);
        }
        ReceiptLog((self.blocks.len != 0).then(|| Arc::new(self.blocks)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inbox::ReceiptOutcome;

    #[test]
    fn receipt_lookup_matches_age_then_fifo_before_and_after_block_reuse() {
        let receipt = |sequence, time| Receipt {
            id: EventId(format!("event:{sequence}")),
            sequence,
            finished_at_ms: time,
            outcome: ReceiptOutcome::Completed,
        };
        let mut log = ReceiptLog::default();
        let total = 3 * BLOCK_LEN as u64;
        for sequence in 0..total {
            log.push(receipt(sequence, sequence % 3)).unwrap();
        }
        let verify = |log: &ReceiptLog, end| {
            for cutoff in [None, Some(0), Some(1), Some(u64::MAX)] {
                for capacity in [0, 17, BLOCK_LEN, usize::MAX] {
                    let live = log
                        .iter()
                        .rev()
                        .filter(|r| cutoff.is_none_or(|time| r.finished_at_ms > time))
                        .take(capacity)
                        .map(|r| r.sequence)
                        .collect::<Vec<_>>();
                    for sequence in 0..=end {
                        let id = &receipt(sequence, 0).id;
                        for cache_blocks in [false, true] {
                            assert_eq!(
                                log.retained_sequence_of(id, cutoff, capacity, cache_blocks),
                                live.contains(&sequence).then_some(sequence),
                                "sequence {sequence}, age cutoff {cutoff:?}, count cap {capacity}"
                            );
                        }
                    }
                }
            }
        };
        verify(&log, total);
        log.prune(Some(0), usize::MAX);
        // The deleted IDs still pass the full blocks' cached filter, but
        // must not match. Reusing a formerly full tail must admit a new ID.
        verify(&log, total);
        log.push(receipt(total, 2)).unwrap();
        verify(&log, total + 1);
        let reloaded: ReceiptLog =
            serde_json::from_slice(&serde_json::to_vec(&log).unwrap()).unwrap();
        verify(&reloaded, total + 1);
    }

    #[test]
    fn tightening_retention_finds_the_oldest_surviving_match_across_blocks() {
        let mut log = ReceiptLog::default();
        let id = EventId("repeated".into());
        for i in 0..(4 * BLOCK_LEN + 5) {
            let finished_at_ms = match i / BLOCK_LEN {
                1 => 0,
                3 if i.is_multiple_of(2) => 0,
                _ => 2,
            };
            log.push(Receipt {
                id: if i.is_multiple_of(3) {
                    id.clone()
                } else {
                    EventId(i.to_string())
                },
                sequence: i as u64,
                finished_at_ms,
                outcome: ReceiptOutcome::Completed,
            })
            .unwrap();
        }
        for capacity in 0..=log.len() {
            for cutoff in [None, Some(0), Some(2)] {
                let oldest = log
                    .iter()
                    .rev()
                    .filter(|r| cutoff.is_none_or(|cutoff| r.finished_at_ms > cutoff))
                    .take(capacity)
                    .filter(|r| r.id == id)
                    .last()
                    .map(|r| r.sequence);
                assert_eq!(
                    log.retained_sequence_of(&id, cutoff, capacity, true),
                    oldest,
                    "cutoff {cutoff:?}, capacity {capacity}",
                );
            }
        }
    }

    #[test]
    fn age_and_fifo_retention_follow_a_flat_reference_during_repeated_pruning() {
        let mut log = ReceiptLog::default();
        let mut expected = Vec::new();
        for sequence in 0u64..400 {
            let receipt = Receipt {
                id: EventId(sequence.to_string()),
                sequence,
                finished_at_ms: if sequence > 150 && sequence % 37 == 17 {
                    sequence / 3
                } else {
                    sequence
                },
                outcome: ReceiptOutcome::Completed,
            };
            log.push(receipt.clone()).unwrap();
            expected.push(receipt);
            let cutoff = match sequence % 11 {
                0 => Some(sequence.saturating_sub(90)),
                5 => Some(sequence / 4),
                _ => None,
            };
            let capacity = match sequence {
                0..100 => 133,
                234 => 0,
                n if n.is_multiple_of(71) => 31,
                _ => 97,
            };
            if let Some(cutoff) = cutoff {
                expected.retain(|row| row.finished_at_ms > cutoff);
            }
            let excess = expected.len().saturating_sub(capacity);
            expected.drain(..excess);
            log.prune(cutoff, capacity);
            assert!(log.iter().eq(&expected), "sequence {sequence}");
            for cutoff in [0, sequence / 4, sequence.saturating_sub(60), u64::MAX] {
                assert_eq!(
                    log.needs_prune(Some(cutoff), capacity),
                    expected.iter().any(|row| row.finished_at_ms <= cutoff),
                    "sequence {sequence}, cutoff {cutoff}",
                );
            }
            if sequence % 73 == 22 {
                log = serde_json::from_slice(&serde_json::to_vec(&log).unwrap()).unwrap();
            }
        }
    }

    #[test]
    fn block_history_applies_age_then_count_without_reordering_or_mutating_snapshots() {
        const COUNT: usize = 3 * BLOCK_LEN + 5;
        let mut log = ReceiptLog::default();
        for i in 0..COUNT {
            let finished_at_ms = match i / BLOCK_LEN {
                0 if !i.is_multiple_of(2) => 10, // Skew within a block.
                1 => 9,                          // Whole block expires.
                3 => u64::MAX,
                _ => 20,
            };
            log.push(Receipt {
                id: EventId(i.to_string()),
                sequence: 2 * i as u64,
                finished_at_ms,
                outcome: ReceiptOutcome::Completed,
            })
            .unwrap();
        }
        let original = log.clone();
        let survives_age = |i: &usize| *i >= 2 * BLOCK_LEN || *i < BLOCK_LEN && i.is_multiple_of(2);
        let expected = (0..COUNT)
            .filter(survives_age)
            .skip(3)
            .map(|i| 2 * i as u64)
            .collect::<Vec<_>>();
        log.prune(Some(10), expected.len());
        assert!(log.iter().map(|r| r.sequence).eq(expected.iter().copied()));
        assert_eq!(log.len(), expected.len());
        for sequence in 0..(2 * COUNT as u64 + 1) {
            assert_eq!(
                log.get_sequence(sequence).map(|r| r.sequence),
                expected.binary_search(&sequence).ok().map(|_| sequence)
            );
        }
        log.prune(Some(20), usize::MAX);
        assert!(
            log.iter()
                .map(|r| r.sequence)
                .eq((3 * BLOCK_LEN..COUNT).map(|i| 2 * i as u64))
        );
        log.prune(Some(u64::MAX), usize::MAX);
        assert!(log.is_empty());
        assert!(
            original
                .iter()
                .map(|r| r.sequence)
                .eq((0..COUNT).map(|i| 2 * i as u64))
        );
    }
}
