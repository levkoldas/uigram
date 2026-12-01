//! Adapt update packets for Grammers 0.12's MessageBoxes, including the missing
//! widget common-PTS constructor and channel recovery hints.
//!
//! Only the private call into MessageBoxes sees a deletion-shaped sequence
//! carrier. Zero is not a Telegram message ID. Carriers are identified by the
//! original TL digest, restored before delivery, and never sent to Telegram.
//! The original event and peers survive Grammers discarding its possible-gap
//! buffer when recovery starts. A pending widget forces recovery before the
//! receiver reads another socket batch.
use super::*;
use grammers_client::tl::Serializable;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, btree_map::Entry};

const MAX_PENDING: usize = 8_192;
const MAX_BYTES: usize = 16 * 1024 * 1024;
type Key = (i32, [i32; 8]);

#[derive(Default)]
pub(super) struct Widgets {
    pending: BTreeMap<Key, Original>,
    bytes: usize,
}

struct Original {
    queued: Queued,
    encoded_bytes: usize,
    // Owned only by pending originals of this packet, not by delivered peers.
    peer_bytes: Option<Arc<usize>>,
}

impl Original {
    fn release(self, bytes: &mut usize) -> Queued {
        *bytes -= self.encoded_bytes;
        if let Some(peer_bytes) = self.peer_bytes.and_then(Arc::into_inner) {
            *bytes -= peer_bytes;
        }
        self.queued
    }
}

struct Parts<'a> {
    updates: &'a mut [tl::enums::Update],
    users: &'a mut Vec<tl::enums::User>,
    chats: &'a mut Vec<tl::enums::Chat>,
    date: i32,
    seq: i32,
    seq_start: i32,
}

fn parts<'a>(value: &'a mut tl::enums::Updates, empty: &'a mut Peers) -> Option<Parts<'a>> {
    Some(match value {
        tl::enums::Updates::Updates(value) => Parts {
            updates: &mut value.updates,
            users: &mut value.users,
            chats: &mut value.chats,
            date: value.date,
            seq: value.seq,
            seq_start: value.seq,
        },
        tl::enums::Updates::Combined(value) => Parts {
            updates: &mut value.updates,
            users: &mut value.users,
            chats: &mut value.chats,
            date: value.date,
            seq: value.seq,
            seq_start: value.seq_start,
        },
        tl::enums::Updates::UpdateShort(value) => Parts {
            updates: std::slice::from_mut(&mut value.update),
            users: &mut empty.users,
            chats: &mut empty.chats,
            date: value.date,
            seq: 0,
            seq_start: 0,
        },
        _ => return None,
    })
}

fn size(value: &impl Serializable) -> usize {
    let mut size = 0usize;
    value.serialize(&mut |chunk: &[u8]| size = size.saturating_add(chunk.len()));
    size
}

pub(super) fn carrier(update: &tl::enums::Update) -> Option<Key> {
    let tl::enums::Update::DeleteMessages(value) = update else {
        return None;
    };
    let [0, digest @ ..] = value.messages.as_slice() else {
        return None;
    };
    Some((value.pts, digest.try_into().ok()?))
}

// These are the ordinary channel PTS constructors handled by Grammers
// 0.12. A zero PTS is its unsequenced sentinel and cannot create a cursor.
pub(super) fn channel_cursor_seed(update: &tl::enums::Update) -> Option<(i64, i32)> {
    use tl::enums::{Peer as TlPeer, Update};
    let (channel, pts, count) = match update {
        Update::NewChannelMessage(value) => {
            let TlPeer::Channel(peer) = message_peer(&value.message)? else {
                return None;
            };
            (peer.channel_id, value.pts, value.pts_count)
        }
        Update::EditChannelMessage(value) => {
            let TlPeer::Channel(peer) = message_peer(&value.message)? else {
                return None;
            };
            (peer.channel_id, value.pts, value.pts_count)
        }
        Update::DeleteChannelMessages(value) => (value.channel_id, value.pts, value.pts_count),
        Update::ReadChannelInbox(value) => (value.channel_id, value.pts, 0),
        Update::ChannelWebPage(value) => (value.channel_id, value.pts, value.pts_count),
        Update::PinnedChannelMessages(value) => (value.channel_id, value.pts, value.pts_count),
        _ => return None,
    };
    if pts > 0 && (0..=pts).contains(&count) && peer_id(Peer::Channel(channel)).is_some() {
        Some((channel, pts - count))
    } else {
        None
    }
}

pub(super) struct ChannelRecovery {
    pub(super) id: i64,
    pub(super) seed: ChannelSeed,
}

pub(super) enum ChannelSeed {
    Missing,
    Ready,
    Hint(i32),
}

fn remove_channel_signals(updates: &mut Vec<tl::enums::Update>, recoveries: &[ChannelRecovery]) {
    if !recoveries.is_empty() {
        updates.retain(|update| !matches!(update, tl::enums::Update::ChannelTooLong(_)));
    }
}

#[derive(Clone, Copy)]
enum Stage {
    Socket,
    CommonDifference { end: i32 },
    ChannelDifference,
}

impl Stage {
    fn buffer_full(self) -> TransportError {
        match self {
            Self::Socket => TransportError::Invalid(
                "native widget update packet exceeds the recovery buffer limit".into(),
            ),
            Self::CommonDifference { .. } | Self::ChannelDifference => TransportError::Uncertain(
                "widget difference page exceeds the recovery buffer limit".into(),
            ),
        }
    }
}

impl Widgets {
    pub(super) fn is_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    fn prepare(
        &mut self,
        parts: Parts<'_>,
        previous: CommonCursor,
        mut known_channel: impl FnMut(i64) -> bool,
        stage: Stage,
        peers: &mut Option<Arc<Peers>>,
    ) -> Result<Vec<ChannelRecovery>> {
        // Only this consumed input packet is edited during staging. Publish the
        // new originals and peer charge together, after the entire packet fits.
        let stale = parts.seq_start != 0 && parts.seq_start <= previous.seq;
        let applicable = !stale
            && (parts.seq_start == 0 || previous.seq.checked_add(1) == Some(parts.seq_start));
        let end = match stage {
            Stage::CommonDifference { end } => Some(end),
            _ => None,
        };
        // A common difference's validated endpoint releases its new widgets
        // within this call. Give the page its own bound so a full retained
        // socket buffer cannot prevent the very recovery that drains it.
        let (available, already_charged) = if end.is_some() {
            (MAX_PENDING, 0)
        } else {
            (MAX_PENDING - self.pending.len(), self.bytes)
        };
        let mut staged = BTreeMap::new();
        let mut bytes = already_charged;
        let mut peer_bytes = 0usize;
        let mut channels = HashMap::<i64, usize>::new();
        let mut recoveries = Vec::<ChannelRecovery>::new();
        let mut needs_seed = false;
        for update in &mut *parts.updates {
            if let tl::enums::Update::ChannelTooLong(marker) = update {
                // The SDK won't apply markers from stale envelopes or across
                // a sequence gap. In the latter case it requests a difference.
                if !applicable {
                    continue;
                }
                let id = marker.channel_id;
                let index = *channels.entry(id).or_insert_with(|| {
                    let index = recoveries.len();
                    let seed = if known_channel(id) {
                        ChannelSeed::Ready
                    } else {
                        needs_seed = true;
                        ChannelSeed::Missing
                    };
                    recoveries.push(ChannelRecovery { id, seed });
                    index
                });
                if matches!(recoveries[index].seed, ChannelSeed::Missing)
                    && let Some(pts) = marker.pts
                {
                    if peer_id(Peer::Channel(id)).is_none() {
                        return Err(TransportError::Uncertain(
                            "invalid channel seed identity".into(),
                        ));
                    }
                    if pts < 0 {
                        return Err(TransportError::Uncertain(
                            "negative channel seed pts".into(),
                        ));
                    }
                    recoveries[index].seed = ChannelSeed::Hint(pts);
                }
                continue;
            }
            if carrier(update).is_some() {
                return Err(TransportError::Invalid("invalid native message IDs".into()));
            }
            let tl::enums::Update::MessageWidgetData(value) = update else {
                continue;
            };
            if value.pts < 0
                || value.pts_count < 0
                || value.pts_count > value.pts
                || end.is_some_and(|end| value.pts > end)
                || previous.pts.checked_add(value.pts_count).is_none()
            {
                return Err(TransportError::Uncertain(
                    "inconsistent widget update sequence".into(),
                ));
            }
            // Grammers drops stale seq wrappers before processing their
            // contents, but common PTS is independent. Retain unseen widgets
            // for difference recovery rather than losing their socket payload.
            if stale && (value.pts <= previous.pts || value.pts - value.pts_count < previous.pts) {
                continue;
            }
            let pts = if value.pts == 0 {
                let Some(end) = end else {
                    // Unsequenced socket/RPC updates never enter this buffer.
                    continue;
                };
                end
            } else {
                value.pts
            };
            let pts_count = value.pts_count;
            let mut hash = Sha256::new();
            let mut encoded_bytes = 0usize;
            update.serialize(&mut |chunk: &[u8]| {
                encoded_bytes = encoded_bytes.saturating_add(chunk.len());
                if encoded_bytes <= MAX_BYTES {
                    hash.update(chunk);
                }
            });
            if encoded_bytes > MAX_BYTES {
                return Err(stage.buffer_full());
            }
            let digest = hash.finalize();
            let digest = std::array::from_fn(|i| {
                i32::from_le_bytes(digest[i * 4..i * 4 + 4].try_into().expect("digest word"))
            });
            let key = (pts, digest);
            let carrier = || {
                tl::types::UpdateDeleteMessages {
                    messages: std::iter::once(0).chain(digest).collect(),
                    pts,
                    pts_count,
                }
                .into()
            };
            let new_count = staged.len();
            if !self.pending.contains_key(&key)
                && let Entry::Vacant(slot) = staged.entry(key)
            {
                if new_count == available {
                    return Err(stage.buffer_full());
                }
                bytes = bytes.saturating_add(encoded_bytes);
                if new_count == 0 && bytes <= MAX_BYTES {
                    for size in parts
                        .users
                        .iter()
                        .map(size)
                        .chain(parts.chats.iter().map(size))
                    {
                        peer_bytes = peer_bytes.saturating_add(size);
                        bytes = bytes.saturating_add(size);
                        if bytes > MAX_BYTES {
                            break;
                        }
                    }
                }
                if bytes > MAX_BYTES {
                    return Err(stage.buffer_full());
                }
                slot.insert((std::mem::replace(update, carrier()), encoded_bytes));
            } else {
                // Keep the first original and its peer evidence without a new
                // charge. Grammers still needs the sequence carrier.
                *update = carrier();
            }
        }
        if needs_seed {
            // For an unknown channel, start no later than either the signal's
            // hint or any sibling's starting PTS. Seeding from a newer hint
            // would make the SDK discard supplied rows as already applied.
            for update in parts.updates {
                if let Some((id, pts)) = channel_cursor_seed(update)
                    && let Some(&index) = channels.get(&id)
                {
                    match &mut recoveries[index].seed {
                        ChannelSeed::Missing => recoveries[index].seed = ChannelSeed::Hint(pts),
                        ChannelSeed::Hint(seed) => *seed = (*seed).min(pts),
                        ChannelSeed::Ready => {}
                    }
                }
            }
            if recoveries
                .iter()
                .any(|recovery| matches!(recovery.seed, ChannelSeed::Missing))
            {
                return Err(TransportError::Uncertain(
                    "channel recovery signal has no stored PTS or seed".into(),
                ));
            }
        }
        if staged.is_empty() {
            return Ok(recoveries);
        }
        let peers = Peers::take(peers, parts.users, parts.chats);
        let peer_bytes = (peer_bytes != 0).then(|| Arc::new(peer_bytes));
        let date = if parts.date == 0 {
            previous.date
        } else {
            parts.date
        };
        let seq = if parts.seq == 0 {
            previous.seq
        } else {
            parts.seq
        };
        self.pending
            .extend(staged.into_iter().map(|(key, (update, encoded_bytes))| {
                (
                    key,
                    Original {
                        queued: Queued {
                            update,
                            state: State {
                                date,
                                seq,
                                message_box: Some(MessageBox::Common { pts: key.0 }),
                            },
                            peers: peers.cloned(),
                        },
                        encoded_bytes,
                        peer_bytes: peer_bytes.clone(),
                    },
                )
            }));
        self.bytes += bytes - already_charged;
        Ok(recoveries)
    }

    pub(super) fn socket(
        &mut self,
        value: &mut tl::enums::Updates,
        previous: CommonCursor,
        known_channel: impl FnMut(i64) -> bool,
        peers: &mut Option<Arc<Peers>>,
    ) -> Result<(bool, Vec<ChannelRecovery>)> {
        let mut empty = Peers {
            users: Vec::new(),
            chats: Vec::new(),
        };
        let Some(parts) = parts(value, &mut empty) else {
            return Ok((false, Vec::new()));
        };
        let recoveries = self.prepare(parts, previous, known_channel, Stage::Socket, peers)?;
        let mut short_marker = false;
        if !recoveries.is_empty() {
            match value {
                tl::enums::Updates::Updates(value) => {
                    remove_channel_signals(&mut value.updates, &recoveries);
                }
                tl::enums::Updates::Combined(value) => {
                    remove_channel_signals(&mut value.updates, &recoveries);
                }
                tl::enums::Updates::UpdateShort(value) => {
                    value.update = tl::enums::Update::PtsChanged;
                    value.date = 0;
                    short_marker = true;
                }
                _ => unreachable!("only update wrappers above can contain a channel signal"),
            }
        }
        Ok((short_marker, recoveries))
    }

    pub(super) fn difference(
        &mut self,
        value: &mut tl::enums::updates::Difference,
        previous: CommonCursor,
        known_channel: impl FnMut(i64) -> bool,
        peers: &mut Option<Arc<Peers>>,
    ) -> Result<Vec<ChannelRecovery>> {
        use tl::enums::updates::Difference as D;
        let (updates, users, chats, state) = match value {
            D::Difference(value) => (
                &mut value.other_updates,
                &mut value.users,
                &mut value.chats,
                &value.state,
            ),
            D::Slice(value) => (
                &mut value.other_updates,
                &mut value.users,
                &mut value.chats,
                &value.intermediate_state,
            ),
            _ => return Ok(Vec::new()),
        };
        let tl::enums::updates::State::State(state) = state;
        let recoveries = self.prepare(
            Parts {
                updates,
                users,
                chats,
                date: state.date,
                seq: state.seq,
                seq_start: 0,
            },
            previous,
            known_channel,
            Stage::CommonDifference { end: state.pts },
            peers,
        )?;
        remove_channel_signals(updates, &recoveries);
        Ok(recoveries)
    }

    pub(super) fn channel_difference(
        &mut self,
        value: &mut tl::types::updates::ChannelDifference,
        previous: CommonCursor,
        known_channel: impl FnMut(i64) -> bool,
        peers: &mut Option<Arc<Peers>>,
    ) -> Result<Vec<ChannelRecovery>> {
        // Widget data is always common pts, not the channel's pts endpoint.
        let recoveries = self.prepare(
            Parts {
                updates: &mut value.other_updates,
                users: &mut value.users,
                chats: &mut value.chats,
                date: previous.date,
                seq: previous.seq,
                seq_start: 0,
            },
            previous,
            known_channel,
            Stage::ChannelDifference,
            peers,
        )?;
        remove_channel_signals(&mut value.other_updates, &recoveries);
        Ok(recoveries)
    }

    pub(super) fn restore(&mut self, output: &mut UpdateAndPeers, seen: &mut PeerContexts) {
        output.0.retain_mut(|(update, state)| {
            let Some(key) = carrier(update) else {
                return true;
            };
            let Some(original) = self.pending.remove(&key) else {
                // A repeated identical carrier is a duplicate, never a deletion.
                return false;
            };
            let Queued {
                update: original,
                state: original_state,
                peers,
            } = original.release(&mut self.bytes);
            *update = original;
            *state = original_state;
            seen.remember(peers);
            true
        });
    }

    pub(super) fn discard_applied(&mut self, pts: i32) {
        let bytes = &mut self.bytes;
        self.pending
            .extract_if(..=(pts, [i32::MAX; 8]), |_, _| true)
            .for_each(|(_, original)| drop(original.release(bytes)));
    }

    pub(super) fn recovered(
        &mut self,
        state: CommonCursor,
        output: &mut UpdateAndPeers,
        seen: &mut PeerContexts,
    ) {
        let before = output.0.len();
        let ready = self
            .pending
            .extract_if(..=(state.pts, [i32::MAX; 8]), |_, value| {
                let tl::enums::Update::MessageWidgetData(widget) = &value.queued.update else {
                    unreachable!("only widget originals are retained");
                };
                // A zero-count update does not advance pts. Its enclosing seq gap
                // must close before the authoritative endpoint can release it.
                widget.pts_count != 0 || value.queued.state.seq <= state.seq
            });
        for (_, value) in ready {
            Secondary::append(value.release(&mut self.bytes), output, seen);
        }
        if output.0.len() != before {
            // Independent streams have no ordering relationship. Within common
            // pts, a held event can precede an event returned by the difference.
            output.0.sort_by_key(|(_, state)| match state.message_box {
                Some(MessageBox::Common { pts }) => Some(pts),
                _ => None,
            });
        }
    }
}
