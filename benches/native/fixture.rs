use super::{Config, Scenario};
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use uigram::{
    model::*,
    telegram::{
        PeerResolver,
        grammers_client::{
            self,
            tl::{self, Deserializable, Identifiable, Serializable},
        },
        references::Refresher,
        render_rpc::RenderRpc,
    },
    transport::TransportError,
};

fn invalid(message: &str) -> TransportError {
    TransportError::Invalid(message.into())
}

pub struct Peers;
#[async_trait]
impl PeerResolver for Peers {
    async fn resolve(&self, peer: Peer) -> Result<tl::enums::InputPeer, TransportError> {
        if let Peer::User(user_id) = peer {
            Ok(tl::types::InputPeerUser {
                user_id,
                access_hash: 71,
            }
            .into())
        } else {
            Err(invalid("fixture only supports user peers"))
        }
    }
}

pub fn reference(config: &Config, index: usize) -> MediaReference {
    MediaReference {
        bot: BotId(123),
        kind: MediaKind::Document,
        id: 10001
            + if config.scenario.shared() {
                0
            } else {
                index as i64
            },
        access_hash: if config.scenario.expired() { 11 } else { 22 },
        file_reference: vec![if config.scenario.expired() { 1 } else { 2 }].into(),
        dc_id: 2,
        photo_size: None,
        origin: Some((Peer::User(500), MessageId(99))),
    }
}

#[derive(Default)]
pub struct Source {
    pub calls: AtomicUsize,
    pub active: AtomicUsize,
    pub peak: AtomicUsize,
    pub delay: Duration,
}
struct Active<'a>(&'a AtomicUsize);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
#[async_trait]
impl Refresher for Source {
    async fn refresh(&self, old: &MediaReference) -> Result<MediaReference, TransportError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
        let _active = Active(&self.active);
        self.peak.fetch_max(active, Ordering::Relaxed);
        if old.bot != BotId(123)
            || old.kind != MediaKind::Document
            || old.id < 10001
            || old.origin != Some((Peer::User(500), MessageId(99)))
            || old.file_reference.as_ref() != [1]
        {
            return Err(invalid("unexpected reference refresh identity"));
        }
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        let mut fresh = old.clone();
        fresh.file_reference = vec![2].into();
        fresh.access_hash = 22;
        Ok(fresh)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    pub calls: u64,
    pub expired_rejections: u64,
    pub accepted: u64,
    pub lost_responses: u64,
    pub deduplicated_replays: u64,
    pub duplicate_errors: u64,
    pub logical_request_tl_bytes: u64,
    pub logical_response_tl_bytes: u64,
}
impl Counts {
    pub fn since(self, old: Self) -> Self {
        Self {
            calls: self.calls - old.calls,
            expired_rejections: self.expired_rejections - old.expired_rejections,
            accepted: self.accepted - old.accepted,
            lost_responses: self.lost_responses - old.lost_responses,
            deduplicated_replays: self.deduplicated_replays - old.deduplicated_replays,
            duplicate_errors: self.duplicate_errors - old.duplicate_errors,
            logical_request_tl_bytes: self.logical_request_tl_bytes - old.logical_request_tl_bytes,
            logical_response_tl_bytes: self.logical_response_tl_bytes
                - old.logical_response_tl_bytes,
        }
    }
}
struct Seen {
    canonical: Vec<u8>,
    chat: i64,
    remote: Option<i32>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivery {
    pub chat: i64,
    pub remote: i32,
}
#[derive(Default)]
struct State {
    counts: Counts,
    seen: BTreeMap<i64, Seen>,
    destinations: BTreeSet<i64>,
    next_id: i32,
}
pub struct Fixture {
    config: Config,
    state: Mutex<State>,
}
impl Fixture {
    pub fn new(config: Config) -> Arc<Self> {
        Arc::new(Self {
            config,
            state: Mutex::new(State::default()),
        })
    }
    pub fn counts(&self) -> Counts {
        self.state.lock().expect("fixture lock").counts
    }
    pub fn evidence(&self) -> (Counts, BTreeMap<i64, Delivery>) {
        let state = self.state.lock().expect("fixture lock");
        (
            state.counts,
            state
                .seen
                .iter()
                .filter_map(|(id, entry)| {
                    entry.remote.map(|remote| {
                        (
                            *id,
                            Delivery {
                                chat: entry.chat,
                                remote,
                            },
                        )
                    })
                })
                .collect(),
        )
    }
    pub fn remote(&self, random_id: i64) -> Option<i32> {
        self.state
            .lock()
            .expect("fixture lock")
            .seen
            .get(&random_id)
            .and_then(|entry| entry.remote)
    }
    fn rejection(state: &mut State, name: &str) -> TransportError {
        let error = tl::types::RpcError {
            error_code: 400,
            error_message: name.into(),
        };
        state.counts.logical_response_tl_bytes += error.to_bytes().len() as u64;
        uigram::telegram::map_error(grammers_client::InvocationError::Rpc(error.into()))
    }
}

#[async_trait]
impl RenderRpc for Fixture {
    fn replay_safe_sends(&self) -> bool {
        true
    }

    async fn invoke(&self, dc: Option<i32>, bytes: Bytes) -> Result<Bytes, TransportError> {
        if dc.is_some()
            || bytes.len() < 4
            || bytes[..4] != tl::functions::messages::SendMedia::CONSTRUCTOR_ID.to_le_bytes()
        {
            return Err(invalid("unexpected native fixture request or DC"));
        }
        let mut request = tl::functions::messages::SendMedia::from_bytes(&bytes[4..])
            .map_err(|_| invalid("malformed SendMedia"))?;
        let mut canonical = request.to_bytes();
        if canonical.as_slice() != bytes.as_ref() {
            return Err(invalid("noncanonical SendMedia"));
        }
        let tl::enums::InputPeer::User(peer) = &request.peer else {
            return Err(invalid("wrong fixture peer"));
        };
        let index = if peer.user_id == 999 && self.config.scenario == Scenario::Warm {
            0
        } else {
            usize::try_from(peer.user_id - 1000).map_err(|_| invalid("wrong fixture scope"))?
        };
        if index >= self.config.events
            || peer.access_hash != 71
            || request.random_id == 0
            || request.message != format!("document {index}")
            || !request.silent
            || !request.noforwards
        {
            return Err(invalid(
                "native mapping changed destination, caption, identity or flags",
            ));
        }
        let chat = peer.user_id;
        let tl::enums::InputMedia::Document(media) = &mut request.media else {
            return Err(invalid("wrong fixture media"));
        };
        let tl::enums::InputDocument::Document(document) = &mut media.id else {
            return Err(invalid("missing document identity"));
        };
        if document.id != reference(&self.config, index).id {
            return Err(invalid("media identity changed"));
        }
        let expired = document.file_reference == [1] && document.access_hash == 11;
        if !expired && (document.file_reference != [2] || document.access_hash != 22) {
            return Err(invalid("unexpected wire credentials"));
        }
        if !expired {
            document.file_reference[0] = 1;
            document.access_hash = 11;
            canonical.clear();
            request.serialize(&mut |chunk| canonical.extend_from_slice(chunk));
        }
        let mut state = self.state.lock().expect("fixture lock");
        state.counts.calls += 1;
        state.counts.logical_request_tl_bytes += bytes.len() as u64;
        if let Some(previous) = state.seen.get(&request.random_id) {
            if previous.canonical != canonical || previous.chat != chat {
                return Err(invalid("replay changed non-reference request bytes"));
            }
        } else {
            if !state.destinations.insert(chat) {
                return Err(invalid("new random ID reused a fixture scope"));
            }
            state.seen.insert(
                request.random_id,
                Seen {
                    canonical,
                    chat,
                    remote: None,
                },
            );
        }
        if expired {
            state.counts.expired_rejections += 1;
            return Err(Self::rejection(&mut state, "FILE_REFERENCE_EXPIRED"));
        }
        let previous = state.seen[&request.random_id].remote;
        let id = if let Some(id) = previous {
            state.counts.deduplicated_replays += 1;
            if self.config.scenario.duplicate() {
                state.counts.duplicate_errors += 1;
                return Err(Self::rejection(&mut state, "RANDOM_ID_DUPLICATE"));
            }
            id
        } else {
            state.next_id += 1;
            let id = state.next_id;
            state
                .seen
                .get_mut(&request.random_id)
                .expect("registered operation")
                .remote = Some(id);
            state.counts.accepted += 1;
            if self.config.scenario.replay() {
                state.counts.lost_responses += 1;
                return Err(TransportError::Uncertain(
                    "fixture accepted the send without a reply".into(),
                ));
            }
            id
        };
        let response: tl::enums::Updates = tl::types::UpdateShortSentMessage {
            out: true,
            id,
            pts: id,
            pts_count: 1,
            date: 1,
            media: None,
            entities: None,
            ttl_period: None,
        }
        .into();
        let response = response.to_bytes();
        state.counts.logical_response_tl_bytes += response.len() as u64;
        Ok(response.into())
    }
}
