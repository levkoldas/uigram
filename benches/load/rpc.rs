//! Native wire fixture retaining one remote message per scope, never call history.
use super::{Config, Error};
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::{Arc, Mutex};
use uigram::{
    model::*,
    telegram::{
        GrammersTransport, PeerResolver,
        grammers_client::{
            SenderPool,
            sender::{ConnectionParams, NoRetries},
            session::storages::MemorySession,
            tl::{self, Deserializable, Identifiable, Serializable},
        },
        render_rpc::RenderRpc,
    },
    transport::TransportError,
};

pub fn scope(slot: usize) -> Scope {
    Scope::private(BotId(123), UserId(1000 + slot as i64))
}
pub fn screen(value: u64) -> Screen {
    Screen::text("load", format!("load value {value}"))
}
pub fn remote(slot: usize) -> RemoteMessage {
    RemoteMessage::Chat(MessageId(slot as i32 + 1))
}
fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
fn matches_wire(value: &impl Serializable, bytes: &[u8]) -> bool {
    let mut remaining = Some(bytes);
    value.serialize(&mut |chunk: &[u8]| {
        remaining = remaining.and_then(|rest| rest.strip_prefix(chunk));
    });
    remaining == Some(&[])
}
struct Peers;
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
            Err(invalid("load fixture requires user peers"))
        }
    }
}
#[derive(Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct Counts {
    pub sends: u64,
    pub edits: u64,
    pub request_tl_bytes: u64,
    pub response_tl_bytes: u64,
}
#[derive(Default)]
struct Slot {
    seeded: bool,
    value: u64,
}
struct State {
    slots: Vec<Slot>,
    counts: Counts,
    measuring: bool,
}
pub struct Fixture {
    state: Mutex<State>,
}
impl Fixture {
    pub fn new(config: &Config) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                slots: (0..config.scopes).map(|_| Slot::default()).collect(),
                counts: Counts::default(),
                measuring: false,
            }),
        })
    }
    pub fn adapter(self: &Arc<Self>) -> Arc<GrammersTransport> {
        let pool = SenderPool::with_configuration(
            Arc::new(MemorySession::default()),
            1,
            ConnectionParams {
                retry_policy: Box::new(NoRetries),
                ..Default::default()
            },
        );
        Arc::new(
            GrammersTransport::new(BotId(123), pool.handle, Arc::new(Peers))
                .with_render_rpc(self.clone()),
        )
    }
    pub fn start(&self, config: &Config) -> Result<(), Error> {
        let mut state = self.state.lock().expect("fixture lock");
        if state.measuring
            || state.counts.edits != 0
            || state.counts.sends
                != if config.render() {
                    config.scopes as u64
                } else {
                    0
                }
            || state
                .slots
                .iter()
                .any(|s| s.seeded != config.render() || s.value != 0)
        {
            return Err("unexpected native load seed".into());
        }
        state.measuring = true;
        state.counts = Counts::default();
        Ok(())
    }
    pub fn counts(&self) -> Counts {
        self.state.lock().expect("fixture lock").counts
    }
    pub fn validate(&self, config: &Config) -> Result<(), Error> {
        let state = self.state.lock().expect("fixture lock");
        let expected: u64 = if config.render() {
            (0..config.scopes).map(|s| config.per_scope(s) / 2).sum()
        } else {
            0
        };
        if state.counts.sends != 0
            || state.counts.edits != expected
            || state.slots.iter().enumerate().any(|(slot, s)| {
                s.seeded != config.render()
                    || s.value
                        != if config.render() {
                            config.per_scope(slot) / 2
                        } else {
                            0
                        }
            })
        {
            return Err("native load lost or repeated an edit".into());
        }
        Ok(())
    }
}
#[async_trait]
impl RenderRpc for Fixture {
    async fn invoke(&self, dc: Option<i32>, bytes: Bytes) -> Result<Bytes, TransportError> {
        if dc.is_some() || bytes.len() < 4 {
            return Err(invalid("invalid load RPC/DC"));
        }
        let (peer, message, send, id) = if bytes[..4]
            == tl::functions::messages::SendMessage::CONSTRUCTOR_ID.to_le_bytes()
        {
            let request = tl::functions::messages::SendMessage::from_bytes(&bytes[4..])
                .map_err(|_| invalid("invalid load send"))?;
            if !matches_wire(&request, &bytes) || request.random_id == 0 {
                return Err(invalid("invalid load send wire intent"));
            }
            (request.peer, request.message, true, None)
        } else if bytes[..4] == tl::functions::messages::EditMessage::CONSTRUCTOR_ID.to_le_bytes() {
            let request = tl::functions::messages::EditMessage::from_bytes(&bytes[4..])
                .map_err(|_| invalid("invalid load edit"))?;
            if !matches_wire(&request, &bytes) || request.media.is_some() {
                return Err(invalid("invalid load edit wire intent"));
            }
            (
                request.peer,
                request
                    .message
                    .ok_or_else(|| invalid("missing load edit text"))?,
                false,
                Some(request.id),
            )
        } else {
            return Err(invalid("unexpected load rendering method"));
        };
        let tl::enums::InputPeer::User(peer) = peer else {
            return Err(invalid("invalid load peer"));
        };
        let slot =
            usize::try_from(peer.user_id - 1000).map_err(|_| invalid("invalid load slot"))?;
        let value: u64 = message
            .strip_prefix("load value ")
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| invalid("invalid load text"))?;
        if peer.access_hash != 71 || message != format!("load value {value}") {
            return Err(invalid("load peer/text changed"));
        }
        let mut state = self.state.lock().expect("fixture lock");
        let measuring = state.measuring;
        let current = state
            .slots
            .get_mut(slot)
            .ok_or_else(|| invalid("unknown load scope"))?;
        if send {
            if measuring || current.seeded || value != 0 {
                return Err(invalid("unexpected load seed/send"));
            }
            current.seeded = true;
        } else {
            if !measuring
                || !current.seeded
                || id != Some(slot as i32 + 1)
                || value != current.value + 1
            {
                return Err(invalid(
                    "load edit repeated, skipped or changed remote identity",
                ));
            }
            current.value = value;
        }
        let response: tl::enums::Updates = tl::types::UpdateShortSentMessage {
            out: true,
            id: slot as i32 + 1,
            pts: 1,
            pts_count: 1,
            date: 1,
            media: None,
            entities: None,
            ttl_period: None,
        }
        .into();
        let response: Bytes = response.to_bytes().into();
        state.counts.sends += u64::from(send);
        state.counts.edits += u64::from(!send);
        state.counts.request_tl_bytes += bytes.len() as u64;
        state.counts.response_tl_bytes += response.len() as u64;
        Ok(response)
    }
}
