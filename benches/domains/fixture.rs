use super::{Config, Error, Scenario};
use async_trait::async_trait;
use bytes::Bytes;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use uigram::{
    album,
    model::*,
    receipt::{Protocol, ReusableMedia},
    telegram::{
        self, GrammersTransport, PeerResolver,
        grammers_client::{
            InvocationError, SenderPool,
            sender::{ConnectionParams, NoRetries},
            session::storages::MemorySession,
            tl::{self, Deserializable, Identifiable, Serializable},
        },
        references::{self, Refresher},
        render_rpc::RenderRpc,
    },
    text::{EntityKind, Text},
    transport::TransportError,
};

fn invalid(text: &str) -> TransportError {
    TransportError::Invalid(text.into())
}
pub fn scope(index: usize) -> Scope {
    Scope::private(BotId(123), UserId(index as i64 + 1000))
}
fn caption(item: usize) -> Text {
    let mut text = Text::plain("📦 ");
    text.push(&format!("document {item}"), Some(EntityKind::Bold));
    text
}
pub fn reference(config: &Config, index: usize, item: usize) -> MediaReference {
    let expired = config.scenario == Scenario::AlbumRefresh;
    MediaReference {
        bot: BotId(123),
        kind: MediaKind::Document,
        id: 10001
            + (if config.scenario.broadcast() {
                0
            } else {
                index * config.album_items
            } + item) as i64,
        access_hash: if expired { 11 } else { 22 },
        file_reference: vec![if expired { 1 } else { 2 }].into(),
        dc_id: 2,
        photo_size: None,
        origin: Some((Peer::User(500), MessageId(99))),
    }
}
pub fn command(config: &Config, index: usize) -> album::Command {
    album::Command {
        id: Default::default(),
        scope: scope(index),
        protocol: Protocol::Native,
        items: (0..config.album_items)
            .map(|item| album::Item {
                key: format!("item-{item}"),
                caption: caption(item),
                caption_above: false,
                media: Arc::new(Media {
                    kind: MediaKind::Document,
                    source: MediaSource::Reference(reference(config, index, item)),
                    mime_type: "application/octet-stream".into(),
                    filename: Some(format!("payload-{item}.bin")),
                    duration_seconds: None,
                    width: None,
                    height: None,
                    performer: None,
                    title: None,
                    spoiler: false,
                    options: Default::default(),
                    live_photo_video: None,
                }),
            })
            .collect(),
        options: SendOptions {
            silent: true,
            protect_content: true,
            ..Default::default()
        },
        native: Default::default(),
    }
}
pub fn screen() -> Screen {
    let mut message = Message::text("body", "broadcast message");
    message.options.silent = true;
    message.options.protect_content = true;
    Screen::new("domain-broadcast", [message])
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
            Err(invalid("fixture requires a user peer"))
        }
    }
}
pub fn adapter(
    config: &Config,
    fixture: Arc<Fixture>,
    source: Arc<Source>,
) -> Result<Arc<GrammersTransport>, Error> {
    let pool = SenderPool::with_configuration(
        Arc::new(MemorySession::default()),
        1,
        ConnectionParams {
            retry_policy: Box::new(NoRetries),
            ..Default::default()
        },
    );
    Ok(Arc::new(
        GrammersTransport::new(BotId(123), pool.handle, Arc::new(Peers))
            .with_render_rpc(fixture)
            .with_reference_source(source)
            .with_reference_cache(references::Cache::new(references::Config {
                concurrency: config.refresh_concurrency,
                ..Default::default()
            })?),
    ))
}
pub struct Source {
    pub calls: AtomicUsize,
    pub active: AtomicUsize,
    pub peak: AtomicUsize,
    delay: Duration,
}
pub struct Active<'a>(&'a AtomicUsize);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
pub fn enter<'a>(active: &'a AtomicUsize, peak: &AtomicUsize) -> Active<'a> {
    let n = active.fetch_add(1, Ordering::Relaxed) + 1;
    peak.fetch_max(n, Ordering::Relaxed);
    Active(active)
}
impl Source {
    pub fn new(config: &Config) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            delay: Duration::from_micros(config.refresh_delay_us),
        })
    }
}
#[async_trait]
impl Refresher for Source {
    async fn refresh(&self, old: &MediaReference) -> Result<MediaReference, TransportError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let _active = enter(&self.active, &self.peak);
        if old.bot != BotId(123)
            || old.kind != MediaKind::Document
            || old.id < 10001
            || old.origin != Some((Peer::User(500), MessageId(99)))
            || old.file_reference.as_ref() != [1]
        {
            return Err(invalid("unexpected album reference identity"));
        }
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        let mut fresh = old.clone();
        fresh.access_hash = 22;
        fresh.file_reference = vec![2].into();
        Ok(fresh)
    }
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct Counts {
    pub calls: u64,
    pub accepted_operations: u64,
    pub accepted_messages: u64,
    pub expired_rejections: u64,
    pub lost_responses: u64,
    pub logical_request_tl_bytes: u64,
    pub logical_response_tl_bytes: u64,
}
struct Seen {
    canonical: Vec<u8>,
    random_ids: Vec<i64>,
    response: Option<Bytes>,
}
#[derive(Default)]
struct State {
    counts: Counts,
    seen: BTreeMap<usize, Seen>,
    random_ids: BTreeSet<i64>,
}
pub struct Fixture {
    config: Config,
    state: Mutex<State>,
}
impl Fixture {
    pub fn new(config: &Config) -> Arc<Self> {
        Arc::new(Self {
            config: config.clone(),
            state: Mutex::new(State::default()),
        })
    }
    pub fn counts(&self) -> Counts {
        self.state.lock().expect("fixture lock").counts
    }
    pub fn remote(&self, index: usize, item: usize) -> i32 {
        (index * self.config.album_items + item + 1) as i32
    }
    pub fn evidence(&self, command: &album::Command) -> Result<album::Outcome, Error> {
        let Target::Chat {
            peer: Peer::User(user),
            ..
        } = command.scope.target
        else {
            return Err("invalid album evidence scope".into());
        };
        let index = usize::try_from(user - 1000)?;
        let response = {
            let state = self.state.lock().expect("fixture lock");
            let seen = state.seen.get(&index).ok_or("missing album evidence")?;
            if !seen.random_ids.iter().copied().eq(command.random_ids()) {
                return Err("album evidence changed random IDs".into());
            }
            seen.response.clone().ok_or("album was not accepted")?
        };
        Ok(telegram::album::album_response(command, response)?)
    }
    pub fn validate_outcome(
        &self,
        index: usize,
        command: &album::Command,
        outcome: &album::Outcome,
    ) -> Result<(), Error> {
        if !outcome.complete()
            || outcome.command != *command
            || outcome.deliveries.len() != self.config.album_items
        {
            return Err("incomplete or changed album outcome".into());
        }
        for (item, delivery) in outcome.deliveries.iter().enumerate() {
            if delivery.item.as_ref() != Some(&command.items[item].key)
                || delivery.message != MessageId(self.remote(index, item))
                || delivery.group != Some(album::GroupId::Native(10000 + index as i64))
                || delivery.media.len() != 1
            {
                return Err("album receipt correlation/group changed".into());
            }
            let ReusableMedia::Native(media) = &delivery.media[0].media else {
                return Err("missing native album media".into());
            };
            if media.id != reference(&self.config, index, item).id
                || media.bot != BotId(123)
                || media.kind != MediaKind::Document
                || media.origin != Some((Peer::User(index as i64 + 1000), delivery.message))
                || media.access_hash != 22
                || media.file_reference.as_ref() != [2]
                || media.dc_id != 2
                || media.photo_size.is_some()
            {
                return Err("album receipt lost its reusable media identity/origin".into());
            }
        }
        Ok(())
    }
}
fn message(
    index: usize,
    id: i32,
    item: usize,
    reference: MediaReference,
) -> Result<tl::enums::Update, TransportError> {
    let mut bytes = Vec::new();
    let mut write = |chunk: &[u8]| bytes.extend_from_slice(chunk);
    0u32.serialize(&mut write);
    0u32.serialize(&mut write);
    id.serialize(&mut write);
    tl::enums::Peer::from(tl::types::PeerUser {
        user_id: index as i64 + 1000,
    })
    .serialize(&mut write);
    1i32.serialize(&mut write);
    String::new().serialize(&mut write);
    let mut message = tl::types::Message::from_bytes(&bytes)
        .map_err(|_| invalid("cannot construct fixture message"))?;
    message.out = true;
    message.grouped_id = Some(10000 + index as i64);
    message.message = caption(item).plain;
    message.media = Some(
        tl::types::MessageMediaDocument {
            nopremium: false,
            spoiler: false,
            video: false,
            round: false,
            voice: false,
            document: Some(
                tl::types::Document {
                    id: reference.id,
                    access_hash: 22,
                    file_reference: vec![2],
                    date: 1,
                    mime_type: "application/octet-stream".into(),
                    size: 1048576,
                    thumbs: None,
                    video_thumbs: None,
                    dc_id: 2,
                    attributes: vec![
                        tl::types::DocumentAttributeFilename {
                            file_name: format!("payload-{item}.bin"),
                        }
                        .into(),
                    ],
                }
                .into(),
            ),
            alt_documents: None,
            video_cover: None,
            video_timestamp: None,
            ttl_seconds: None,
        }
        .into(),
    );
    Ok(tl::types::UpdateNewMessage {
        message: message.into(),
        pts: id,
        pts_count: 1,
    }
    .into())
}
#[async_trait]
impl RenderRpc for Fixture {
    async fn invoke(&self, dc: Option<i32>, bytes: Bytes) -> Result<Bytes, TransportError> {
        if dc.is_some() || bytes.len() < 4 {
            return Err(invalid("unexpected domain fixture DC or request"));
        }
        let (peer, random_ids, canonical, expired, response) = if self.config.scenario.album() {
            if bytes[..4] != tl::functions::messages::SendMultiMedia::CONSTRUCTOR_ID.to_le_bytes() {
                return Err(invalid("expected SendMultiMedia"));
            }
            let mut request = tl::functions::messages::SendMultiMedia::from_bytes(&bytes[4..])
                .map_err(|_| invalid("malformed SendMultiMedia"))?;
            let mut canonical = request.to_bytes();
            if canonical.as_slice() != bytes.as_ref()
                || !request.silent
                || !request.noforwards
                || request.multi_media.len() != self.config.album_items
            {
                return Err(invalid("album flags/count changed"));
            }
            let tl::enums::InputPeer::User(peer) = &request.peer else {
                return Err(invalid("wrong album peer"));
            };
            let index = usize::try_from(peer.user_id - 1000)
                .map_err(|_| invalid("wrong album destination"))?;
            if index >= self.config.events || peer.access_hash != 71 {
                return Err(invalid("wrong album destination"));
            }
            let mut random_ids = Vec::with_capacity(request.multi_media.len());
            let mut updates = Vec::with_capacity(2 * request.multi_media.len());
            let mut expired = false;
            let mut normalized = false;
            for (item, part) in request.multi_media.iter_mut().enumerate() {
                let tl::enums::InputSingleMedia::Media(part) = part;
                if part.random_id == 0
                    || part.message != caption(item).plain
                    || !matches!(
                        part.entities.as_deref(),
                        Some([tl::enums::MessageEntity::Bold(
                            tl::types::MessageEntityBold {
                                offset: 3,
                                length: 10,
                            }
                        )])
                    )
                {
                    return Err(invalid("album caption/entities/random ID changed"));
                }
                let tl::enums::InputMedia::Document(media) = &mut part.media else {
                    return Err(invalid("wrong album media kind"));
                };
                let tl::enums::InputDocument::Document(document) = &mut media.id else {
                    return Err(invalid("missing album document ID"));
                };
                let reference = reference(&self.config, index, item);
                if document.id != reference.id {
                    return Err(invalid("album media identity changed"));
                }
                let stale = document.access_hash == 11 && document.file_reference == [1];
                if stale {
                    expired = true;
                } else {
                    if document.access_hash != 22 || document.file_reference != [2] {
                        return Err(invalid("unexpected album credentials"));
                    }
                    document.access_hash = 11;
                    document.file_reference[0] = 1;
                    normalized = true;
                }
                random_ids.push(part.random_id);
                let id = self.remote(index, item);
                updates.push(message(index, id, item, reference)?);
            }
            if normalized {
                canonical.clear();
                request.serialize(&mut |chunk| canonical.extend_from_slice(chunk));
            }
            // Messages arrive in reverse order; mappings stay in request order.
            updates.reverse();
            for (item, random_id) in random_ids.iter().enumerate() {
                updates.push(
                    tl::types::UpdateMessageId {
                        random_id: *random_id,
                        id: self.remote(index, item),
                    }
                    .into(),
                );
            }
            let response: tl::enums::Updates = tl::types::Updates {
                updates,
                users: vec![],
                chats: vec![],
                date: 1,
                seq: 1,
            }
            .into();
            (index, random_ids, canonical, expired, response.to_bytes())
        } else {
            if bytes[..4] != tl::functions::messages::SendMessage::CONSTRUCTOR_ID.to_le_bytes() {
                return Err(invalid("expected SendMessage"));
            }
            let request = tl::functions::messages::SendMessage::from_bytes(&bytes[4..])
                .map_err(|_| invalid("malformed SendMessage"))?;
            let tl::enums::InputPeer::User(peer) = &request.peer else {
                return Err(invalid("wrong broadcast peer"));
            };
            let index = usize::try_from(peer.user_id - 1000)
                .map_err(|_| invalid("wrong broadcast destination"))?;
            if index >= self.config.events || peer.access_hash != 71 {
                return Err(invalid("broadcast wire intent changed"));
            }
            let canonical = request.to_bytes();
            if canonical.as_slice() != bytes.as_ref()
                || request.message != "broadcast message"
                || !request.silent
                || !request.noforwards
                || request.random_id == 0
            {
                return Err(invalid("broadcast wire intent changed"));
            }
            let response: tl::enums::Updates = tl::types::UpdateShortSentMessage {
                out: true,
                id: self.remote(index, 0),
                pts: 1,
                pts_count: 1,
                date: 1,
                media: None,
                entities: None,
                ttl_period: None,
            }
            .into();
            (
                index,
                vec![request.random_id],
                canonical,
                false,
                response.to_bytes(),
            )
        };
        let mut state = self.state.lock().expect("fixture lock");
        state.counts.calls += 1;
        state.counts.logical_request_tl_bytes += bytes.len() as u64;
        if let Some(seen) = state.seen.get(&peer) {
            if seen.canonical != canonical
                || seen.random_ids != random_ids
                || seen.response.is_some()
            {
                return Err(invalid(
                    "domain replay changed intent or resent an accepted operation",
                ));
            }
        } else {
            for id in &random_ids {
                if !state.random_ids.insert(*id) {
                    return Err(invalid("duplicate album random ID"));
                }
            }
            state.seen.insert(
                peer,
                Seen {
                    canonical,
                    random_ids,
                    response: None,
                },
            );
        }
        if expired {
            state.counts.expired_rejections += 1;
            let error = tl::types::RpcError {
                error_code: 400,
                error_message: "FILE_REFERENCE_EXPIRED".into(),
            };
            state.counts.logical_response_tl_bytes += error.to_bytes().len() as u64;
            return Err(telegram::map_error(InvocationError::Rpc(error.into())));
        }
        let response: Bytes = response.into();
        state
            .seen
            .get_mut(&peer)
            .expect("registered request")
            .response = Some(response.clone());
        state.counts.accepted_operations += 1;
        state.counts.accepted_messages += if self.config.scenario.album() {
            self.config.album_items as u64
        } else {
            1
        };
        if self.config.loses_reply(peer) {
            state.counts.lost_responses += 1;
            return Err(TransportError::Uncertain(
                "fixture accepted the album without a reply".into(),
            ));
        }
        state.counts.logical_response_tl_bytes += response.len() as u64;
        Ok(response)
    }
}
