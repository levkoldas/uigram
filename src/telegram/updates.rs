//! Complete decoded TL envelopes with conservative update identities and typed routing.
use base64::{display::Base64Display, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use grammers_client::tl::{self, Identifiable, Serializable};
use grammers_session::updates::{MessageBox, State};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, ops::Range};

pub(crate) mod administration;
mod business;
pub(super) mod checklist;
mod deletion;
mod engagement;
mod forum;
mod forward;
mod game;
mod gift;
mod identity;
mod invoice;
mod lifecycle;
mod managed;
mod markup;
pub(super) mod paid_media;
mod paid_message;
mod payment;
mod peerless;
pub(super) mod polls;
mod reaction_snapshot;
mod reply;
mod rich;
mod story;
mod suggested_post;
mod text;
mod widget;

use super::{connection::UpdateBatch, encode_inline_id, io};
use crate::{
    event::{
        Envelope, Event, EventId, NativeVenueProvider, RawFormat, RawUpdate, ReceivedCard,
        SharedPeer, SharedPeerId, ShippingAddress,
    },
    model::{
        BotId, Contact, MessageId, Peer, RemoteMessage, Scope, Target, UserId, Venue, VenueId,
    },
    receipt::TL_VECTOR,
    transport::TransportError,
};

pub use crate::event::{Ownership, ScopeResolver};

// We compose the fixed outer frame because the generated type owns its vectors.
// A new schema for this constructor requires revisiting the field order below.
const _: () = assert!(tl::types::Updates::CONSTRUCTOR_ID == 0x74ae_4240);

impl UpdateBatch {
    /// Encode one update and the batch's peer context as canonical TL evidence,
    /// without running typed normalization. The envelope contains the chosen
    /// update's date and sequence, not the original network packet.
    pub fn raw_update(&self, index: usize) -> Result<RawUpdate, TransportError> {
        let (update, state) = self.entry(index)?;
        Ok(self.encode_update(update, state, None).0)
    }

    fn entry(&self, index: usize) -> Result<&(tl::enums::Update, State), TransportError> {
        self.updates
            .get(index)
            .ok_or_else(|| TransportError::Invalid("update index out of bounds".into()))
    }

    fn serialize_peers(&self, sink: &mut impl FnMut(&[u8])) {
        self.users.serialize(sink);
        self.chats.serialize(sink);
    }

    fn encode_update(
        &self,
        update: &tl::enums::Update,
        state: &State,
        encoded_peers: Option<&[u8]>,
    ) -> (RawUpdate, Range<usize>) {
        let mut bytes = Vec::with_capacity(32);
        bytes.extend_from_slice(&tl::types::Updates::CONSTRUCTOR_ID.to_le_bytes());
        bytes.extend_from_slice(&TL_VECTOR.to_le_bytes());
        bytes.extend_from_slice(&1i32.to_le_bytes());
        let start = bytes.len();
        update.serialize(&mut |chunk| bytes.extend_from_slice(chunk));
        let update_bytes = start..bytes.len();
        if let Some(peers) = encoded_peers {
            bytes.reserve_exact(peers.len() + 2 * size_of::<i32>());
            bytes.extend_from_slice(peers);
        } else {
            self.serialize_peers(&mut |chunk| bytes.extend_from_slice(chunk));
        }
        bytes.extend_from_slice(&state.date.to_le_bytes());
        bytes.extend_from_slice(&state.seq.to_le_bytes());
        (
            RawUpdate {
                format: RawFormat::Mtproto {
                    layer: tl::LAYER as u32,
                },
                bytes: bytes.into(),
            },
            update_bytes,
        )
    }
}

/// Shared inputs for managed ingestion. The connection owns the source batch
/// and only exposes it by shared reference; public normalization needs no projection.
pub(super) struct BatchProjection {
    encoded_peers: Vec<u8>,
    // A present entry without an index means usable observations disagreed.
    languages: Option<HashMap<i64, Option<usize>>>,
}

impl BatchProjection {
    pub(super) fn new(batch: &UpdateBatch) -> Option<Self> {
        if batch.updates.len() <= 1 || (batch.users.is_empty() && batch.chats.is_empty()) {
            return None;
        }
        // Each TL vector starts with its constructor and row count; every
        // peer has at least its constructor and 64-bit ID.
        let peer_count = batch.users.len() + batch.chats.len();
        let minimum_bytes =
            4 * size_of::<i32>() + peer_count * (size_of::<i32>() + size_of::<i64>());
        let mut encoded_peers = Vec::with_capacity(minimum_bytes);
        batch.serialize_peers(&mut |chunk| encoded_peers.extend_from_slice(chunk));

        Some(Self {
            encoded_peers,
            languages: None,
        })
    }

    fn actor_language_code<'a>(
        &mut self,
        batch: &'a UpdateBatch,
        actor: UserId,
    ) -> Option<&'a str> {
        if batch.users.len() <= 1 {
            return actor_language_code(&batch.users, actor);
        }
        // Raw and actorless batches still need peer evidence, but never
        // consult the locale index. Build it only for the first eligible actor.
        let languages = self.languages.get_or_insert_with(|| {
            let mut languages = HashMap::<i64, Option<usize>>::new();
            for (index, user) in batch.users.iter().enumerate() {
                if let tl::enums::User::User(user) = user
                    && user.id > 0
                    && let Some(code) = usable_language_code(user)
                {
                    languages
                        .entry(user.id)
                        .and_modify(|selected| {
                            if selected.is_some_and(|earlier| {
                                user_language(&batch.users[earlier]) != Some(code)
                            }) {
                                *selected = None;
                            }
                        })
                        .or_insert(Some(index));
                }
            }
            languages
        });
        let index = (*languages.get(&actor.0)?)?;
        user_language(&batch.users[index])
    }
}

fn user_language(user: &tl::enums::User) -> Option<&str> {
    match user {
        tl::enums::User::User(user) => user.lang_code.as_deref(),
        tl::enums::User::Empty(_) => None,
    }
}

fn usable_language_code(user: &tl::types::User) -> Option<&str> {
    user.lang_code
        .as_deref()
        .filter(|code| crate::event::valid_actor_language_code(code))
}

fn actor_language_code(users: &[tl::enums::User], actor: UserId) -> Option<&str> {
    let mut selected = None;
    for user in users {
        if let tl::enums::User::User(user) = user
            && user.id == actor.0
            && let Some(code) = usable_language_code(user)
        {
            if selected.is_some_and(|earlier| earlier != code) {
                return None;
            }
            selected = Some(code);
        }
    }
    selected
}

pub struct Normalizer {
    fallback: Scope,
    viewport: String,
    ownership: Ownership,
}

impl Normalizer {
    /// Explicit fallback scope for account-wide/unmapped updates. Every decoded update
    /// is preserved, including those without a chat or an identifiable actor.
    pub fn new(
        fallback: Scope,
        viewport: String,
        ownership: Ownership,
    ) -> Result<Self, TransportError> {
        fallback
            .validate()
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        if viewport.is_empty() || viewport.len() > 128 {
            return Err(TransportError::Invalid("invalid event viewport".into()));
        }
        Ok(Self {
            fallback,
            viewport,
            ownership,
        })
    }

    pub fn bot(&self) -> BotId {
        self.fallback.bot
    }

    /// Build one envelope at a time to bound temporary allocation by one update
    /// and its peer context. No decoded update is dropped for lacking a typed mapping.
    pub fn normalize(
        &self,
        batch: &UpdateBatch,
        index: usize,
        received_at_ms: u64,
    ) -> Result<Envelope, TransportError> {
        self.normalize_with_projection(batch, index, received_at_ms, None)
    }

    pub(super) fn normalize_with_projection(
        &self,
        batch: &UpdateBatch,
        index: usize,
        received_at_ms: u64,
        projection: Option<&mut BatchProjection>,
    ) -> Result<Envelope, TransportError> {
        let (update, state) = batch.entry(index)?;
        let (raw, range) = batch.encode_update(
            update,
            state,
            projection.as_deref().map(|p| p.encoded_peers.as_slice()),
        );
        let bytes = &raw.bytes[range];
        let constructor = u32::from_le_bytes(bytes[..4].try_into().expect("TL constructor"));
        let ordinary = identity::OrdinaryMessage::classify(update, state.message_box);
        let query_id = identity::query_id(update).filter(|&id| id != 0);
        let id = if let Some(query) = query_id {
            format!("mt:q:{constructor:x}:{query}")
        } else if let Some(id) = ordinary
            .as_ref()
            .ok()
            .and_then(Option::as_ref)
            .and_then(identity::OrdinaryMessage::new_event_id)
        {
            id
        } else if let Some(message_box) = state.message_box {
            let digest = Sha256::digest(bytes);
            let digest = Base64Display::new(&digest, &URL_SAFE_NO_PAD);
            match message_box {
                MessageBox::Common { pts } => format!("mt:p:{pts}:{digest}"),
                MessageBox::Secondary { qts } => format!("mt:q:{qts}:{digest}"),
                MessageBox::Channel { channel_id, pts } => {
                    format!("mt:c:{channel_id}:{pts}:{digest}")
                }
            }
        } else {
            // No server-issued unique sequence: content hashing would incorrectly
            // collapse distinct identical events. Stable only within this batch.
            format!("mt:ephemeral:{}:{index}", batch.nonce)
        };
        let candidate = match ordinary {
            Ok(Some(ordinary)) => message(ordinary.raw, ordinary.edited, None, self.bot())
                .map(|(target, actor, event)| (Some(target), actor, event)),
            Ok(None) => self
                .typed(update)
                .map(|(target, actor, event)| (Some(target), actor, event))
                .or_else(|| administration::update(update, self.bot()))
                .or_else(|| forum::update(update))
                .or_else(|| widget::update(self.bot(), update))
                .or_else(|| engagement::update(update))
                .or_else(|| reaction_snapshot::update(update))
                .or_else(|| business::update(update))
                .or_else(|| polls::update(update))
                .or_else(|| payment::update(update))
                .or_else(|| paid_media::update(update, self.bot()))
                .or_else(|| story::update(update))
                .or_else(|| managed::update(update, self.bot()))
                .or_else(|| peerless::update(update, self.bot()))
                .or_else(|| deletion::update(update, self.bot())),
            Err(()) => None,
        }
        .and_then(|(target, actor, event)| {
            if actor.is_some_and(|actor| actor.0 <= 0) {
                return None;
            }
            let metadata = if crate::event::MessageMetadata::event_id(&event).is_some() {
                suggested_post::metadata(update, self.bot())
                    .ok()?
                    .map(Box::new)
            } else {
                None
            };
            Some((target, actor, event, metadata))
        });
        let (target, actor, event, message_metadata) =
            candidate.unwrap_or((None, None, Event::Raw { constructor }, None));
        let scope = crate::runtime::scope::normalized_scope(
            &event,
            target,
            actor,
            self.ownership,
            &self.fallback,
            &self.viewport,
        );
        let mut envelope = Envelope {
            message_metadata,
            id: EventId(id),
            scope,
            actor,
            actor_language_code: None,
            received_at_ms,
            event,
            raw: Some(raw),
        };
        // A failed candidate must stay raw. An untyped update has only the
        // already validated fallback scope and cannot carry actor/metadata.
        // Resolver/storage failures happen later and do not downgrade here.
        if !matches!(envelope.event, Event::Raw { .. }) && envelope.validate_scope().is_err() {
            envelope.scope = self.fallback.clone();
            envelope.actor = None;
            envelope.event = Event::Raw { constructor };
            envelope.message_metadata = None;
        }
        if let Some(actor) = envelope.actor
            && (matches!(envelope.event, Event::Callback { .. })
                || (!matches!(envelope.event, Event::Raw { .. })
                    && matches!(
                        update,
                        tl::enums::Update::NewMessage(_)
                            | tl::enums::Update::EditMessage(_)
                            | tl::enums::Update::NewChannelMessage(_)
                            | tl::enums::Update::EditChannelMessage(_)
                            | tl::enums::Update::BotNewBusinessMessage(_)
                            | tl::enums::Update::BotEditBusinessMessage(_)
                            | tl::enums::Update::BotGuestChatQuery(_)
                            | tl::enums::Update::NewEphemeralMessage(_)
                            | tl::enums::Update::EditEphemeralMessage(_)
                    )))
        {
            envelope.actor_language_code = match projection {
                Some(projection) => projection.actor_language_code(batch, actor),
                None => actor_language_code(&batch.users, actor),
            }
            .map(str::to_owned);
        }
        Ok(envelope)
    }

    fn typed(&self, update: &tl::enums::Update) -> Option<(Target, Option<UserId>, Event)> {
        use tl::enums::Update as U;
        let private = |id| Target::Chat {
            peer: Peer::User(id),
            thread: None,
            business_connection: None,
            direct_topic: None,
            native_topic: None,
        };
        match update {
            U::UserTyping(u) => {
                let tl::enums::SendMessageAction::SendMessageStopDraftAction(action) = &u.action
                else {
                    return None;
                };
                if action.random_id == 0 {
                    return None;
                }
                Some((
                    Target::Chat {
                        peer: Peer::User(u.user_id),
                        thread: u.top_msg_id.map(MessageId),
                        business_connection: None,
                        direct_topic: None,
                        native_topic: None,
                    },
                    Some(UserId(u.user_id)),
                    Event::GenerationStopped {
                        draft_id: action.random_id,
                    },
                ))
            }
            U::NewEphemeralMessage(u) => ephemeral_message(&u.message, false),
            U::EditEphemeralMessage(u) => ephemeral_message(&u.message, true),
            U::EphemeralBotCallbackQuery(u) => peerless::callback(u),
            U::BotNewBusinessMessage(u) => {
                message(&u.message, false, Some(u.connection_id.clone()), self.bot())
            }
            U::BotGuestChatQuery(u) => guest_message(u, self.bot()),
            U::BotEditBusinessMessage(u) => {
                message(&u.message, true, Some(u.connection_id.clone()), self.bot())
            }
            U::BotCallbackQuery(u) if u.query_id != 0 && u.msg_id > 0 => Some((
                Target::Chat {
                    peer: peer(&u.peer),
                    thread: None,
                    business_connection: None,
                    direct_topic: None,
                    native_topic: None,
                },
                Some(UserId(u.user_id)),
                Event::Callback {
                    query_id: u.query_id.into(),
                    message: Some(RemoteMessage::Chat(MessageId(u.msg_id))),
                    data: Bytes::from(u.data.clone().unwrap_or_default()),
                    game: u.game_short_name.clone(),
                },
            )),
            U::InlineBotCallbackQuery(u) if u.query_id != 0 => {
                let id = encode_inline_id(&u.msg_id);
                Some((
                    Target::Inline { id: id.clone() },
                    Some(UserId(u.user_id)),
                    Event::Callback {
                        query_id: u.query_id.into(),
                        message: Some(RemoteMessage::Inline(id)),
                        data: Bytes::from(u.data.clone().unwrap_or_default()),
                        game: u.game_short_name.clone(),
                    },
                ))
            }
            U::BotInlineQuery(u)
                if u.query_id != 0
                    && u.user_id > 0
                    && crate::inline::valid_query_fields(&u.query, &u.offset) =>
            {
                Some((
                    private(u.user_id),
                    Some(UserId(u.user_id)),
                    Event::InlineQuery {
                        query_id: u.query_id.into(),
                        query: u.query.clone(),
                        offset: u.offset.clone(),
                        chat_type: u.peer_type.as_ref().map(|kind| {
                            use crate::inline::ChatType as C;
                            use tl::enums::InlineQueryPeerType as P;
                            match kind {
                                P::SameBotPm => C::SameBot,
                                P::Pm => C::Private,
                                P::BotPm => C::Bot,
                                P::Chat => C::Group,
                                P::Megagroup => C::Supergroup,
                                P::Broadcast => C::Channel,
                            }
                        }),
                        location: inline_location(u.geo.as_ref()),
                    },
                ))
            }
            U::BotInlineSend(u) => {
                let id = u.msg_id.as_ref().map(encode_inline_id);
                Some((
                    id.as_ref()
                        .map(|id| Target::Inline { id: id.clone() })
                        .unwrap_or_else(|| private(u.user_id)),
                    Some(UserId(u.user_id)),
                    Event::ChosenInline {
                        result_id: u.id.clone(),
                        query: u.query.clone(),
                        message: id.map(RemoteMessage::Inline),
                        location: inline_location(u.geo.as_ref()),
                    },
                ))
            }
            _ => None,
        }
    }
}

pub(super) fn peer(peer: &tl::enums::Peer) -> Peer {
    match peer {
        tl::enums::Peer::User(p) => Peer::User(p.user_id),
        tl::enums::Peer::Chat(p) => Peer::Group(p.chat_id),
        tl::enums::Peer::Channel(p) => Peer::Channel(p.channel_id),
    }
}

fn ephemeral_message(
    raw: &tl::enums::EphemeralMessage,
    edited: bool,
) -> Option<(Target, Option<UserId>, Event)> {
    let tl::enums::EphemeralMessage::Message(message) = raw;
    let destination = peer(message.peer_id.as_ref()?);
    let sender = peer(&message.from_id);
    if message.welcome_template
        || matches!(message.media, Some(tl::enums::MessageMedia::Widget(_)))
        || message.id <= 0
        || message.receiver_id <= 0
        || destination.bare_id() <= 0
        || sender.bare_id() <= 0
        || message.date < 0
        || message.top_msg_id.is_some_and(|id| id <= 0)
        || message.anchor_msg_id.is_some_and(|id| id <= 0)
    {
        return None;
    }
    Some((
        Target::Chat {
            peer: destination,
            thread: message.top_msg_id.map(MessageId),
            business_connection: None,
            direct_topic: None,
            native_topic: None,
        },
        match sender {
            Peer::User(id) => Some(UserId(id)),
            _ => None,
        },
        if let Some(card) = received_card(message.media.as_ref()).ok()? {
            Event::CardMessage {
                message: RemoteMessage::Ephemeral {
                    id: MessageId(message.id),
                    receiver: UserId(message.receiver_id),
                },
                sender: Some(sender),
                card,
                edited,
                outgoing: message.out,
                guest_query: None,
            }
        } else {
            let (text, entities) = text::text(
                &message.message,
                message.entities.as_deref().unwrap_or_default(),
            )?
            .into_parts();
            Event::EphemeralMessage {
                id: MessageId(message.id),
                receiver: UserId(message.receiver_id),
                sender: Some(sender),
                text,
                entities: Some(Box::new(entities)),
                edited,
                outgoing: message.out,
            }
        },
    ))
}

fn message(
    raw: &tl::enums::Message,
    edited: bool,
    business_connection: Option<String>,
    bot: BotId,
) -> Option<(Target, Option<UserId>, Event)> {
    if let Some(id) = &business_connection {
        crate::business::Id::Mtproto(id.clone()).validate().ok()?;
    }
    if let tl::enums::Message::Service(service) = raw {
        return service_message(service, edited, business_connection, bot);
    }
    let tl::enums::Message::Message(m) = raw else {
        return None;
    };
    let destination = peer(&m.peer_id);
    let sender = m
        .from_id
        .as_ref()
        .map(peer)
        .or_else(|| (!m.out).then_some(destination));
    if m.id <= 0
        || destination.bare_id() <= 0
        || sender.is_some_and(|peer| peer.bare_id() <= 0)
        || m.date < 0
        || m.edit_date.is_some_and(|date| date < 0)
    {
        return None;
    }
    let actor = match sender {
        Some(Peer::User(id)) => Some(UserId(id)),
        _ => None,
    };
    let native_topic = super::topic::incoming(destination, m.saved_peer_id.as_ref()).ok()?;
    let thread = super::topic::thread(destination, m.reply_to.as_ref(), native_topic).ok()?;
    let media_origin = business_connection
        .is_none()
        .then_some((destination, MessageId(m.id)));
    let target = Target::Chat {
        peer: destination,
        thread,
        business_connection,
        direct_topic: None,
        native_topic,
    };
    if matches!(m.media, Some(tl::enums::MessageMedia::Poll(_))) {
        let poll = polls::message(m, &target)?;
        return Some((
            target,
            actor,
            Event::PollMessage {
                id: MessageId(m.id),
                sender,
                poll: Box::new(poll),
                edited,
                outgoing: m.out,
            },
        ));
    }
    Some((
        target,
        actor,
        if let Some(tl::enums::MessageMedia::Widget(value)) = &m.media {
            Event::WidgetMessage {
                id: MessageId(m.id),
                sender,
                widget: Box::new(widget::message(m, value)?),
                edited,
                outgoing: m.out,
                guest_query: None,
            }
        } else if let Some(tl::enums::MessageMedia::PaidMedia(value)) = &m.media {
            let (caption, caption_entities) =
                text::text(&m.message, m.entities.as_deref().unwrap_or_default())?.into_parts();
            Event::PaidMediaMessage {
                id: MessageId(m.id),
                sender,
                media: Box::new(paid_media::observed(value, m, bot, media_origin)?),
                caption,
                caption_entities: Some(Box::new(caption_entities)),
                edited,
                outgoing: m.out,
                guest_query: None,
            }
        } else if let Some(tl::enums::MessageMedia::Invoice(value)) = &m.media {
            Event::InvoiceMessage {
                id: MessageId(m.id),
                sender,
                invoice: Box::new(invoice::message(value)?),
                edited,
                outgoing: m.out,
                guest_query: None,
            }
        } else if let Some(tl::enums::MessageMedia::Story(value)) = &m.media {
            Event::StoryMessage {
                id: MessageId(m.id),
                sender,
                story: Box::new(story::message(m, value)?),
                edited,
                outgoing: m.out,
                guest_query: None,
            }
        } else if let Some(tl::enums::MessageMedia::Game(value)) = &m.media {
            Event::GameMessage {
                id: MessageId(m.id),
                sender,
                game: Box::new(game::message(m, value)?),
                edited,
                outgoing: m.out,
            }
        } else if let Some(tl::enums::MessageMedia::ToDo(value)) = &m.media {
            Event::ChecklistMessage {
                id: MessageId(m.id),
                sender,
                checklist: Box::new(checklist::message(value)?),
                edited,
                outgoing: m.out,
            }
        } else if let Some(card) = received_card(m.media.as_ref()).ok()? {
            Event::CardMessage {
                message: RemoteMessage::Chat(MessageId(m.id)),
                sender,
                card,
                edited,
                outgoing: m.out,
                guest_query: None,
            }
        } else {
            let (text, entities) =
                text::text(&m.message, m.entities.as_deref().unwrap_or_default())?.into_parts();
            Event::Message {
                id: MessageId(m.id),
                sender,
                text,
                entities: Some(Box::new(entities)),
                edited,
                outgoing: m.out,
            }
        },
    ))
}

fn guest_message(
    update: &tl::types::UpdateBotGuestChatQuery,
    bot: BotId,
) -> Option<(Target, Option<UserId>, Event)> {
    let tl::enums::Message::Message(message) = &update.message else {
        return None;
    };
    // This is the triggering message. guestchat_via_from describes attribution
    // on a guest bot's posted reply; it is not the actor of this query.
    let sender = message.from_id.as_ref().map(peer);
    if message.id <= 0
        || message.date < 0
        || message.edit_date.is_some_and(|date| date < 0)
        || sender.is_some_and(|peer| peer.bare_id() <= 0)
    {
        return None;
    }
    let actor = match sender {
        Some(Peer::User(id)) => Some(UserId(id)),
        _ => None,
    };
    let destination = peer(&message.peer_id);
    let thread = super::topic::thread(destination, message.reply_to.as_ref(), None).ok()?;
    let query_id = update.query_id.into();
    let target = Target::guest(destination, thread, &query_id).ok()?;
    let event = if let Some(tl::enums::MessageMedia::Widget(value)) = &message.media {
        Event::WidgetMessage {
            id: MessageId(message.id),
            sender,
            widget: Box::new(widget::message(message, value)?),
            edited: false,
            outgoing: message.out,
            guest_query: Some(query_id),
        }
    } else if let Some(tl::enums::MessageMedia::PaidMedia(value)) = &message.media {
        let (caption, caption_entities) = text::text(
            &message.message,
            message.entities.as_deref().unwrap_or_default(),
        )?
        .into_parts();
        Event::PaidMediaMessage {
            id: MessageId(message.id),
            sender,
            media: Box::new(paid_media::observed(value, message, bot, None)?),
            caption,
            caption_entities: Some(Box::new(caption_entities)),
            edited: false,
            outgoing: message.out,
            guest_query: Some(query_id),
        }
    } else if let Some(tl::enums::MessageMedia::Invoice(value)) = &message.media {
        Event::InvoiceMessage {
            id: MessageId(message.id),
            sender,
            invoice: Box::new(invoice::message(value)?),
            edited: false,
            outgoing: message.out,
            guest_query: Some(query_id),
        }
    } else if let Some(tl::enums::MessageMedia::Story(value)) = &message.media {
        Event::StoryMessage {
            id: MessageId(message.id),
            sender,
            story: Box::new(story::message(message, value)?),
            edited: false,
            outgoing: message.out,
            guest_query: Some(query_id),
        }
    } else if let Some(card) = received_card(message.media.as_ref()).ok()? {
        Event::CardMessage {
            message: RemoteMessage::Chat(MessageId(message.id)),
            sender,
            card,
            edited: false,
            outgoing: message.out,
            guest_query: Some(query_id),
        }
    } else {
        let (text, entities) = text::text(
            &message.message,
            message.entities.as_deref().unwrap_or_default(),
        )?
        .into_parts();
        Event::Guest {
            query_id,
            message_id: MessageId(message.id),
            sender,
            text,
            entities: Some(Box::new(entities)),
        }
    };
    Some((target, actor, event))
}

fn received_card(media: Option<&tl::enums::MessageMedia>) -> Result<Option<ReceivedCard>, ()> {
    let Some(media) = media else {
        return Ok(None);
    };
    if let Some(location) = super::location::received(media).map_err(|_| ())? {
        return Ok(Some(ReceivedCard::Location(location)));
    }
    Ok(match media {
        tl::enums::MessageMedia::Contact(value) => Some(ReceivedCard::Contact {
            contact: Contact {
                phone_number: value.phone_number.clone(),
                first_name: value.first_name.clone(),
                last_name: Some(value.last_name.clone()),
                vcard: Some(value.vcard.clone()),
            },
            user: (value.user_id > 0).then_some(UserId(value.user_id)),
        }),
        tl::enums::MessageMedia::Venue(value) => {
            let tl::enums::GeoPoint::Point(geo) = &value.geo else {
                return Err(());
            };
            crate::model::Content::Location {
                latitude: geo.lat,
                longitude: geo.long,
            }
            .validate()
            .map_err(|_| ())?;
            let mut venue = Venue::new(geo.lat, geo.long, &value.title, &value.address);
            let id = VenueId {
                id: value.venue_id.clone(),
                kind: Some(value.venue_type.clone()),
            };
            match value.provider.as_str() {
                "foursquare" => venue.foursquare = Some(id),
                "gplaces" => venue.google_place = Some(id),
                _ => {}
            }
            Some(ReceivedCard::Venue {
                venue,
                native_provider: Some(NativeVenueProvider {
                    name: value.provider.clone(),
                    id: value.venue_id.clone(),
                    kind: value.venue_type.clone(),
                }),
            })
        }
        _ => None,
    })
}

fn service_message(
    m: &tl::types::MessageService,
    edited: bool,
    business_connection: Option<String>,
    bot: BotId,
) -> Option<(Target, Option<UserId>, Event)> {
    let destination = peer(&m.peer_id);
    if m.id <= 0
        || destination.bare_id() <= 0
        || m.date < 0
        || m.from_id
            .as_ref()
            .is_some_and(|from| peer(from).bare_id() <= 0)
    {
        return None;
    }
    use tl::enums::MessageAction as A;
    if matches!(&m.action, A::TopicCreate(_) | A::TopicEdit(_)) {
        return forum::service(m, edited, business_connection);
    }
    if matches!(
        &m.action,
        A::ChatMigrateTo(_)
            | A::ChannelMigrateFrom(_)
            | A::ChangeCommunity(_)
            | A::ChatJoinedViaCommunity(_)
    ) {
        return lifecycle::service(m, edited, business_connection);
    }
    let native_topic = super::topic::incoming(destination, m.saved_peer_id.as_ref()).ok()?;
    let thread = super::topic::thread(destination, m.reply_to.as_ref(), native_topic).ok()?;
    let is_suggested_post = matches!(
        &m.action,
        A::SuggestedPostApproval(_) | A::SuggestedPostSuccess(_) | A::SuggestedPostRefund(_)
    );
    let sender = m.from_id.as_ref().map(peer).or_else(|| {
        (!m.out
            && !is_suggested_post
            && !gift::matches(&m.action)
            && !paid_message::matches(&m.action)
            && !matches!(m.action, A::GramTransfer(_)))
        .then_some(destination)
    });
    let event = match &m.action {
        action if paid_message::matches(action) => Event::PaidMessageChanged {
            id: MessageId(m.id),
            sender,
            change: Box::new(paid_message::service(bot, action)?),
            edited,
            outgoing: m.out,
        },
        A::GramTransfer(_) => Event::WalletTransfer {
            id: MessageId(m.id),
            sender,
            transfer: Box::new(super::wallet::transfer(bot, &m.action).ok()?),
            edited,
            outgoing: m.out,
        },
        action if gift::matches(action) => Event::GiftChanged {
            id: MessageId(m.id),
            sender,
            change: Box::new(gift::service(bot, action)?),
            edited,
            outgoing: m.out,
        },
        A::SuggestedPostApproval(_) | A::SuggestedPostSuccess(_) | A::SuggestedPostRefund(_) => {
            Event::SuggestedPostChanged {
                id: MessageId(m.id),
                sender,
                change: Box::new(suggested_post::service(m)?),
                edited,
                outgoing: m.out,
            }
        }
        A::WebViewDataSentMe(value) => {
            let data = crate::mini_app::Data {
                data: value.data.clone(),
                button_text: value.text.clone(),
            };
            data.validate().ok()?;
            Event::MiniAppData {
                id: MessageId(m.id),
                sender,
                data,
                edited,
                outgoing: m.out,
            }
        }
        A::BotAllowed(value) => {
            let app = match &value.app {
                Some(tl::enums::BotApp::App(app)) => Some(app),
                _ => None,
            };
            let access = crate::mini_app::WriteAccess {
                from_request: Some(value.from_request),
                from_attachment_menu: Some(value.attach_menu),
                web_app_name: app.map(|app| app.short_name.clone()),
                native_app_id: app.map(|app| app.id),
                login_domain: value.domain.clone(),
            };
            access.validate().ok()?;
            Event::MiniAppWriteAccess {
                id: MessageId(m.id),
                sender,
                access,
                edited,
                outgoing: m.out,
            }
        }
        A::PaymentSentMe(_) | A::PaymentRefunded(_) => Event::Payment {
            id: MessageId(m.id),
            sender,
            payment: Box::new(payment::service(&m.action)?),
            edited,
            outgoing: m.out,
        },
        A::GeoProximityReached(value) => {
            let alert = crate::location::ProximityAlert {
                traveler: peer(&value.from_id),
                watcher: peer(&value.to_id),
                distance: value.distance.try_into().ok()?,
            };
            alert.validate().ok()?;
            Event::LocationProximity {
                id: MessageId(m.id),
                sender,
                alert,
                edited,
                outgoing: m.out,
            }
        }
        A::GameScore(_) => Event::GameScoreChanged {
            id: MessageId(m.id),
            sender,
            change: Box::new(game::service(m)?),
            edited,
            outgoing: m.out,
        },
        A::TodoCompletions(_) | A::TodoAppendTasks(_) => Event::ChecklistTasksChanged {
            id: MessageId(m.id),
            sender,
            change: Box::new(checklist::service(m)?),
            edited,
            outgoing: m.out,
        },
        A::PollAppendAnswer(_) | A::PollDeleteAnswer(_) => Event::PollOptionChanged {
            id: MessageId(m.id),
            sender,
            change: Box::new(polls::service(m)?),
            edited,
            outgoing: m.out,
        },
        A::RequestedPeer(request) => Event::KeyboardSelection {
            id: MessageId(m.id),
            request_id: request.button_id,
            edited,
            outgoing: m.out,
            peers: request
                .peers
                .iter()
                .map(|p| {
                    let id = match peer(p) {
                        Peer::User(id) => SharedPeerId::User(UserId(id)),
                        chat => SharedPeerId::NativeChat(chat),
                    };
                    SharedPeer::new(id)
                })
                .collect(),
        },
        A::RequestedPeerSentMe(request) => Event::KeyboardSelection {
            id: MessageId(m.id),
            request_id: request.button_id,
            edited,
            outgoing: m.out,
            peers: request
                .peers
                .iter()
                .map(|p| match p {
                    tl::enums::RequestedPeer::User(user) => SharedPeer {
                        first_name: user.first_name.clone(),
                        last_name: user.last_name.clone(),
                        username: user.username.clone(),
                        has_photo: user.photo.is_some(),
                        ..SharedPeer::new(SharedPeerId::User(UserId(user.user_id)))
                    },
                    tl::enums::RequestedPeer::Chat(chat) => SharedPeer {
                        title: chat.title.clone(),
                        has_photo: chat.photo.is_some(),
                        ..SharedPeer::new(SharedPeerId::NativeChat(Peer::Group(chat.chat_id)))
                    },
                    tl::enums::RequestedPeer::Channel(channel) => SharedPeer {
                        title: channel.title.clone(),
                        username: channel.username.clone(),
                        has_photo: channel.photo.is_some(),
                        ..SharedPeer::new(SharedPeerId::NativeChat(Peer::Channel(
                            channel.channel_id,
                        )))
                    },
                })
                .collect(),
        },
        A::ManagedBotCreated(bot) if bot.bot_id > 0 => Event::ManagedBotCreated {
            id: MessageId(m.id),
            bot: UserId(bot.bot_id),
            edited,
            outgoing: m.out,
        },
        _ => return None,
    };
    if let Event::KeyboardSelection { peers, .. } = &event
        && peers.iter().any(|p| match p.id {
            SharedPeerId::User(id) => id.0 <= 0,
            SharedPeerId::NativeChat(peer) => peer.bare_id() <= 0,
            SharedPeerId::BotApiChat(_) => true,
        })
    {
        return None;
    }
    let actor = match sender {
        Some(Peer::User(id)) => Some(UserId(id)),
        _ => None,
    };
    Some((
        Target::Chat {
            peer: destination,
            thread,
            business_connection,
            direct_topic: None,
            native_topic,
        },
        actor,
        event,
    ))
}

fn inline_location(geo: Option<&tl::enums::GeoPoint>) -> Option<crate::inline::Location> {
    let tl::enums::GeoPoint::Point(point) = geo? else {
        return None;
    };
    // The envelope validates concrete locations. An empty point is absence,
    // but malformed coordinates must not be silently treated as absent.
    Some(crate::inline::Location {
        latitude: point.lat,
        longitude: point.long,
        horizontal_accuracy: point.accuracy_radius.map(f64::from),
    })
}

pub fn decode_raw(raw: &RawUpdate) -> Result<tl::enums::Updates, TransportError> {
    if raw.format
        != (RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        })
    {
        return Err(TransportError::Unsupported(
            "raw update schema differs from this Grammers crate".into(),
        ));
    }
    io::decode_canonical(&raw.bytes).map_err(|error| match error {
        io::CanonicalDecodeError::Malformed => {
            TransportError::Invalid("invalid TL update payload".into())
        }
        io::CanonicalDecodeError::Noncanonical => {
            TransportError::Invalid("noncanonical or trailing TL update bytes".into())
        }
    })
}
