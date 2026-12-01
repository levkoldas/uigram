//! Lossless HTTP updates, adapter-specific IDs and common event normalization.
use bytes::Bytes;
use serde::Deserialize;
use serde_json::{Value, value::RawValue};
use thiserror::Error;
mod envelope;
pub use envelope::UpdateView;
mod forum;
mod forward;
mod invoice;
mod lifecycle;
mod markup;
pub(super) mod paid_media;
mod payment;
mod rich;
mod widget;

use super::{ApiError, Client};
use crate::{
    event::{
        Envelope, Event, EventId, Ownership, QueryId, RawFormat, RawUpdate, ReceivedCard,
        SharedPeer, SharedPeerId, ShippingAddress,
    },
    model::{
        BotId, Contact, MessageId, Peer, RemoteMessage, Scope, Target, UserId, Venue, VenueId,
    },
    receipt::{HttpObject, Protocol},
    store::StoreError,
};

pub const KNOWN_UPDATES: &[&str] = &[
    "message",
    "edited_message",
    "channel_post",
    "edited_channel_post",
    "business_connection",
    "business_message",
    "edited_business_message",
    "deleted_business_messages",
    "guest_message",
    "message_reaction",
    "message_reaction_count",
    "inline_query",
    "chosen_inline_result",
    "callback_query",
    "shipping_query",
    "pre_checkout_query",
    "poll",
    "poll_answer",
    "my_chat_member",
    "chat_member",
    "chat_join_request",
    "chat_boost",
    "removed_chat_boost",
    "purchased_paid_media",
    "managed_bot",
    "subscription",
    "stopped_message_generation",
    "widget_query",
    "shared_widget_query",
];

#[derive(Debug, Error)]
pub enum UpdateError {
    #[error(transparent)]
    Scope(crate::event::ScopeError),
    #[error(transparent)]
    Api(#[from] ApiError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("invalid Bot API update: {0}")]
    Invalid(String),
    #[error("webhook authentication failed")]
    Unauthorized,
    #[error("update exceeds configured size limit")]
    TooLarge,
    #[error("update ingestion cancelled")]
    Cancelled,
}

impl From<crate::event::ScopeError> for UpdateError {
    fn from(error: crate::event::ScopeError) -> Self {
        match error {
            crate::event::ScopeError::Store(error) => Self::Store(error),
            other => Self::Scope(other),
        }
    }
}

/// Convert a Bot API dialog ID and require the supplied chat type to agree.
pub fn peer_from_chat(id: i64, kind: &str) -> Result<Peer, UpdateError> {
    match (kind, Peer::from_bot_api_id(id)) {
        ("private", Some(peer @ Peer::User(_)))
        | ("group", Some(peer @ Peer::Group(_)))
        | ("supergroup" | "channel", Some(peer @ Peer::Channel(_))) => Ok(peer),
        _ => Err(invalid("invalid chat identity/type")),
    }
}

pub fn chat_id(peer: Peer) -> Result<i64, UpdateError> {
    peer.bot_api_id()
        .ok_or_else(|| invalid("invalid Bot API peer ID"))
}

pub fn encode_inline_id(id: &str) -> Result<String, UpdateError> {
    if !crate::receipt::valid_inline_id(id) {
        return Err(invalid("invalid inline ID"));
    }
    Ok(format!("{}{id}", Protocol::BotApi.inline_prefix()))
}
pub fn decode_inline_id(id: &str) -> Result<&str, UpdateError> {
    Protocol::BotApi
        .inline_id_payload(id)
        .ok_or_else(|| invalid("HTTP inline ID required; MTProto IDs cannot be substituted"))
}

/// Decode complete stored JSON using the SDK Update type, Value, or application
/// extensions. Use `&RawValue` or `UpdateView` to borrow from the stored bytes
/// rather than copying the JSON. `Value` preserves fields unknown to the SDK.
pub fn decode_raw<'a, T: Deserialize<'a>>(raw: &'a RawUpdate) -> Result<T, UpdateError> {
    if raw.format != RawFormat::BotApi {
        return Err(invalid("not a Bot API payload"));
    }
    let malformed = || invalid("raw update does not match the requested schema");
    let text = std::str::from_utf8(&raw.bytes).map_err(|_| malformed())?;
    serde_json::from_str(text).map_err(|_| malformed())
}

/// Read the acknowledgeable ID from a structurally valid update envelope.
pub fn update_id(raw: &[u8]) -> Result<i64, UpdateError> {
    UpdateView::parse(raw).map(|view| view.id())
}

pub(crate) mod administration;
mod business;
pub(super) mod checklist;
mod engagement;
mod game;
mod gift;
mod paid_message;
pub(super) mod payload;
pub(super) mod polls;
mod reply;
mod story;
mod suggested_post;
mod text;
mod wallet;

#[derive(Clone)]
pub struct Normalizer {
    fallback: Scope,
    viewport: String,
    ownership: Ownership,
    max_bytes: usize,
    policy: NormalizationPolicy,
}

/// Handling of a valid update envelope whose contents cannot be typed safely.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum NormalizationPolicy {
    /// Return the validation error without admitting or acknowledging the update.
    #[default]
    Strict,
    /// Preserve the original bytes as Unmapped in the configured fallback scope.
    /// No actor, message metadata or destination is inferred from rejected fields.
    PreserveRaw,
}

/// Borrow exact JSON only for evidence that needs it, with at most one
/// projection for the outer message and one for a retained reply.
#[derive(Default, Deserialize)]
struct MessageEvidence<'a> {
    #[serde(borrow)]
    reply_markup: Option<&'a RawValue>,
    #[serde(borrow)]
    rich_message: Option<&'a RawValue>,
    #[serde(borrow)]
    forward_origin: Option<&'a RawValue>,
    #[serde(borrow)]
    reply_to_message: Option<&'a RawValue>,
    #[serde(borrow)]
    external_reply: Option<&'a RawValue>,
    #[serde(borrow)]
    quote: Option<&'a RawValue>,
    has_protected_content: Option<bool>,
    is_automatic_forward: Option<bool>,
}

impl<'a> MessageEvidence<'a> {
    fn project(
        message: &Value,
        source: &'a RawValue,
        include_reply: bool,
    ) -> Result<Self, UpdateError> {
        let present = |key| message.get(key).is_some_and(|value| !value.is_null());
        if present("reply_markup")
            || present("rich_message")
            || present("forward_origin")
            || include_reply
                && (present("reply_to_message")
                    || present("external_reply")
                    || message
                        .get("quote")
                        .and_then(|quote| quote.get("rich_texts"))
                        .is_some_and(|value| !value.is_null()))
        {
            serde_json::from_str(source.get()).map_err(|_| invalid("invalid message evidence"))
        } else {
            Ok(Self {
                has_protected_content: optional_field(
                    message,
                    "has_protected_content",
                    "invalid message evidence",
                )?,
                is_automatic_forward: optional_field(
                    message,
                    "is_automatic_forward",
                    "invalid message evidence",
                )?,
                ..Self::default()
            })
        }
    }

    fn keyboard(
        &self,
        message: &Value,
    ) -> Result<Option<Box<crate::keyboard::received::Received>>, UpdateError> {
        markup::received(message, self.reply_markup)
    }

    fn rich(
        &self,
        bot: BotId,
    ) -> Result<Option<Box<crate::rich::received::Received>>, UpdateError> {
        self.rich_message
            .map(|raw| rich::received(bot, raw, self.has_protected_content))
            .transpose()
    }

    fn forward(
        &self,
        message: &Value,
    ) -> Result<Option<Box<crate::forwarding::received::Received>>, UpdateError> {
        forward::received(
            self.forward_origin
                .map(|raw| (&message["forward_origin"], raw)),
            self.is_automatic_forward,
        )
    }
}

impl Normalizer {
    /// Partition unmapped updates by the configured client identity without
    /// treating the fallback scope as evidence of a recipient or send authority.
    pub fn for_client(
        client: &Client,
        viewport: String,
        ownership: Ownership,
    ) -> Result<Self, UpdateError> {
        Self::new(
            Scope::private(client.bot(), UserId(client.bot().0)),
            viewport,
            ownership,
        )
    }

    pub fn new(
        fallback: Scope,
        viewport: String,
        ownership: Ownership,
    ) -> Result<Self, UpdateError> {
        fallback.validate().map_err(|e| invalid(&e.to_string()))?;
        if viewport.is_empty() || viewport.len() > 128 {
            return Err(invalid("invalid viewport"));
        }
        Ok(Self {
            fallback,
            viewport,
            ownership,
            max_bytes: 256 * 1024,
            policy: NormalizationPolicy::Strict,
        })
    }
    pub fn with_size_limit(mut self, bytes: usize) -> Result<Self, UpdateError> {
        if bytes == 0 {
            return Err(invalid("update bound must be positive"));
        }
        self.max_bytes = bytes;
        Ok(self)
    }
    pub fn bot(&self) -> BotId {
        self.fallback.bot
    }
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Applies equally to direct normalization, polling and webhook ingestion.
    /// Envelope/size errors, authentication, scope resolution and storage errors
    /// remain errors under both policies. Existing queued events are not changed.
    pub fn with_policy(mut self, policy: NormalizationPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub fn normalize(&self, bytes: Bytes, received_at_ms: u64) -> Result<Envelope, UpdateError> {
        if bytes.len() > self.max_bytes {
            return Err(UpdateError::TooLarge);
        }
        self.normalize_view(UpdateView::parse(&bytes)?, received_at_ms, || bytes.clone())
    }

    pub(super) fn normalize_view(
        &self,
        raw: UpdateView<'_>,
        received_at_ms: u64,
        raw_bytes: impl FnOnce() -> Bytes,
    ) -> Result<Envelope, UpdateError> {
        let id = raw.id;
        let make_raw = || {
            Some(RawUpdate {
                format: RawFormat::BotApi,
                bytes: raw_bytes(),
            })
        };
        let preserve = self.policy == NormalizationPolicy::PreserveRaw;
        let (name, raw) = match raw.field {
            Some((name, source)) if KNOWN_UPDATES.contains(&name.as_ref()) => {
                match self.normalize_typed(id, name.as_ref(), source, received_at_ms) {
                    Ok(mut envelope) => {
                        envelope.raw = make_raw();
                        match envelope.validate_scope() {
                            Ok(()) => return Ok(envelope),
                            Err(_) if preserve => (name, envelope.raw),
                            Err(error) => return Err(invalid(&error.to_string())),
                        }
                    }
                    Err(UpdateError::Invalid(_)) if preserve => (name, make_raw()),
                    Err(error) => return Err(error),
                }
            }
            Some((name, _)) => (name, make_raw()),
            None => ("empty".into(), make_raw()),
        };
        // Construction validated the fallback scope; unmapped payloads supply
        // no routing evidence of their own.
        Ok(Envelope {
            id: EventId(format!("botapi:{id}")),
            scope: self.fallback.clone(),
            actor: None,
            actor_language_code: None,
            received_at_ms,
            event: Event::Unmapped {
                name: name.into_owned(),
            },
            message_metadata: None,
            raw,
        })
    }

    fn normalize_typed(
        &self,
        id: i64,
        name: &str,
        source: &RawValue,
        received_at_ms: u64,
    ) -> Result<Envelope, UpdateError> {
        let (target, actor, event, actor_language_code, mut message_metadata) = if matches!(
            name,
            "message_reaction" | "message_reaction_count" | "chat_boost" | "removed_chat_boost"
        ) {
            // These narrow projections deliberately do not build a Value tree.
            // Even skipped fields must be unambiguous.
            payload::check_unique_fields(source.get())
                .map_err(|_| invalid("ambiguous or unrepresentable update fields"))?;
            let (target, actor, event) = engagement::update(name, source)?;
            (target, actor, event, None, None)
        } else {
            let value = payload::project_value(source.get())
                .map_err(|_| invalid("ambiguous or unrepresentable update fields"))?;
            let (target, actor, event) = self.typed(name, &value)?;
            let actor_language_code = if matches!(
                name,
                "message"
                    | "edited_message"
                    | "channel_post"
                    | "edited_channel_post"
                    | "business_message"
                    | "edited_business_message"
                    | "guest_message"
                    | "callback_query"
            ) {
                value
                    .get("from")
                    .filter(|from| {
                        from.get("id")
                            .and_then(Value::as_i64)
                            .is_some_and(|id| id > 0 && actor == Some(UserId(id)))
                    })
                    .and_then(|from| from.get("language_code"))
                    .and_then(Value::as_str)
                    .filter(|code| crate::event::valid_actor_language_code(code))
                    .map(str::to_owned)
            } else {
                None
            };
            let metadata = suggested_post::metadata(name, &value, source, self.bot())?;
            (target, actor, event, actor_language_code, metadata)
        };
        if crate::event::MessageMetadata::event_id(&event).is_none()
            && let Some(metadata) = message_metadata.as_ref().filter(|m| {
                m.reply.is_some() && m.suggested_post.is_none() && m.paid_post.is_none()
            })
        {
            metadata
                .validate()
                .map_err(|_| invalid("invalid received message metadata"))?;
            message_metadata = None;
        }
        let scope = crate::runtime::scope::normalized_scope(
            &event,
            target,
            actor,
            self.ownership,
            &self.fallback,
            &self.viewport,
        );
        Ok(Envelope {
            message_metadata,
            id: EventId(format!("botapi:{id}")),
            scope,
            actor,
            actor_language_code,
            received_at_ms,
            event,
            raw: None,
        })
    }

    fn typed(
        &self,
        name: &str,
        value: &Value,
    ) -> Result<(Option<Target>, Option<UserId>, Event), UpdateError> {
        match name {
            "widget_query" | "shared_widget_query" => widget::update(self.bot(), name, value),
            "my_chat_member" | "chat_member" | "chat_join_request" => {
                administration::update(name, value, self.bot())
            }
            "business_connection" => Ok((None, None, business::connection(value)?)),
            "managed_bot" => {
                let owner = required_user(value.get("user"))?;
                let bot = BotId(required_user(value.get("bot"))?.0);
                let update = crate::managed::Updated { owner, bot };
                update
                    .validate()
                    .map_err(|_| invalid("invalid managed-bot update"))?;
                if bot == self.bot()
                    || value["user"].get("is_bot").is_some_and(|v| v != false)
                    || value["bot"].get("is_bot").is_some_and(|v| v != true)
                {
                    return Err(invalid("invalid managed-bot update identities"));
                }
                Ok((None, None, Event::ManagedBotUpdated { update }))
            }
            // The subscriber is the subject of this server notification. Do not
            // invent an authenticated actor or a private-chat destination.
            "subscription" => Ok((None, None, payment::subscription(value)?)),
            "purchased_paid_media" => Ok((None, None, paid_media::purchase(value)?)),
            "deleted_business_messages" => {
                let (target, event) = business::deleted(value)?;
                Ok((Some(target), None, event))
            }
            "poll" => Ok((
                None,
                None,
                Event::PollChanged {
                    poll: Box::new(polls::poll(value, false)?),
                },
            )),
            "poll_answer" => {
                let vote = polls::vote(value)?;
                let actor = match vote.voter {
                    Peer::User(id) => Some(UserId(id)),
                    _ => None,
                };
                Ok((None, actor, Event::PollVote { vote }))
            }
            "message"
            | "edited_message"
            | "channel_post"
            | "edited_channel_post"
            | "business_message"
            | "edited_business_message" => {
                let payment_fields = invoice::Fields::parse(value)?;
                let target = non_guest_message_target(value)?;
                let ephemeral = ephemeral_identity(value)?;
                let edited = name.starts_with("edited_");
                if matches!(name, "business_message" | "edited_business_message")
                    && !matches!(
                        &target,
                        Target::Chat {
                            business_connection: Some(_),
                            ..
                        }
                    )
                {
                    return Err(invalid("business message has no connection ID"));
                }
                let sender = message_sender(value)?;
                let actor = match sender {
                    Some(Peer::User(id)) => Some(UserId(id)),
                    _ => None,
                };
                let sender_business_bot = user(value.get("sender_business_bot"))?;
                let business_outgoing = match &target {
                    Target::Chat {
                        peer,
                        business_connection: Some(_),
                        ..
                    } => {
                        // A private business chat is keyed by the account's
                        // contact. A user sender on the other side is the
                        // account itself, even without a bot sender field.
                        sender_business_bot.is_some()
                            || matches!((peer, actor), (Peer::User(contact), Some(UserId(sender))) if *contact != sender)
                    }
                    _ if sender_business_bot.is_some() => {
                        return Err(invalid("business bot sender has no connection ID"));
                    }
                    _ => false,
                };
                let outgoing = business_outgoing || actor == Some(UserId(self.bot().0));
                if let Some(event) =
                    paid_message::event(self.bot(), value, sender, edited, outgoing)?
                {
                    return Ok((Some(target), actor, event));
                }
                if let Some(event) = wallet::event(self.bot(), value, sender, edited, outgoing)? {
                    return Ok((Some(target), actor, event));
                }
                if let Some(event) = widget::event(value, sender, edited, outgoing, None)? {
                    return Ok((Some(target), actor, event));
                }
                if let Some(event) = gift::event(self.bot(), value, sender, edited, outgoing)? {
                    return Ok((Some(target), actor, event));
                }
                if let Some(event) = suggested_post::event(value, sender, edited, outgoing)? {
                    return Ok((Some(target), actor, event));
                }
                if let Some(event) = mini_app_event(value, sender, edited, outgoing)? {
                    return Ok((Some(target), actor, event));
                }
                if let Some(event) = checklist::event(value, sender, edited, outgoing)? {
                    return Ok((Some(target), actor, event));
                }
                if let Some(value_alert) = value
                    .get("proximity_alert_triggered")
                    .filter(|v| !v.is_null())
                {
                    let participant = |name: &str| -> Result<Peer, UpdateError> {
                        let id = value_alert[name]["id"]
                            .as_i64()
                            .filter(|id| *id > 0)
                            .ok_or_else(|| invalid("invalid proximity participant"))?;
                        Ok(Peer::User(id))
                    };
                    let alert = crate::location::ProximityAlert {
                        traveler: participant("traveler")?,
                        watcher: participant("watcher")?,
                        distance: value_alert["distance"]
                            .as_u64()
                            .and_then(|d| u32::try_from(d).ok())
                            .ok_or_else(|| invalid("invalid proximity distance"))?,
                    };
                    return Ok((
                        Some(target),
                        actor,
                        Event::LocationProximity {
                            id: message_id(value, "message_id")?,
                            sender,
                            alert,
                            edited,
                            outgoing,
                        },
                    ));
                }
                if let Some(event) = game::event(value, sender, edited, outgoing)? {
                    return Ok((Some(target), actor, event));
                }
                if let Some(story) = story::message(value)? {
                    return Ok((
                        Some(target),
                        actor,
                        Event::StoryMessage {
                            id: message_id(value, "message_id")?,
                            sender,
                            story: Box::new(story),
                            edited,
                            outgoing,
                            guest_query: None,
                        },
                    ));
                }
                if let Some(media) = paid_media::observed(value, self.bot())? {
                    let (caption, caption_entities) = paid_media::caption(value)?;
                    return Ok((
                        Some(target),
                        actor,
                        Event::PaidMediaMessage {
                            id: message_id(value, "message_id")?,
                            sender,
                            media: Box::new(media),
                            caption,
                            caption_entities: Some(Box::new(caption_entities)),
                            edited,
                            outgoing,
                            guest_query: None,
                        },
                    ));
                }
                if let invoice::Fields::Invoice(raw) = payment_fields {
                    return Ok((
                        Some(target),
                        actor,
                        Event::InvoiceMessage {
                            id: message_id(value, "message_id")?,
                            sender,
                            invoice: Box::new(invoice::message(raw)?),
                            edited,
                            outgoing,
                            guest_query: None,
                        },
                    ));
                }
                if let invoice::Fields::Payment { raw, successful } = payment_fields {
                    return Ok((
                        Some(target),
                        actor,
                        Event::Payment {
                            id: message_id(value, "message_id")?,
                            sender,
                            payment: Box::new(payment::service(raw, successful)?),
                            edited,
                            outgoing,
                        },
                    ));
                }
                if let Some((target, actor, event)) =
                    forum::service(value, &target, sender, edited, outgoing)?
                {
                    return Ok((Some(target), actor, event));
                }
                if let Some((actor, event)) =
                    lifecycle::service(value, &target, sender, edited, outgoing)?
                {
                    return Ok((Some(target), actor, event));
                }
                if let Some(change) = polls::option_change(value)? {
                    return Ok((
                        Some(target),
                        actor,
                        Event::PollOptionChanged {
                            id: message_id(value, "message_id")?,
                            sender,
                            change: Box::new(change),
                            edited,
                            outgoing,
                        },
                    ));
                }
                if let Some(value_poll) = value.get("poll").filter(|v| !v.is_null()) {
                    if ephemeral.is_some() {
                        return Err(invalid("ephemeral poll messages are not supported"));
                    }
                    let id = message_id(value, "message_id")?;
                    let mut poll = polls::poll(value_poll, true)?;
                    poll.origin = Some(crate::poll::Origin {
                        target: target.clone(),
                        message: id,
                    });
                    return Ok((
                        Some(target),
                        actor,
                        Event::PollMessage {
                            id,
                            sender,
                            poll: Box::new(poll),
                            edited,
                            outgoing,
                        },
                    ));
                }
                if let Some(card) = received_card(value)? {
                    let message = match ephemeral {
                        Some((id, receiver)) => RemoteMessage::Ephemeral { id, receiver },
                        None => RemoteMessage::Chat(message_id(value, "message_id")?),
                    };
                    return Ok((
                        Some(target),
                        actor,
                        Event::CardMessage {
                            message,
                            sender,
                            card,
                            edited,
                            outgoing,
                            guest_query: None,
                        },
                    ));
                }
                if let Some((id, receiver)) = ephemeral {
                    let (text, entities) = text::message_text(value)?.into_parts();
                    return Ok((
                        Some(target),
                        actor,
                        Event::EphemeralMessage {
                            id,
                            receiver,
                            sender,
                            text,
                            entities: Some(Box::new(entities)),
                            edited,
                            outgoing,
                        },
                    ));
                }
                if let Some(event) = keyboard_event(value, edited, outgoing)? {
                    return Ok((Some(target), actor, event));
                }
                let (text, entities) = text::message_text(value)?.into_parts();
                let event = Event::Message {
                    id: message_id(value, "message_id")?,
                    sender,
                    text,
                    entities: Some(Box::new(entities)),
                    edited,
                    outgoing,
                };
                Ok((Some(target), actor, event))
            }
            "guest_message" => {
                let payment_fields = invoice::Fields::parse(value)?;
                if paid_message::present(value) {
                    return Err(invalid(
                        "guest queries cannot contain paid-message services",
                    ));
                }
                let sender = message_sender(value)?;
                // Caller attribution belongs to a guest bot's posted reply.
                // The incoming query's actor is its triggering sender; a chat
                // sender must not inherit the compatibility fake `from` user.
                let actor = match sender {
                    Some(Peer::User(id)) => Some(UserId(id)),
                    _ => None,
                };
                let id = string(value, "guest_query_id")?;
                let query_id = QueryId::BotApi(id);
                let Target::Chat {
                    peer,
                    thread,
                    business_connection: None,
                    direct_topic: None,
                    native_topic: None,
                } = message_target(value)?
                else {
                    return Err(invalid(
                        "guest queries cannot use business or direct-message routing",
                    ));
                };
                if ["ephemeral_message_id", "receiver_user"]
                    .iter()
                    .any(|field| value.get(*field).is_some_and(|v| !v.is_null()))
                {
                    return Err(invalid("guest queries cannot use ephemeral routing"));
                }
                let target = Target::guest(peer, thread, &query_id)
                    .map_err(|_| invalid("invalid guest query context"))?;
                if let Some(event) =
                    widget::event(value, sender, false, false, Some(query_id.clone()))?
                {
                    return Ok((Some(target), actor, event));
                }
                if let Some(story) = story::message(value)? {
                    return Ok((
                        Some(target),
                        actor,
                        Event::StoryMessage {
                            id: message_id(value, "message_id")?,
                            sender,
                            story: Box::new(story),
                            edited: false,
                            outgoing: false,
                            guest_query: Some(query_id),
                        },
                    ));
                }
                if let Some(media) = paid_media::observed(value, self.bot())? {
                    let (caption, caption_entities) = paid_media::caption(value)?;
                    return Ok((
                        Some(target),
                        actor,
                        Event::PaidMediaMessage {
                            id: message_id(value, "message_id")?,
                            sender,
                            media: Box::new(media),
                            caption,
                            caption_entities: Some(Box::new(caption_entities)),
                            edited: false,
                            outgoing: false,
                            guest_query: Some(query_id),
                        },
                    ));
                }
                if let invoice::Fields::Invoice(raw) = payment_fields {
                    return Ok((
                        Some(target),
                        actor,
                        Event::InvoiceMessage {
                            id: message_id(value, "message_id")?,
                            sender,
                            invoice: Box::new(invoice::message(raw)?),
                            edited: false,
                            outgoing: false,
                            guest_query: Some(query_id),
                        },
                    ));
                }
                if let Some(card) = received_card(value)? {
                    return Ok((
                        Some(target),
                        actor,
                        Event::CardMessage {
                            message: RemoteMessage::Chat(message_id(value, "message_id")?),
                            sender,
                            card,
                            edited: false,
                            outgoing: false,
                            guest_query: Some(query_id),
                        },
                    ));
                }
                let (text, entities) = text::message_text(value)?.into_parts();
                Ok((
                    Some(target),
                    actor,
                    Event::Guest {
                        query_id,
                        message_id: message_id(value, "message_id")?,
                        sender,
                        text,
                        entities: Some(Box::new(entities)),
                    },
                ))
            }
            "stopped_message_generation" => {
                let target = non_guest_message_target(value)?;
                // The only user who can stop a draft in this private route
                // is the chat recipient. A delegated chat is a different route.
                let Target::Chat {
                    peer: Peer::User(id),
                    business_connection: None,
                    ..
                } = &target
                else {
                    return Err(invalid("stopped draft requires an ordinary private chat"));
                };
                let actor = UserId(*id);
                let draft_id = value
                    .get("draft_id")
                    // The official server currently serializes this int64 as a
                    // decimal string, while the API documentation says Integer.
                    .and_then(|id| {
                        id.as_i64()
                            .or_else(|| id.as_str().filter(|s| s.len() <= 20)?.parse::<i64>().ok())
                    })
                    .filter(|id| *id != 0)
                    .ok_or_else(|| invalid("invalid stopped draft ID"))?;
                Ok((
                    Some(target),
                    Some(actor),
                    Event::GenerationStopped { draft_id },
                ))
            }
            "callback_query" => {
                let actor = required_user(value.get("from"))?;
                let present = |field| value.get(field).filter(|field| !field.is_null());
                let (target, message) = match (present("message"), present("inline_message_id")) {
                    (Some(message), None) => {
                        let target = non_guest_message_target(message)?;
                        let message = remote_message(message)?;
                        if matches!(message, RemoteMessage::Ephemeral { receiver, .. } if receiver != actor)
                        {
                            return Err(invalid("ephemeral callback receiver differs from actor"));
                        }
                        (target, message)
                    }
                    (None, Some(Value::String(inline))) => {
                        let id = encode_inline_id(inline)?;
                        (Target::Inline { id: id.clone() }, RemoteMessage::Inline(id))
                    }
                    (None, Some(_)) => return Err(invalid("invalid inline ID")),
                    (None, None) => return Err(invalid("callback has no destination")),
                    (Some(_), Some(_)) => {
                        return Err(invalid("callback has conflicting destinations"));
                    }
                };
                let query_id = query_id(value)?;
                let (data, game) = match (present("data"), present("game_short_name")) {
                    (Some(Value::String(data)), None) => {
                        (Bytes::copy_from_slice(data.as_bytes()), None)
                    }
                    (None, Some(Value::String(game))) => (Bytes::new(), Some(game.clone())),
                    _ => return Err(invalid("callback requires exactly one data or game string")),
                };
                Ok((
                    Some(target),
                    Some(actor),
                    Event::Callback {
                        query_id,
                        message: Some(message),
                        data,
                        game,
                    },
                ))
            }
            "inline_query" => {
                let actor = required_user(value.get("from"))?;
                let query = str_field(value, "query")?;
                let offset = str_field(value, "offset")?;
                if !crate::inline::valid_query_fields(query, offset) {
                    return Err(invalid("invalid inline query text or offset"));
                }
                Ok((
                    Some(private(actor)),
                    Some(actor),
                    Event::InlineQuery {
                        query_id: query_id(value)?,
                        query: query.to_owned(),
                        offset: offset.to_owned(),
                        chat_type: optional_string(value, "chat_type")?.map(|kind| {
                            use crate::inline::ChatType as C;
                            match kind.as_str() {
                                "sender" => C::Sender,
                                "private" => C::Private,
                                "group" => C::Group,
                                "supergroup" => C::Supergroup,
                                "channel" => C::Channel,
                                _ => C::Unknown(kind),
                            }
                        }),
                        location: inline_location(value)?,
                    },
                ))
            }
            "chosen_inline_result" => {
                let actor = required_user(value.get("from"))?;
                let id = value
                    .get("inline_message_id")
                    .map(|v| {
                        encode_inline_id(v.as_str().ok_or_else(|| invalid("invalid inline ID"))?)
                    })
                    .transpose()?;
                Ok((
                    Some(
                        id.as_ref()
                            .map_or_else(|| private(actor), |id| Target::Inline { id: id.clone() }),
                    ),
                    Some(actor),
                    Event::ChosenInline {
                        result_id: string(value, "result_id")?,
                        query: string(value, "query")?,
                        message: id.map(RemoteMessage::Inline),
                        location: inline_location(value)?,
                    },
                ))
            }
            "shipping_query" => {
                let actor = required_user(value.get("from"))?;
                let HttpObject(address) = HttpObject::<ShippingAddress>::deserialize(
                    value
                        .get("shipping_address")
                        .ok_or_else(|| invalid("missing shipping address"))?,
                )
                .map_err(|_| invalid("invalid shipping address"))?;
                crate::payment::address(&address).map_err(|e| invalid(&e.to_string()))?;
                let payload = str_field(value, "invoice_payload")?.as_bytes();
                crate::payment::payload(payload).map_err(|e| invalid(&e.to_string()))?;
                Ok((
                    Some(private(actor)),
                    Some(actor),
                    Event::Shipping {
                        query_id: query_id(value)?,
                        payload: Bytes::copy_from_slice(payload),
                        address,
                    },
                ))
            }
            "pre_checkout_query" => {
                let actor = required_user(value.get("from"))?;
                let currency = string(value, "currency")?;
                let total_amount = value["total_amount"]
                    .as_i64()
                    .ok_or_else(|| invalid("invalid checkout amount"))?;
                crate::payment::money(&currency, total_amount)
                    .map_err(|e| invalid(&e.to_string()))?;
                let payload = string(value, "invoice_payload")?;
                crate::payment::payload(payload.as_bytes()).map_err(|e| invalid(&e.to_string()))?;
                let shipping_option_id = optional_string(value, "shipping_option_id")?;
                if shipping_option_id.as_ref().is_some_and(|v| v.len() > 4096) {
                    return Err(invalid("shipping option exceeds resource bound"));
                }
                Ok((
                    Some(private(actor)),
                    Some(actor),
                    Event::Checkout {
                        query_id: query_id(value)?,
                        payload: payload.into(),
                        currency,
                        total_amount,
                        shipping_option_id,
                        order_info: payment::order_info(value)?,
                    },
                ))
            }
            _ => Err(invalid("unsupported typed update")),
        }
    }
}

fn private(user: UserId) -> Target {
    Target::Chat {
        peer: Peer::User(user.0),
        thread: None,
        business_connection: None,
        direct_topic: None,
        native_topic: None,
    }
}
fn chat(value: &Value) -> Result<Peer, UpdateError> {
    peer_from_chat(
        value
            .get("id")
            .and_then(Value::as_i64)
            .ok_or_else(|| invalid("invalid chat ID"))?,
        value
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("missing chat type"))?,
    )
}
fn keyboard_event(
    value: &Value,
    edited: bool,
    outgoing: bool,
) -> Result<Option<Event>, UpdateError> {
    let fields = ["users_shared", "chat_shared", "managed_bot_created"];
    let mut present = fields.into_iter().filter_map(|field| {
        value
            .get(field)
            .filter(|v| !v.is_null())
            .map(|service| (field, service))
    });
    let Some((field, service)) = present.next() else {
        return Ok(None);
    };
    if present.next().is_some() {
        return Err(invalid("conflicting keyboard service messages"));
    }
    let id = message_id(value, "message_id")?;
    if field == "managed_bot_created" {
        return Ok(Some(Event::ManagedBotCreated {
            id,
            bot: required_user(service.get("bot"))?,
            edited,
            outgoing,
        }));
    }
    let request_id = service
        .get("request_id")
        .and_then(Value::as_i64)
        .and_then(|id| i32::try_from(id).ok())
        .ok_or_else(|| invalid("invalid keyboard request ID"))?;
    let peers = if field == "users_shared" {
        let users = service
            .get("users")
            .and_then(Value::as_array)
            .ok_or_else(|| invalid("missing shared users"))?;
        users
            .iter()
            .map(|user| {
                let id = user
                    .get("user_id")
                    .and_then(Value::as_i64)
                    .filter(|id| *id > 0)
                    .ok_or_else(|| invalid("invalid shared user ID"))?;
                Ok(SharedPeer {
                    first_name: optional_string(user, "first_name")?,
                    last_name: optional_string(user, "last_name")?,
                    username: optional_string(user, "username")?,
                    has_photo: user.get("photo").is_some_and(|v| !v.is_null()),
                    ..SharedPeer::new(SharedPeerId::User(UserId(id)))
                })
            })
            .collect::<Result<Vec<_>, UpdateError>>()?
    } else {
        let id = service
            .get("chat_id")
            .and_then(Value::as_i64)
            .filter(|id| *id < 0 && *id != i64::MIN)
            .ok_or_else(|| invalid("invalid shared chat ID"))?;
        vec![SharedPeer {
            title: optional_string(service, "title")?,
            username: optional_string(service, "username")?,
            has_photo: service.get("photo").is_some_and(|v| !v.is_null()),
            ..SharedPeer::new(SharedPeerId::BotApiChat(id))
        }]
    };
    Ok(Some(Event::KeyboardSelection {
        id,
        request_id,
        peers,
        edited,
        outgoing,
    }))
}

fn optional_string(value: &Value, field: &str) -> Result<Option<String>, UpdateError> {
    match value.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        _ => Err(invalid("invalid shared peer metadata")),
    }
}

fn non_guest_message_target(value: &Value) -> Result<Target, UpdateError> {
    if value
        .get("guest_query_id")
        .is_some_and(|id| !id.is_null() && id.as_str() != Some(""))
    {
        return Err(invalid("guest message requires a guest query route"));
    }
    message_target(value)
}

fn message_target(value: &Value) -> Result<Target, UpdateError> {
    let chat_value = value.get("chat").ok_or_else(|| invalid("missing chat"))?;
    let peer = chat(chat_value)?;
    let direct_topic = value
        .get("direct_messages_topic")
        .map(|topic| {
            topic
                .get("topic_id")
                .and_then(Value::as_i64)
                .filter(|id| *id > 0)
                .ok_or_else(|| invalid("invalid direct-messages topic ID"))
        })
        .transpose()?;
    if chat_value
        .get("is_direct_messages")
        .is_some_and(|flag| flag.as_bool() != Some(direct_topic.is_some()))
    {
        return Err(invalid("message lacks a consistent direct-messages route"));
    }
    let business_connection = value
        .get("business_connection_id")
        .map(|_| {
            let id = str_field(value, "business_connection_id")?;
            crate::business::Id::validate_value(id).map_err(|e| invalid(&e.to_string()))?;
            Ok::<_, UpdateError>(id.to_owned())
        })
        .transpose()?;
    Ok(Target::Chat {
        peer,
        thread: value
            .get("message_thread_id")
            .map(|_| message_id(value, "message_thread_id"))
            .transpose()?,
        business_connection,
        direct_topic,
        native_topic: None,
    })
}
fn ephemeral_identity(value: &Value) -> Result<Option<(MessageId, UserId)>, UpdateError> {
    if value.get("ephemeral_message_id").is_some() {
        if value.get("message_id").and_then(Value::as_i64) != Some(0) {
            return Err(invalid(
                "ephemeral message requires a zero ordinary message ID",
            ));
        }
        Ok(Some((
            message_id(value, "ephemeral_message_id")?,
            required_user(value.get("receiver_user"))?,
        )))
    } else if value.get("receiver_user").is_some_and(|v| !v.is_null()) {
        Err(invalid(
            "ephemeral receiver requires an ephemeral message ID",
        ))
    } else {
        Ok(None)
    }
}
fn remote_message(value: &Value) -> Result<RemoteMessage, UpdateError> {
    match ephemeral_identity(value)? {
        Some((id, receiver)) => Ok(RemoteMessage::Ephemeral { id, receiver }),
        None => Ok(RemoteMessage::Chat(message_id(value, "message_id")?)),
    }
}
fn message_id(value: &Value, key: &str) -> Result<MessageId, UpdateError> {
    value
        .get(key)
        .and_then(Value::as_i64)
        .and_then(|n| i32::try_from(n).ok())
        .filter(|n| *n > 0)
        .map(MessageId)
        .ok_or_else(|| invalid("invalid message/thread ID"))
}
fn message_sender(message: &Value) -> Result<Option<Peer>, UpdateError> {
    if let Some(sender) = message.get("sender_chat").filter(|value| !value.is_null()) {
        // Telegram can supply a fake compatibility `from` user alongside a chat sender.
        return match chat(sender)? {
            peer @ (Peer::Group(_) | Peer::Channel(_)) => Ok(Some(peer)),
            Peer::User(_) => Err(invalid("sender_chat must be a group or channel")),
        };
    }
    Ok(user(message.get("from").filter(|value| !value.is_null()))?.map(|user| Peer::User(user.0)))
}

fn user(value: Option<&Value>) -> Result<Option<UserId>, UpdateError> {
    value
        .map(|v| {
            v.get("id")
                .and_then(Value::as_i64)
                .filter(|n| *n > 0)
                .map(UserId)
                .ok_or_else(|| invalid("invalid actor ID"))
        })
        .transpose()
}
fn required_user(value: Option<&Value>) -> Result<UserId, UpdateError> {
    user(value)?.ok_or_else(|| invalid("missing actor"))
}
fn str_field<'a>(value: &'a Value, key: &str) -> Result<&'a str, UpdateError> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("missing string field"))
}
fn string(value: &Value, key: &str) -> Result<String, UpdateError> {
    str_field(value, key).map(str::to_owned)
}
fn optional_field<'a, T: Deserialize<'a>>(
    value: &'a Value,
    key: &str,
    error: &str,
) -> Result<Option<T>, UpdateError> {
    value
        .get(key)
        .filter(|v| !v.is_null())
        .map(|v| T::deserialize(v).map_err(|_| invalid(error)))
        .transpose()
}
fn optional_array<'a>(
    value: &'a Value,
    key: &str,
    error: &str,
) -> Result<Option<&'a [Value]>, UpdateError> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(values)) => Ok(Some(values)),
        _ => Err(invalid(error)),
    }
}
fn query_id(value: &Value) -> Result<QueryId, UpdateError> {
    let id = str_field(value, "id")?;
    if !QueryId::valid_http(id) {
        return Err(invalid("invalid query ID"));
    }
    Ok(QueryId::BotApi(id.to_owned()))
}
fn received_card(value: &Value) -> Result<Option<ReceivedCard>, UpdateError> {
    let contact = value.get("contact").filter(|v| !v.is_null());
    let venue = value.get("venue").filter(|v| !v.is_null());
    let location = value.get("location").filter(|v| !v.is_null());
    if contact.is_some() && (venue.is_some() || location.is_some()) {
        return Err(invalid(
            "message contains conflicting contact, venue or location content",
        ));
    }
    if let Some(value) = contact {
        let HttpObject(contact) = HttpObject::<Contact>::deserialize(value)
            .map_err(|_| invalid("invalid contact fields"))?;
        let user = value
            .get("user_id")
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_i64()
                    .filter(|id| *id > 0)
                    .map(UserId)
                    .ok_or_else(|| invalid("invalid contact user ID"))
            })
            .transpose()?;
        return Ok(Some(ReceivedCard::Contact { contact, user }));
    }
    if let Some(value) = venue {
        let point = value
            .get("location")
            .ok_or_else(|| invalid("missing venue location"))?;
        let (latitude, longitude) = venue_coordinates(point)?;
        // Telegram includes a top-level location for backward compatibility.
        if let Some(location) = location
            && venue_coordinates(location)? != (latitude, longitude)
        {
            return Err(invalid("venue and location coordinates differ"));
        }
        #[derive(Deserialize)]
        struct WireVenue {
            title: String,
            address: String,
            foursquare_id: Option<String>,
            foursquare_type: Option<String>,
            google_place_id: Option<String>,
            google_place_type: Option<String>,
        }
        let value = WireVenue::deserialize(value).map_err(|_| invalid("invalid venue fields"))?;
        if value.foursquare_id.is_none() && value.foursquare_type.is_some()
            || value.google_place_id.is_none() && value.google_place_type.is_some()
        {
            return Err(invalid("venue category has no provider ID"));
        }
        return Ok(Some(ReceivedCard::Venue {
            venue: Venue {
                latitude,
                longitude,
                title: value.title,
                address: value.address,
                foursquare: value.foursquare_id.map(|id| VenueId {
                    id,
                    kind: value.foursquare_type,
                }),
                google_place: value.google_place_id.map(|id| VenueId {
                    id,
                    kind: value.google_place_type,
                }),
            },
            native_provider: None,
        }));
    }
    if let Some(value) = location {
        return Ok(Some(ReceivedCard::Location(
            super::location::received(value).map_err(|_| invalid("invalid received location"))?,
        )));
    }
    Ok(None)
}

fn venue_coordinates(value: &Value) -> Result<(f64, f64), UpdateError> {
    let point = super::location::received(value).map_err(|_| invalid("invalid venue location"))?;
    if point.live_period.is_some()
        || point.heading.is_some()
        || point.proximity_alert_radius.is_some()
    {
        return Err(invalid("venue location cannot be live"));
    }
    Ok((point.latitude, point.longitude))
}

fn inline_location(value: &Value) -> Result<Option<crate::inline::Location>, UpdateError> {
    value
        .get("location")
        .map(|value| {
            let HttpObject(location) = HttpObject::<crate::inline::Location>::deserialize(value)
                .map_err(|_| invalid("invalid inline location"))?;
            location
                .validate()
                .map_err(|_| invalid("invalid inline location"))?;
            Ok(location)
        })
        .transpose()
}

fn invalid(message: &str) -> UpdateError {
    UpdateError::Invalid(message.into())
}

fn mini_app_event(
    value: &Value,
    sender: Option<Peer>,
    edited: bool,
    outgoing: bool,
) -> Result<Option<Event>, UpdateError> {
    let data = value.get("web_app_data").filter(|v| !v.is_null());
    let access = value.get("write_access_allowed").filter(|v| !v.is_null());
    let domain = value.get("connected_website").filter(|v| !v.is_null());
    if [data.is_some(), access.is_some(), domain.is_some()]
        .into_iter()
        .filter(|v| *v)
        .count()
        > 1
    {
        return Err(invalid("conflicting Mini App service messages"));
    }
    if let Some(data) = data {
        let HttpObject(data) = HttpObject::<crate::mini_app::Data>::deserialize(data)
            .map_err(|_| invalid("invalid Mini App data"))?;
        data.validate()
            .map_err(|_| invalid("oversized Mini App data"))?;
        return Ok(Some(Event::MiniAppData {
            id: message_id(value, "message_id")?,
            sender,
            data,
            edited,
            outgoing,
        }));
    }
    if let Some(access) = access {
        if !access.is_object() {
            return Err(invalid("invalid Mini App write-access event"));
        }
        let flag = |key| {
            access
                .get(key)
                .filter(|v| !v.is_null())
                .map(|v| {
                    v.as_bool()
                        .ok_or_else(|| invalid("invalid Mini App permission flag"))
                })
                .transpose()
        };
        let access = crate::mini_app::WriteAccess {
            from_request: flag("from_request")?,
            from_attachment_menu: flag("from_attachment_menu")?,
            web_app_name: optional_string(access, "web_app_name")?,
            native_app_id: None,
            login_domain: None,
        };
        access
            .validate()
            .map_err(|_| invalid("oversized Mini App write-access metadata"))?;
        return Ok(Some(Event::MiniAppWriteAccess {
            id: message_id(value, "message_id")?,
            sender,
            access,
            edited,
            outgoing,
        }));
    }
    if let Some(domain) = domain {
        let access = crate::mini_app::WriteAccess {
            from_request: None,
            from_attachment_menu: None,
            web_app_name: None,
            native_app_id: None,
            login_domain: Some(
                domain
                    .as_str()
                    .ok_or_else(|| invalid("invalid connected website"))?
                    .into(),
            ),
        };
        access
            .validate()
            .map_err(|_| invalid("oversized connected website"))?;
        return Ok(Some(Event::MiniAppWriteAccess {
            id: message_id(value, "message_id")?,
            sender,
            access,
            edited,
            outgoing,
        }));
    }
    Ok(None)
}
