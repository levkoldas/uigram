//! Durable ephemeral replies to callback queries, without an explicit destination.
use crate::{
    event::{Envelope, Event, QueryId, RawFormat},
    model::*,
    operation,
    receipt::{MediaReceipt, Protocol, reusable_kind},
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};

mod http;

#[cfg(feature = "bot-api")]
pub(crate) use http::response as http_response;

pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub const MAX_MEDIA_BYTES: usize = 512 * 1024;
pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;
pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("callback reply lacks a matching ephemeral message".into())
}

pub(crate) fn supported_content(content: &Content) -> bool {
    matches!(
        content,
        Content::Text { .. }
            | Content::Rich(_)
            | Content::Media { .. }
            | Content::Location { .. }
            | Content::Geo(_)
            | Content::Contact(_)
            | Content::Venue(_)
    )
}

/// Original callback evidence. The scope is context for validation, never the
/// destination sent on the wire. Authorization remains the application's job.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub scope: Scope,
    pub id: QueryId,
    pub actor: UserId,
    pub message: RemoteMessage,
}
impl Query {
    pub fn from_envelope(envelope: &Envelope) -> Result<Self, TransportError> {
        envelope
            .validate_scope()
            .map_err(|_| invalid("invalid callback envelope"))?;
        let Event::Callback {
            query_id,
            message: Some(message),
            ..
        } = &envelope.event
        else {
            return Err(invalid(
                "callback reply requires a callback with a source message",
            ));
        };
        let query = Self {
            scope: envelope.scope.clone(),
            id: query_id.clone(),
            actor: envelope
                .actor
                .ok_or_else(|| invalid("callback actor is missing"))?,
            message: message.clone(),
        };
        query.validate()?;
        if envelope.raw.as_ref().is_some_and(|raw| {
            !matches!(
                (query.protocol(), &raw.format),
                (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                    | (Protocol::BotApi, RawFormat::BotApi)
            )
        }) {
            return Err(invalid("callback raw protocol mismatch"));
        }
        Ok(query)
    }
    pub fn protocol(&self) -> Protocol {
        match self.id {
            QueryId::Mtproto(_) => Protocol::Native,
            QueryId::BotApi(_) => Protocol::BotApi,
        }
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        self.scope
            .validate()
            .map_err(|_| invalid("invalid callback scope"))?;
        if self.actor.0 <= 0 || self.scope.owner.is_some_and(|owner| owner != self.actor) {
            return Err(invalid("callback actor differs from scope owner"));
        }
        if !self.id.is_valid() {
            return Err(invalid("invalid callback query identity"));
        }
        let valid = match (&self.scope.target, &self.message) {
            (
                Target::Chat {
                    business_connection: None,
                    direct_topic: None,
                    native_topic: None,
                    ..
                },
                RemoteMessage::Chat(id),
            ) => id.0 > 0,
            (
                Target::Chat {
                    business_connection: None,
                    direct_topic: None,
                    native_topic: None,
                    ..
                },
                RemoteMessage::Ephemeral { id, receiver },
            ) => id.0 > 0 && *receiver == self.actor,
            (Target::Inline { id }, RemoteMessage::Inline(actual)) => {
                id == actual && self.protocol().inline_id_payload(id).is_some()
            }
            (Target::Callback { .. }, RemoteMessage::Ephemeral { id, receiver }) => {
                id.0 > 0
                    && *receiver == self.actor
                    && self
                        .id
                        .as_mtproto()
                        .is_some_and(|query| self.scope.target.matches_peerless_callback(query))
            }
            _ => false,
        };
        if !valid {
            return Err(invalid(
                "callback source is mismatched, business-delegated or a direct-message topic",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: OperationId,
    pub query: Query,
    pub message: Message,
    /// Show the reply in place of an ordinary source message. Must be false
    /// for an ephemeral source; edit that message to change it in place.
    pub replace_callback_message: bool,
}
impl Command {
    /// Check before journaling; local paths must first become immutable assets.
    pub fn validate_durable(&self) -> Result<(), TransportError> {
        operation::Command::validate(self, self.query.scope.bot, self.query.protocol())
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.query.validate()?;
        if self.id.0.is_nil() || self.query.scope.bot != bot || self.query.protocol() != protocol {
            return Err(invalid("callback reply identity mismatch"));
        }
        if self.replace_callback_message
            && matches!(self.query.message, RemoteMessage::Ephemeral { .. })
        {
            return Err(invalid(
                "ephemeral callback sources must be edited, not replaced by a reply",
            ));
        }
        self.message
            .validate_send()
            .map_err(|e| invalid(&e.to_string()))?;
        let options = &self.message.options;
        let supported = SendOptions {
            protect_content: options.protect_content,
            ..SendOptions::default()
        };
        if *options != supported {
            return Err(invalid(
                "callback replies support only content protection among sending options",
            ));
        }
        if !self.message.keyboard.is_inline() || crate::location::is_live(&self.message.content) {
            return Err(invalid(
                "callback replies require inline keyboards and non-live content",
            ));
        }
        if !supported_content(&self.message.content) {
            return Err(invalid("unsupported callback reply content"));
        }
        self.message
            .validate_callback_context(&self.query.scope)
            .map_err(|e| invalid(&e.to_string()))
    }

    #[cfg(any(feature = "bot-api", feature = "telegram"))]
    pub(crate) fn validate_dispatch_dates(&self) -> Result<(), TransportError> {
        self.validate_dates_at(crate::text::unix_now())
    }

    fn validate_dates_at(&self, now: u64) -> Result<(), TransportError> {
        self.message
            .content
            .validate_dates_at(now)
            .map_err(|e| invalid(&e.to_string()))
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "callback-reply:";
    const VIEWPORT: &'static str = "callback-reply";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + MAX_MEDIA_BYTES + 32768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.query.scope.bot
    }
    fn protocol(&self) -> Protocol {
        self.query.protocol()
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)?;
        crate::transport::reject_local_files(self.message.content.media_items())
    }
    fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.validate_durable()?;
        self.validate_dates_at(now)
    }
}

pub(crate) struct Delivery {
    pub(crate) destination: Target,
    pub(crate) remote: RemoteMessage,
}

impl Delivery {
    pub(crate) fn new(
        peer: Peer,
        thread: Option<MessageId>,
        id: MessageId,
        receiver: UserId,
    ) -> Result<Self, TransportError> {
        if peer.bare_id() <= 0 || thread.is_some_and(|id| id.0 <= 0) || id.0 <= 0 {
            return Err(uncertain());
        }
        Ok(Self {
            destination: Target::Chat {
                peer,
                thread,
                business_connection: None,
                direct_topic: None,
                native_topic: None,
            },
            remote: RemoteMessage::Ephemeral { id, receiver },
        })
    }
}

/// The returned delivery address is independent of the callback's source. It
/// may be Telegram's service chat; it grants no permission for ordinary sends.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub command: Command,
    pub destination: Target,
    pub remote: RemoteMessage,
    pub media: Vec<MediaReceipt>,
    pub raw: RawResponse,
}
impl Outcome {
    #[cfg(any(feature = "telegram", feature = "bot-api"))]
    pub(crate) fn bound_media(&mut self) {
        if !self.media.is_empty() && crate::codec::check_size(&self.media, MAX_MEDIA_BYTES).is_err()
        {
            self.media.clear();
        }
    }

    /// Verify the returned recipient, message ID and delivery address against
    /// the retained result. This does not require the original callback window.
    pub fn validate(&self) -> Result<(), TransportError> {
        let query = &self.command.query;
        self.command
            .validate(query.scope.bot, query.protocol())
            .map_err(|_| uncertain())?;
        self.validate_evidence()
    }

    /// Validate the receipt against a command the caller has already validated.
    pub(crate) fn validate_evidence(&self) -> Result<(), TransportError> {
        let query = &self.command.query;
        let delivery = match (query.protocol(), &self.raw.format) {
            (Protocol::BotApi, RawFormat::BotApi) => http::response(query, &self.raw.bytes)?.0,
            #[cfg(feature = "telegram")]
            (Protocol::Native, RawFormat::Mtproto { layer })
                if *layer == crate::telegram::LAYER as u32
                    && self.raw.bytes.len() <= MAX_RESPONSE_BYTES =>
            {
                crate::telegram::callback_reply::response_delivery(query, &self.raw.bytes)?
            }
            _ => return Err(uncertain()),
        };
        if delivery.destination != self.destination || delivery.remote != self.remote {
            return Err(uncertain());
        }
        self.validate_media()
    }

    pub(crate) fn validate_media(&self) -> Result<(), TransportError> {
        let query = &self.command.query;
        let protocol = query.protocol();
        if self.media.len() > 100 {
            return Err(uncertain());
        }
        let mut slots = std::collections::BTreeSet::new();
        for item in &self.media {
            let media = match (&self.command.message.content, &item.slot.attachment) {
                (Content::Media { media, .. }, None) => Some(media),
                (Content::Rich(content), Some(name))
                    if protocol == Protocol::BotApi
                        || (!item.slot.video && item.slot.part.is_main()) =>
                {
                    content.media.get(name)
                }
                _ => None,
            };
            let expected = media.and_then(|media| {
                reusable_kind(protocol, media.kind, item.slot.video, item.slot.part)
            });
            if !item.media.is_reusable_by(query.scope.bot)
                || expected != Some(item.media.kind())
                || item.media.protocol() != protocol
                || !slots.insert(&item.slot)
                || item.slot.attachment.as_ref().is_some_and(|s| s.len() > 64)
            {
                return Err(uncertain());
            }
        }
        crate::codec::check_size(&self.media, MAX_MEDIA_BYTES).map_err(|_| uncertain())?;
        Ok(())
    }
}
impl operation::Outcome for Outcome {
    type Command = Command;
    fn command(&self) -> &Command {
        &self.command
    }
    fn validate(&self) -> Result<(), TransportError> {
        self.validate()
    }
    fn complete(&self) -> bool {
        true
    }
    fn has_deliveries(&self) -> bool {
        true
    }
    fn preserves(&self, previous: &Self) -> bool {
        self == previous
    }
}
crate::stars::redacted!(Query, Command, Outcome);
