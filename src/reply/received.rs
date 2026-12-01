//! Incoming reply evidence. These snapshots never authorize sending, adoption,
//! peer access, or treating a quoted sender as the outer message's actor.
use crate::{
    event::{RawFormat, RawUpdate},
    model::{MessageId, Peer, ValidationError},
    receipt::Protocol,
    text::ReceivedEntities,
};
use serde::{Deserialize, Serialize};

pub const MAX_SNAPSHOT_BYTES: usize = 1024 * 1024;
pub const MAX_QUOTE_BYTES: usize = 65536;

fn invalid() -> ValidationError {
    ValidationError::Reply("invalid received reply metadata")
}
fn peer(p: Peer) -> bool {
    p.bare_id() > 0
}
fn id(m: MessageId) -> bool {
    m.0 > 0
}
fn string(s: &str) -> bool {
    s.len() <= MAX_QUOTE_BYTES
}
pub(crate) fn raw_valid(raw: &RawUpdate, protocol: Protocol) -> bool {
    !raw.bytes.is_empty()
        && raw.bytes.len() <= MAX_SNAPSHOT_BYTES
        && matches!(
            (&raw.format, protocol),
            (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
                | (RawFormat::BotApi, Protocol::BotApi)
        )
}
fn entities_valid(text: &str, entities: &ReceivedEntities, protocol: Protocol) -> bool {
    string(text)
        && entities.validate(text).is_ok()
        && entities
            .unmapped
            .iter()
            .try_fold(MAX_QUOTE_BYTES, |remaining, raw| {
                remaining
                    .checked_sub(raw.bytes.len())
                    .filter(|_| raw_valid(raw, protocol))
            })
            .is_some()
}

/// Position is approximate sender-supplied UTF-16 position, not proof that the
/// quote matches a source. Rich text retains protocol-specific encoded evidence.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceivedQuote {
    pub text: String,
    pub entities: ReceivedEntities,
    pub position: Option<u32>,
    pub manual: Option<bool>,
    pub rich: Option<RawUpdate>,
}
impl ReceivedQuote {
    pub fn validate(&self, protocol: Protocol) -> Result<(), ValidationError> {
        if !entities_valid(&self.text, &self.entities, protocol)
            || self.position.is_some_and(|v| v > i32::MAX as u32)
            || self.rich.as_ref().is_some_and(|r| !raw_valid(r, protocol))
            || (protocol == Protocol::Native && self.manual.is_some())
            || (protocol == Protocol::BotApi && self.position.is_none())
        {
            return Err(invalid());
        }
        Ok(())
    }
}

/// A media-only widget snapshot. No caption or placement is inferred when the
/// protocol supplies only a reply media object (native or HTTP external reply).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WidgetSnapshot {
    pub protocol: Protocol,
    pub id: Option<crate::widget::Id>,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub html: String,
    pub public_data: Option<String>,
    pub chat_data: Option<String>,
    pub native: Option<crate::widget::NativeMetadata>,
}
impl From<crate::widget::Received> for WidgetSnapshot {
    fn from(v: crate::widget::Received) -> Self {
        Self {
            protocol: v.protocol,
            id: v.id,
            width: v.width,
            height: v.height,
            html: v.html,
            public_data: v.public_data,
            chat_data: v.chat_data,
            native: v.native,
        }
    }
}
impl WidgetSnapshot {
    fn validate(&self, protocol: Protocol) -> Result<(), ValidationError> {
        if self.protocol != protocol {
            return Err(invalid());
        }
        crate::widget::validate_received_body(
            protocol,
            self.id.as_ref(),
            [self.width, self.height],
            &self.html,
            self.public_data.as_deref(),
            self.chat_data.as_deref(),
            self.native.as_ref(),
        )
        .map_err(|_| invalid())
    }
}

/// One supplied reply message, without recursively projecting its own replies.
/// Other content, optional fields and future additions remain in `raw`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageSnapshot {
    pub protocol: Protocol,
    pub peer: Peer,
    pub id: MessageId,
    pub ephemeral_receiver: Option<crate::model::UserId>,
    pub date: i64,
    pub edit_date: Option<i64>,
    pub sender: Option<Peer>,
    pub thread: Option<MessageId>,
    pub business_connection: Option<String>,
    /// None means no body/caption was supplied; an explicitly empty text is Some.
    pub text: Option<String>,
    pub entities: ReceivedEntities,
    pub is_caption: bool,
    pub widget: Option<Box<crate::widget::Received>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media: Option<Box<crate::received_media::Received>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keyboard: Option<Box<crate::keyboard::Received>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rich: Option<Box<crate::rich::received::Received>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forward: Option<Box<crate::forwarding::received::Received>>,
    pub raw: RawUpdate,
}
impl MessageSnapshot {
    fn validate(&self) -> Result<(), ValidationError> {
        if let Some(forward) = &self.forward {
            forward.validate()?;
            if forward.protocol != self.protocol
                || forward
                    .raw
                    .as_ref()
                    .is_some_and(|r| r.format != self.raw.format)
            {
                return Err(invalid());
            }
        }
        if let Some(rich) = &self.rich {
            rich.validate()?;
            if rich.protocol != self.protocol
                || rich.origin.is_some()
                || rich.raw.format != self.raw.format
            {
                return Err(invalid());
            }
        }
        if let Some(keyboard) = &self.keyboard {
            keyboard.validate()?;
            if keyboard.protocol != self.protocol || keyboard.raw.format != self.raw.format {
                return Err(invalid());
            }
        }
        if !peer(self.peer)
            || !id(self.id)
            || self
                .ephemeral_receiver
                .is_some_and(|u| u.0 <= 0 || self.protocol != Protocol::BotApi)
            || self.date < 0
            || self.edit_date.is_some_and(|v| v < 0)
            || self.sender.is_some_and(|v| !peer(v))
            || self.thread.is_some_and(|v| !id(v))
            || self
                .business_connection
                .as_ref()
                .is_some_and(|v| v.is_empty() || v.len() > 4096)
            || !entities_valid(
                self.text.as_deref().unwrap_or_default(),
                &self.entities,
                self.protocol,
            )
            || (self.is_caption && self.text.is_none())
            || !raw_valid(&self.raw, self.protocol)
        {
            return Err(invalid());
        }
        if let Some(widget) = &self.widget {
            widget.validate().map_err(|_| invalid())?;
            if widget.protocol != self.protocol
                || self.text.as_deref().unwrap_or_default() != widget.caption
                || self.entities != widget.caption_entities
                || self.text.is_some() && !self.is_caption
            {
                return Err(invalid());
            }
        }
        if let Some(media) = &self.media {
            media.validate()?;
            if media.protocol != self.protocol
                || media.raw.format != self.raw.format
                || media.origin.is_some_and(|origin| {
                    origin != (self.peer, self.id)
                        || self.business_connection.is_some()
                        || self.ephemeral_receiver.is_some()
                })
                || self.widget.is_some()
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Origin {
    User {
        date: i64,
        user: crate::model::UserId,
    },
    HiddenUser {
        date: i64,
        name: String,
    },
    Chat {
        date: i64,
        chat: Peer,
        signature: Option<String>,
    },
    Channel {
        date: i64,
        chat: Peer,
        message: MessageId,
        signature: Option<String>,
    },
    /// Unknown HTTP origin kinds remain explicitly unmapped; full fields live in
    /// the containing observation's raw evidence.
    Unknown {
        kind: String,
    },
}
impl Origin {
    pub(crate) fn validate(&self) -> bool {
        let signature = |s: &Option<String>| s.as_ref().is_none_or(|s| string(s));
        match self {
            Self::User { date, user } => *date >= 0 && user.0 > 0,
            Self::HiddenUser { date, name } => *date >= 0 && string(name),
            Self::Chat {
                date,
                chat,
                signature: s,
            } => *date >= 0 && peer(*chat) && !matches!(chat, Peer::User(_)) && signature(s),
            Self::Channel {
                date,
                chat,
                message,
                signature: s,
            } => {
                *date >= 0
                    && matches!(chat, Peer::Channel(n) if *n > 0)
                    && id(*message)
                    && signature(s)
            }
            Self::Unknown { kind } => {
                !kind.is_empty()
                    && kind.len() <= 128
                    && !["user", "hidden_user", "chat", "channel"].contains(&kind.as_str())
            }
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalSnapshot {
    pub origin: Origin,
    pub peer: Option<Peer>,
    pub message: Option<MessageId>,
    pub widget: Option<Box<WidgetSnapshot>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media: Option<Box<crate::received_media::Received>>,
    pub raw: RawUpdate,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoryReference {
    pub peer: Peer,
    pub story: i32,
}

/// Native forward-header fields remain distinct from HTTP origin variants.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeOrigin {
    pub date: i64,
    pub sender: Option<Peer>,
    pub name: Option<String>,
    pub channel_post: Option<MessageId>,
    pub signature: Option<String>,
    pub imported: bool,
    pub saved_out: bool,
    pub saved_peer: Option<Peer>,
    pub saved_message: Option<MessageId>,
    pub saved_sender: Option<Peer>,
    pub saved_name: Option<String>,
    pub saved_date: Option<i64>,
    pub psa_type: Option<String>,
}
impl NativeOrigin {
    pub(crate) fn validate(&self) -> bool {
        self.date >= 0
            && self.saved_date.is_none_or(|v| v >= 0)
            && [self.sender, self.saved_peer, self.saved_sender]
                .into_iter()
                .flatten()
                .all(peer)
            && [self.channel_post, self.saved_message]
                .into_iter()
                .flatten()
                .all(id)
            && self.saved_peer.is_some() == self.saved_message.is_some()
            && [
                &self.name,
                &self.signature,
                &self.saved_name,
                &self.psa_type,
            ]
            .into_iter()
            .flatten()
            .all(|s| string(s))
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeReply {
    /// Available when a business update or exact guest reference supplies it.
    pub snapshot: Option<Box<MessageSnapshot>>,
    pub message: Option<MessageId>,
    /// Omitted means the outer peer; do not substitute the original sender.
    pub peer: Option<Peer>,
    pub scheduled: bool,
    pub ephemeral: bool,
    pub forum_topic: bool,
    pub thread: Option<MessageId>,
    pub is_quote: bool,
    pub quote: Option<ReceivedQuote>,
    pub origin: Option<NativeOrigin>,
    pub media: Option<RawUpdate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachment: Option<Box<crate::received_media::Received>>,
    pub widget: Option<Box<WidgetSnapshot>>,
    pub checklist_task: Option<i32>,
    pub poll_option: Option<bytes::Bytes>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpReply {
    pub message: Option<Box<MessageSnapshot>>,
    pub external: Option<Box<ExternalSnapshot>>,
    pub story: Option<StoryReference>,
    pub quote: Option<ReceivedQuote>,
    pub checklist_task: Option<i32>,
    pub poll_option: Option<String>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Received {
    Native(Box<NativeReply>),
    NativeStory(StoryReference),
    BotApi(Box<HttpReply>),
}
impl Received {
    pub fn validate_for(&self, bot: crate::model::BotId) -> Result<(), ValidationError> {
        self.validate()?;
        self.require_bot(bot)
    }

    /// Bind structurally validated reply evidence to the receiving bot.
    pub(crate) fn require_bot(&self, bot: crate::model::BotId) -> Result<(), ValidationError> {
        let (snapshot, other_media) = match self {
            Self::Native(v) => (v.snapshot.as_deref(), v.attachment.as_deref()),
            Self::BotApi(v) => (
                v.message.as_deref(),
                v.external.as_ref().and_then(|s| s.media.as_deref()),
            ),
            Self::NativeStory(_) => return Ok(()),
        };
        if snapshot
            .and_then(|s| s.rich.as_deref())
            .is_some_and(|rich| rich.bot != bot)
        {
            return Err(crate::rich::received::invalid());
        }
        if [snapshot.and_then(|s| s.media.as_deref()), other_media]
            .into_iter()
            .flatten()
            .any(|media| media.bot != bot)
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub fn protocol(&self) -> Protocol {
        match self {
            Self::BotApi(_) => Protocol::BotApi,
            _ => Protocol::Native,
        }
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        let story_valid = |v: &StoryReference| peer(v.peer) && v.story > 0;
        match self {
            Self::NativeStory(v) if !story_valid(v) => return Err(invalid()),
            Self::NativeStory(_) => {}
            Self::Native(v) => {
                if let Some(s) = &v.snapshot {
                    s.validate()?;
                    if s.protocol != Protocol::Native || v.message.is_some_and(|m| m != s.id) {
                        return Err(invalid());
                    }
                }
                if v.message.is_some_and(|v| !id(v))
                    || v.peer.is_some_and(|v| !peer(v))
                    || v.thread.is_some_and(|v| !id(v))
                    || v.checklist_task.is_some_and(|v| v <= 0)
                    || v.poll_option
                        .as_ref()
                        .is_some_and(|v| v.is_empty() || v.len() > 4096)
                    || v.checklist_task.is_some() && v.poll_option.is_some()
                    || v.scheduled && v.ephemeral
                    || v.media
                        .as_ref()
                        .is_some_and(|r| !raw_valid(r, Protocol::Native))
                    || v.widget.is_some() && v.media.is_none()
                {
                    return Err(invalid());
                }
                if let Some(q) = &v.quote {
                    q.validate(Protocol::Native)?;
                }
                if let Some(w) = &v.widget {
                    w.validate(Protocol::Native)?;
                }
                if let Some(media) = &v.attachment {
                    media.validate()?;
                    if media.protocol != Protocol::Native
                        || v.media.as_ref() != Some(&media.raw)
                        || media.origin.is_some()
                        || v.widget.is_some()
                    {
                        return Err(invalid());
                    }
                }
                if let Some(o) = &v.origin
                    && !o.validate()
                {
                    return Err(invalid());
                }
            }
            Self::BotApi(v) => {
                if v.checklist_task.is_some_and(|v| v <= 0)
                    || v.poll_option.as_ref().is_some_and(|v| {
                        v.is_empty() || v.len() > 4096 || v.chars().any(char::is_control)
                    })
                    || v.checklist_task.is_some() && v.poll_option.is_some()
                    || v.story.as_ref().is_some_and(|s| !story_valid(s))
                {
                    return Err(invalid());
                }
                if let Some(m) = &v.message {
                    m.validate()?;
                    if m.protocol != Protocol::BotApi {
                        return Err(invalid());
                    }
                }
                if let Some(q) = &v.quote {
                    q.validate(Protocol::BotApi)?;
                }
                if let Some(e) = &v.external {
                    if !e.origin.validate()
                        || e.peer.is_some_and(|v| !peer(v))
                        || e.message.is_some_and(|v| !id(v))
                        || !raw_valid(&e.raw, Protocol::BotApi)
                    {
                        return Err(invalid());
                    }
                    if let Some(w) = &e.widget {
                        w.validate(Protocol::BotApi)?;
                    }
                    if let Some(media) = &e.media {
                        media.validate()?;
                        if media.protocol != Protocol::BotApi || e.widget.is_some() {
                            return Err(invalid());
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

macro_rules! redacted_debug {
    ($($ty:ty),+ $(,)?) => { $(impl std::fmt::Debug for $ty {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(concat!(stringify!($ty), "(..)")) }
    })+ };
}
redacted_debug!(
    ReceivedQuote,
    WidgetSnapshot,
    MessageSnapshot,
    Origin,
    ExternalSnapshot,
    NativeOrigin,
    NativeReply,
    HttpReply,
    Received
);
