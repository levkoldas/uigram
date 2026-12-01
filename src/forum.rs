//! Forum topic commands with durable per-request receipts and history continuation.
use crate::{
    event::RawFormat,
    model::{BotId, MessageId, Peer},
    operation,
    reaction::{CustomEmojiId, Reaction},
    receipt::{HttpObject, Protocol, http_boolean_acknowledged, http_some, http_success},
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use tokio_util::sync::CancellationToken;

pub mod pins;

pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub const GENERAL: MessageId = MessageId(1);

pub(crate) fn invalid() -> TransportError {
    TransportError::Invalid("invalid forum topic identity, action or options".into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("forum response lacks a matching acknowledgement".into())
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IconColor {
    Blue,
    Yellow,
    Violet,
    Green,
    Pink,
    Red,
}
impl IconColor {
    pub const fn rgb(self) -> u32 {
        match self {
            Self::Blue => 0x6fb9f0,
            Self::Yellow => 0xffd67e,
            Self::Violet => 0xcb86db,
            Self::Green => 0x8eee98,
            Self::Pink => 0xff93b2,
            Self::Red => 0xfb6f5f,
        }
    }
}
/// Omission keeps the current icon; Clear explicitly selects the fallback icon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum IconEdit {
    Clear,
    Set(CustomEmojiId),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Create {
        name: String,
        color: Option<IconColor>,
        icon: Option<CustomEmojiId>,
        /// Native-only provenance flag for a private bot forum. Supply a nonempty
        /// generated name even when the user has not defined one.
        title_missing: bool,
        /// Native-only alternate sender, resolved and verified before dispatch.
        send_as: Option<Peer>,
    },
    Edit {
        topic: MessageId,
        name: Option<String>,
        icon: Option<IconEdit>,
    },
    /// Kept separate because native closed cannot be combined with other flags.
    SetClosed { topic: MessageId, closed: bool },
    /// Only General can be hidden; HTTP additionally requires a supergroup.
    SetGeneralHidden { hidden: bool },
    /// One native history pass; use run() to follow persisted continuations.
    Delete { topic: MessageId },
    /// One native history pass, always restricted to this topic (including General).
    UnpinAll { topic: MessageId },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: OperationId,
    pub bot: BotId,
    pub protocol: Protocol,
    /// A forum supergroup or a private chat with this forum-enabled bot.
    pub chat: Peer,
    pub action: Action,
}
fn title(s: &str) -> bool {
    // TDLib's clean_name/utf8_truncate counts Unicode characters, not bytes.
    !s.is_empty() && s.chars().count() <= 128
}
fn emoji(id: &CustomEmojiId, protocol: Protocol) -> Result<(), TransportError> {
    Reaction::CustomEmoji(id.clone())
        .validate(protocol)
        .map_err(|_| invalid())
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.bot != bot
            || bot.0 <= 0
            || self.protocol != protocol
            || self.id.0.is_nil()
            || !matches!(self.chat, Peer::User(n) | Peer::Channel(n) if n > 0)
            || (protocol == Protocol::BotApi && self.chat.bot_api_id().is_none())
        {
            return Err(invalid());
        }
        match &self.action {
            Action::Create {
                name,
                color: _,
                icon,
                title_missing,
                send_as,
            } => {
                if !title(name)
                    || (*title_missing
                        && (protocol != Protocol::Native || !matches!(self.chat, Peer::User(_))))
                    || send_as.is_some_and(|p| p.bare_id() <= 0 || protocol != Protocol::Native)
                {
                    return Err(invalid());
                }
                if let Some(icon) = icon {
                    emoji(icon, protocol)?;
                }
            }
            Action::Edit { topic, name, icon } => {
                if topic.0 <= 0
                    || (name.is_none() && icon.is_none())
                    || name.as_ref().is_some_and(|s| !title(s))
                    || (*topic == GENERAL
                        && protocol == Protocol::BotApi
                        && (icon.is_some() || !matches!(self.chat, Peer::Channel(_))))
                {
                    return Err(invalid());
                }
                if let Some(IconEdit::Set(icon)) = icon {
                    emoji(icon, protocol)?;
                }
            }
            Action::SetClosed { topic, .. } => {
                if topic.0 <= 0
                    || (protocol == Protocol::BotApi && !matches!(self.chat, Peer::Channel(_)))
                {
                    return Err(invalid());
                }
            }
            Action::SetGeneralHidden { .. }
                if protocol == Protocol::BotApi && !matches!(self.chat, Peer::Channel(_)) =>
            {
                return Err(invalid());
            }
            Action::Delete { topic } if topic.0 <= 1 => return Err(invalid()),
            Action::UnpinAll { topic }
                if topic.0 <= 0
                    || (*topic == GENERAL
                        && protocol == Protocol::BotApi
                        && !matches!(self.chat, Peer::Channel(_))) =>
            {
                return Err(invalid());
            }
            _ => {}
        }
        Ok(())
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "forum:";
    const VIEWPORT: &'static str = "forum";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + 65536;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        self.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, _: u64) -> Result<(), TransportError> {
        self.validate(self.bot, self.protocol)
    }
}
/// Telegram's actual metadata, which may differ from locally requested spelling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Created {
    pub topic: MessageId,
    pub name: String,
    pub color: u32,
    pub icon: Option<CustomEmojiId>,
    /// Telegram supplied an implicit name (`is_name_implicit` in the Bot API).
    pub title_missing: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResultKind {
    Created(Created),
    Acknowledged,
    /// offset > 0 requires another identical native RPC, not an offset parameter.
    History {
        pts: i32,
        pts_count: i32,
        offset: i32,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub command: Command,
    pub result: ResultKind,
    pub raw: RawResponse,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.bot, self.command.protocol)
            .map_err(|_| uncertain())?;
        self.validate_projection()?;
        match self.raw.format {
            RawFormat::BotApi => match &self.result {
                ResultKind::Created(topic) if http_created(&self.raw.bytes)?.matches(topic) => {}
                ResultKind::Acknowledged if http_boolean_acknowledged(&self.raw.bytes) => {}
                _ => return Err(uncertain()),
            },
            #[cfg(feature = "telegram")]
            RawFormat::Mtproto { layer } if layer == crate::telegram::LAYER as u32 => {
                crate::telegram::forum::verify_result(
                    &self.command,
                    &self.raw.bytes,
                    &self.result,
                )?;
            }
            _ => {}
        }
        Ok(())
    }

    // The adapters have already validated the command and projected its wire
    // evidence. Check the resulting receipt without decoding that evidence again.
    pub(crate) fn validate_projection(&self) -> Result<(), TransportError> {
        match (&self.command.action, &self.result) {
            (Action::Create { .. }, ResultKind::Created(t)) => {
                if t.topic.0 <= 1 || t.name.len() > 4096 || t.color > 0xffffff {
                    return Err(uncertain());
                }
                if let Some(icon) = &t.icon {
                    emoji(icon, self.command.protocol).map_err(|_| uncertain())?;
                }
            }
            (
                Action::Delete { .. } | Action::UnpinAll { .. },
                ResultKind::History {
                    pts,
                    pts_count,
                    offset,
                },
            ) if self.command.protocol == Protocol::Native
                && *pts >= 0
                && *pts_count >= 0
                && *offset >= 0 => {}
            (Action::Create { .. }, _)
            | (_, ResultKind::Created(_) | ResultKind::History { .. }) => return Err(uncertain()),
            (Action::Delete { .. } | Action::UnpinAll { .. }, ResultKind::Acknowledged)
                if self.command.protocol == Protocol::Native =>
            {
                return Err(uncertain());
            }
            (_, ResultKind::Acknowledged) => {}
        }
        if self.raw.bytes.is_empty()
            || self.raw.bytes.len() > MAX_RESPONSE_BYTES
            || !matches!(
                (&self.raw.format, self.command.protocol),
                (RawFormat::BotApi, Protocol::BotApi)
                    | (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
            )
        {
            return Err(uncertain());
        }
        Ok(())
    }

    /// Link to a topic created in a private chat through the Bot API.
    /// Supply a current username or active alias of this command's bot, without
    /// `@`. Only the user in the original chat can open the topic through it.
    pub fn private_topic_link(&self, bot_username: &str) -> Result<url::Url, TransportError> {
        let ResultKind::Created(created) = &self.result else {
            return Err(invalid());
        };
        if self.command.protocol != Protocol::BotApi
            || !matches!(self.command.chat, Peer::User(_))
            || !crate::model::is_bot_alias(bot_username)
        {
            return Err(invalid());
        }
        self.validate()?;
        url::Url::parse(&format!("https://t.me/{bot_username}/{}", created.topic.0))
            .map_err(|_| invalid())
    }

    /// A deterministic follow-up to this acknowledged pass. Persist this outcome
    /// through Journal before dispatching the returned command.
    pub fn continuation(&self) -> Result<Option<Command>, TransportError> {
        self.validate()?;
        if !matches!(self.result, ResultKind::History { offset: 1.., .. }) {
            return Ok(None);
        }
        let mut hash = Sha256::new();
        hash.update(b"uigram.forum.history.next\0");
        hash.update(self.command.id.0.as_bytes());
        let digest = hash.finalize();
        let mut bytes = [0u8; 16];
        bytes.copy_from_slice(&digest[..16]);
        bytes[6] = (bytes[6] & 0x0f) | 0x80;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        let mut next = self.command.clone();
        next.id = OperationId(uuid::Uuid::from_bytes(bytes));
        Ok(Some(next))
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
    // Each command is one acknowledged pass. History completion is separate.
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
/// Bounded traversal result. next=None is the only successful full completion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    pub last: Outcome,
    pub next: Option<Command>,
    /// Includes stored receipts visited, not just new network calls.
    pub passes: u32,
}
/// Runs at most max_passes journal steps (1..=1024). Resume from next to avoid
/// scanning earlier receipts, or replay the root with a sufficiently large budget.
/// An error leaves every previous pass in the journal; ambiguous attempts block
/// later passes until explicitly resolved using external evidence.
pub async fn run<T: operation::Transport<Command> + ?Sized>(
    journal: &Journal,
    transport: &T,
    command: &Command,
    max_passes: u32,
    cancel: &CancellationToken,
) -> Result<Progress, Error> {
    if !(1..=1024).contains(&max_passes) {
        return Err(invalid().into());
    }
    let mut current = command.clone();
    for passes in 1..=max_passes {
        let last = journal.execute(transport, &current, cancel).await?;
        let next = last.continuation()?;
        if next.is_none() || passes == max_passes {
            return Ok(Progress { last, next, passes });
        }
        current = next.expect("checked continuation");
    }
    unreachable!("positive pass budget")
}

#[derive(Deserialize)]
struct WireString<'a>(#[serde(borrow)] Cow<'a, str>);

#[derive(Deserialize)]
struct HttpCreated<'a> {
    message_thread_id: i32,
    #[serde(borrow)]
    name: Cow<'a, str>,
    icon_color: u32,
    #[serde(borrow, default, deserialize_with = "http_some")]
    icon_custom_emoji_id: Option<WireString<'a>>,
    #[serde(default, deserialize_with = "http_some")]
    is_name_implicit: Option<bool>,
}

impl HttpCreated<'_> {
    fn matches(&self, topic: &Created) -> bool {
        topic.topic.0 == self.message_thread_id
            && topic.name.as_str() == self.name.as_ref()
            && topic.color == self.icon_color
            && topic.title_missing == self.is_name_implicit.unwrap_or_default()
            && match (&topic.icon, &self.icon_custom_emoji_id) {
                (None, None) => true,
                (Some(CustomEmojiId::BotApi(icon)), Some(wire)) => icon.as_str() == wire.0.as_ref(),
                _ => false,
            }
    }
}

fn http_created(bytes: &[u8]) -> Result<HttpCreated<'_>, TransportError> {
    let HttpObject(topic): HttpObject<HttpCreated<'_>> =
        http_success(bytes).ok_or_else(uncertain)?;
    if topic.is_name_implicit == Some(false) {
        return Err(uncertain());
    }
    Ok(topic)
}

#[cfg(feature = "bot-api")]
pub(crate) fn http_result(command: &Command, bytes: &[u8]) -> Result<ResultKind, TransportError> {
    if matches!(command.action, Action::Create { .. }) {
        let topic = http_created(bytes)?;
        Ok(ResultKind::Created(Created {
            topic: MessageId(topic.message_thread_id),
            name: topic.name.into_owned(),
            color: topic.icon_color,
            icon: topic
                .icon_custom_emoji_id
                .map(|wire| CustomEmojiId::BotApi(wire.0.into_owned())),
            title_missing: topic.is_name_implicit.unwrap_or_default(),
        }))
    } else if http_boolean_acknowledged(bytes) {
        Ok(ResultKind::Acknowledged)
    } else {
        Err(uncertain())
    }
}

/// Independent service observation; acknowledgements do not synthesize these.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChangeKind {
    Created(Created),
    /// Fields are independent. None preserves unknown/unchanged state; it never
    /// means false or clear. Received names use resource bounds, not send limits.
    Edited {
        name: Option<String>,
        icon: Option<IconEdit>,
        closed: Option<bool>,
        hidden: Option<bool>,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub origin: crate::lifecycle::ServiceMessage,
    pub topic: MessageId,
    pub kind: ChangeKind,
}
impl Change {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.origin.validate().map_err(|_| invalid())?;
        if !matches!(self.origin.target, crate::model::Target::Chat {
            peer: Peer::User(_) | Peer::Channel(_), thread: Some(topic),
            direct_topic: None, native_topic: None, ..
        } if topic == self.topic && topic.0 > 0)
        {
            return Err(invalid());
        }
        match &self.kind {
            ChangeKind::Created(t) => {
                if t.topic != self.topic
                    || t.topic != self.origin.id
                    || t.topic.0 <= 1
                    || t.name.len() > crate::lifecycle::MAX_NAME_BYTES
                    || t.color > 0xffffff
                {
                    return Err(invalid());
                }
                if let Some(icon) = &t.icon {
                    emoji(icon, self.origin.protocol)?;
                }
            }
            ChangeKind::Edited {
                name,
                icon,
                closed: _,
                hidden,
            } => {
                if name
                    .as_ref()
                    .is_some_and(|s| s.len() > crate::lifecycle::MAX_NAME_BYTES)
                    || (hidden.is_some() && self.topic != GENERAL)
                {
                    return Err(invalid());
                }
                if let Some(IconEdit::Set(icon)) = icon {
                    emoji(icon, self.origin.protocol)?;
                }
            }
        }
        Ok(())
    }
}
