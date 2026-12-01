//! Forwarding and copying with explicit protocol semantics and delivery evidence.
//!
//! Use [`journal::Journal`] to persist an immutable command before dispatch. Direct
//! [`Transport`] calls make one attempt and do not provide crash recovery.
use crate::{
    event::RawFormat,
    keyboard::Keyboard,
    model::{BotId, MessageId, NativeSendOptions, Peer, Scope, Target},
    receipt::Protocol,
    reply::Reply,
    store::OperationId,
    suggested_post::Terms,
    text::Text,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

mod http;
pub mod journal;
pub mod received;

pub const MAX_MESSAGES: usize = 100;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("forward/copy response is incomplete, invalid or mismatched".into())
}

/// Immutable intent. A changed destination, message list or option needs a new ID.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub id: OperationId,
    pub bot: BotId,
    pub source: Peer,
    pub destination: Target,
    /// Strictly increasing positive IDs, between one and 100 inclusive.
    /// Native commands interpret every ID in `NativeOptions::source_kind`.
    pub messages: Vec<MessageId>,
    pub silent: bool,
    pub protect_content: bool,
    pub operation: Operation,
}
impl std::fmt::Debug for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForwardCommand")
            .field("id", &self.id)
            .field("bot", &self.bot)
            .field("protocol", &self.protocol())
            .field("messages", &self.messages.len())
            .finish_non_exhaustive()
    }
}

/// Separate variants prevent options being silently discarded by bulk methods.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Operation {
    Native {
        mode: NativeMode,
        options: NativeOptions,
    },
    ForwardOne(SingleOptions),
    ForwardMany,
    CopyOne(Box<CopyOptions>),
    CopyMany {
        remove_caption: bool,
    },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NativeMode {
    Forward,
    Copy { remove_caption: bool },
}
/// Namespace of every source ID in a native forwarding/copying command.
/// A request cannot mix ordinary and ephemeral IDs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum NativeSourceKind {
    #[default]
    History,
    /// Ephemeral IDs observed in this bot's native session and source chat.
    /// This does not address an arbitrary recipient's ephemeral messages.
    Ephemeral,
}
impl NativeSourceKind {
    fn is_history(&self) -> bool {
        *self == Self::History
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeOptions {
    /// Defaults to ordinary chat history, including for previously stored intent.
    #[serde(default, skip_serializing_if = "NativeSourceKind::is_history")]
    pub source_kind: NativeSourceKind,
    pub background: bool,
    pub with_my_score: bool,
    /// Explicit opt-in; Telegram can debit the bot's Stars balance.
    pub paid_broadcast: bool,
    pub send_as: Option<Peer>,
    /// Opaque nonzero message-effect ID; negative values are valid.
    pub effect: Option<i64>,
    pub video_timestamp: Option<i32>,
    /// Maximum Stars authorized for paid messages; never inferred or increased.
    pub allow_paid_stars: Option<i64>,
    pub suggested_post: Option<Terms>,
}

impl NativeOptions {
    fn send_options(&self) -> NativeSendOptions {
        NativeSendOptions {
            send_as: self.send_as,
            allow_paid_stars: self.allow_paid_stars,
            ..Default::default()
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SingleOptions {
    pub video_timestamp: Option<i32>,
    /// Opaque nonzero message-effect ID; negative values are valid.
    pub effect: Option<i64>,
    pub suggested_post: Option<Terms>,
}
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyOptions {
    pub single: SingleOptions,
    /// None preserves the original; Some(empty) removes the caption.
    pub caption: Option<Text>,
    /// Requires an explicitly supplied caption, including an empty one.
    pub show_caption_above_media: Option<bool>,
    pub reply: Option<Reply>,
    pub keyboard: Option<Keyboard>,
    pub paid_broadcast: bool,
}
impl std::fmt::Debug for CopyOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CopyOptions")
            .field("caption_present", &self.caption.is_some())
            .field("keyboard_present", &self.keyboard.is_some())
            .field("paid_broadcast", &self.paid_broadcast)
            .finish_non_exhaustive()
    }
}

impl Command {
    pub fn protocol(&self) -> Protocol {
        self.operation.protocol()
    }
    pub fn scope(&self) -> Scope {
        Scope {
            bot: self.bot,
            target: self.destination.clone(),
            owner: None,
            viewport: "forward".into(),
        }
    }
    /// Stable native IDs in source order, derived as consumed. Persist the
    /// command ID before dispatch. Telegram deduplication is not a replay guarantee.
    pub fn random_ids(&self) -> impl ExactSizeIterator<Item = i64> + DoubleEndedIterator {
        random_ids(self.id, &self.messages)
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.bot != bot || bot.0 <= 0 || self.id.0.is_nil() {
            return Err(invalid("invalid forward/copy command identity"));
        }
        if self.protocol() != protocol {
            return Err(TransportError::Unsupported(
                "forward/copy command belongs to another protocol".into(),
            ));
        }
        let scope = self.scope();
        scope.validate().map_err(|e| invalid(&e.to_string()))?;
        self.operation
            .validate_template(self.source, &self.messages)?;
        self.operation
            .validate_destination(&scope, &self.messages, || Ok(self.id))
            .map(|_| ())
    }
    /// Time-dependent checks belong at dispatch, never in stored receipt decoding.
    pub fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.validate(self.bot, self.protocol())?;
        if let Operation::CopyOne(options) = &self.operation {
            if let Some(reply) = &options.reply {
                reply
                    .validate_dates_at(now)
                    .map_err(|e| invalid(&e.to_string()))?;
            }
            if let Some(caption) = &options.caption {
                caption
                    .validate_dates_at(now)
                    .map_err(|e| invalid(&e.to_string()))?;
            }
        }
        let post = match &self.operation {
            Operation::Native { .. } => None, // Native server configuration governs these dates.
            Operation::ForwardOne(v) => v.suggested_post.as_ref(),
            Operation::CopyOne(v) => v.single.suggested_post.as_ref(),
            _ => None,
        };
        if let Some(post) = post {
            post.validate_at(Protocol::BotApi, now)?;
        }
        Ok(())
    }
}

fn random_ids(
    id: OperationId,
    messages: &[MessageId],
) -> impl ExactSizeIterator<Item = i64> + DoubleEndedIterator {
    messages
        .iter()
        .map(move |message| id.derive_random_id(b"uigram.forward.v1\0", &message.0.to_le_bytes()))
}

fn check_destination_protocol(
    destination: &Target,
    protocol: Protocol,
) -> Result<(), TransportError> {
    if protocol == Protocol::BotApi {
        if destination.native_topic().is_some() {
            return Err(TransportError::Unsupported(
                "native topic users cannot address HTTP direct-message topics".into(),
            ));
        }
        if matches!(destination, Target::Chat { peer, .. } if peer.bot_api_id().is_none()) {
            return Err(invalid(
                "forward/copy destination is outside the Bot API dialog ID range",
            ));
        }
    }
    Ok(())
}

fn validate_source(source: Peer, protocol: Protocol) -> Result<(), TransportError> {
    if source.bare_id() <= 0 {
        return Err(invalid("invalid forward/copy command identity"));
    }
    if protocol == Protocol::BotApi && source.bot_api_id().is_none() {
        return Err(invalid(
            "forward/copy source is outside the Bot API dialog ID range",
        ));
    }
    Ok(())
}

impl Operation {
    pub(crate) fn protocol(&self) -> Protocol {
        if matches!(self, Self::Native { .. }) {
            Protocol::Native
        } else {
            Protocol::BotApi
        }
    }

    fn send_controls(&self) -> (Option<i64>, Option<i32>, Option<&Terms>) {
        let single = match self {
            Self::Native { options, .. } => {
                return (
                    options.effect,
                    options.video_timestamp,
                    options.suggested_post.as_ref(),
                );
            }
            Self::ForwardOne(options) => options,
            Self::CopyOne(options) => &options.single,
            Self::ForwardMany | Self::CopyMany { .. } => return (None, None, None),
        };
        (
            single.effect,
            single.video_timestamp,
            single.suggested_post.as_ref(),
        )
    }

    pub(crate) fn validate_template(
        &self,
        source: Peer,
        messages: &[MessageId],
    ) -> Result<(), TransportError> {
        let protocol = self.protocol();
        validate_source(source, protocol)?;
        if messages.is_empty()
            || messages.len() > MAX_MESSAGES
            || messages.iter().any(|id| id.0 <= 0)
            || messages.array_windows::<2>().any(|[a, b]| a >= b)
        {
            return Err(invalid(
                "forward/copy requires 1-100 strictly increasing positive message IDs",
            ));
        }
        let (effect, timestamp, post) = self.send_controls();
        if timestamp.is_some_and(|v| v < 0) || effect == Some(0) {
            return Err(invalid("invalid forward/copy video timestamp or effect"));
        }
        if let Some(post) = post {
            post.validate(protocol)?;
        }
        match self {
            Self::Native { options, .. } => options
                .send_options()
                .validate()
                .map_err(|e| invalid(&e.to_string()))?,
            Self::ForwardOne(_) if messages.len() != 1 => {
                return Err(invalid("forwardMessage takes exactly one message"));
            }
            Self::CopyOne(options) => {
                if messages.len() != 1 {
                    return Err(invalid("copyMessage takes exactly one message"));
                }
                if let Some(caption) = &options.caption {
                    caption
                        .validate(1024, true)
                        .map_err(|e| invalid(&e.to_string()))?;
                } else if options.show_caption_above_media.is_some() {
                    return Err(invalid(
                        "caption placement requires an explicit new caption",
                    ));
                }
                if let Some(reply) = &options.reply {
                    reply.validate().map_err(|e| invalid(&e.to_string()))?;
                    if matches!(reply.message, crate::reply::ReplyMessage::Story(_)) {
                        return Err(TransportError::Unsupported(
                            "HTTP copies cannot reply to stories".into(),
                        ));
                    }
                    if matches!(reply.message, crate::reply::ReplyMessage::Ephemeral(_)) {
                        return Err(invalid("a reply to an ephemeral message must be ephemeral"));
                    }
                    if matches!(reply.poll_option, Some(crate::reply::PollOption::Native(_))) {
                        return Err(TransportError::Unsupported(
                            "native poll options cannot be used in HTTP copies".into(),
                        ));
                    }
                }
                if let Some(keyboard) = &options.keyboard {
                    keyboard.validate().map_err(|e| invalid(&e.to_string()))?;
                }
            }
            Self::ForwardOne(_) | Self::ForwardMany | Self::CopyMany { .. } => {}
        }
        Ok(())
    }

    /// Check the recipient of an already structurally validated template.
    pub(crate) fn validate_destination(
        &self,
        scope: &Scope,
        messages: &[MessageId],
        id: impl FnOnce() -> Result<OperationId, TransportError>,
    ) -> Result<Option<OperationId>, TransportError> {
        let protocol = self.protocol();
        check_destination_protocol(&scope.target, protocol)?;
        let Target::Chat {
            peer,
            thread,
            business_connection,
            direct_topic,
            ..
        } = &scope.target
        else {
            return Err(TransportError::Unsupported(
                "forward/copy requires a chat destination".into(),
            ));
        };
        if business_connection.is_some() {
            return Err(TransportError::Unsupported(
                "forward/copy is not a business connection method".into(),
            ));
        }
        if thread.is_some() && (matches!(peer, Peer::Group(_)) || direct_topic.is_some())
            || direct_topic.is_some() && !matches!(peer, Peer::Channel(_))
        {
            return Err(invalid("invalid forward/copy topic context"));
        }
        let monoforum = scope.target.native_topic().is_some();
        if let Self::Native { options, .. } = self {
            if direct_topic.is_some() {
                return Err(TransportError::Unsupported(
                    "native forwarding cannot use an HTTP direct-message topic ID".into(),
                ));
            }
            // forwardMessages accepts top_msg_id or inputReplyToMonoForum, not both.
            if monoforum && thread.is_some() {
                return Err(TransportError::Unsupported(
                    "native forwarding cannot combine a monoforum topic and message thread".into(),
                ));
            }
            options
                .send_options()
                .validate_context(scope)
                .map_err(|e| invalid(&e.to_string()))?;
        }
        let (effect, _, post) = self.send_controls();
        if effect.is_some() && !matches!(peer, Peer::User(_)) {
            return Err(invalid("message effects require a private destination"));
        }
        if post.is_some() && !(direct_topic.is_some() || monoforum) {
            return Err(invalid("suggested posts require a direct messages topic"));
        }
        if let Self::CopyOne(options) = self {
            if let Some(reply) = &options.reply {
                reply
                    .check_context(scope, false)
                    .map_err(|e| invalid(&e.to_string()))?;
            }
            if let Some(keyboard) = &options.keyboard {
                keyboard
                    .check_context(scope, false)
                    .map_err(|e| invalid(&e.to_string()))?;
            }
        }
        if protocol == Protocol::Native && messages.len() > 1 {
            let id = id()?;
            if !crate::operation::distinct_ids::<MAX_MESSAGES>(random_ids(id, messages)) {
                return Err(invalid(
                    "native forward random ID collision; use a new command ID",
                ));
            }
            return Ok(Some(id));
        }
        Ok(None)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivery {
    /// HTTP bulk methods do not identify which input produced each output.
    pub source: Option<MessageId>,
    pub destination: MessageId,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: Command,
    pub deliveries: Vec<Delivery>,
    /// Native inputs lacking correlation evidence. These must never be replayed blindly.
    pub unresolved: Vec<MessageId>,
    /// Native inputs proven unsent by authoritative external resolution. Missing
    /// UpdateMessageID mappings alone are not proof; the native adapter leaves
    /// this empty. A completed batch may contain both deliveries and unsent IDs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub not_sent: Vec<MessageId>,
    /// HTTP bulk skip count. None for native and HTTP single calls.
    pub skipped: Option<usize>,
    pub raw: RawResponse,
}
impl Outcome {
    #[cfg(feature = "bot-api")]
    pub(crate) fn from_http(
        command: &Command,
        bytes: bytes::Bytes,
    ) -> Result<Self, TransportError> {
        command.validate(command.bot, Protocol::BotApi)?;
        let projection = http::project(command, &bytes)?;
        Ok(Self {
            command: command.clone(),
            deliveries: projection.deliveries().collect(),
            unresolved: Vec::new(),
            not_sent: Vec::new(),
            skipped: projection.skipped(command),
            raw: RawResponse {
                format: RawFormat::BotApi,
                bytes,
            },
        })
    }

    pub fn complete(&self) -> bool {
        self.unresolved.is_empty()
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        let command = &self.command;
        command.validate(command.bot, command.protocol())?;
        if self.raw.bytes.is_empty()
            || self.raw.bytes.len() > MAX_RESPONSE_BYTES
            || !matches!(
                (&self.raw.format, command.protocol()),
                (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
                    | (RawFormat::BotApi, Protocol::BotApi)
            )
            || self.deliveries.len() > command.messages.len()
            || self.unresolved.len() > command.messages.len()
            || self.not_sent.len() > command.messages.len()
        {
            return Err(uncertain());
        }
        if command.protocol() == Protocol::BotApi {
            let projection = http::project(command, &self.raw.bytes)?;
            if !self.unresolved.is_empty()
                || !self.not_sent.is_empty()
                || self.skipped != projection.skipped(command)
                || !projection.deliveries().eq(self.deliveries.iter().cloned())
            {
                return Err(uncertain());
            }
            return Ok(());
        }

        if !crate::operation::distinct_ids::<MAX_MESSAGES>(
            self.deliveries
                .iter()
                .map(|row| i64::from(row.destination.0)),
        ) {
            return Err(uncertain());
        }
        let mut sources = [false; MAX_MESSAGES];
        let mut record_source = |source| {
            // Command validation established unique source IDs in ascending order.
            command
                .messages
                .binary_search(&source)
                .is_ok_and(|index| !std::mem::replace(&mut sources[index], true))
        };
        for delivery in &self.deliveries {
            if delivery.destination.0 <= 0 || !delivery.source.is_some_and(&mut record_source) {
                return Err(uncertain());
            }
        }
        if self.skipped.is_some()
            || !self
                .unresolved
                .iter()
                .chain(&self.not_sent)
                .copied()
                .all(record_source)
        {
            return Err(uncertain());
        }
        if sources[..command.messages.len()].contains(&false) {
            return Err(uncertain());
        }
        Ok(())
    }
}

#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    fn bot(&self) -> BotId;
    fn protocol(&self) -> Protocol;
    /// One attempt. Missing native mappings return a partial Outcome; cancellation
    /// after dispatch and lost responses return Uncertain, never Retryable.
    async fn forward(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError>;
}
