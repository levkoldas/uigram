//! Suggested-post decisions and lifecycle observations.
use crate::{
    event::RawFormat,
    model::{BotId, MessageId, Peer, Scope, Target, ValidationError},
    operation,
    receipt::Protocol,
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};

pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
/// Exact HTTP limit in seconds; the documentation also labels this “30 days”.
pub const HTTP_MAX_FUTURE_SECONDS: u64 = 2_678_400;

/// Outgoing offer amount. TON uses integer nanograms, never floating point.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Price {
    Stars(i64),
    Ton(i64),
}

/// Send-only terms. `Some(Terms::default())` proposes an unpaid post without a
/// publication date; omitting terms sends an ordinary message.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Terms {
    pub price: Option<Price>,
    pub send_date: Option<i32>,
}
impl Terms {
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        if self.send_date.is_some_and(|date| date <= 0) {
            return Err(invalid());
        }
        let valid = match self.price {
            None => true,
            Some(Price::Stars(n)) => {
                n > 0 && (protocol == Protocol::Native || (5..=100_000).contains(&n))
            }
            Some(Price::Ton(n)) => {
                n > 0
                    && (protocol == Protocol::Native
                        || (10_000_000..=10_000_000_000_000).contains(&n))
            }
        };
        if !valid {
            return Err(invalid());
        }
        Ok(())
    }

    /// Dispatch-time validation only. Native ranges are server-configured; HTTP
    /// dates have a documented fixed range. Old receipts remain readable.
    pub fn validate_at(&self, protocol: Protocol, now: u64) -> Result<(), TransportError> {
        self.validate(protocol)?;
        if protocol == Protocol::BotApi
            && let Some(date) = self.send_date
            && !(date as u64)
                .checked_sub(now)
                .is_some_and(|delay| (300..=HTTP_MAX_FUTURE_SECONDS).contains(&delay))
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub fn validate_context(&self, scope: &Scope) -> Result<(), ValidationError> {
        self.validate(Protocol::Native)
            .map_err(|_| ValidationError::SuggestedPost("invalid offer price or date"))?;
        if !matches!(
            scope.target,
            Target::Chat {
                peer: Peer::Channel(_),
                business_connection: None,
                direct_topic: Some(_),
                ..
            } | Target::Chat {
                peer: Peer::Channel(_),
                business_connection: None,
                native_topic: Some(_),
                ..
            }
        ) {
            return Err(ValidationError::SuggestedPost(
                "offers require an explicit linked channel direct-message topic",
            ));
        }
        Ok(())
    }

    pub fn validate_protocol_context(
        &self,
        scope: &Scope,
        protocol: Protocol,
    ) -> Result<(), TransportError> {
        self.validate(protocol)?;
        self.validate_context(scope).map_err(|_| invalid())?;
        let matches = match &scope.target {
            Target::Chat {
                direct_topic,
                native_topic,
                ..
            } => match protocol {
                Protocol::Native => native_topic.is_some() && direct_topic.is_none(),
                Protocol::BotApi => direct_topic.is_some() && native_topic.is_none(),
            },
            _ => false,
        };
        if !matches {
            return Err(invalid());
        }
        Ok(())
    }
}

pub(crate) fn invalid() -> TransportError {
    TransportError::Invalid("invalid suggested-post identity, decision or metadata".into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("suggested-post decision lacks a valid acknowledgement".into())
}

/// The linked direct-messages chat (native monoforum), never its parent channel.
/// Telegram verifies that this channel peer is a direct-messages chat and that
/// the bot has the required administrator right. A topic is inferred from message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Post {
    pub bot: BotId,
    pub protocol: Protocol,
    pub chat: Peer,
    pub message: MessageId,
}
impl Post {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.bot != bot
            || bot.0 <= 0
            || self.protocol != protocol
            || !matches!(self.chat, Peer::Channel(id) if id > 0)
            || self.message.0 <= 0
            || (protocol == Protocol::BotApi && self.chat.bot_api_id().is_none())
        {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    /// Omission preserves an already negotiated publication date.
    Approve {
        send_date: Option<i64>,
    },
    Decline {
        comment: Option<String>,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: OperationId,
    pub post: Post,
    pub action: Action,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.post.validate(bot, protocol)?;
        if self.id.0.is_nil() {
            return Err(invalid());
        }
        match &self.action {
            Action::Approve {
                send_date: Some(date),
            } if *date <= 0 || (protocol == Protocol::Native && i32::try_from(*date).is_err()) => {
                Err(invalid())
            }
            Action::Decline {
                comment: Some(comment),
            } if comment.len() > 128 && comment.chars().nth(128).is_some() => Err(invalid()),
            _ => Ok(()),
        }
    }
    /// Checks time immediately before a new attempt. Confirmed journal replays
    /// do not revalidate old dates. Native scheduling limits are server-configured.
    pub fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.validate(self.post.bot, self.post.protocol)?;
        if self.post.protocol == Protocol::BotApi
            && let Action::Approve {
                send_date: Some(date),
            } = self.action
            && (date as u64).saturating_sub(now) > HTTP_MAX_FUTURE_SECONDS
        {
            return Err(invalid());
        }
        Ok(())
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "suggested-post:";
    const VIEWPORT: &'static str = "suggested-post";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + 32768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.post.bot
    }
    fn protocol(&self) -> Protocol {
        self.post.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.validate_at(now)
    }
}

/// Acknowledgement of this exact RPC, not proof of publication, sufficient
/// balance, earned payment or a refund. Those arrive as independent observations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: Command,
    pub raw: RawResponse,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.post.bot, self.command.post.protocol)
            .map_err(|_| uncertain())?;
        match (&self.raw.format, self.command.post.protocol) {
            (RawFormat::BotApi, Protocol::BotApi) => validate_http_ack(&self.raw.bytes),
            (RawFormat::Mtproto { layer }, Protocol::Native) => {
                validate_native_ack(&self.raw.bytes, *layer)
            }
            _ => Err(uncertain()),
        }
    }
}

pub(crate) fn validate_http_ack(bytes: &[u8]) -> Result<(), TransportError> {
    if bytes.len() <= MAX_RESPONSE_BYTES && crate::receipt::http_boolean_acknowledged(bytes) {
        Ok(())
    } else {
        Err(uncertain())
    }
}

pub(crate) fn validate_native_ack(bytes: &[u8], layer: u32) -> Result<(), TransportError> {
    if bytes.len() <= MAX_RESPONSE_BYTES
        && crate::payment::native_updates_acknowledged(bytes, layer)
    {
        Ok(())
    } else {
        Err(uncertain())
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

/// Observed amounts retain fractional Stars and exact nanograms. Incoming values
/// are not checked against current outgoing offer limits or commission settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Amount {
    Stars(crate::stars::Amount),
    Ton {
        nanograms: i64,
    },
    /// Future HTTP currencies stay observable; complete fields remain in raw.
    Unknown {
        currency: String,
        amount: Option<i64>,
    },
}

/// The protocol's reported state. Native flags are independent; they must not be
/// collapsed into an HTTP state or treated as proof of publication or payment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum State {
    Native { accepted: bool, rejected: bool },
    Pending,
    Approved,
    Declined,
    Unknown(String),
}
impl State {
    pub fn protocol(&self) -> Protocol {
        match self {
            Self::Native { .. } => Protocol::Native,
            _ => Protocol::BotApi,
        }
    }
}

/// Incoming proposal information. Missing price means unpaid; missing date means
/// no fixed publication date. Historical values are not outgoing offer limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Info {
    pub state: State,
    pub price: Option<Amount>,
    pub send_date: Option<i64>,
}
impl Info {
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.send_date.is_some_and(|v| v < 0)
            || matches!(&self.state, State::Unknown(v) if v.is_empty() || v.len() > 128
                || matches!(v.as_str(), "pending" | "approved" | "declined"))
        {
            return Err(invalid());
        }
        if let Some(price) = &self.price {
            price.validate()?;
        }
        Ok(())
    }
}

/// Message-level paid-post evidence, separate from proposal terms and payment
/// service events. HTTP does not identify a currency in `is_paid_post`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PaidPost {
    Native { stars: bool, ton: bool },
    BotApi { is_paid_post: bool },
}
impl PaidPost {
    pub fn protocol(&self) -> Protocol {
        match self {
            Self::Native { .. } => Protocol::Native,
            Self::BotApi { .. } => Protocol::BotApi,
        }
    }
}
impl Amount {
    pub fn validate(&self) -> Result<(), TransportError> {
        match self {
            Self::Stars(value) => {
                value.validate()?;
                if value.total_nanos() < 0 {
                    return Err(invalid());
                }
            }
            Self::Ton { nanograms } if *nanograms < 0 => return Err(invalid()),
            Self::Unknown { currency, amount }
                if currency.is_empty()
                    || currency.len() > 32
                    || matches!(currency.as_str(), "XTR" | "TON")
                    || amount.is_some_and(|n| n < 0) =>
            {
                return Err(invalid());
            }
            _ => {}
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Parent {
    pub peer: Peer,
    pub message: MessageId,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RefundReason {
    PostRemoved,
    PayerRefund,
    Unknown(String),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChangeKind {
    /// Native flags remain independent. HTTP failure currently means insufficient
    /// funds; an approval with this flag requires a new explicit decision later.
    Approval {
        rejected: bool,
        balance_too_low: bool,
        comment: Option<String>,
        send_date: Option<i64>,
        price: Option<Amount>,
    },
    /// The amount Telegram reported; do not infer a gross offer or commission.
    Paid {
        amount: Amount,
    },
    Refunded {
        reason: RefundReason,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    /// Telegram's service-message timestamp, distinct from local admission time.
    pub date: i64,
    pub parent: Option<Parent>,
    /// Native saved peer identifying the monoforum topic. This is not an HTTP
    /// direct_messages_topic_id and must not be cast to one.
    pub native_topic: Option<Peer>,
    pub kind: ChangeKind,
}
impl Change {
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.date < 0
            || self
                .parent
                .is_some_and(|p| p.peer.bare_id() <= 0 || p.message.0 <= 0)
            || self.native_topic.is_some_and(|p| p.bare_id() <= 0)
        {
            return Err(invalid());
        }
        match &self.kind {
            ChangeKind::Approval {
                comment,
                send_date,
                price,
                ..
            } => {
                if comment.as_ref().is_some_and(|s| s.len() > 4096)
                    || send_date.is_some_and(|n| n < 0)
                {
                    return Err(invalid());
                }
                if let Some(price) = price {
                    price.validate()?;
                }
            }
            ChangeKind::Paid { amount } => amount.validate()?,
            ChangeKind::Refunded {
                reason: RefundReason::Unknown(s),
            } if s.is_empty() || s.len() > 256 => return Err(invalid()),
            _ => {}
        }
        Ok(())
    }
}
