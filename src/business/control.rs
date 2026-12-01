//! Durable business profile/message controls and transient activity indications.
use super::Account;
use crate::{
    event::RawFormat,
    model::{BotId, MessageId, Peer, UserId},
    operation,
    receipt::Protocol,
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("business control lacks a valid acknowledgement".into())
}
/// A failed preflight read cannot establish an uncertain mutation.
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn read_error(error: TransportError) -> TransportError {
    match error {
        TransportError::Uncertain(_) => {
            TransportError::Retryable("business preflight interrupted".into())
        }
        TransportError::NotFound | TransportError::NotModified => {
            invalid("business preflight returned no usable identity")
        }
        other => other,
    }
}

pub(crate) fn validate_account(
    account: &Account,
    protocol: Protocol,
) -> Result<(), TransportError> {
    account.validate(protocol)?;
    if Peer::User(account.owner.0).bot_api_id().is_none() {
        return Err(invalid("invalid business owner"));
    }
    Ok(())
}

fn valid_recipient(account: &Account, recipient: UserId) -> bool {
    recipient != account.owner && Peer::User(recipient.0).bot_api_id().is_some()
}

/// Complete gift-acceptance settings, including transfers originating in channels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GiftSettings {
    pub show_button: bool,
    pub unlimited: bool,
    pub limited: bool,
    pub unique: bool,
    pub premium_subscription: bool,
    pub from_channels: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    /// Replaces both names; an empty last name clears it.
    Name {
        first: String,
        last: String,
    },
    /// Empty clears the bio. Native limits are server-configured; HTTP permits 140 characters.
    Bio {
        text: String,
    },
    /// Empty removes the editable username. Availability remains server-controlled.
    Username {
        username: String,
    },
    GiftSettings(GiftSettings),
    /// Native readHistory acknowledges the read boundary through this message.
    Read {
        recipient: UserId,
        through: MessageId,
    },
    /// Explicit message identity for both pin and unpin; no implicit latest-message operation.
    SetPinned {
        recipient: UserId,
        message: MessageId,
        pinned: bool,
    },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Right {
    Name,
    Bio,
    Username,
    GiftSettings,
    ProfilePhoto,
    Read,
    /// Telegram exposes no dedicated pin/activity flag. The server decides eligibility.
    Server,
}
impl Action {
    pub fn right(&self) -> Right {
        match self {
            Self::Name { .. } => Right::Name,
            Self::Bio { .. } => Right::Bio,
            Self::Username { .. } => Right::Username,
            Self::GiftSettings(_) => Right::GiftSettings,
            Self::Read { .. } => Right::Read,
            Self::SetPinned { .. } => Right::Server,
        }
    }
    pub fn recipient(&self) -> Option<UserId> {
        match self {
            Self::Read { recipient, .. } | Self::SetPinned { recipient, .. } => Some(*recipient),
            _ => None,
        }
    }
    fn validate(&self, account: &Account, protocol: Protocol) -> Result<(), TransportError> {
        if self
            .recipient()
            .is_some_and(|recipient| !valid_recipient(account, recipient))
        {
            return Err(invalid("business recipient must be another private user"));
        }
        let name = |s: &str| s.chars().count() <= 64 && !s.chars().any(char::is_control);
        let valid = match self {
            Self::Name { first, last } => !first.trim().is_empty() && name(first) && name(last),
            Self::Bio { text } => {
                text.len() <= 4096
                    && !text.chars().any(char::is_control)
                    && (protocol == Protocol::Native || text.chars().count() <= 140)
            }
            Self::Username { username } => {
                (username.is_empty()
                    || (username.len() <= 32
                        && (protocol == Protocol::BotApi || username.len() >= 5)))
                    && username
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            }
            Self::GiftSettings(_) => true,
            Self::Read { through, .. } => through.0 > 0,
            Self::SetPinned { message, .. } => message.0 > 0,
        };
        if !valid {
            return Err(invalid("invalid business control fields"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: OperationId,
    pub bot: BotId,
    pub account: Account,
    pub action: Action,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        validate_account(&self.account, protocol)?;
        if bot.0 <= 0 || self.bot != bot || self.id.0.is_nil() {
            return Err(invalid(
                "invalid business control bot or operation identity",
            ));
        }
        self.action.validate(&self.account, protocol)
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "business-control:";
    const VIEWPORT: &'static str = "business-control";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + 32768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        self.account.connection.protocol()
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, _: u64) -> Result<(), TransportError> {
        self.validate(self.bot, self.account.connection.protocol())
    }
}

/// Acknowledges this RPC; it is not a permanent account/message state snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: Command,
    pub raw: RawResponse,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        let protocol = self.command.account.connection.protocol();
        self.command
            .validate(self.command.bot, protocol)
            .map_err(|_| uncertain())?;
        validate_raw(protocol, &self.raw)?;
        if let RawFormat::Mtproto { layer } = self.raw.format {
            return validate_native(&self.command, layer, &self.raw.bytes);
        }
        Ok(())
    }
}

fn validate_native(command: &Command, layer: u32, bytes: &[u8]) -> Result<(), TransportError> {
    #[cfg(feature = "telegram")]
    if layer == crate::telegram::LAYER as u32 {
        return crate::telegram::business_control::validate_acknowledgement(command, bytes);
    }
    // These layer-233 replies can be verified without a generated TL decoder.
    // https://core.telegram.org/method/messages.readHistory
    if layer != 233 {
        return Err(uncertain());
    }
    let valid = match &command.action {
        Action::Read { .. } => matches!(
            bytes.as_chunks::<4>(),
            ([tag, pts, count], []) if u32::from_le_bytes(*tag) == 0x84d1_9185
                && i32::from_le_bytes(*pts) >= 0
                && i32::from_le_bytes(*count) >= 0
        ),
        _ => false,
    };
    valid.then_some(()).ok_or_else(uncertain)
}

pub(crate) fn validate_raw(protocol: Protocol, raw: &RawResponse) -> Result<(), TransportError> {
    if raw.bytes.is_empty()
        || raw.bytes.len() > MAX_RESPONSE_BYTES
        || !matches!(
            (protocol, &raw.format),
            (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                | (Protocol::BotApi, RawFormat::BotApi)
        )
    {
        return Err(uncertain());
    }
    if protocol == Protocol::BotApi && !crate::receipt::http_boolean_acknowledged(&raw.bytes) {
        return Err(uncertain());
    }
    Ok(())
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActivityKind {
    Typing,
    UploadPhoto,
    RecordVideo,
    UploadVideo,
    RecordVoice,
    UploadVoice,
    UploadDocument,
    ChooseSticker,
    FindLocation,
    RecordVideoNote,
    UploadVideoNote,
    /// Native-only activity variants.
    Cancel,
    ChooseContact,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Activity {
    pub bot: BotId,
    pub account: Account,
    pub recipient: UserId,
    pub kind: ActivityKind,
    /// Native upload progress, 0–100. HTTP has no progress parameter.
    pub progress: Option<u8>,
}
impl Activity {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        validate_account(&self.account, protocol)?;
        if bot.0 <= 0
            || self.bot != bot
            || !valid_recipient(&self.account, self.recipient)
            || self.progress.is_some_and(|v| v > 100)
        {
            return Err(invalid("invalid business activity identity or progress"));
        }
        if self.progress.is_some()
            && !matches!(
                self.kind,
                ActivityKind::UploadPhoto
                    | ActivityKind::UploadVideo
                    | ActivityKind::UploadVoice
                    | ActivityKind::UploadDocument
                    | ActivityKind::UploadVideoNote
            )
        {
            return Err(invalid("progress requires an upload activity"));
        }
        if protocol == Protocol::BotApi
            && (self.progress.is_some()
                || matches!(
                    self.kind,
                    ActivityKind::Cancel | ActivityKind::ChooseContact
                ))
        {
            return Err(TransportError::Unsupported(
                "HTTP cannot express this business activity or progress".into(),
            ));
        }
        Ok(())
    }
}
/// Transient status is deliberately outside the durable command journal. Each
/// call sends one indication; the caller owns heartbeat timing and cancellation.
#[async_trait::async_trait]
pub trait ActivityTransport: Send + Sync {
    async fn activity(
        &self,
        request: &Activity,
        cancel: &CancellationToken,
    ) -> Result<RawResponse, TransportError>;
}
