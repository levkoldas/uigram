//! Mini App data, write-access events and durable responses to signed query IDs.
use crate::{
    engine::{Engine, EngineError},
    event::RawFormat,
    inline::ResultItem,
    model::{BotId, Scope, Screen, Target, UserId},
    operation,
    receipt::{
        HttpObject, MAX_INLINE_TL_BYTES, MAX_NATIVE_INLINE_ID_ENCODED, Protocol, http_success,
        valid_native_inline_id_bytes,
    },
    store::{OperationId, State},
    transport::{RawResponse, TransportError},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use tokio_util::sync::CancellationToken;

pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;
pub const MAX_RESPONSE_BYTES: usize = 65536;
pub(crate) const MAX_NATIVE_RESPONSE_BYTES: usize = 8 + MAX_INLINE_TL_BYTES;

fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("Mini App response lacks a valid confirmation".into())
}
fn bounded(value: &str, max: usize) -> bool {
    value.len() <= max
}

/// Untrusted client data from a reply-keyboard Mini App. Neither field proves
/// which application or button produced it; authorize using the envelope actor.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Data {
    pub data: String,
    pub button_text: String,
}
impl Data {
    pub fn validate(&self) -> Result<(), TransportError> {
        if !bounded(&self.data, 4096) || !bounded(&self.button_text, 4096) {
            return Err(invalid("Mini App data exceeds its resource bounds"));
        }
        Ok(())
    }
}
impl std::fmt::Debug for Data {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MiniAppData").finish_non_exhaustive()
    }
}

/// An observed permission grant. This is not a current permission lookup or
/// authorization for an application action. Unknown HTTP flags remain absent.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteAccess {
    pub from_request: Option<bool>,
    pub from_attachment_menu: Option<bool>,
    pub web_app_name: Option<String>,
    pub native_app_id: Option<i64>,
    pub login_domain: Option<String>,
}
impl WriteAccess {
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.native_app_id == Some(0)
            || [&self.web_app_name, &self.login_domain]
                .into_iter()
                .flatten()
                .any(|v| !bounded(v, 4096))
        {
            return Err(invalid("invalid Mini App write-access metadata"));
        }
        Ok(())
    }
}
impl std::fmt::Debug for WriteAccess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MiniAppWriteAccess").finish_non_exhaustive()
    }
}

/// A webview query ID is an opaque string on BOTH protocols. It arrives through
/// the application's backend in signed init data, not through a bot update.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Query {
    pub bot: BotId,
    pub protocol: Protocol,
    pub id: String,
    pub actor: Option<UserId>,
}
impl std::fmt::Debug for Query {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MiniAppQuery")
            .field("bot", &self.bot)
            .finish_non_exhaustive()
    }
}
impl Query {
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.bot.0 <= 0 || self.actor.is_some_and(|u| u.0 <= 0) || !valid_opaque_id(&self.id) {
            return Err(invalid("invalid Mini App query identity"));
        }
        Ok(())
    }
    /// Stable across callers, restarts and protocol choices. Changing the result
    /// or adapter cannot acquire an independent claim for the same remote query.
    pub fn operation_id(&self) -> OperationId {
        let mut hash = Sha256::new();
        hash.update(b"uigram:mini-app-query\0");
        hash.update(self.bot.0.to_le_bytes());
        hash.update(self.id.as_bytes());
        let digest = hash.finalize();
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&digest[..16]);
        // RFC 9562 custom UUID, with 122 digest bits retained.
        bytes[6] = (bytes[6] & 0x0f) | 0x80;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        OperationId(uuid::Uuid::from_bytes(bytes))
    }
    #[cfg(feature = "security")]
    fn from_init(
        bot: BotId,
        protocol: Protocol,
        init: &crate::security::VerifiedInitData,
    ) -> Result<Self, crate::security::VerificationError> {
        let id = init
            .fields
            .get("query_id")
            .filter(|id| valid_opaque_id(id))
            .ok_or(crate::security::VerificationError::Invalid)?;
        Ok(Self {
            bot,
            protocol,
            id: id.clone(),
            actor: init.user.as_ref().map(|u| UserId(u.id)),
        })
    }
    /// Verify Telegram's signature for `bot` in the selected environment.
    /// `protocol` selects how to answer; it is not part of the signed data.
    #[cfg(feature = "security")]
    pub fn verify_signature(
        data: &str,
        bot: BotId,
        protocol: Protocol,
        environment: crate::security::MiniAppEnvironment,
        now: u64,
        max_age: u64,
    ) -> Result<(Self, crate::security::VerifiedInitData), crate::security::VerificationError> {
        let init =
            crate::security::verify_mini_app_signature(data, bot, environment, now, max_age)?;
        Ok((Self::from_init(bot, protocol, &init)?, init))
    }
    /// Authenticate raw initData, retain its metadata, and bind the response to
    /// the bot identified by the token. Absence of query_id is a valid launch
    /// context but cannot be answered through this API.
    /// `protocol` selects how to answer; it is not part of the signed data.
    #[cfg(feature = "security")]
    pub fn verify(
        data: &str,
        bot_token: &str,
        protocol: Protocol,
        now: u64,
        max_age: u64,
    ) -> Result<(Self, crate::security::VerifiedInitData), crate::security::VerificationError> {
        use crate::security::VerificationError::Invalid;

        let bot = bot_token
            .split_once(':')
            .filter(|(id, secret)| {
                !id.is_empty()
                    && id.bytes().all(|byte| byte.is_ascii_digit())
                    && !secret.is_empty()
                    && !secret.chars().any(|c| c.is_whitespace() || c.is_control())
            })
            .and_then(|(id, _)| id.parse().ok())
            .filter(|id| *id > 0)
            .map(BotId)
            .ok_or(Invalid)?;
        let init = crate::security::verify_mini_app(data, bot_token, now, max_age)?;
        Ok((Self::from_init(bot, protocol, &init)?, init))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Command {
    pub query: Query,
    pub result: ResultItem,
}
impl PartialEq for Command {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
            || (self.query == other.query
                && matches!(self.result.same_intent(&other.result), Ok(true)))
    }
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate_definition(bot, protocol)?;
        operation::Command::validate_at(self, crate::text::unix_now())
    }

    pub(crate) fn validate_definition(
        &self,
        bot: BotId,
        protocol: Protocol,
    ) -> Result<(), TransportError> {
        self.query.validate()?;
        if self.query.bot != bot {
            return Err(invalid("Mini App query belongs to another bot"));
        }
        if self.query.protocol != protocol {
            return Err(invalid("Mini App query belongs to another protocol"));
        }
        self.result.validate_definition(bot)?;
        self.result.validate_widget_protocol(protocol)
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "mini-app-response:";
    const VIEWPORT: &'static str = "mini-app-response";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + 32768;
    fn id(&self) -> OperationId {
        self.query.operation_id()
    }
    fn bot(&self) -> BotId {
        self.query.bot
    }
    fn protocol(&self) -> Protocol {
        self.query.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate_definition(bot, protocol)
    }
    fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.result
            .message
            .content
            .validate_dates_at(now)
            .map_err(|e| invalid(&e.to_string()))
    }
}

/// Confirmed publication, including the legitimate case where Telegram does not
/// return an editable inline identity. Raw confirmation remains available.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: Command,
    pub inline_message_id: Option<String>,
    pub raw: RawResponse,
}
impl std::fmt::Debug for Outcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MiniAppOutcome")
            .field("editable", &self.inline_message_id.is_some())
            .finish_non_exhaustive()
    }
}

pub(crate) fn http_inline_id(bytes: &[u8]) -> Result<Option<Cow<'_, str>>, TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let result: &RawValue = http_success(bytes).ok_or_else(uncertain)?;
    http_result_inline_id(result).ok_or_else(uncertain)
}

/// Decode the named `SentWebAppMessage` after its HTTP envelope is checked.
/// An absent or null identity is valid; a malformed result is not.
pub(crate) fn http_result_inline_id(result: &RawValue) -> Option<Option<Cow<'_, str>>> {
    #[derive(Deserialize)]
    struct Sent<'a> {
        #[serde(borrow)]
        inline_message_id: Option<Id<'a>>,
    }
    #[derive(Deserialize)]
    #[serde(transparent)]
    struct Id<'a>(#[serde(borrow)] Cow<'a, str>);

    let HttpObject(Sent { inline_message_id }) = serde_json::from_str(result.get()).ok()?;
    match inline_message_id {
        Some(Id(id)) if crate::receipt::valid_inline_id(&id) => Some(Some(id)),
        Some(_) => None,
        None => Some(None),
    }
}

/// `webViewMessageSent` and its two possible inline IDs are fixed-width.
/// Verify the complete original acknowledgement without relying on a TL layer.
pub(crate) fn native_reply_inline_id(bytes: &[u8]) -> Result<Option<&[u8]>, TransportError> {
    if bytes.len() > MAX_NATIVE_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let (tag, rest) = bytes.split_first_chunk::<4>().ok_or_else(uncertain)?;
    let (flags, inline) = rest.split_first_chunk::<4>().ok_or_else(uncertain)?;
    if u32::from_le_bytes(*tag) != 0x0c94_511c {
        return Err(uncertain());
    }
    match u32::from_le_bytes(*flags) {
        0 if inline.is_empty() => return Ok(None),
        1 => {}
        _ => return Err(uncertain()),
    }
    valid_native_inline_id_bytes(inline)
        .then_some(Some(inline))
        .ok_or_else(uncertain)
}

fn matches_native_reply(bytes: &[u8], claimed: Option<&str>) -> Result<bool, TransportError> {
    match (native_reply_inline_id(bytes)?, claimed) {
        (None, None) => Ok(true),
        (Some(bytes), Some(id)) => {
            let mut encoded = [0; MAX_NATIVE_INLINE_ID_ENCODED];
            Ok(URL_SAFE_NO_PAD
                .encode_slice(bytes, &mut encoded)
                .is_ok_and(|len| &encoded[..len] == id.as_bytes()))
        }
        _ => Ok(false),
    }
}

fn valid_opaque_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 4096 && !id.contains('\0')
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate_definition(self.command.query.bot, self.command.query.protocol)
            .map_err(|_| uncertain())?;
        let protocol = self.command.query.protocol;
        let bytes = &self.raw.bytes;
        let claimed = self.inline_message_id.as_deref();
        let confirmed = match self.raw.format {
            RawFormat::BotApi
                if protocol == Protocol::BotApi
                    && !bytes.is_empty()
                    && bytes.len() <= MAX_RESPONSE_BYTES =>
            {
                let inline = claimed
                    .map(|id| protocol.inline_id_payload(id).ok_or_else(uncertain))
                    .transpose()?;
                http_inline_id(bytes)?.as_deref() == inline
            }
            RawFormat::Mtproto { layer: 1.. } if protocol == Protocol::Native => {
                // The exact base64 comparison also checks the payload's shape.
                let inline = claimed
                    .map(|id| {
                        id.strip_prefix(protocol.inline_prefix())
                            .ok_or_else(uncertain)
                    })
                    .transpose()?;
                matches_native_reply(bytes, inline)?
            }
            _ => false,
        };
        if !confirmed {
            return Err(uncertain());
        }
        Ok(())
    }
    pub fn scope(&self) -> Result<Option<Scope>, TransportError> {
        self.validate()?;
        Ok(self.inline_message_id.as_ref().map(|id| Scope {
            bot: self.command.query.bot,
            target: Target::Inline { id: id.clone() },
            owner: self.command.query.actor,
            viewport: "main".into(),
        }))
    }
    /// Adopt confirmed editable content without sending or overwriting existing
    /// state. Returns None when Telegram confirmed publication without an ID.
    pub async fn initialize(
        &self,
        engine: &Engine,
        screen_id: impl Into<String>,
        cancel: &CancellationToken,
    ) -> Result<Option<State>, EngineError> {
        let Some(scope) = self.scope().map_err(EngineError::Transport)? else {
            return Ok(None);
        };
        engine
            .initialize_inline(
                &scope,
                Screen::new(screen_id, [self.command.result.message.clone()]),
                cancel,
            )
            .await
            .map(Some)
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
    fn preserves(&self, partial: &Self) -> bool {
        self == partial
    }
}
