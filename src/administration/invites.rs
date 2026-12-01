//! Invite mutations preserve protocol-specific edit and replacement semantics.
use super::{Error, HttpInvite, NativeInvite, SubscriptionPrice, validate_invite};
#[cfg(any(feature = "bot-api", feature = "telegram"))]
use crate::event::RawFormat;
use crate::{
    model::{BotId, Peer},
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub const MAX_INVITE_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_INVITE_LINK_BYTES: usize = super::MAX_METADATA_BYTES;
pub const INVITE_SUBSCRIPTION_PERIOD: u32 = 2_592_000;

/// Complete link, never fetched or rewritten locally. Debug redacts it.
/// Checks the invite-link shape; Telegram remains authoritative for domain/hash.
/// Deserialized values are checked again before dispatch.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct InviteLink(String);
impl InviteLink {
    pub fn new(value: impl Into<String>) -> Result<Self, TransportError> {
        let link = Self(value.into());
        link.validate()?;
        Ok(link)
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
    pub fn into_inner(self) -> String {
        self.0
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        if valid_link(&self.0) {
            Ok(())
        } else {
            Err(invalid())
        }
    }
}

fn valid_link(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_INVITE_LINK_BYTES
        && !value.contains("...")
        && !value
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '*' || c == '…')
        && link_shape(value)
}

fn link_shape(value: &str) -> bool {
    let parsed = url::Url::parse(value).or_else(|_| url::Url::parse(&format!("https://{value}")));
    let Ok(url) = parsed else {
        return false;
    };
    if !url.username().is_empty() || url.password().is_some() {
        return false;
    }
    match url.scheme() {
        "http" | "https" if url.host_str().is_some() => url
            .path()
            .strip_prefix("/+")
            .or_else(|| url.path().strip_prefix("/joinchat/"))
            .is_some_and(|hash| !hash.is_empty() && !hash.contains('/')),
        "tg" if (url.host_str() == Some("join") && matches!(url.path(), "" | "/"))
            || (url.host_str().is_none() && url.path() == "join") =>
        {
            let mut hashes = url.query_pairs().filter(|(key, _)| key == "invite");
            hashes.next().is_some_and(|(_, hash)| !hash.is_empty()) && hashes.next().is_none()
        }
        _ => false,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InviteCommand {
    pub bot: BotId,
    pub chat: Peer,
    pub operation: InviteOperation,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum InviteOperation {
    Mtproto(NativeInviteAction),
    BotApi(HttpInviteAction),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum NativeInviteAction {
    /// Creates an additional link; never enables legacy bulk revocation.
    Create(NativeInviteCreate),
    Edit {
        link: InviteLink,
        changes: NativeInviteChanges,
    },
    Revoke {
        link: InviteLink,
    },
}
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeInviteCreate {
    pub title: Option<String>,
    pub expire_date: Option<u64>,
    pub usage_limit: Option<u32>,
    pub request_needed: bool,
    pub subscription: Option<SubscriptionPrice>,
}
/// Native omitted fields are unchanged; explicit zero/empty clears a field.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeInviteChanges {
    pub title: Option<String>,
    pub expire_date: Option<u64>,
    pub usage_limit: Option<u32>,
    pub request_needed: Option<bool>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HttpInviteAction {
    /// Replaces and revokes the bot's previous primary link.
    ReplacePrimary,
    Create(HttpInvitePolicy),
    /// Full policy replacement, including removal of omitted expiry/limit.
    Edit {
        link: InviteLink,
        policy: HttpInvitePolicy,
    },
    CreateSubscription {
        name: String,
        price: SubscriptionPrice,
    },
    /// Only the name can be edited; empty clears it.
    EditSubscription {
        link: InviteLink,
        name: String,
    },
    Revoke {
        link: InviteLink,
    },
}
/// Complete HTTP policy, not a patch. Empty name and None expiry/limit clear them.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpInvitePolicy {
    pub name: String,
    pub expire_date: Option<u64>,
    pub admission: HttpInviteAdmission,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HttpInviteAdmission {
    Open { member_limit: Option<u32> },
    Approval,
}

macro_rules! redacted_debug {
    ($($name:ident),+ $(,)?) => {$(impl std::fmt::Debug for $name {
        fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result { f.write_str(concat!(stringify!($name),"([redacted])")) }
    })+};
}
redacted_debug!(
    InviteLink,
    InviteOperation,
    NativeInviteAction,
    NativeInviteCreate,
    NativeInviteChanges,
    HttpInviteAction,
    HttpInvitePolicy,
    InviteState
);

fn invalid() -> TransportError {
    TransportError::Invalid("invalid invite command context or fields".into())
}
fn title(value: &str) -> bool {
    value.len() <= 128 && value.chars().count() <= 32 && !value.chars().any(char::is_control)
}
fn date(value: u64) -> bool {
    value <= i32::MAX as u64
}
fn native_fields(
    name: Option<&str>,
    expiry: Option<u64>,
    limit: Option<u32>,
    approval: bool,
) -> bool {
    name.is_none_or(title)
        && expiry.is_none_or(date)
        && limit.is_none_or(|v| v <= i32::MAX as u32)
        && !(approval && limit.is_some_and(|v| v > 0))
}
fn http_policy(policy: &HttpInvitePolicy) -> bool {
    title(&policy.name)
        && policy.expire_date.is_none_or(date)
        && match policy.admission {
            HttpInviteAdmission::Open { member_limit } => {
                member_limit.is_none_or(|v| (1..=99_999).contains(&v))
            }
            HttpInviteAdmission::Approval => true,
        }
}
impl InviteCommand {
    pub fn protocol(&self) -> Protocol {
        match self.operation {
            InviteOperation::Mtproto(_) => Protocol::Native,
            InviteOperation::BotApi(_) => Protocol::BotApi,
        }
    }
    pub fn target_link(&self) -> Option<&InviteLink> {
        match &self.operation {
            InviteOperation::Mtproto(
                NativeInviteAction::Edit { link, .. } | NativeInviteAction::Revoke { link },
            )
            | InviteOperation::BotApi(
                HttpInviteAction::Edit { link, .. }
                | HttpInviteAction::EditSubscription { link, .. }
                | HttpInviteAction::Revoke { link },
            ) => Some(link),
            _ => None,
        }
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.bot.0 <= 0
            || self.bot != bot
            || self.protocol() != protocol
            || !matches!(self.chat,Peer::Group(id)|Peer::Channel(id) if id>0)
            || (protocol == Protocol::BotApi && self.chat.bot_api_id().is_none())
        {
            return Err(invalid());
        }
        if let Some(link) = self.target_link() {
            link.validate()?;
        }
        let channel = matches!(self.chat, Peer::Channel(_));
        let valid = match &self.operation {
            InviteOperation::Mtproto(NativeInviteAction::Create(v)) => {
                native_fields(
                    v.title.as_deref(),
                    v.expire_date,
                    v.usage_limit,
                    v.request_needed,
                ) && v.subscription.as_ref().is_none_or(|p| {
                    channel
                        && p.period == INVITE_SUBSCRIPTION_PERIOD
                        && p.stars > 0
                        && p.stars <= i64::MAX as u64
                })
            }
            InviteOperation::Mtproto(NativeInviteAction::Edit { changes: v, .. }) => {
                native_fields(
                    v.title.as_deref(),
                    v.expire_date,
                    v.usage_limit,
                    v.request_needed == Some(true),
                ) && (v.title.is_some()
                    || v.expire_date.is_some()
                    || v.usage_limit.is_some()
                    || v.request_needed.is_some())
            }
            InviteOperation::BotApi(
                HttpInviteAction::Create(v) | HttpInviteAction::Edit { policy: v, .. },
            ) => http_policy(v),
            InviteOperation::BotApi(HttpInviteAction::CreateSubscription { name, price }) => {
                channel
                    && title(name)
                    && price.period == INVITE_SUBSCRIPTION_PERIOD
                    && (1..=10_000).contains(&price.stars)
            }
            InviteOperation::BotApi(HttpInviteAction::EditSubscription { name, .. }) => {
                channel && title(name)
            }
            _ => true,
        };
        if valid { Ok(()) } else { Err(invalid()) }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum InviteState {
    Mtproto {
        invite: NativeInvite,
        replacement: Option<NativeInvite>,
    },
    BotApi {
        invite: HttpInvite,
    },
    /// exportChatInviteLink returns only a string; no creator/date is invented.
    BotApiPrimary {
        link: InviteLink,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InviteOutcome {
    pub command: InviteCommand,
    pub state: InviteState,
    /// Exact HTTP envelope or the complete native method response, including users.
    pub raw: RawResponse,
}
impl InviteOutcome {
    /// Validate the command and require a decoder that can check the retained
    /// wire response. A typed projection alone is not a confirmation.
    pub fn validate(&self) -> Result<(), Error> {
        self.command
            .validate(self.command.bot, self.command.protocol())
            .map_err(|_| Error)?;
        if self.raw.bytes.is_empty() || self.raw.bytes.len() > MAX_INVITE_RESPONSE_BYTES {
            return Err(Error);
        }
        let decoded = self.decode_state()?;
        if decoded != self.state {
            return Err(Error);
        }
        self.command.validate_projection(&decoded)
    }

    fn decode_state(&self) -> Result<InviteState, Error> {
        match self.raw.format {
            #[cfg(feature = "bot-api")]
            RawFormat::BotApi => {
                crate::bot_api::administration::decode_invite_state(&self.command, &self.raw.bytes)
                    .map_err(|_| Error)
            }
            #[cfg(feature = "telegram")]
            RawFormat::Mtproto { layer } if layer == crate::telegram::LAYER as u32 => {
                crate::telegram::administration::decode_invite_state(&self.command, &self.raw.bytes)
                    .map_err(|_| Error)
            }
            _ => Err(Error),
        }
    }
}

impl InviteCommand {
    // Dispatch already checked the command, protocol and wire size, and built
    // the projection from that response. Stored outcomes must re-decode it.
    #[cfg(any(feature = "bot-api", feature = "telegram"))]
    pub(crate) fn confirm(
        &self,
        state: InviteState,
        raw: RawResponse,
    ) -> Result<InviteOutcome, Error> {
        self.validate_projection(&state)?;
        Ok(InviteOutcome {
            command: self.clone(),
            state,
            raw,
        })
    }

    fn validate_projection(&self, state: &InviteState) -> Result<(), Error> {
        let target = self.target_link();
        let matches_link = |observed: &str| {
            target.map_or_else(|| valid_link(observed), |link| link.as_str() == observed)
        };
        match (&self.operation, state) {
            (
                InviteOperation::Mtproto(action),
                InviteState::Mtproto {
                    invite,
                    replacement,
                },
            ) => {
                validate_invite(&invite.link, invite.creator, &invite.title)?;
                if !matches_link(&invite.link) {
                    return Err(Error);
                }
                let revoke = matches!(action, NativeInviteAction::Revoke { .. });
                if invite.revoked != revoke {
                    return Err(Error);
                }
                if let NativeInviteAction::Create(options) = action
                    && (invite.creator.0 != self.bot.0
                        || invite.permanent
                        || invite.subscription != options.subscription
                        || invite.request_needed != options.request_needed
                        || invite.expire_date.unwrap_or(0) != options.expire_date.unwrap_or(0)
                        || invite.usage_limit.unwrap_or(0) != options.usage_limit.unwrap_or(0))
                {
                    return Err(Error);
                }
                if let NativeInviteAction::Edit { changes, .. } = action
                    && (changes
                        .request_needed
                        .is_some_and(|expected| expected != invite.request_needed)
                        || changes
                            .expire_date
                            .is_some_and(|expected| expected != invite.expire_date.unwrap_or(0))
                        || changes
                            .usage_limit
                            .is_some_and(|expected| expected != invite.usage_limit.unwrap_or(0)))
                {
                    return Err(Error);
                }
                if let Some(new) = replacement {
                    validate_invite(&new.link, new.creator, &new.title)?;
                    if !revoke || new.revoked || new.link == invite.link || !valid_link(&new.link) {
                        return Err(Error);
                    }
                }
            }
            (
                InviteOperation::BotApi(HttpInviteAction::ReplacePrimary),
                InviteState::BotApiPrimary { .. },
            ) => {} // The wire decoder constructs a checked InviteLink.
            (InviteOperation::BotApi(action), InviteState::BotApi { invite }) => {
                validate_invite(&invite.link, invite.creator, &invite.name)?;
                if invite.creator.0 != self.bot.0 || !matches_link(&invite.link) {
                    return Err(Error);
                }
                if invite.is_revoked != matches!(action, HttpInviteAction::Revoke { .. }) {
                    return Err(Error);
                }
                if invite.member_limit.is_some_and(|limit| {
                    invite.creates_join_request || !(1..=99_999).contains(&limit)
                }) || !matches!(
                    (invite.subscription_period, invite.subscription_price),
                    (None, None) | (Some(1..), Some(1..))
                ) {
                    return Err(Error);
                }
                match action {
                    HttpInviteAction::ReplacePrimary => return Err(Error),
                    HttpInviteAction::Create(policy) | HttpInviteAction::Edit { policy, .. } => {
                        let member_limit = match policy.admission {
                            HttpInviteAdmission::Open { member_limit } => member_limit,
                            HttpInviteAdmission::Approval => None,
                        };
                        if invite.is_primary
                            || invite.subscription_period.is_some()
                            || invite.subscription_price.is_some()
                            || invite.creates_join_request
                                != matches!(policy.admission, HttpInviteAdmission::Approval)
                            || invite.expire_date.unwrap_or(0) != policy.expire_date.unwrap_or(0)
                            || invite.member_limit != member_limit
                        {
                            return Err(Error);
                        }
                    }
                    HttpInviteAction::CreateSubscription { price, .. } => {
                        if invite.is_primary
                            || invite.subscription_period != Some(price.period)
                            || invite.subscription_price != Some(price.stars)
                            || invite.creates_join_request
                        {
                            return Err(Error);
                        }
                    }
                    HttpInviteAction::EditSubscription { .. } => {
                        if invite.is_primary
                            || invite.subscription_period.is_none()
                            || invite.subscription_price.is_none()
                        {
                            return Err(Error);
                        }
                    }
                    HttpInviteAction::Revoke { .. } => {}
                }
            }
            _ => return Err(Error),
        }
        Ok(())
    }
}

/// Single attempt. Lost mutation responses remain uncertain and are never retried.
#[async_trait::async_trait]
pub trait InviteTransport: Send + Sync {
    async fn manage_invite(
        &self,
        command: &InviteCommand,
        cancel: &CancellationToken,
    ) -> Result<InviteOutcome, TransportError>;
}
