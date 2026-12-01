//! Managed-bot credentials, access policy and durable control operations.
//!
//! Token rotation receipts retain a fingerprint, never the credential. Fetch the
//! current token separately and compare it with the receipt before deploying it.
use crate::{
    event::RawFormat,
    model::{BotId, UserId},
    operation,
    receipt::{BoundedVec, HttpObject, Protocol},
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;
pub const MAX_RESPONSE_BYTES: usize = 64 * 1024;
pub(crate) const MAX_TOKEN_BYTES: usize = 512;
pub(crate) const MAX_ACCESS_USERS: usize = 10;

pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("managed-bot operation lacks matching confirmation".into())
}
/// Credential endpoints must never propagate server-supplied text into durable
/// failures or logs: it may contain the child credential, not just our token.
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn clean_error(error: TransportError, read: bool) -> TransportError {
    match error {
        error @ TransportError::FloodWait(_) => error,
        TransportError::Uncertain(_) if read => {
            TransportError::Retryable("managed-bot read interrupted".into())
        }
        TransportError::Uncertain(_) => uncertain(),
        TransportError::Retryable(_) => {
            TransportError::Retryable("managed-bot request can be retried".into())
        }
        TransportError::Forbidden(_) => {
            TransportError::Forbidden("managed-bot request rejected".into())
        }
        TransportError::Unsupported(_) => {
            TransportError::Unsupported("managed-bot operation unavailable".into())
        }
        _ => invalid("managed-bot request rejected"),
    }
}

/// The manager's identity is independent of the managed bot's identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Query {
    pub manager: BotId,
    pub managed: BotId,
    pub protocol: Protocol,
}
impl Query {
    pub fn validate(&self, manager: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.manager.0 <= 0
            || self.managed.0 <= 0
            || self.manager == self.managed
            || self.manager != manager
            || self.protocol != protocol
        {
            return Err(invalid("invalid managed-bot identity or protocol"));
        }
        Ok(())
    }
}

/// A credential is deliberately neither serializable nor printable. Ownership
/// and secret storage remain application responsibilities; `expose` is explicit.
pub struct Token {
    managed: BotId,
    value: String,
}
impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagedBotToken")
            .field("managed", &self.managed)
            .finish_non_exhaustive()
    }
}
impl Token {
    pub fn new(managed: BotId, value: String) -> Result<Self, TransportError> {
        Self::validate_credential(managed, &value)?;
        Ok(Self { managed, value })
    }

    fn validate_credential(managed: BotId, value: &str) -> Result<(), TransportError> {
        if managed.0 <= 0 || value.len() > MAX_TOKEN_BYTES {
            return Err(invalid("invalid managed-bot credential or identity"));
        }
        let valid = value.split_once(':').is_some_and(|(id, key)| {
            !id.is_empty()
                && !id.starts_with('0')
                && id.bytes().all(|c| c.is_ascii_digit())
                && id.parse::<i64>().ok() == Some(managed.0)
                && !key.is_empty()
                && key
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        });
        if !valid {
            return Err(invalid("invalid managed-bot credential or identity"));
        }
        Ok(())
    }
    pub fn managed(&self) -> BotId {
        self.managed
    }
    pub fn expose(&self) -> &str {
        &self.value
    }
    pub fn into_string(self) -> String {
        self.value
    }
    pub fn fingerprint(&self) -> Fingerprint {
        Self::hash_credential(self.managed, &self.value)
    }
    #[cfg(any(feature = "telegram", feature = "bot-api"))]
    pub(crate) fn fingerprint_response(
        managed: BotId,
        value: &str,
    ) -> Result<Fingerprint, TransportError> {
        Self::validate_credential(managed, value).map_err(|_| uncertain())?;
        Ok(Self::hash_credential(managed, value))
    }
    fn hash_credential(managed: BotId, value: &str) -> Fingerprint {
        let mut hash = Sha256::new();
        hash.update(b"uigram.managed-token\0");
        hash.update(managed.0.to_le_bytes());
        hash.update(value.as_bytes());
        Fingerprint(hash.finalize().into())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fingerprint(pub [u8; 32]);

/// A complete replacement of managed-bot access settings. The bot owner always
/// retains access. Public access cannot carry an ignored additional-user list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccessPolicy {
    Public,
    Restricted { additional_users: Vec<UserId> },
}
pub(crate) fn users_valid(users: &[UserId]) -> bool {
    users.len() <= MAX_ACCESS_USERS
        && users.iter().all(|id| id.0 > 0)
        && users
            .iter()
            .enumerate()
            .all(|(i, id)| !users[..i].contains(id))
}
impl AccessPolicy {
    pub fn additional_users(&self) -> &[UserId] {
        match self {
            Self::Public => &[],
            Self::Restricted { additional_users } => additional_users,
        }
    }
    pub fn restricted(&self) -> bool {
        matches!(self, Self::Restricted { .. })
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        if !users_valid(self.additional_users()) {
            return Err(invalid(
                "managed-bot access requires at most ten distinct users",
            ));
        }
        Ok(())
    }
}

/// An observation, not proof that a previously lost write was performed by us.
/// Full server metadata remains available in the bounded protocol response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessSettings {
    pub query: Query,
    pub restricted: bool,
    pub additional_users: Vec<UserId>,
    pub raw: RawResponse,
}

pub(crate) fn http_result<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    crate::receipt::http_success(bytes).ok_or_else(uncertain)
}

pub(crate) fn http_access_projection(bytes: &[u8]) -> Result<(bool, Vec<UserId>), TransportError> {
    #[derive(Deserialize)]
    struct Access {
        is_access_restricted: bool,
        added_users: Option<BoundedVec<HttpObject<User>, MAX_ACCESS_USERS>>,
    }
    #[derive(Deserialize)]
    struct User {
        id: UserId,
    }
    let HttpObject(access): HttpObject<Access> = http_result(bytes)?;
    let additional_users = access
        .added_users
        .map_or_else(Vec::new, |BoundedVec(users)| {
            users.into_iter().map(|HttpObject(user)| user.id).collect()
        });
    if !users_valid(&additional_users) {
        return Err(uncertain());
    }
    Ok((access.is_access_restricted, additional_users))
}

// Bool acknowledgements do not carry an identity or policy. Persist only the
// positive result, never unrelated fields in a success envelope.
pub(crate) const HTTP_ACCESS_ACK: &[u8] = br#"{"ok":true,"result":true}"#;
// https://core.telegram.org/constructor/boolTrue
pub(crate) const NATIVE_ACCESS_ACK: [u8; 4] = 0x9972_75b5u32.to_le_bytes();

fn access_acknowledged(raw: &RawResponse, protocol: Protocol) -> bool {
    match (&raw.format, protocol) {
        (RawFormat::BotApi, Protocol::BotApi) => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Ack {
                ok: bool,
                result: bool,
            }
            let bytes = raw.bytes.as_ref();
            bytes == HTTP_ACCESS_ACK
                || (bytes.len() <= MAX_RESPONSE_BYTES
                    && bytes.trim_ascii_start().starts_with(b"{")
                    && serde_json::from_slice::<Ack>(bytes).is_ok_and(|ack| ack.ok && ack.result))
        }
        (RawFormat::Mtproto { layer: 1.. }, Protocol::Native) => {
            raw.bytes.as_ref() == NATIVE_ACCESS_ACK
        }
        _ => false,
    }
}
impl AccessSettings {
    /// Verify that the access settings match the retained response projection.
    /// Native observations require `telegram` and the codec for the stored layer.
    /// Neither protocol's response identifies the queried bot independently.
    pub fn validate(&self) -> Result<(), TransportError> {
        self.query
            .validate(self.query.manager, self.query.protocol)?;
        let mismatch = || invalid("invalid or mismatched managed-bot access observation");
        if self.raw.bytes.len() > MAX_RESPONSE_BYTES {
            return Err(mismatch());
        }
        let (restricted, additional_users) = match (&self.raw.format, self.query.protocol) {
            (RawFormat::BotApi, Protocol::BotApi) => {
                http_access_projection(&self.raw.bytes).map_err(|_| mismatch())?
            }
            (RawFormat::Mtproto { layer }, Protocol::Native) if *layer > 0 => {
                #[cfg(feature = "telegram")]
                {
                    crate::telegram::managed::access_raw_projection(*layer, &self.raw.bytes)?
                }
                #[cfg(not(feature = "telegram"))]
                return Err(TransportError::Unsupported(
                    "validating native access evidence requires the telegram feature".into(),
                ));
            }
            _ => return Err(mismatch()),
        };
        if self.restricted != restricted || self.additional_users != additional_users {
            return Err(mismatch());
        }
        Ok(())
    }
}

#[async_trait::async_trait]
pub trait ReadTransport: Send + Sync {
    async fn managed_token(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Token, TransportError>;
    async fn managed_access(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<AccessSettings, TransportError>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    RotateToken,
    SetAccess(AccessPolicy),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub id: OperationId,
    pub query: Query,
    pub action: Action,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.query.validate(bot, protocol)?;
        if self.id.0.is_nil() {
            return Err(invalid("invalid managed-bot operation identity"));
        }
        if let Action::SetAccess(policy) = &self.action {
            policy.validate()?;
        }
        Ok(())
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "managed:";
    const VIEWPORT: &'static str = "managed";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + 32768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.query.manager
    }
    fn protocol(&self) -> Protocol {
        self.query.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, _now: u64) -> Result<(), TransportError> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Confirmation {
    /// The validated rotation response returned this token's fingerprint. No raw
    /// token response is persisted. A subsequent read may observe a newer token.
    TokenRotated {
        fingerprint: Fingerprint,
    },
    AccessSet {
        raw: RawResponse,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: Command,
    pub confirmation: Confirmation,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.query.manager, self.command.query.protocol)
            .map_err(|_| uncertain())?;
        match (&self.command.action, &self.confirmation) {
            (Action::RotateToken, Confirmation::TokenRotated { fingerprint })
                if fingerprint.0 != [0; 32] =>
            {
                Ok(())
            }
            (Action::SetAccess(_), Confirmation::AccessSet { raw })
                if access_acknowledged(raw, self.command.query.protocol) =>
            {
                Ok(())
            }
            _ => Err(uncertain()),
        }
    }
    pub fn matches_token(&self, token: &Token) -> bool {
        self.validate().is_ok()
            && self.command.query.managed == token.managed()
            && matches!(self.confirmation, Confirmation::TokenRotated { fingerprint } if fingerprint == token.fingerprint())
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

/// Account-wide notification: Telegram does not identify which property changed.
/// It is not an authenticated user action or permission to deploy the child bot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Updated {
    pub owner: UserId,
    pub bot: BotId,
}
impl Updated {
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.owner.0 <= 0 || self.bot.0 <= 0 || self.owner.0 == self.bot.0 {
            return Err(invalid("invalid managed-bot update identities"));
        }
        Ok(())
    }
}
