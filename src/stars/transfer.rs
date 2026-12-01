//! Business-account Stars transfers with durable form/intent binding.
//!
//! Use [`Journal::transfer`] for recoverable dispatch. Preparation is a read;
//! submission is a mutation. A timeout never authorizes regenerating a payment
//! form or sending the same transfer through another protocol.
use crate::{
    business::Account,
    event::RawFormat,
    model::BotId,
    operation,
    receipt::Protocol,
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub const MAX_FORM_BYTES: usize = 256 * 1024;
pub const MAX_RESPONSE_BYTES: usize = 512 * 1024;
const MAX_VERIFICATION_URL_BYTES: usize = 4096;
pub type Journal = operation::Journal<Command>;
pub type Error = operation::Error<Outcome>;
pub type Status = operation::Status<Outcome>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Resolution = operation::Resolution<Outcome>;
pub use operation::Config;

pub(crate) fn invalid() -> TransportError {
    TransportError::Invalid("invalid business Stars transfer identity or metadata".into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("business Stars transfer has no valid acknowledgement".into())
}
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn access_denied() -> TransportError {
    TransportError::Forbidden("business Stars transfer access denied".into())
}

#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn redact_adapter_error(error: TransportError) -> TransportError {
    match error {
        TransportError::Invalid(_) | TransportError::ChatMigrated { .. } => invalid(),
        TransportError::Forbidden(_) => access_denied(),
        TransportError::Retryable(_) => {
            TransportError::Retryable("business Stars transfer request was not accepted".into())
        }
        TransportError::Uncertain(_) | TransportError::NotModified => uncertain(),
        other => other,
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intent {
    /// Reuse this ID after interruption. A new ID represents a new transfer.
    pub id: OperationId,
    pub bot: BotId,
    pub account: Account,
    /// Whole Stars. HTTP permits 1..=10,000; native uses a positive signed long.
    pub stars: u64,
}
impl Intent {
    pub fn protocol(&self) -> Protocol {
        self.account.connection.protocol()
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.account.validate(protocol).map_err(|_| invalid())?;
        if self.id.0.is_nil()
            || self.bot.0 <= 0
            || self.bot != bot
            || self.stars == 0
            || self.stars > i64::MAX as u64
            || protocol == Protocol::BotApi && self.stars > 10_000
        {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeForm {
    pub id: i64,
    pub dc_id: i32,
    /// Preparation context. Telegram's form reply does not echo the account
    /// or the local operation ID.
    pub intent: Intent,
    /// Original, bounded TL payment form.
    pub raw: RawResponse,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub intent: Intent,
    pub native_form: Option<NativeForm>,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        match protocol {
            Protocol::BotApi if self.native_form.is_none() => self.intent.validate(bot, protocol),
            Protocol::Native => self.validated_native_form(bot).map(drop),
            _ => Err(invalid()),
        }
    }

    pub(crate) fn validated_native_form(&self, bot: BotId) -> Result<&NativeForm, TransportError> {
        self.intent.validate(bot, Protocol::Native)?;
        let form = self.native_form.as_ref().ok_or_else(invalid)?;
        if form.id == 0 || form.dc_id <= 0 || form.intent != self.intent {
            return Err(invalid());
        }
        #[cfg(feature = "telegram")]
        {
            crate::telegram::stars_transfer::validate_form(form)?;
            Ok(form)
        }
        #[cfg(not(feature = "telegram"))]
        Err(TransportError::Unsupported(
            "native Stars forms require a matching TL decoder".into(),
        ))
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Verification {
    /// Telegram's verification URL; never followed automatically.
    pub url: String,
    pub raw: RawResponse,
}

impl Verification {
    pub(crate) fn is_acknowledged(&self) -> bool {
        matches!(self.raw.format, RawFormat::Mtproto { layer: 1.. })
            && Self::wire_url(&self.raw.bytes) == Some(self.url.as_str())
    }

    pub(crate) fn wire_url(bytes: &[u8]) -> Option<&str> {
        // payments.paymentVerificationNeeded contains exactly one TL string.
        let body = bytes.strip_prefix(&0xd841_1139u32.to_le_bytes())?;
        let (encoded, rest) = crate::receipt::split_tl_bytes(body)?;
        if !rest.is_empty() || encoded.len() > MAX_VERIFICATION_URL_BYTES {
            return None;
        }
        let value = std::str::from_utf8(encoded).ok()?;
        if value.chars().any(char::is_control) {
            return None;
        }
        let url = url::Url::parse(value).ok()?;
        (url.scheme() == "https"
            && url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none())
        .then_some(value)
    }
}

pub(crate) fn native_payment_acknowledged(bytes: &[u8], layer: u32) -> bool {
    // payments.paymentResult wraps an Updates object, not a verification URL.
    bytes
        .strip_prefix(&0x4e5f_810du32.to_le_bytes())
        .is_some_and(|updates| crate::payment::native_updates_acknowledged(updates, layer))
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub command: Command,
    /// None when Telegram requests verification rather than confirming transfer.
    pub confirmation: Option<RawResponse>,
    /// Preserve this evidence when resolving a later confirmed outcome.
    pub verification: Option<Verification>,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.intent.bot, self.command.intent.protocol())?;
        let expected = self
            .command
            .native_form
            .as_ref()
            .map_or(&RawFormat::BotApi, |form| &form.raw.format);
        if self.confirmation.is_none() && self.verification.is_none()
            || self.confirmation.as_ref().is_some_and(|r| {
                if &r.format != expected || r.bytes.len() > MAX_RESPONSE_BYTES {
                    return true;
                }
                !match r.format {
                    RawFormat::BotApi => crate::receipt::http_boolean_acknowledged(&r.bytes),
                    RawFormat::Mtproto { layer } => native_payment_acknowledged(&r.bytes, layer),
                }
            })
        {
            return Err(uncertain());
        }
        if let Some(v) = &self.verification
            && (&v.raw.format != expected || !v.is_acknowledged())
        {
            return Err(uncertain());
        }
        Ok(())
    }
}
macro_rules! redacted {
    ($($ty:ty),+ $(,)?) => {$(impl std::fmt::Debug for $ty {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(concat!(stringify!($ty), "([redacted])"))
        }
    })+};
}
redacted!(Intent, NativeForm, Command, Verification, Outcome);

#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    fn bot(&self) -> BotId;
    fn protocol(&self) -> Protocol;
    /// Read-only preparation. HTTP returns a command without a remote request.
    async fn prepare_transfer(
        &self,
        intent: &Intent,
        cancel: &CancellationToken,
    ) -> Result<Command, TransportError>;
    /// Read-only renewal of a definitely rejected form. The journal verifies
    /// that all authorized intent and the invoice/account identity are preserved.
    async fn renew_transfer(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Command, TransportError> {
        if self.protocol() != Protocol::Native {
            return Err(invalid());
        }
        command.validated_native_form(self.bot())?;
        let replacement = self.prepare_transfer(&command.intent, cancel).await?;
        replacement.validated_native_form(self.bot())?;
        if !operation::Command::permits_preparation_replacement(command, &replacement) {
            return Err(invalid());
        }
        Ok(replacement)
    }
    /// Single submission. Prefer the journal over calling this directly.
    async fn submit_transfer(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError>;
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "uigram:stars:transfer:";
    const VIEWPORT: &'static str = "__uigram_stars_transfer";
    // One full confirmation plus verification, whose TL payload is only a
    // tag and a length-prefixed URL. Allow four JSON bytes per raw byte and
    // six per URL byte, with room for the fixed receipt fields.
    const RECEIPT_OVERHEAD: usize = 4 * (MAX_RESPONSE_BYTES + MAX_VERIFICATION_URL_BYTES + 11)
        + 6 * MAX_VERIFICATION_URL_BYTES
        + 32768;
    fn id(&self) -> OperationId {
        self.intent.id
    }
    fn bot(&self) -> BotId {
        self.intent.bot
    }
    fn protocol(&self) -> Protocol {
        self.intent.protocol()
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, _: u64) -> Result<(), TransportError> {
        // Transfer eligibility has no local deadline; validate checks the form.
        Ok(())
    }
    fn can_renew_preparation(&self) -> bool {
        self.intent.protocol() == Protocol::Native && self.native_form.is_some()
    }
    fn permits_preparation_replacement(&self, replacement: &Self) -> bool {
        self.intent == replacement.intent
            && matches!((&self.native_form, &replacement.native_form), (Some(old), Some(new))
                if old.id != new.id)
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
        self.confirmation.is_some()
    }
    fn has_deliveries(&self) -> bool {
        // Verification does not prove a debit, but Telegram accepted the
        // form submission. NotSent must not erase it and allow redispatch.
        self.confirmation.is_some() || self.verification.is_some()
    }
    fn preserves(&self, partial: &Self) -> bool {
        self.command == partial.command
            && partial
                .confirmation
                .as_ref()
                .is_none_or(|r| self.confirmation.as_ref() == Some(r))
            && partial
                .verification
                .as_ref()
                .is_none_or(|v| self.verification.as_ref() == Some(v))
    }
}
#[async_trait::async_trait]
impl<T: Transport + ?Sized> operation::Transport<Command> for T {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        self.protocol()
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        self.submit_transfer(command, cancel).await
    }
}
impl operation::Journal<Command> {
    /// Recover the persisted form, or perform bounded read-only preparation.
    /// A durably expired form is atomically replaced before returning. Other
    /// stored states retain their exact command. A new operation becomes durable
    /// when `submit` claims it, before any mutation.
    pub async fn prepare_transfer(
        &self,
        transport: &(impl Transport + ?Sized),
        intent: &Intent,
        cancel: &CancellationToken,
    ) -> Result<Command, Error> {
        self.prepare_or_renew(transport, intent, true, cancel)
            .await
            .map(|(command, _)| command)
    }
    async fn prepare_or_renew(
        &self,
        transport: &(impl Transport + ?Sized),
        intent: &Intent,
        allow_renewal: bool,
        cancel: &CancellationToken,
    ) -> Result<(Command, bool), Error> {
        intent.validate(transport.bot(), transport.protocol())?;
        let mut previous = self.inspect_id(intent.bot, intent.id, cancel).await?;
        if let Some(snapshot) = previous.take() {
            if snapshot.command.intent != *intent {
                return Err(Error::Conflict);
            }
            if snapshot.status != Status::PreparationExpired {
                return Ok((snapshot.command, false));
            }
            if !allow_renewal {
                return Err(Error::PreparationExpired(snapshot.attempt));
            }
            if snapshot.preparation_rejections.len() >= operation::MAX_PREPARATION_RENEWALS {
                return Err(Error::PreparationRenewalLimit);
            }
            previous = Some(snapshot);
        }
        let command = self
            .read_preparation(
                intent.bot,
                cancel,
                "business Stars transfer preparation",
                async |child| {
                    let command = match &previous {
                        Some(snapshot) => transport.renew_transfer(&snapshot.command, child).await,
                        None => transport.prepare_transfer(intent, child).await,
                    }
                    .map_err(super::read_error)?;
                    command.validate(intent.bot, intent.protocol())?;
                    if command.intent != *intent {
                        return Err(invalid());
                    }
                    Ok(command)
                },
            )
            .await?;
        if let Some(previous) = previous {
            if !operation::Command::permits_preparation_replacement(&previous.command, &command)
                || previous.preparation_rejections.iter().any(|rejected| {
                    !operation::Command::permits_preparation_replacement(
                        &rejected.command,
                        &command,
                    )
                })
            {
                return Err(invalid().into());
            }
            return match self
                .replace_expired_preparation(&previous.command, previous.attempt, &command, cancel)
                .await
            {
                Ok(snapshot) => Ok((snapshot.command, true)),
                Err(Error::Conflict) => {
                    let winner = self
                        .inspect_id(intent.bot, intent.id, cancel)
                        .await?
                        .ok_or(Error::Conflict)?;
                    if winner.command.intent != *intent {
                        return Err(Error::Conflict);
                    }
                    if winner.status == Status::PreparationExpired {
                        // The replacement was already tried and rejected. Do
                        // not return it as prepared or renew twice in this call.
                        return Err(Error::PreparationExpired(winner.attempt));
                    }
                    Ok((winner.command, true))
                }
                Err(error) => Err(error),
            };
        }
        Ok((command, false))
    }
    pub async fn submit(
        &self,
        transport: &(impl Transport + ?Sized),
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, Error> {
        self.execute(transport, command, cancel).await
    }
    /// Prepare/recover and submit. Competing preparers use the command that won
    /// the durable claim; no losing form is ever submitted.
    /// Renew at most one definitely expired native form per invocation.
    pub async fn transfer(
        &self,
        transport: &(impl Transport + ?Sized),
        intent: &Intent,
        cancel: &CancellationToken,
    ) -> Result<Outcome, Error> {
        let (mut command, mut renewed) = self
            .prepare_or_renew(transport, intent, true, cancel)
            .await?;
        let mut recovered_conflict = false;
        loop {
            match self.execute(transport, &command, cancel).await {
                Err(Error::Conflict) if !recovered_conflict => {
                    recovered_conflict = true;
                }
                Err(Error::PreparationExpired(_)) if !renewed => {}
                result => return result,
            }
            let (next, replaced) = self
                .prepare_or_renew(transport, intent, !renewed, cancel)
                .await?;
            command = next;
            renewed |= replaced;
        }
    }
}
