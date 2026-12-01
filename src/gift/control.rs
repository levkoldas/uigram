//! Journaled operations on Telegram gifts and their paid forms.

use crate::{
    business::Account,
    event::RawFormat,
    gift::Id,
    model::{BotId, MessageId, Peer, UserId},
    operation,
    receipt::Protocol,
    store::OperationId,
    text::{EntityKind, Text},
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub const MAX_FORM_BYTES: usize = 256 * 1024;
pub const MAX_INVOICE_BYTES: usize = 64 * 1024;
pub const MAX_RESPONSE_BYTES: usize = 512 * 1024;
pub type Journal = operation::Journal<Command>;
pub type Error = operation::Error<Outcome>;
pub type Status = operation::Status<Outcome>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Resolution = operation::Resolution<Outcome>;
pub use crate::stars::transfer::Verification;
pub use operation::Config;

pub(crate) fn invalid() -> TransportError {
    TransportError::Invalid("invalid gift operation intent or preparation".into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("gift operation has no valid acknowledgement".into())
}
pub(crate) fn raw_valid(v: &RawResponse, protocol: Protocol, limit: usize) -> bool {
    !v.bytes.is_empty()
        && v.bytes.len() <= limit
        && matches!(
            (protocol, &v.format),
            (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                | (Protocol::BotApi, RawFormat::BotApi)
        )
}

/// Business-account selectors. A channel saved ID is not a user message ID.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Selector {
    NativeMessage(MessageId),
    NativeChannel {
        channel: i64,
        saved_id: i64,
    },
    /// A unique gift link; supported for transfers, not regular-gift conversion/upgrade.
    NativeSlug(String),
    HttpOwned(String),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedGift {
    pub account: Account,
    pub selector: Selector,
}
impl ManagedGift {
    fn validate(&self, protocol: Protocol, unique: bool) -> Result<(), TransportError> {
        self.account.validate(protocol)?;
        match (&self.selector, protocol) {
            (Selector::NativeMessage(id), Protocol::Native) if id.0 > 0 => Ok(()),
            (Selector::NativeChannel { channel, saved_id }, Protocol::Native)
                if *channel > 0 && *saved_id != 0 =>
            {
                Ok(())
            }
            (Selector::NativeSlug(v), Protocol::Native) if unique && opaque(v) => Ok(()),
            (Selector::HttpOwned(v), Protocol::BotApi) if opaque(v) => Ok(()),
            _ => Err(invalid()),
        }
    }
}
fn opaque(v: &str) -> bool {
    !v.is_empty() && v.len() <= 4096 && !v.chars().any(char::is_control)
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PurchasePayment {
    /// Native only: the form's complete XTR total must equal this amount.
    ExactStars(u64),
    /// Explicit HTTP authorization to pay Telegram's current price. sendGift has
    /// no amount/cap parameter; a catalog read cannot create an atomic price cap.
    HttpServerPrice,
}
/// Explicit choice for a received native purchase offer. Acceptance transfers
/// the gift under the offer's terms; receiving an event never makes this choice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OfferDecision {
    Accept,
    Decline,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Action {
    /// Purchased with the bot's balance; this is not a managed-account purchase.
    Send {
        gift: Id,
        recipient: Peer,
        include_upgrade: bool,
        hide_name: bool,
        message: Option<Text>,
        payment: PurchasePayment,
    },
    /// Gift Premium using the bot's balance and an exact authorized Stars price.
    /// HTTP accepts only its documented duration/price pairs; native eligibility
    /// is determined by the returned payment form and Telegram configuration.
    Premium {
        recipient: UserId,
        months: u32,
        stars: u64,
        message: Option<Text>,
    },
    /// Irreversibly destroy the regular gift in exchange for Telegram Stars.
    Convert { gift: ManagedGift },
    /// Irreversibly destroy an eligible regular gift without receiving Stars.
    /// Telegram requires an unlimited gift that has not been refunded.
    Delete { gift: ManagedGift },
    Upgrade {
        gift: ManagedGift,
        keep_original_details: bool,
        stars: u64,
    },
    Transfer {
        gift: ManagedGift,
        recipient: Peer,
        stars: u64,
    },
    /// Native bot account only. This is the received purchase-offer service
    /// message ID, not a gift ID, channel saved ID or business message selector.
    ResolveOffer {
        offer_message: MessageId,
        decision: OfferDecision,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intent {
    pub id: OperationId,
    pub bot: BotId,
    pub protocol: Protocol,
    pub action: Action,
}
impl Intent {
    pub fn account(&self) -> Option<&Account> {
        match &self.action {
            Action::Convert { gift }
            | Action::Delete { gift }
            | Action::Upgrade { gift, .. }
            | Action::Transfer { gift, .. } => Some(&gift.account),
            Action::Send { .. } | Action::Premium { .. } | Action::ResolveOffer { .. } => None,
        }
    }
    pub fn stars(&self) -> Option<u64> {
        match self.action {
            Action::Send {
                payment: PurchasePayment::ExactStars(v),
                ..
            }
            | Action::Upgrade { stars: v, .. }
            | Action::Premium { stars: v, .. }
            | Action::Transfer { stars: v, .. } => Some(v),
            _ => None,
        }
    }
    pub fn needs_form(&self) -> bool {
        self.protocol == Protocol::Native
            && (matches!(self.action, Action::Send { .. }) || self.stars().is_some_and(|s| s > 0))
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.id.0.is_nil() || bot.0 <= 0 || self.bot != bot || self.protocol != protocol {
            return Err(invalid());
        }
        match &self.action {
            Action::Send {
                gift,
                recipient,
                hide_name,
                message,
                payment,
                ..
            } => {
                gift.validate(protocol)?;
                if !super::peer(*recipient) {
                    return Err(invalid());
                }
                match (protocol, payment) {
                    (Protocol::Native, PurchasePayment::ExactStars(v)) if *v <= i64::MAX as u64 => {
                    }
                    (Protocol::BotApi, PurchasePayment::HttpServerPrice) if !hide_name => {}
                    _ => {
                        return Err(TransportError::Unsupported(
                            "gift purchase payment/privacy option is unavailable on this protocol"
                                .into(),
                        ));
                    }
                }
                validate_message(message, protocol)?;
            }
            Action::Premium {
                recipient,
                months,
                stars,
                message,
            } => {
                if recipient.0 <= 0
                    || *months == 0
                    || *months > i32::MAX as u32
                    || *stars == 0
                    || *stars > i64::MAX as u64
                    || protocol == Protocol::BotApi
                        && !matches!((*months, *stars), (3, 1000) | (6, 1500) | (12, 2500))
                {
                    return Err(invalid());
                }
                validate_message(message, protocol)?;
            }
            Action::Convert { gift } | Action::Delete { gift } => gift.validate(protocol, false)?,
            Action::Upgrade { gift, stars, .. } | Action::Transfer { gift, stars, .. } => {
                gift.validate(protocol, matches!(self.action, Action::Transfer { .. }))?;
                if *stars > i64::MAX as u64 || protocol == Protocol::BotApi && *stars > 1_000_000 {
                    return Err(invalid());
                }
                if let Action::Transfer { recipient, .. } = self.action
                    && !super::peer(recipient)
                {
                    return Err(invalid());
                }
            }
            Action::ResolveOffer { offer_message, .. } => {
                if protocol != Protocol::Native {
                    return Err(TransportError::Unsupported(
                        "gift purchase-offer decisions require the native bot account".into(),
                    ));
                }
                if offer_message.0 <= 0 {
                    return Err(invalid());
                }
            }
        }
        Ok(())
    }
    pub fn validate_at(&self, unix_time: u64) -> Result<(), TransportError> {
        self.validate(self.bot, self.protocol)?;
        if let Action::Send {
            message: Some(t), ..
        }
        | Action::Premium {
            message: Some(t), ..
        } = &self.action
        {
            t.validate_dates_at(unix_time).map_err(|_| invalid())?;
        }
        Ok(())
    }
}
fn validate_message(message: &Option<Text>, protocol: Protocol) -> Result<(), TransportError> {
    if let Some(t) = message {
        // Native's actual limit is server-configured; 4096 is a resource bound.
        t.validate(
            if protocol == Protocol::BotApi {
                128
            } else {
                4096
            },
            true,
        )
        .map_err(|_| invalid())?;
        if t.entities.iter().any(|e| {
            !matches!(
                e.kind,
                EntityKind::Bold
                    | EntityKind::Italic
                    | EntityKind::Underline
                    | EntityKind::Strike
                    | EntityKind::Spoiler
                    | EntityKind::CustomEmoji { .. }
                    | EntityKind::DateTime { .. }
            )
        }) {
            return Err(TransportError::Unsupported(
                "unsupported gift message entity; entities are never silently discarded".into(),
            ));
        }
    }
    Ok(())
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeForm {
    pub id: i64,
    /// Some for a business connection, None for the bot's ordinary connection.
    pub dc_id: Option<i32>,
    /// Exact invoice used to obtain the form, retaining original peer references.
    pub invoice: RawResponse,
    pub response: RawResponse,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub intent: Intent,
    pub native_form: Option<NativeForm>,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.intent.validate(bot, protocol)?;
        if self.native_form.is_some() != self.intent.needs_form() {
            return Err(invalid());
        }
        if let Some(f) = &self.native_form
            && (f.id == 0
                || f.dc_id.is_some() != self.intent.account().is_some()
                || f.dc_id.is_some_and(|v| v <= 0)
                || !raw_valid(&f.invoice, protocol, MAX_INVOICE_BYTES)
                || !raw_valid(&f.response, protocol, MAX_FORM_BYTES)
                || f.invoice.format != f.response.format)
        {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub command: Command,
    /// RPC acknowledgement, not an invented gift ID or balance observation.
    pub confirmation: Option<RawResponse>,
    pub verification: Option<Verification>,
    /// Explicit reviewed settlement, separate from an RPC acknowledgement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciliation: Option<Box<super::reconcile::Receipt>>,
}

fn confirmation_acknowledged(value: &RawResponse, intent: &Intent) -> bool {
    if !raw_valid(value, intent.protocol, MAX_RESPONSE_BYTES) {
        return false;
    }
    match value.format {
        RawFormat::BotApi => crate::receipt::http_boolean_acknowledged(&value.bytes),
        RawFormat::Mtproto { layer } if intent.needs_form() => {
            crate::stars::transfer::native_payment_acknowledged(&value.bytes, layer)
        }
        RawFormat::Mtproto { .. }
            if matches!(
                intent.action,
                Action::Convert { .. } | Action::Delete { .. }
            ) =>
        {
            value.bytes.as_ref() == 0x9972_75b5u32.to_le_bytes() // boolTrue
        }
        RawFormat::Mtproto { layer } => {
            crate::payment::native_updates_acknowledged(&value.bytes, layer)
        }
    }
}

impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        let protocol = self.command.intent.protocol;
        self.command.validate(self.command.intent.bot, protocol)?;
        if self.confirmation.is_none()
            && self.verification.is_none()
            && self.reconciliation.is_none()
            || self
                .confirmation
                .as_ref()
                .is_some_and(|v| !confirmation_acknowledged(v, &self.command.intent))
        {
            return Err(uncertain());
        }
        if let Some(receipt) = &self.reconciliation {
            receipt
                .validate_for(&self.command)
                .map_err(|_| uncertain())?;
        }
        if let Some(v) = &self.verification
            && (!self.command.intent.needs_form() || !v.is_acknowledged())
        {
            return Err(uncertain());
        }
        Ok(())
    }
}
#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    fn bot(&self) -> BotId;
    fn protocol(&self) -> Protocol;
    async fn prepare_gift(
        &self,
        intent: &Intent,
        cancel: &CancellationToken,
    ) -> Result<Command, TransportError>;
    /// Read-only renewal of a definitely rejected form. The journal verifies
    /// that all authorized intent and the invoice/account identity are preserved.
    async fn renew_gift(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Command, TransportError> {
        self.prepare_gift(&command.intent, cancel).await
    }
    async fn submit_gift(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError>;
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "uigram:gift:control:";
    const VIEWPORT: &'static str = "__uigram_gift_control";
    const RECEIPT_OVERHEAD: usize =
        8 * MAX_RESPONSE_BYTES + 32768 + super::reconcile::MAX_RECEIPT_BYTES;
    fn id(&self) -> OperationId {
        self.intent.id
    }
    fn bot(&self) -> BotId {
        self.intent.bot
    }
    fn protocol(&self) -> Protocol {
        self.intent.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.intent.validate_at(now)
    }
    fn can_renew_preparation(&self) -> bool {
        self.intent.needs_form() && self.native_form.is_some()
    }
    fn permits_preparation_replacement(&self, replacement: &Self) -> bool {
        self.intent == replacement.intent
            && matches!((&self.native_form, &replacement.native_form), (Some(old), Some(new))
                if old.id != new.id && old.invoice == new.invoice)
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
    fn validate_attempt(&self, attempt: OperationId) -> Result<(), TransportError> {
        if self
            .reconciliation
            .as_ref()
            .is_some_and(|r| r.review.attempt != attempt)
        {
            return Err(uncertain());
        }
        Ok(())
    }
    fn complete(&self) -> bool {
        self.confirmation.is_some() || self.reconciliation.is_some()
    }
    fn has_deliveries(&self) -> bool {
        // Verification proves Telegram accepted the submission, not that it
        // completed. Keep it as a fence against a reviewed NotSent retry.
        self.complete() || self.verification.is_some()
    }
    fn preserves(&self, old: &Self) -> bool {
        self.command == old.command
            && old
                .confirmation
                .as_ref()
                .is_none_or(|v| self.confirmation.as_ref() == Some(v))
            && old
                .verification
                .as_ref()
                .is_none_or(|v| self.verification.as_ref() == Some(v))
            && old
                .reconciliation
                .as_ref()
                .is_none_or(|v| self.reconciliation.as_ref() == Some(v))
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
        c: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        self.submit_gift(c, cancel).await
    }
}
impl operation::Journal<Command> {
    /// Recover the original preparation, or renew and persist a native form
    /// whose definite expiry is already journaled. This performs no mutation
    /// of the gift. New operations become durable at their first dispatch claim.
    pub async fn prepare_gift(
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
            .read_preparation(intent.bot, cancel, "gift preparation", async |child| {
                let command = match &previous {
                    Some(snapshot) => transport.renew_gift(&snapshot.command, child).await,
                    None => transport.prepare_gift(intent, child).await,
                }
                .map_err(super::read_error)?;
                command.validate(intent.bot, intent.protocol)?;
                if command.intent != *intent {
                    return Err(invalid());
                }
                Ok(command)
            })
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
                        return Err(Error::PreparationExpired(winner.attempt));
                    }
                    Ok((winner.command, true))
                }
                Err(error) => Err(error),
            };
        }
        Ok((command, false))
    }
    /// Competing preparers submit only the command which won the durable claim.
    /// Renew at most one definitely expired native form per invocation.
    pub async fn apply(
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
crate::stars::redacted!(
    Selector,
    ManagedGift,
    Action,
    Intent,
    NativeForm,
    Command,
    Outcome
);
