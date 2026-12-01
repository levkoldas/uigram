//! Gift mutation preparation and submission through published Grammers types.
use super::{GrammersTransport, business, gift::invoke_wire, io, mapping};
use crate::{
    event::RawFormat,
    gift::{Id, control::*},
    model::{BotId, Peer},
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use bytes::Bytes;
use grammers_client::tl::{self, Deserializable, Identifiable};
use tokio_util::sync::CancellationToken;

#[derive(Clone, PartialEq)]
pub enum Request {
    Form(tl::functions::payments::SendStarsForm),
    Convert(tl::functions::payments::ConvertStarGift),
    Delete(tl::functions::payments::DeleteStarGift),
    Upgrade(tl::functions::payments::UpgradeStarGift),
    Transfer(tl::functions::payments::TransferStarGift),
    ResolveOffer(tl::functions::payments::ResolveStarGiftOffer),
}
#[derive(Clone, Default, PartialEq)]
pub struct Resolved {
    pub recipient: Option<tl::enums::InputPeer>,
    pub gift_channel: Option<tl::enums::InputPeer>,
}
impl From<Option<tl::enums::InputPeer>> for Resolved {
    fn from(recipient: Option<tl::enums::InputPeer>) -> Self {
        Self {
            recipient,
            gift_channel: None,
        }
    }
}
crate::stars::redacted!(Request, Resolved);
pub fn authorize(
    bot: BotId,
    intent: &Intent,
    connection: &tl::types::BotBusinessConnection,
) -> Result<(), TransportError> {
    intent.validate(bot, Protocol::Native)?;
    let account = intent.account().ok_or_else(invalid)?;
    super::business::validate(connection)?;
    if connection.connection_id != account.connection.as_str()
        || connection.user_id != account.owner.0
    {
        return Err(invalid());
    }
    let allowed = connection.rights.as_ref().is_some_and(|r| {
        let tl::enums::BusinessBotRights::Rights(r) = r;
        let specific = match intent.action {
            Action::Convert { .. } | Action::Delete { .. } => r.sell_gifts,
            Action::Upgrade { .. } | Action::Transfer { .. } => r.transfer_and_upgrade_gifts,
            _ => false,
        };
        specific && (intent.stars().is_none_or(|n| n == 0) || r.transfer_stars)
    });
    if connection.disabled || !allowed {
        return Err(TransportError::Forbidden(
            "business gift mutation access denied".into(),
        ));
    }
    Ok(())
}
fn selector(
    v: &ManagedGift,
    channel: Option<tl::enums::InputPeer>,
) -> Result<tl::enums::InputSavedStarGift, TransportError> {
    Ok(match &v.selector {
        Selector::NativeMessage(id) => tl::types::InputSavedStarGiftUser { msg_id: id.0 }.into(),
        Selector::NativeChannel {
            channel: id,
            saved_id,
        } => tl::types::InputSavedStarGiftChat {
            peer: recipient(channel, Peer::Channel(*id))?,
            saved_id: *saved_id,
        }
        .into(),
        Selector::NativeSlug(slug) => {
            tl::types::InputSavedStarGiftSlug { slug: slug.clone() }.into()
        }
        _ => return Err(invalid()),
    })
}
fn recipient(
    value: Option<tl::enums::InputPeer>,
    expected: Peer,
) -> Result<tl::enums::InputPeer, TransportError> {
    value
        .filter(|v| mapping::matches_peer(v, expected))
        .ok_or_else(invalid)
}
pub fn invoice(
    bot: BotId,
    intent: &Intent,
    resolved: impl Into<Resolved>,
) -> Result<tl::enums::InputInvoice, TransportError> {
    let resolved = resolved.into();
    intent.validate(bot, Protocol::Native)?;
    if !intent.needs_form() {
        return Err(invalid());
    }
    Ok(match &intent.action {
        Action::Premium {
            recipient: to,
            months,
            message,
            ..
        } => tl::types::InputInvoicePremiumGiftStars {
            user_id: mapping::input_user(resolved.recipient.ok_or_else(invalid)?, *to)?,
            months: *months as i32,
            message: message
                .as_ref()
                .map(|text| {
                    Ok(tl::types::TextWithEntities {
                        text: text.plain.clone(),
                        entities: mapping::entities(text, &Default::default())?,
                    }
                    .into())
                })
                .transpose()?,
        }
        .into(),
        Action::Send {
            gift: Id::Native(id),
            recipient: to,
            include_upgrade,
            hide_name,
            message,
            ..
        } => tl::types::InputInvoiceStarGift {
            hide_name: *hide_name,
            include_upgrade: *include_upgrade,
            peer: recipient(resolved.recipient, *to)?,
            gift_id: *id,
            message: message
                .as_ref()
                .map(|t| {
                    Ok(tl::types::TextWithEntities {
                        text: t.plain.clone(),
                        entities: mapping::entities(t, &Default::default())?,
                    }
                    .into())
                })
                .transpose()?,
        }
        .into(),
        Action::Upgrade {
            gift,
            keep_original_details,
            ..
        } => tl::types::InputInvoiceStarGiftUpgrade {
            keep_original_details: *keep_original_details,
            stargift: selector(gift, resolved.gift_channel)?,
        }
        .into(),
        Action::Transfer {
            gift,
            recipient: to,
            ..
        } => tl::types::InputInvoiceStarGiftTransfer {
            stargift: selector(gift, resolved.gift_channel)?,
            to_id: recipient(resolved.recipient, *to)?,
        }
        .into(),
        _ => return Err(invalid()),
    })
}
fn validate_invoice(intent: &Intent, v: &tl::enums::InputInvoice) -> Result<(), TransportError> {
    let channel = |gift: &tl::enums::InputSavedStarGift| match gift {
        tl::enums::InputSavedStarGift::Chat(g) => Some(g.peer.clone()),
        _ => None,
    };
    let resolved = match v {
        tl::enums::InputInvoice::PremiumGiftStars(v) => Resolved::from(Some(match &v.user_id {
            tl::enums::InputUser::User(user) => tl::types::InputPeerUser {
                user_id: user.user_id,
                access_hash: user.access_hash,
            }
            .into(),
            tl::enums::InputUser::FromMessage(user) => tl::types::InputPeerUserFromMessage {
                user_id: user.user_id,
                peer: user.peer.clone(),
                msg_id: user.msg_id,
            }
            .into(),
            _ => return Err(invalid()),
        })),
        tl::enums::InputInvoice::StarGift(v) => Resolved::from(Some(v.peer.clone())),
        tl::enums::InputInvoice::StarGiftTransfer(v) => Resolved {
            recipient: Some(v.to_id.clone()),
            gift_channel: channel(&v.stargift),
        },
        tl::enums::InputInvoice::StarGiftUpgrade(v) => Resolved {
            recipient: None,
            gift_channel: channel(&v.stargift),
        },
        _ => Resolved::default(),
    };
    if invoice(intent.bot, intent, resolved)? != *v {
        return Err(invalid());
    }
    Ok(())
}
fn form_id(
    intent: &Intent,
    value: &tl::enums::payments::PaymentForm,
) -> Result<i64, TransportError> {
    let premium = matches!(intent.action, Action::Premium { .. });
    let (id, invoice) = match value {
        tl::enums::payments::PaymentForm::Stars(f) if premium && f.bot_id > 0 => {
            (f.form_id, &f.invoice)
        }
        tl::enums::payments::PaymentForm::StarGift(f) if !premium => (f.form_id, &f.invoice),
        _ => return Err(invalid()),
    };
    let tl::enums::Invoice::Invoice(v) = invoice;
    if id == 0
        || v.currency != "XTR"
        || v.test
        || v.recurring
        || v.subscription_period.is_some()
        || v.name_requested
        || v.phone_requested
        || v.email_requested
        || v.shipping_address_requested
        || v.flexible
        || v.phone_to_provider
        || v.email_to_provider
        || v.terms_url.is_some()
        || v.max_tip_amount.is_some() != v.suggested_tip_amounts.is_some()
        || v.max_tip_amount.is_some_and(|v| v != 0)
        || v.suggested_tip_amounts
            .as_ref()
            .is_some_and(|v| v.iter().any(|v| *v != 0))
        || v.prices.is_empty()
        || v.prices.len() > 100
        || premium && v.prices.len() != 1
    {
        return Err(invalid());
    }
    let mut total = 0i128;
    for p in &v.prices {
        let tl::enums::LabeledPrice::Price(p) = p;
        if p.amount < 0 {
            return Err(invalid());
        }
        total += i128::from(p.amount);
    }
    if Some(total) != intent.stars().map(i128::from) {
        return Err(invalid());
    }
    Ok(id)
}
fn native_raw(bytes: Bytes) -> RawResponse {
    RawResponse {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes,
    }
}

fn form_limit() -> TransportError {
    TransportError::Invalid("native response exceeds resource bound".into())
}

/// Validate a canonical boxed form and retain the original reply.
pub fn form_response(
    intent: &Intent,
    dc_id: Option<i32>,
    request: &tl::enums::InputInvoice,
    bytes: Bytes,
) -> Result<Command, TransportError> {
    intent.validate(intent.bot, Protocol::Native)?;
    validate_invoice(intent, request)?;
    let invoice = native_raw(io::encoded(request, MAX_INVOICE_BYTES)?);
    retained_form(intent, dc_id, invoice, bytes)
}

fn retained_form(
    intent: &Intent,
    dc_id: Option<i32>,
    invoice: RawResponse,
    bytes: Bytes,
) -> Result<Command, TransportError> {
    if bytes.len() > MAX_FORM_BYTES {
        return Err(form_limit());
    }
    let value = io::decode_canonical(&bytes).map_err(|_| io::unusable_read())?;
    let command = Command {
        intent: intent.clone(),
        native_form: Some(NativeForm {
            id: form_id(intent, &value)?,
            dc_id,
            invoice,
            response: native_raw(bytes),
        }),
    };
    command.validate(intent.bot, Protocol::Native)?;
    Ok(command)
}
pub fn request(
    bot: BotId,
    command: &Command,
    dc_id: Option<i32>,
    resolved: impl Into<Resolved>,
) -> Result<Request, TransportError> {
    let resolved = resolved.into();
    command.validate(bot, Protocol::Native)?;
    if dc_id.is_some() != command.intent.account().is_some() || dc_id.is_some_and(|v| v <= 0) {
        return Err(invalid());
    }
    if let Some(f) = &command.native_form {
        let format = RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        };
        if f.dc_id != dc_id || f.invoice.format != format || f.response.format != format {
            return Err(invalid());
        }
        let invoice = io::decode_canonical(&f.invoice.bytes).map_err(|_| invalid())?;
        let response = io::decode_canonical(&f.response.bytes).map_err(|_| invalid())?;
        if form_id(&command.intent, &response)? != f.id {
            return Err(invalid());
        }
        validate_invoice(&command.intent, &invoice)?;
        return Ok(Request::Form(tl::functions::payments::SendStarsForm {
            form_id: f.id,
            invoice,
        }));
    }
    Ok(match &command.intent.action {
        Action::Convert { gift } => Request::Convert(tl::functions::payments::ConvertStarGift {
            stargift: selector(gift, resolved.gift_channel)?,
        }),
        Action::Delete { gift } => Request::Delete(tl::functions::payments::DeleteStarGift {
            stargift: selector(gift, resolved.gift_channel)?,
        }),
        Action::Upgrade {
            gift,
            keep_original_details,
            stars: 0,
        } => Request::Upgrade(tl::functions::payments::UpgradeStarGift {
            keep_original_details: *keep_original_details,
            stargift: selector(gift, resolved.gift_channel)?,
        }),
        Action::Transfer {
            gift,
            recipient: to,
            stars: 0,
        } => Request::Transfer(tl::functions::payments::TransferStarGift {
            stargift: selector(gift, resolved.gift_channel)?,
            to_id: recipient(resolved.recipient, *to)?,
        }),
        Action::ResolveOffer {
            offer_message,
            decision,
        } => Request::ResolveOffer(tl::functions::payments::ResolveStarGiftOffer {
            decline: *decision == OfferDecision::Decline,
            offer_msg_id: offer_message.0,
        }),
        _ => return Err(invalid()),
    })
}
/// Validate a mutation's exact boxed reply. Acknowledgement is not settlement.
pub fn response(command: &Command, bytes: Bytes) -> Result<Outcome, TransportError> {
    if command.intent.protocol != Protocol::Native {
        return Err(invalid());
    }
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let raw = native_raw(bytes);
    let verification_id = tl::types::payments::PaymentVerificationNeeded::CONSTRUCTOR_ID;
    let (confirmation, verification) = if command.intent.needs_form()
        && raw.bytes.starts_with(&verification_id.to_le_bytes())
    {
        let tl::enums::payments::PaymentResult::PaymentVerificationNeeded(value) =
            tl::enums::payments::PaymentResult::from_bytes(&raw.bytes).map_err(|_| uncertain())?
        else {
            return Err(uncertain());
        };
        (
            None,
            Some(Verification {
                url: value.url,
                raw,
            }),
        )
    } else {
        (Some(raw), None)
    };
    let outcome = Outcome {
        reconciliation: None,
        command: command.clone(),
        confirmation,
        verification,
    };
    // The durable validator already checks exact URL binding, boolTrue, and
    // the canonical Updates (bare or wrapped in payments.paymentResult).
    outcome.validate()?;
    Ok(outcome)
}
pub fn mutation_error(e: grammers_client::InvocationError) -> TransportError {
    if matches!(&e, grammers_client::InvocationError::Rpc(e)
        if e.code == 400 && e.name == "FORM_EXPIRED" && e.value.is_none())
    {
        return TransportError::PaymentFormExpired;
    }
    if matches!(&e, grammers_client::InvocationError::Rpc(e) if e.name == "FORM_SUBMIT_DUPLICATE") {
        return uncertain();
    }
    super::map_error(e)
}

async fn submit_request(
    transport: &GrammersTransport,
    request: &Request,
    connection: Option<&tl::types::BotBusinessConnection>,
) -> Result<Bytes, TransportError> {
    macro_rules! submit {
        ($r:expr) => {
            invoke_wire::<MAX_RESPONSE_BYTES, _>(&transport.client, $r, connection, mutation_error)
                .await
        };
    }
    match request {
        Request::Form(r) => submit!(r),
        Request::Convert(r) => submit!(r),
        Request::Delete(r) => submit!(r),
        Request::Upgrade(r) => submit!(r),
        Request::Transfer(r) => submit!(r),
        Request::ResolveOffer(r) if connection.is_none() => submit!(r),
        Request::ResolveOffer(_) => return Err(invalid()),
    }?
    .ok_or_else(uncertain)
}

async fn connection(
    transport: &GrammersTransport,
    intent: &Intent,
    cancel: &CancellationToken,
) -> Result<Option<business::Snapshot>, TransportError> {
    let Some(account) = intent.account() else {
        return Ok(None);
    };
    let c = io::read(transport.business.get(account.connection.as_str()), cancel)
        .await
        .map_err(crate::gift::read_error)?;
    authorize(intent.bot, intent, &c)?;
    Ok(Some(c))
}
async fn resolve(
    transport: &GrammersTransport,
    intent: &Intent,
    cancel: &CancellationToken,
) -> Result<Resolved, TransportError> {
    let (to, gift) = match &intent.action {
        Action::Send { recipient, .. } => (Some(*recipient), None),
        Action::Premium { recipient, .. } => (Some(Peer::User(recipient.0)), None),
        Action::Transfer {
            recipient, gift, ..
        } => (Some(*recipient), Some(gift)),
        Action::Convert { gift } | Action::Delete { gift } | Action::Upgrade { gift, .. } => {
            (None, Some(gift))
        }
        Action::ResolveOffer { .. } => (None, None),
    };
    let mut resolved = Resolved::default();
    if let Some(to) = to {
        let value = io::read(async { transport.resolver.resolve(to).await }, cancel)
            .await
            .map_err(crate::gift::read_error)?;
        resolved.recipient = Some(recipient(Some(value), to)?);
    }
    if let Some(ManagedGift {
        selector: Selector::NativeChannel { channel, .. },
        ..
    }) = gift
    {
        let owner = Peer::Channel(*channel);
        let value = io::read(async { transport.resolver.resolve(owner).await }, cancel)
            .await
            .map_err(crate::gift::read_error)?;
        resolved.gift_channel = Some(recipient(Some(value), owner)?);
    }
    Ok(resolved)
}
async fn prepare(
    transport: &GrammersTransport,
    bot: BotId,
    intent: &Intent,
    cancel: &CancellationToken,
) -> Result<Command, TransportError> {
    intent.validate(bot, Protocol::Native)?;
    intent.validate_at(crate::text::unix_now())?;
    if cancel.is_cancelled() {
        return Err(TransportError::Retryable(
            "gift preparation cancelled".into(),
        ));
    }
    if !intent.needs_form() {
        return Ok(Command {
            intent: intent.clone(),
            native_form: None,
        });
    }
    let c = connection(transport, intent, cancel).await?;
    let resolved = resolve(transport, intent, cancel).await?;
    let c = if resolved.recipient.is_some() || resolved.gift_channel.is_some() {
        // Peer resolution may await network IO while connection updates arrive.
        connection(transport, intent, cancel).await?
    } else {
        c
    };
    let r = tl::functions::payments::GetPaymentForm {
        invoice: invoice(bot, intent, resolved)?,
        theme_params: None,
    };
    let invoice = native_raw(io::encoded(&r.invoice, MAX_INVOICE_BYTES)?);
    read_form(transport, intent, &r, c.as_deref(), invoice, cancel).await
}
async fn renew(
    transport: &GrammersTransport,
    bot: BotId,
    command: &Command,
    cancel: &CancellationToken,
) -> Result<Command, TransportError> {
    command.validate(bot, Protocol::Native)?;
    command.intent.validate_at(crate::text::unix_now())?;
    let old = command.native_form.as_ref().ok_or_else(invalid)?;
    // Decode and validate the retained invoice without resolving fresh peer
    // credentials. Its exact bytes remain part of the authorized command.
    let Request::Form(previous) = request(bot, command, old.dc_id, Resolved::default())? else {
        return Err(invalid());
    };
    let c = connection(transport, &command.intent, cancel).await?;
    let r = tl::functions::payments::GetPaymentForm {
        invoice: previous.invoice,
        theme_params: None,
    };
    read_form(
        transport,
        &command.intent,
        &r,
        c.as_deref(),
        old.invoice.clone(),
        cancel,
    )
    .await
}

async fn read_form(
    transport: &GrammersTransport,
    intent: &Intent,
    request: &tl::functions::payments::GetPaymentForm,
    connection_before: Option<&tl::types::BotBusinessConnection>,
    invoice: RawResponse,
    cancel: &CancellationToken,
) -> Result<Command, TransportError> {
    let bytes = io::read(
        invoke_wire::<MAX_FORM_BYTES, _>(
            &transport.client,
            request,
            connection_before,
            super::map_error,
        ),
        cancel,
    )
    .await
    .map_err(crate::gift::read_error)?
    .ok_or_else(form_limit)?;
    let current = connection(transport, intent, cancel).await?;
    let dc = current.as_ref().map(|c| c.dc_id);
    if dc != connection_before.map(|c| c.dc_id) {
        return Err(invalid());
    }
    retained_form(intent, dc, invoice, bytes)
}
async fn submit(
    transport: &GrammersTransport,
    bot: BotId,
    command: &Command,
    cancel: &CancellationToken,
) -> Result<Outcome, TransportError> {
    command.validate(bot, Protocol::Native)?;
    command.intent.validate_at(crate::text::unix_now())?;
    let mut c = connection(transport, &command.intent, cancel).await?;
    let resolved = if command.native_form.is_none() {
        let resolved = resolve(transport, &command.intent, cancel).await?;
        if resolved.recipient.is_some() || resolved.gift_channel.is_some() {
            c = connection(transport, &command.intent, cancel).await?;
        }
        resolved
    } else {
        Resolved::default()
    };
    let r = request(bot, command, c.as_ref().map(|c| c.dc_id), resolved)?;
    let value = io::mutate(submit_request(transport, &r, c.as_deref()), cancel).await?;
    response(command, value)
}
#[async_trait::async_trait]
impl Transport for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn prepare_gift(
        &self,
        intent: &Intent,
        cancel: &CancellationToken,
    ) -> Result<Command, TransportError> {
        intent.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| TransportError::Retryable("adapter closed".into()))
            },
            cancel,
        )
        .await?;
        prepare(self, self.bot, intent, cancel).await
    }
    async fn renew_gift(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Command, TransportError> {
        command.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| TransportError::Retryable("adapter closed".into()))
            },
            cancel,
        )
        .await?;
        renew(self, self.bot, command, cancel).await
    }
    async fn submit_gift(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        command.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| TransportError::Retryable("adapter closed".into()))
            },
            cancel,
        )
        .await?;
        submit(self, self.bot, command, cancel).await
    }
}
