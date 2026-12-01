//! Native business transfers: fetch a form, then submit its durable identity.
use super::{GrammersTransport, business, io, map_error};
use crate::{
    event::RawFormat,
    model::BotId,
    receipt::Protocol,
    stars::transfer::{invalid, uncertain, *},
    transport::{RawResponse, TransportError},
};
use bytes::Bytes;
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

pub type FormRequest =
    tl::functions::InvokeWithBusinessConnection<tl::functions::payments::GetPaymentForm>;
pub type TransferRequest =
    tl::functions::InvokeWithBusinessConnection<tl::functions::payments::SendStarsForm>;

fn authorize(
    intent: &Intent,
    connection: &tl::types::BotBusinessConnection,
) -> Result<(), TransportError> {
    business::validate(connection)?;
    if connection.connection_id != intent.account.connection.as_str()
        || connection.user_id != intent.account.owner.0
    {
        return Err(invalid());
    }
    if connection.disabled
        || !connection.rights.as_ref().is_some_and(|rights| {
            let tl::enums::BusinessBotRights::Rights(rights) = rights;
            rights.transfer_stars
        })
    {
        return Err(access_denied());
    }
    Ok(())
}
fn invoice(intent: &Intent) -> tl::enums::InputInvoice {
    tl::types::InputInvoiceBusinessBotTransferStars {
        bot: tl::enums::InputUser::UserSelf,
        stars: intent.stars as i64,
    }
    .into()
}
pub fn form_request(
    bot: BotId,
    intent: &Intent,
    conn: &tl::types::BotBusinessConnection,
) -> Result<(i32, FormRequest), TransportError> {
    intent.validate(bot, Protocol::Native)?;
    authorize(intent, conn)?;
    Ok((
        conn.dc_id,
        tl::functions::InvokeWithBusinessConnection {
            connection_id: intent.account.connection.as_str().into(),
            query: tl::functions::payments::GetPaymentForm {
                invoice: invoice(intent),
                theme_params: None,
            },
        },
    ))
}
fn form_id(
    intent: &Intent,
    value: &tl::enums::payments::PaymentForm,
) -> Result<i64, TransportError> {
    let (id, invoice) = match value {
        tl::enums::payments::PaymentForm::Stars(v) if v.bot_id == intent.bot.0 => {
            (v.form_id, &v.invoice)
        }
        tl::enums::payments::PaymentForm::StarGift(v) => (v.form_id, &v.invoice),
        _ => return Err(invalid()),
    };
    let tl::enums::Invoice::Invoice(v) = invoice;
    // TDLib requires one exact price for both business-transfer form types.
    let [tl::enums::LabeledPrice::Price(price)] = v.prices.as_slice() else {
        return Err(invalid());
    };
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
        || u64::try_from(price.amount).ok() != Some(intent.stars)
    {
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
    bot: BotId,
    intent: &Intent,
    conn: &tl::types::BotBusinessConnection,
    bytes: Bytes,
) -> Result<Command, TransportError> {
    intent.validate(bot, Protocol::Native)?;
    authorize(intent, conn)?;
    retained_form(intent, conn.dc_id, None, bytes)
}

fn decode_form(bytes: &[u8]) -> Result<tl::enums::payments::PaymentForm, TransportError> {
    if bytes.len() > MAX_FORM_BYTES {
        return Err(form_limit());
    }
    io::decode_canonical(bytes).map_err(|_| io::unusable_read())
}

fn retained_form(
    intent: &Intent,
    dc_id: i32,
    expired_id: Option<i64>,
    bytes: Bytes,
) -> Result<Command, TransportError> {
    let value = decode_form(&bytes)?;
    let id = form_id(intent, &value)?;
    if Some(id) == expired_id {
        return Err(invalid());
    }
    Ok(Command {
        intent: intent.clone(),
        native_form: Some(NativeForm {
            id,
            dc_id,
            intent: intent.clone(),
            raw: native_raw(bytes),
        }),
    })
}
pub fn transfer_request(
    bot: BotId,
    command: &Command,
    conn: &tl::types::BotBusinessConnection,
) -> Result<(i32, TransferRequest), TransportError> {
    let form = command.validated_native_form(bot)?;
    authorized_transfer_request(command, form, conn)
}

fn authorized_transfer_request(
    command: &Command,
    form: &NativeForm,
    conn: &tl::types::BotBusinessConnection,
) -> Result<(i32, TransferRequest), TransportError> {
    authorize(&command.intent, conn)?;
    if form.dc_id != conn.dc_id {
        return Err(invalid());
    }
    Ok((
        form.dc_id,
        tl::functions::InvokeWithBusinessConnection {
            connection_id: command.intent.account.connection.as_str().into(),
            query: tl::functions::payments::SendStarsForm {
                form_id: form.id,
                invoice: invoice(&command.intent),
            },
        },
    ))
}
pub(crate) fn validate_form(form: &NativeForm) -> Result<(), TransportError> {
    if form.raw.format
        != (RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        })
        || form.raw.bytes.len() > MAX_FORM_BYTES
    {
        return Err(invalid());
    }
    let decoded = io::decode_canonical(&form.raw.bytes).map_err(|_| invalid())?;
    if form_id(&form.intent, &decoded)? != form.id {
        return Err(invalid());
    }
    Ok(())
}
/// Read-only renewal retains the business account and the exact Stars invoice.
/// Current rights and DC are authoritative; the expired form's DC may be stale.
pub fn renewal_request(
    bot: BotId,
    command: &Command,
    conn: &tl::types::BotBusinessConnection,
) -> Result<(i32, FormRequest), TransportError> {
    command.validated_native_form(bot)?;
    form_request(bot, &command.intent, conn)
}
/// Validate the exact boxed mutation acknowledgement without rewriting it.
pub fn transfer_response(command: &Command, bytes: Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.intent.bot, Protocol::Native)?;
    parse_transfer_response(command, bytes)
}

fn parse_transfer_response(command: &Command, bytes: Bytes) -> Result<Outcome, TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let raw = native_raw(bytes);
    let (confirmation, verification) = if let Some(url) = Verification::wire_url(&raw.bytes) {
        let url = url.to_owned();
        (None, Some(Verification { url, raw }))
    } else if native_payment_acknowledged(&raw.bytes, tl::LAYER as u32) {
        (Some(raw), None)
    } else {
        return Err(uncertain());
    };
    Ok(Outcome {
        command: command.clone(),
        confirmation,
        verification,
    })
}
pub fn transfer_error(error: grammers_client::InvocationError) -> TransportError {
    if let grammers_client::InvocationError::Rpc(e) = &error {
        match e.name.as_str() {
            "FORM_EXPIRED" if e.code == 400 && e.value.is_none() => {
                return TransportError::PaymentFormExpired;
            }
            // A duplicate or an unexpected expiry status does not establish
            // that this submission had no effect.
            "FORM_EXPIRED" | "FORM_SUBMIT_DUPLICATE" => return uncertain(),
            _ => {}
        }
    }
    redact_adapter_error(map_error(error))
}
impl GrammersTransport {
    async fn read_transfer_form(
        &self,
        intent: &Intent,
        expired_id: Option<i64>,
        cancel: &CancellationToken,
    ) -> Result<Command, TransportError> {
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
        let connection_id = intent.account.connection.as_str();
        let conn = io::read(self.business.get(connection_id), cancel)
            .await
            .map_err(redact_adapter_error)?;
        let (dc, request) = form_request(self.bot, intent, &conn)?;
        let bytes = io::read(
            io::invoke_wire::<MAX_FORM_BYTES, _>(&self.client, &request, Some(dc)),
            cancel,
        )
        .await
        .map_err(redact_adapter_error)?
        .ok_or_else(form_limit)?;
        // Observe revocation/changed rights received while the form was fetched.
        let current = io::read(self.business.get(connection_id), cancel)
            .await
            .map_err(redact_adapter_error)?;
        if current.dc_id != conn.dc_id {
            return Err(invalid());
        }
        authorize(intent, &current)?;
        retained_form(intent, dc, expired_id, bytes)
    }
}

#[async_trait::async_trait]
impl Transport for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn prepare_transfer(
        &self,
        intent: &Intent,
        cancel: &CancellationToken,
    ) -> Result<Command, TransportError> {
        intent.validate(self.bot, Protocol::Native)?;
        self.read_transfer_form(intent, None, cancel).await
    }
    async fn renew_transfer(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Command, TransportError> {
        let form = command.validated_native_form(self.bot)?;
        self.read_transfer_form(&command.intent, Some(form.id), cancel)
            .await
    }
    async fn submit_transfer(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        let form = command.validated_native_form(self.bot)?;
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
        let conn = io::read(
            self.business
                .get(command.intent.account.connection.as_str()),
            cancel,
        )
        .await
        .map_err(redact_adapter_error)?;
        let (dc, request) = authorized_transfer_request(command, form, &conn)?;
        let response = io::mutate(
            io::invoke_wire_with_error::<MAX_RESPONSE_BYTES, _>(
                &self.client,
                &request,
                Some(dc),
                transfer_error,
            ),
            cancel,
        )
        .await?
        .ok_or_else(uncertain)?;
        parse_transfer_response(command, response)
    }
}
