//! Native invoice links, including routing through a business connection's DC.
use super::{GrammersTransport, business, io};
use crate::{
    event::RawFormat,
    invoice::{
        Command, Invoice, MAX_RESPONSE_BYTES, Outcome, Transport, invalid, uncertain, web_url,
    },
    model::BotId,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

pub enum Request {
    Account(tl::functions::payments::ExportInvoice),
    Business {
        dc_id: i32,
        query: tl::functions::InvokeWithBusinessConnection<tl::functions::payments::ExportInvoice>,
    },
}
impl std::fmt::Debug for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InvoiceRequest([redacted])")
    }
}
fn photo_mime(url: &str) -> &'static str {
    let path = url::Url::parse(url)
        .expect("validated photo URL")
        .path()
        .to_ascii_lowercase();
    match path.rsplit('.').next().unwrap_or("") {
        "png" => "image/png",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "avif" => "image/avif",
        "heic" => "image/heic",
        "heif" => "image/heif",
        _ => "image/jpeg",
    }
}
/// Construct the exact published-layer input media; no file upload is required.
pub fn invoice_media(value: &Invoice) -> Result<tl::types::InputMediaInvoice, TransportError> {
    value.validate(Protocol::Native)?;
    let photo = value.photo.as_ref().map(|p| {
        tl::types::InputWebDocument {
            url: p.url.clone(),
            size: p.size.unwrap_or(0) as i32,
            mime_type: p
                .native_mime_type
                .as_deref()
                .unwrap_or_else(|| photo_mime(&p.url))
                .into(),
            attributes: match (p.width, p.height) {
                (Some(w), Some(h)) => vec![
                    tl::types::DocumentAttributeImageSize {
                        w: w as i32,
                        h: h as i32,
                    }
                    .into(),
                ],
                _ => vec![],
            },
        }
        .into()
    });
    let invoice = tl::types::Invoice {
        test: value.native.test,
        recurring: value.native.recurring,
        name_requested: value.customer.name,
        phone_requested: value.customer.phone || value.customer.phone_to_provider,
        email_requested: value.customer.email || value.customer.email_to_provider,
        shipping_address_requested: value.customer.shipping_address
            || value.customer.flexible_shipping,
        flexible: value.customer.flexible_shipping,
        phone_to_provider: value.customer.phone_to_provider,
        email_to_provider: value.customer.email_to_provider,
        currency: value.currency.clone(),
        prices: value
            .prices
            .iter()
            .map(|p| {
                tl::types::LabeledPrice {
                    label: p.label.clone(),
                    amount: p.amount,
                }
                .into()
            })
            .collect(),
        max_tip_amount: value.tips.as_ref().map(|v| v.maximum),
        suggested_tip_amounts: value.tips.as_ref().map(|v| v.suggested.clone()),
        terms_url: value.native.terms_url.clone(),
        subscription_period: value.subscription_period,
    };
    Ok(tl::types::InputMediaInvoice {
        title: value.title.clone(),
        description: value.description.clone(),
        photo,
        invoice: invoice.into(),
        payload: value.payload.to_vec(),
        // Native media leaves the optional provider flag clear when no provider is used.
        provider: value
            .provider_token
            .as_deref()
            .filter(|token| !token.is_empty())
            .map(str::to_owned),
        provider_data: tl::types::DataJson {
            data: value
                .provider_data
                .as_ref()
                .map_or_else(|| "null".into(), ToString::to_string),
        }
        .into(),
        start_param: value.native.start_parameter.clone(),
        extended_media: None,
    })
}
pub fn message_media(
    value: &crate::invoice::Outgoing,
) -> Result<tl::types::InputMediaInvoice, TransportError> {
    value.validate_protocol(Protocol::Native)?;
    let mut media = invoice_media(&value.invoice)?;
    media.start_param = value.start_parameter().map(str::to_owned);
    Ok(media)
}
pub fn inline_message(
    value: &crate::invoice::Outgoing,
    reply_markup: Option<tl::enums::ReplyMarkup>,
) -> Result<tl::types::InputBotInlineMessageMediaInvoice, TransportError> {
    if value.start_parameter().is_some() {
        return Err(invalid(
            "inline invoices have no forwarding start parameter",
        ));
    }
    let value = message_media(value)?;
    Ok(tl::types::InputBotInlineMessageMediaInvoice {
        title: value.title,
        description: value.description,
        photo: value.photo,
        invoice: value.invoice,
        payload: value.payload,
        provider: value.provider.unwrap_or_default(),
        provider_data: value.provider_data,
        reply_markup,
    })
}
pub fn confirmed(
    scope: &crate::model::Scope,
    remote: &crate::model::RemoteMessage,
    value: &crate::invoice::Outgoing,
    response: &tl::enums::Updates,
) -> Result<(), TransportError> {
    let Some(tl::enums::MessageMedia::Invoice(invoice)) =
        super::receipts::response_media(scope, remote, response)
    else {
        return Err(TransportError::Uncertain(
            "invoice send has no matching message acknowledgement".into(),
        ));
    };
    value.confirm_summary(
        Some(&invoice.title),
        Some(&invoice.description),
        Some(&invoice.currency),
        Some(invoice.total_amount),
        Some(&invoice.start_param),
    )
}
pub fn invoice_request(
    bot: BotId,
    command: &Command,
    connection: Option<&tl::types::BotBusinessConnection>,
) -> Result<Request, TransportError> {
    command.validate(bot, Protocol::Native)?;
    let request = tl::functions::payments::ExportInvoice {
        invoice_media: invoice_media(&command.invoice)?.into(),
    };
    match (&command.business_connection, connection) {
        (None, None) => Ok(Request::Account(request)),
        (Some(id), Some(connection)) if id == &connection.connection_id => {
            business::validate(connection)?;
            if connection.disabled {
                return Err(TransportError::Forbidden(
                    "business connection disabled".into(),
                ));
            }
            // Exporting a link has no message recipient and does not require
            // reply/delete rights. Telegram checks its payment authorization.
            Ok(Request::Business {
                dc_id: connection.dc_id,
                query: tl::functions::InvokeWithBusinessConnection {
                    connection_id: id.clone(),
                    query: request,
                },
            })
        }
        _ => Err(invalid("invoice business connection identity mismatch")),
    }
}
pub fn invoice_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let tl::enums::payments::ExportedInvoice::Invoice(value) =
        io::decode_canonical(&bytes).map_err(|_| uncertain())?;
    if !web_url(&value.url) {
        return Err(uncertain());
    }
    Ok(Outcome {
        command: command.clone(),
        url: value.url,
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    })
}
pub(super) async fn prepare(
    bot: BotId,
    command: &Command,
    connections: &business::Connections,
    cancel: &CancellationToken,
) -> Result<Request, TransportError> {
    command.validate(bot, Protocol::Native)?;
    let connection = match &command.business_connection {
        Some(id) => Some(io::read(connections.get(id), cancel).await?),
        None => None,
    };
    invoice_request(bot, command, connection.as_deref())
}
#[async_trait::async_trait]
impl Transport for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn create_invoice_link(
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
        let request = prepare(self.bot, command, &self.business, cancel).await?;
        let response = io::mutate(
            async {
                match request {
                    Request::Account(query) => {
                        io::invoke_wire::<MAX_RESPONSE_BYTES, _>(&self.client, &query, None).await
                    }
                    Request::Business { dc_id, query } => {
                        io::invoke_wire::<MAX_RESPONSE_BYTES, _>(&self.client, &query, Some(dc_id))
                            .await
                    }
                }
            },
            cancel,
        )
        .await?;
        invoice_response(command, response.ok_or_else(uncertain)?)
    }
}
