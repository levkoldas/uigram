//! HTTP invoice links using the shared bounded client and durable domain.
use super::Client;
use crate::{
    event::RawFormat,
    invoice::{Command, Invoice, Outcome, Outgoing, Transport, http_link},
    model::BotId,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

pub fn invoice_request(
    bot: BotId,
    command: &Command,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let mut params = fields(&command.invoice);
    if let Some(id) = &command.business_connection {
        params.insert("business_connection_id".into(), json!(id));
    }
    Ok(("createInvoiceLink", Value::Object(params)))
}
// Both callers have already validated the invoice for the Bot API.
fn fields(v: &Invoice) -> Map<String, Value> {
    let mut params = Map::from_iter([
        ("title".into(), json!(v.title)),
        ("description".into(), json!(v.description)),
        (
            "payload".into(),
            json!(std::str::from_utf8(&v.payload).expect("validated UTF-8 invoice payload")),
        ),
        ("currency".into(), json!(v.currency)),
        ("prices".into(), json!(v.prices)),
        (
            "provider_token".into(),
            json!(v.provider_token.as_deref().unwrap_or("")),
        ),
        ("need_name".into(), json!(v.customer.name)),
        (
            "need_phone_number".into(),
            json!(v.customer.phone || v.customer.phone_to_provider),
        ),
        (
            "need_email".into(),
            json!(v.customer.email || v.customer.email_to_provider),
        ),
        (
            "need_shipping_address".into(),
            json!(v.customer.shipping_address || v.customer.flexible_shipping),
        ),
        (
            "send_phone_number_to_provider".into(),
            json!(v.customer.phone_to_provider),
        ),
        (
            "send_email_to_provider".into(),
            json!(v.customer.email_to_provider),
        ),
        ("is_flexible".into(), json!(v.customer.flexible_shipping)),
    ]);
    if let Some(data) = &v.provider_data {
        params.insert("provider_data".into(), Value::String(data.to_string()));
    }
    if let Some(tips) = &v.tips {
        params.insert("max_tip_amount".into(), json!(tips.maximum));
        params.insert("suggested_tip_amounts".into(), json!(tips.suggested));
    }
    if let Some(period) = v.subscription_period {
        params.insert("subscription_period".into(), json!(period));
    }
    if let Some(photo) = &v.photo {
        params.insert("photo_url".into(), json!(photo.url));
        for (field, value) in [
            ("photo_size", photo.size),
            ("photo_width", photo.width),
            ("photo_height", photo.height),
        ] {
            if let Some(value) = value {
                params.insert(field.into(), json!(value));
            }
        }
    }
    params
}
pub fn message_fields(
    value: &Outgoing,
    inline: bool,
) -> Result<Map<String, Value>, TransportError> {
    value.validate_protocol(Protocol::BotApi)?;
    if inline && value.start_parameter().is_some() {
        return Err(TransportError::Unsupported(
            "inline invoices have no forwarding start parameter".into(),
        ));
    }
    let mut fields = fields(&value.invoice);
    if let Some(start) = value.start_parameter() {
        fields.insert("start_parameter".into(), json!(start));
    }
    Ok(fields)
}
pub fn confirmed(value: &Outgoing, message: &Value) -> Result<(), TransportError> {
    let invoice = &message["invoice"];
    value.confirm_summary(
        invoice["title"].as_str(),
        invoice["description"].as_str(),
        invoice["currency"].as_str(),
        invoice["total_amount"].as_i64(),
        invoice["start_parameter"].as_str(),
    )
}
pub fn invoice_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::BotApi)?;
    link_outcome(command, bytes)
}

fn link_outcome(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    let url = http_link(&bytes)?.into_owned();
    Ok(Outcome {
        command: command.clone(),
        url,
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    })
}
#[async_trait::async_trait]
impl Transport for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn create_invoice_link(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        let (method, params) = invoice_request(self.bot(), command)?;
        let bytes = self
            .with_cancellation(cancel.clone())
            .request_raw(method, &params, vec![])
            .await
            .map_err(|e| e.transport_error())?;
        link_outcome(command, bytes)
    }
}
