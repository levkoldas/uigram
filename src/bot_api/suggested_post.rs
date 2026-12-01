//! HTTP suggested-post approval and rejection.
use super::Client;
use crate::{
    event::RawFormat,
    model::BotId,
    operation::Transport,
    receipt::Protocol,
    suggested_post::{self, Action, Command, Outcome, Price, Terms},
    transport::{RawResponse, TransportError},
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

fn wire_price(price: &Price) -> (&'static str, i64) {
    match *price {
        Price::Stars(amount) => ("XTR", amount),
        Price::Ton(amount) => ("TON", amount),
    }
}

/// Map validated terms, retaining the meaningful empty unpaid proposal.
pub fn parameters(terms: &Terms) -> Value {
    let mut value = json!({});
    if let Some(price) = &terms.price {
        let (currency, amount) = wire_price(price);
        value["price"] = json!({"currency":currency, "amount":amount});
    }
    if let Some(date) = terms.send_date {
        value["send_date"] = json!(date);
    }
    value
}

/// Called after the renderer verifies the returned message's complete identity.
/// A proposal receipt does not establish publication or financial settlement.
pub fn confirmed(terms: &Terms, message: &Value) -> Result<(), TransportError> {
    let failure =
        || TransportError::Uncertain("sent message lacks matching suggested-post terms".into());
    let actual = message
        .get("suggested_post_info")
        .and_then(Value::as_object)
        .ok_or_else(failure)?;
    let price_matches = match (&terms.price, actual.get("price")) {
        (None, None) => true,
        (Some(price), Some(Value::Object(actual))) => {
            let (currency, amount) = wire_price(price);
            actual.len() == 2
                && actual.get("currency").and_then(Value::as_str) == Some(currency)
                && actual.get("amount").and_then(Value::as_i64) == Some(amount)
        }
        _ => false,
    };
    let date_matches = match (terms.send_date, actual.get("send_date")) {
        (None, None) => true,
        (Some(date), Some(actual)) => actual.as_i64() == Some(i64::from(date)),
        _ => false,
    };
    if !actual
        .get("state")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty() && s.len() <= 128)
        || !price_matches
        || !date_matches
    {
        return Err(failure());
    }
    Ok(())
}

pub fn command_request(
    bot: BotId,
    command: &Command,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let chat = super::updates::chat_id(command.post.chat).map_err(|_| suggested_post::invalid())?;
    let mut params = json!({"chat_id": chat, "message_id": command.post.message.0});
    let method = match &command.action {
        Action::Approve { send_date } => {
            if let Some(date) = send_date {
                params["send_date"] = json!(date);
            }
            "approveSuggestedPost"
        }
        Action::Decline { comment } => {
            if let Some(comment) = comment {
                params["comment"] = json!(comment);
            }
            "declineSuggestedPost"
        }
    };
    Ok((method, params))
}
pub fn command_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.post.bot, Protocol::BotApi)?;
    suggested_post::validate_http_ack(&bytes)?;
    Ok(acknowledged(command, bytes))
}

fn acknowledged(command: &Command, bytes: bytes::Bytes) -> Outcome {
    Outcome {
        command: command.clone(),
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    }
}
#[async_trait::async_trait]
impl Transport<Command> for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        let (method, params) = command_request(self.bot(), command)?;
        command.validate_at(crate::text::unix_now())?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(method, &params)
            .await
            .map_err(|e| e.transport_error())?;
        if bytes.len() > suggested_post::MAX_RESPONSE_BYTES || &bytes[result] != b"true" {
            return Err(suggested_post::uncertain());
        }
        Ok(acknowledged(command, bytes))
    }
}
