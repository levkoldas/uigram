//! HTTP payment control operations, sharing bounded client IO and cooldowns.
use super::{ApiError, Client};
use crate::{
    event::RawFormat,
    model::BotId,
    payment::{
        Action, CheckoutResponse, Command, MAX_RESPONSE_BYTES, Outcome, ShippingResponse,
        Transport, invalid, uncertain,
    },
    receipt::{Protocol, http_boolean_acknowledged},
    transport::{RawResponse, TransportError},
};
use serde_json::{Value, json};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub fn payment_request(
    bot: BotId,
    command: &Command,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    Ok(match &command.action {
        Action::Shipping { query, response } => {
            let mut params =
                json!({"shipping_query_id":query.id.as_bot_api().expect("validated HTTP query")});
            match response {
                ShippingResponse::Options(options) => {
                    params["ok"] = json!(true);
                    params["shipping_options"] = json!(options);
                }
                ShippingResponse::Reject { message } => {
                    params["ok"] = json!(false);
                    params["error_message"] = json!(message);
                }
            }
            ("answerShippingQuery", params)
        }
        Action::Checkout { query, response } => {
            let mut params = json!({"pre_checkout_query_id":query.id.as_bot_api().expect("validated HTTP query"), "ok":matches!(response, CheckoutResponse::Approve)});
            if let CheckoutResponse::Reject { message } = response {
                params["error_message"] = json!(message);
            }
            ("answerPreCheckoutQuery", params)
        }
        Action::RefundStars { user, charge_id } => (
            "refundStarPayment",
            json!({"user_id":user.0,"telegram_payment_charge_id":charge_id}),
        ),
        Action::SetSubscription {
            user,
            charge_id,
            canceled,
        } => (
            "editUserStarSubscription",
            json!({"user_id":user.0,"telegram_payment_charge_id":charge_id,"is_canceled":canceled}),
        ),
    })
}
pub fn payment_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::BotApi)?;
    if bytes.len() > MAX_RESPONSE_BYTES || !http_boolean_acknowledged(&bytes) {
        return Err(uncertain());
    }
    Ok(Outcome {
        command: command.clone(),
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
    async fn execute_payment(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        let (method, params) = payment_request(self.bot(), command)?;
        let deadline = command.checkout_deadline()?;
        let mut client = self.with_cancellation(cancel.clone());
        if let Some(deadline) = deadline {
            client = client.with_deadline(deadline);
        }
        // The client knows whether the request reached transmission. An outer
        // timeout would discard that distinction while queued for admission.
        let response = client
            .request_raw(method, &params, vec![])
            .await
            .map_err(|error| {
                if matches!(error, ApiError::NotSent(_))
                    && deadline.is_some_and(|deadline| Instant::now() >= deadline)
                {
                    invalid("checkout query expired before HTTP transmission")
                } else {
                    error.transport_error()
                }
            })?;
        payment_response(command, response)
    }
}
