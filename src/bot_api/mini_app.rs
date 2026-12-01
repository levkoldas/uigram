//! Mini App responses through the bounded HTTP client and shared operation journal.
use super::{ApiError, Client};
use crate::{
    event::RawFormat,
    mini_app::{Command, MAX_RESPONSE_BYTES, Outcome, http_inline_id, http_result_inline_id},
    model::BotId,
    operation::Transport,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub fn answer_request(bot: BotId, command: &Command) -> Result<Value, TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let mut params = json!({"web_app_query_id": command.query.id});
    params["result"] = super::inline::lower_result(&crate::inline::scope(bot), &command.result)?;
    Ok(params)
}
pub fn answer_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate_definition(command.query.bot, Protocol::BotApi)?;
    let inline_message_id = http_inline_id(&bytes)?.as_deref().map(qualify_inline_id);
    Ok(outcome(command, inline_message_id, bytes))
}

fn qualify_inline_id(id: &str) -> String {
    format!("{}{id}", Protocol::BotApi.inline_prefix())
}

fn outcome(command: &Command, inline_message_id: Option<String>, bytes: bytes::Bytes) -> Outcome {
    Outcome {
        command: command.clone(),
        inline_message_id,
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
        let params = self
            .encode(&answer_request(self.bot(), command)?)
            .map_err(|error| error.transport_error())?;
        let (body, inline_message_id) = self
            .with_cancellation(cancel.clone())
            .perform_decoded("answerWebAppQuery", params, vec![], |body, raw| {
                if body.len() > MAX_RESPONSE_BYTES {
                    return Err(ApiError::Uncertain(
                        "Mini App confirmation exceeded the size limit".into(),
                    ));
                }
                http_result_inline_id(raw)
                    .map(|id| id.as_deref().map(qualify_inline_id))
                    .ok_or_else(|| {
                        ApiError::Uncertain("Mini App response lacks a valid confirmation".into())
                    })
            })
            .await
            .map_err(|error| error.transport_error())?;
        Ok(outcome(command, inline_message_id, body))
    }
}
