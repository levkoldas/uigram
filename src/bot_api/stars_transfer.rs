//! HTTP business Stars transfers through the shared bounded transport.
use super::{
    Client,
    gift::{business_rights, read_business_connection},
};
use crate::{
    event::RawFormat,
    model::BotId,
    receipt::{Protocol, http_boolean_acknowledged},
    stars::{self, transfer::*},
    transport::{RawResponse, TransportError},
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub fn transfer_request(
    bot: BotId,
    command: &Command,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    Ok((
        "transferBusinessAccountStars",
        json!({
            "business_connection_id":command.intent.account.connection.as_str(),
            "star_count":command.intent.stars,
        }),
    ))
}
pub fn transfer_response(
    command: &Command,
    bytes: bytes::Bytes,
) -> Result<Outcome, TransportError> {
    command.validate(command.intent.bot, Protocol::BotApi)?;
    if bytes.len() > MAX_RESPONSE_BYTES || !http_boolean_acknowledged(&bytes) {
        return Err(uncertain());
    }
    Ok(Outcome {
        command: command.clone(),
        confirmation: Some(RawResponse {
            format: RawFormat::BotApi,
            bytes,
        }),
        verification: None,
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
    async fn prepare_transfer(
        &self,
        intent: &Intent,
        cancel: &CancellationToken,
    ) -> Result<Command, TransportError> {
        intent.validate(self.bot(), Protocol::BotApi)?;
        if cancel.is_cancelled() {
            return Err(TransportError::Retryable(
                "transfer preparation cancelled".into(),
            ));
        }
        Ok(Command {
            intent: intent.clone(),
            native_form: None,
        })
    }
    async fn submit_transfer(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        let (method, params) = transfer_request(self.bot(), command)?;
        let client = self.with_cancellation(cancel.clone());
        let account = &command.intent.account;
        let connection = account.connection.as_str();
        let authority = read_business_connection(&client, connection)
            .await
            .map_err(|error| redact_adapter_error(stars::read_error(error.transport_error())))?;
        if authority.len() > MAX_RESPONSE_BYTES {
            return Err(invalid());
        }
        let (enabled, rights) =
            business_rights(&authority, connection, Some(account.owner)).ok_or_else(invalid)?;
        if !enabled || rights.can_transfer_stars != Some(true) {
            return Err(access_denied());
        }
        let bytes = client
            .request_raw(method, &params, vec![])
            .await
            .map_err(|error| redact_adapter_error(error.transport_error()))?;
        transfer_response(command, bytes)
    }
}
