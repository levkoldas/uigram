//! Organization verification with explicit formatted descriptions.
use super::Client;
use crate::{
    event::RawFormat,
    model::{BotId, Peer},
    operation::Transport,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
    verification::{self, Action, Command, Outcome},
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub fn command_request(
    bot: BotId,
    command: &Command,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let mut params = match command.peer {
        Peer::User(id) => json!({"user_id":id}),
        peer => json!({"chat_id": super::updates::chat_id(peer)
            .map_err(|_| verification::invalid("invalid verification chat ID"))?}),
    };
    let user = matches!(command.peer, Peer::User(_));
    let method = match &command.action {
        Action::Set { description } => {
            params["custom_description"] = json!(description.plain);
            params["custom_description_entities"] = super::render::entities(description)?;
            if user { "verifyUser" } else { "verifyChat" }
        }
        Action::Remove => {
            if user {
                "removeUserVerification"
            } else {
                "removeChatVerification"
            }
        }
    };
    Ok((method, params))
}
pub fn command_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::BotApi)?;
    let outcome = Outcome {
        command: command.clone(),
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    };
    outcome.validate()?;
    Ok(outcome)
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
        let bytes = self
            .with_cancellation(cancel.clone())
            .request_raw(method, &params, vec![])
            .await
            .map_err(|e| e.transport_error())?;
        command_response(command, bytes)
    }
}
