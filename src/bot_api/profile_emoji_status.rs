//! User-authorized emoji status changes through the HTTP Bot API.
use super::Client;
use crate::{
    event::RawFormat,
    model::BotId,
    operation::Transport,
    profile::emoji_status::{self, Action, Command, Outcome},
    reaction::CustomEmojiId,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub fn command_request(
    bot: BotId,
    command: &Command,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    command.validate_at(crate::time::Clock::new().now() / 1000)?;
    let mut params = json!({"user_id":command.user.0});
    match &command.action {
        Action::Set {
            emoji: CustomEmojiId::BotApi(id),
            until,
        } => {
            params["emoji_status_custom_emoji_id"] = json!(id);
            if let Some(until) = until {
                params["emoji_status_expiration_date"] = json!(until);
            }
        }
        Action::Remove => params["emoji_status_custom_emoji_id"] = json!(""),
        _ => return Err(emoji_status::invalid("HTTP emoji identity required")),
    }
    Ok(("setUserEmojiStatus", params))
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
