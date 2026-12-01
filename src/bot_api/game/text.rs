//! Explicit text and launch-keyboard edits for existing games.
use crate::{
    bot_api::{Client, render, updates},
    event::RawFormat,
    game::{
        self,
        text::{Command, Confirmation, Outcome},
    },
    model::{BotId, RemoteMessage, Target},
    operation::Transport,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub fn request(bot: BotId, command: &Command) -> Result<Value, TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    command
        .text
        .validate_dates_at(crate::text::unix_now())
        .map_err(|e| game::invalid(&e.to_string()))?;
    let mut request = match (&command.scope.target, &command.remote) {
        (
            Target::Chat {
                peer,
                business_connection,
                ..
            },
            RemoteMessage::Chat(id),
        ) => {
            let mut request =
                json!({"chat_id":game::evidence::http_chat_id(*peer)?,"message_id":id.0});
            if let Some(connection) = business_connection {
                request["business_connection_id"] = json!(connection);
            }
            request
        }
        (Target::Inline { id }, RemoteMessage::Inline(_)) => {
            json!({"inline_message_id":updates::decode_inline_id(id).map_err(|e| game::invalid(&e.to_string()))?})
        }
        _ => return Err(game::invalid("invalid game text target")),
    };
    request["text"] = json!(command.text.plain);
    request["entities"] = render::entities(&command.text)?;
    request["link_preview_options"] = json!({"is_disabled":true});
    request["reply_markup"] = render::keyboard(&command.scope, &command.keyboard)?;
    Ok(request)
}

pub fn response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.scope.bot, Protocol::BotApi)?;
    let raw = RawResponse {
        format: RawFormat::BotApi,
        bytes,
    };
    Outcome::validate_response(command, &raw)?;
    Ok(Outcome {
        command: command.clone(),
        confirmation: Confirmation::Updated { raw },
    })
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
        let params = request(self.bot(), command)?;
        match self
            .with_cancellation(cancel.clone())
            .request_raw("editMessageText", &params, vec![])
            .await
        {
            Ok(raw) => response(command, raw),
            Err(error) if error.is_message_not_modified() => game::text::unchanged(command),
            Err(error) => Err(error.transport_error()),
        }
    }
}
