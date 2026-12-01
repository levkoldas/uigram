//! Bot reaction mutations using bounded HTTP IO and structured transport errors.
use super::{Client, updates::chat_id};
use crate::{
    model::{BotId, Peer},
    reaction::{Command, CustomEmojiId, Operation, Protocol, Reaction, Transport},
    transport::TransportError,
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub fn request(bot: BotId, command: &Command) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let id = |peer| {
        chat_id(peer).map_err(|_| TransportError::Invalid("reaction chat ID overflow".into()))
    };
    let mut params = json!({"chat_id":id(command.chat)?});
    let mut participant = |peer| -> Result<(), TransportError> {
        match peer {
            Peer::User(user) => params["user_id"] = json!(user),
            chat => params["actor_chat_id"] = json!(id(chat)?),
        }
        Ok(())
    };
    let method = match &command.operation {
        Operation::Set {
            message,
            reactions,
            big,
        } => {
            params["message_id"] = json!(message.0);
            params["is_big"] = json!(big);
            params["reaction"] = Value::Array(
                reactions
                    .iter()
                    .map(|value| match value {
                        Reaction::Emoji(value) => json!({"type":"emoji","emoji":value}),
                        Reaction::CustomEmoji(CustomEmojiId::BotApi(id)) => {
                            json!({"type":"custom_emoji","custom_emoji_id":id})
                        }
                        _ => unreachable!("validated HTTP bot reaction"),
                    })
                    .collect(),
            );
            "setMessageReaction"
        }
        Operation::RemoveFromMessage {
            message,
            participant: actor,
        } => {
            participant(*actor)?;
            params["message_id"] = json!(message.0);
            "deleteMessageReaction"
        }
        Operation::RemoveFromHistory {
            participant: actor, ..
        } => {
            participant(*actor)?;
            "deleteAllMessageReactions"
        }
    };
    Ok((method, params))
}
#[async_trait::async_trait]
impl Transport for Client {
    async fn apply_reaction(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        let (method, params) = request(self.bot(), command)?;
        let confirmed: bool = self
            .with_cancellation(cancel.clone())
            .request_result(method, &params, vec![])
            .await
            .map_err(|error| error.transport_error())?;
        if confirmed {
            Ok(())
        } else {
            Err(TransportError::Uncertain(
                "Telegram did not confirm reaction mutation".into(),
            ))
        }
    }
}
