//! Current HTTP Bot API forum methods, including the separate General endpoints.
use super::Client;
use crate::{
    event::RawFormat,
    forum::{self, Action, Command, GENERAL, IconEdit, Outcome},
    model::BotId,
    operation::Transport,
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
    let chat = super::updates::chat_id(command.chat).map_err(|_| forum::invalid())?;
    let mut params = json!({"chat_id":chat});
    let method = match &command.action {
        Action::Create {
            name, color, icon, ..
        } => {
            params["name"] = json!(name);
            if let Some(color) = color {
                params["icon_color"] = json!(color.rgb());
            }
            if let Some(CustomEmojiId::BotApi(icon)) = icon {
                params["icon_custom_emoji_id"] = json!(icon);
            }
            "createForumTopic"
        }
        Action::Edit { topic, name, icon } => {
            if let Some(name) = name {
                params["name"] = json!(name);
            }
            match icon {
                Some(IconEdit::Clear) => params["icon_custom_emoji_id"] = json!(""),
                Some(IconEdit::Set(CustomEmojiId::BotApi(icon))) => {
                    params["icon_custom_emoji_id"] = json!(icon)
                }
                _ => {}
            }
            if *topic == GENERAL {
                "editGeneralForumTopic"
            } else {
                params["message_thread_id"] = json!(topic.0);
                "editForumTopic"
            }
        }
        Action::SetClosed { topic, closed } => {
            if *topic == GENERAL {
                if *closed {
                    "closeGeneralForumTopic"
                } else {
                    "reopenGeneralForumTopic"
                }
            } else {
                params["message_thread_id"] = json!(topic.0);
                if *closed {
                    "closeForumTopic"
                } else {
                    "reopenForumTopic"
                }
            }
        }
        Action::SetGeneralHidden { hidden } => {
            if *hidden {
                "hideGeneralForumTopic"
            } else {
                "unhideGeneralForumTopic"
            }
        }
        Action::Delete { topic } => {
            params["message_thread_id"] = json!(topic.0);
            "deleteForumTopic"
        }
        Action::UnpinAll { topic } => {
            if *topic == GENERAL {
                "unpinAllGeneralForumTopicMessages"
            } else {
                params["message_thread_id"] = json!(topic.0);
                "unpinAllForumTopicMessages"
            }
        }
    };
    Ok((method, params))
}
pub fn command_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::BotApi)?;
    if bytes.len() > forum::MAX_RESPONSE_BYTES {
        return Err(forum::uncertain());
    }
    let outcome = Outcome {
        command: command.clone(),
        result: forum::http_result(command, &bytes)?,
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    };
    outcome.validate_projection()?;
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
