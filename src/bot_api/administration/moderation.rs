use crate::{
    administration::{
        HttpModeration, ModerationCommand, ModerationOperation, ModerationTransport, PermissionMode,
    },
    bot_api::{Client, updates::chat_id},
    model::BotId,
    receipt::Protocol,
    transport::TransportError,
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub fn moderation_request(
    bot: BotId,
    command: &ModerationCommand,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let chat = chat_id(command.chat)
        .map_err(|_| TransportError::Invalid("moderation chat ID overflow".into()))?;
    let mut params = json!({"chat_id":chat});
    let ModerationOperation::BotApi(operation) = &command.operation else {
        unreachable!()
    };
    let method = match operation {
        HttpModeration::Ban {
            user,
            until_date,
            revoke_messages,
        } => {
            params["user_id"] = json!(user.0);
            params["revoke_messages"] = json!(revoke_messages);
            if let Some(date) = until_date {
                params["until_date"] = json!(date);
            }
            "banChatMember"
        }
        HttpModeration::Unban {
            user,
            only_if_banned,
        } => {
            params["user_id"] = json!(user.0);
            params["only_if_banned"] = json!(only_if_banned);
            "unbanChatMember"
        }
        HttpModeration::Restrict {
            user,
            permissions,
            mode,
            until_date,
        } => {
            params["user_id"] = json!(user.0);
            params["permissions"] = json!(permissions);
            params["use_independent_chat_permissions"] =
                json!(*mode == PermissionMode::Independent);
            if let Some(date) = until_date {
                params["until_date"] = json!(date);
            }
            "restrictChatMember"
        }
        HttpModeration::Promote { user, rights } => {
            params["user_id"] = json!(user.0);
            let Value::Object(rights) = json!(rights) else {
                unreachable!()
            };
            params.as_object_mut().expect("object").extend(rights);
            "promoteChatMember"
        }
        HttpModeration::SetAdministratorTitle { user, title } => {
            params["user_id"] = json!(user.0);
            params["custom_title"] = json!(title);
            "setChatAdministratorCustomTitle"
        }
        HttpModeration::SetMemberTag { user, tag } => {
            params["user_id"] = json!(user.0);
            params["tag"] = json!(tag);
            "setChatMemberTag"
        }
        HttpModeration::BanSenderChat { sender } | HttpModeration::UnbanSenderChat { sender } => {
            params["sender_chat_id"] =
                json!(chat_id(*sender).map_err(|_| TransportError::Invalid(
                    "moderation sender chat ID overflow".into()
                ))?);
            if matches!(operation, HttpModeration::BanSenderChat { .. }) {
                "banChatSenderChat"
            } else {
                "unbanChatSenderChat"
            }
        }
        HttpModeration::SetDefaultPermissions { permissions, mode } => {
            params["permissions"] = json!(permissions);
            params["use_independent_chat_permissions"] =
                json!(*mode == PermissionMode::Independent);
            "setChatPermissions"
        }
    };
    Ok((method, params))
}

#[async_trait::async_trait]
impl ModerationTransport for Client {
    async fn moderate(
        &self,
        command: &ModerationCommand,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        let (method, params) = moderation_request(self.bot(), command)?;
        super::confirm(
            self,
            method,
            &params,
            cancel,
            "Telegram did not confirm moderation",
        )
        .await
    }
}
