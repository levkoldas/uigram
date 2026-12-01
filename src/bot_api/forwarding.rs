//! Pure Bot API forwarding/copying mapping and single-attempt dispatch.
use crate::{
    bot_api::{Client, render, updates::chat_id},
    forwarding::{Command, Operation, Outcome, SingleOptions, Transport},
    model::{BotId, SendOptions, Target},
    receipt::Protocol,
    transport::TransportError,
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

fn single(params: &mut Value, options: &SingleOptions) {
    if let Some(value) = options.video_timestamp {
        params["video_start_timestamp"] = json!(value);
    }
    if let Some(value) = options.effect {
        params["message_effect_id"] = json!(value.to_string());
    }
    if let Some(post) = &options.suggested_post {
        params["suggested_post_parameters"] = super::suggested_post::parameters(post);
    }
}
pub fn forward_request(
    bot: BotId,
    command: &Command,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let Target::Chat {
        peer,
        thread,
        direct_topic,
        ..
    } = command.destination
    else {
        unreachable!()
    };
    let id = |peer| {
        chat_id(peer).map_err(|_| crate::forwarding::invalid("forward/copy chat ID overflow"))
    };
    let mut params = json!({
        "chat_id": id(peer)?, "from_chat_id": id(command.source)?,
        "disable_notification": command.silent, "protect_content": command.protect_content,
    });
    if let Some(thread) = thread {
        params["message_thread_id"] = json!(thread.0);
    }
    if let Some(topic) = direct_topic {
        params["direct_messages_topic_id"] = json!(topic);
    }
    let method = match &command.operation {
        Operation::ForwardOne(options) => {
            params["message_id"] = json!(command.messages[0].0);
            single(&mut params, options);
            "forwardMessage"
        }
        Operation::ForwardMany => {
            params["message_ids"] = json!(command.messages);
            "forwardMessages"
        }
        Operation::CopyOne(options) => {
            params["message_id"] = json!(command.messages[0].0);
            single(&mut params, &options.single);
            if let Some(caption) = &options.caption {
                params["caption"] = json!(caption.plain);
                params["caption_entities"] = render::entities(caption)?;
            }
            if let Some(value) = options.show_caption_above_media {
                params["show_caption_above_media"] = json!(value);
            }
            params["allow_paid_broadcast"] = json!(options.paid_broadcast);
            let scope = command.scope();
            if let Some(reply) = render::reply_parameters(
                &scope,
                &SendOptions {
                    reply: options.reply.clone(),
                    ..Default::default()
                },
            )? {
                params["reply_parameters"] = reply;
            }
            if let Some(keyboard) = &options.keyboard {
                params["reply_markup"] = render::keyboard(&scope, keyboard)?;
            }
            "copyMessage"
        }
        Operation::CopyMany { remove_caption } => {
            params["message_ids"] = json!(command.messages);
            params["remove_caption"] = json!(remove_caption);
            "copyMessages"
        }
        Operation::Native { .. } => unreachable!(),
    };
    Ok((method, params))
}

pub fn forward_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    Outcome::from_http(command, bytes)
}

#[async_trait::async_trait]
impl Transport for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn forward(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        let (method, params) = forward_request(self.bot(), command)?;
        command.validate_at(crate::text::unix_now())?;
        let bytes = self
            .with_cancellation(cancel.clone())
            .request_raw(method, &params, vec![])
            .await
            .map_err(|e| {
                if matches!(
                    command.operation,
                    Operation::ForwardMany | Operation::CopyMany { .. }
                ) {
                    e.batch_transport_error()
                } else {
                    e.transport_error()
                }
            })?;
        forward_response(command, bytes)
    }
}
