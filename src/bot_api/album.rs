//! Bot API albums, using the shared InputMedia mapping and multipart upload path.
use super::{Client, Upload, render};
use crate::{
    album::{Command, Outcome, Transport, http, invalid},
    model::*,
    receipt::Protocol,
    transport::TransportError,
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

const METHOD: &str = "sendMediaGroup";

pub(super) fn success_response_limit(method: &str) -> Option<usize> {
    method
        .eq_ignore_ascii_case(METHOD)
        .then_some(crate::album::MAX_RESPONSE_BYTES)
}

pub struct Request {
    pub parameters: Value,
    pub uploads: Vec<Upload>,
}
pub fn album_request(bot: BotId, command: &Command) -> Result<Request, TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    command.validate_dates_at(crate::text::unix_now())?;
    let Target::Chat {
        peer,
        thread,
        business_connection,
        direct_topic,
        ..
    } = &command.scope.target
    else {
        unreachable!()
    };
    let mut parameters = json!({"chat_id":super::updates::chat_id(*peer).map_err(|_| invalid("album chat ID overflow"))?, "disable_notification":command.options.silent,"protect_content":command.options.protect_content,"allow_paid_broadcast":command.options.paid_broadcast});
    if let Some(thread) = thread {
        parameters["message_thread_id"] = json!(thread.0);
    }
    if let Some(id) = business_connection {
        parameters["business_connection_id"] = json!(id);
    }
    if let Some(topic) = direct_topic {
        parameters["direct_messages_topic_id"] = json!(topic);
    }
    if let Some(effect) = command.options.effect {
        parameters["message_effect_id"] = json!(effect.to_string());
    }
    if let Some(reply) = render::reply_parameters(&command.scope, &command.options)? {
        parameters["reply_parameters"] = reply;
    }
    let mut media = Vec::with_capacity(command.items.len());
    let mut uploads = Vec::new();
    for (index, item) in command.items.iter().enumerate() {
        render::validate_media(
            bot,
            &item.media,
            item.caption_above,
            !item.caption.plain.is_empty(),
        )?;
        let namespace = item
            .media
            .sources()
            .any(|source| matches!(source, MediaSource::File(_) | MediaSource::Bytes { .. }))
            .then(|| format!("album_{index}"));
        media.push(render::map_input_media(
            &item.media,
            Some((&item.caption, item.caption_above)),
            namespace.as_deref(),
            &mut uploads,
        )?);
    }
    parameters["media"] = Value::Array(media);
    Ok(Request {
        parameters,
        uploads,
    })
}
pub fn album_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    http::outcome(command, bytes)
}
#[async_trait::async_trait]
impl Transport for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn send(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        let request = album_request(self.bot(), command)?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result_with_uploads(METHOD, &request.parameters, request.uploads)
            .await
            .map_err(|e| e.batch_transport_error())?;
        // album_request already validated the command before dispatch.
        http::checked_outcome(command, bytes, result)
    }
}
