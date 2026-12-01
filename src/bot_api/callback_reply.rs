//! Callback-triggered sends omit the chat and explicit receiver on the wire.
use super::{Client, render};
use crate::{
    callback_reply::{self, Command, Delivery, Outcome},
    event::RawFormat,
    model::*,
    operation::Transport,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde_json::json;
use tokio_util::sync::CancellationToken;

pub fn command_request(bot: BotId, command: &Command) -> Result<render::Request, TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    command.validate_dispatch_dates()?;
    let scope = &command.query.scope;
    render::validate_message_media(scope, &command.message, true)?;
    let mut params = serde_json::Map::from_iter([
        (
            "protect_content".into(),
            json!(command.message.options.protect_content),
        ),
        (
            "ephemeral_message_parameters".into(),
            json!({
                "callback_query_id":command.query.id.as_bot_api(),
                "replace_callback_query_message":command.replace_callback_message,
            }),
        ),
    ]);
    if !command.message.keyboard.is_empty() {
        params.insert(
            "reply_markup".into(),
            super::keyboard::build_markup(&command.message.keyboard)?,
        );
    }
    render::content_request(scope, &command.message, params)
}
pub fn command_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.query.scope.bot, Protocol::BotApi)?;
    decode_response(command, bytes)
}

fn decode_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    let (
        Delivery {
            destination,
            remote,
        },
        message,
    ) = callback_reply::http_response(&command.query, &bytes)?;
    let media = match &command.message.content {
        Content::Media { .. } | Content::Rich(_) => {
            // The typed projection already proves delivery. A Value would
            // collapse duplicate names and could turn ambiguous optional
            // evidence into a reusable credential, so omit media on either
            // decoding failure without discarding the raw confirmation.
            let source = message.get();
            super::updates::payload::check_unique_fields(source)
                .and_then(|()| serde_json::from_str(source))
                .map(|message| {
                    super::receipts::extract(&command.query.scope, &command.message, &message)
                })
                .unwrap_or_default()
        }
        _ => Vec::new(),
    };
    let mut outcome = Outcome {
        command: command.clone(),
        destination,
        remote,
        media,
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    };
    outcome.bound_media();
    outcome.validate_media()?;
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
        let request = command_request(self.bot(), command)?;
        let bytes = self
            .with_cancellation(cancel.clone())
            .with_upload_operation(Some(command.id))
            .request_raw(request.method, &request.parameters, request.uploads)
            .await
            .map_err(|e| e.transport_error())?;
        decode_response(command, bytes)
    }
}
