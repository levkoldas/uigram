//! Native Mini App responses using published Grammers constructors.
use super::GrammersTransport;
use crate::{
    event::RawFormat,
    mini_app::{Command, MAX_NATIVE_RESPONSE_BYTES, Outcome, native_reply_inline_id, uncertain},
    model::BotId,
    operation::Transport,
    receipt::{Protocol, qualify_native_inline_id},
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

impl GrammersTransport {
    pub async fn mini_app_answer_request(
        &self,
        command: &Command,
    ) -> Result<tl::functions::messages::SendWebViewResultMessage, TransportError> {
        command.validate(self.bot, Protocol::Native)?;
        Ok(tl::functions::messages::SendWebViewResultMessage {
            bot_query_id: command.query.id.clone(),
            result: self.inline_result(&command.result).await?,
        })
    }
}
pub fn answer_response(
    command: &Command,
    response: &tl::enums::WebViewMessageSent,
) -> Result<Outcome, TransportError> {
    command.validate_definition(command.query.bot, Protocol::Native)?;
    let bytes = super::io::encoded(response, MAX_NATIVE_RESPONSE_BYTES).map_err(|_| uncertain())?;
    outcome(command, bytes)
}

fn outcome(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    let inline_message_id = native_reply_inline_id(&bytes)?.map(qualify_native_inline_id);
    Ok(Outcome {
        command: command.clone(),
        inline_message_id,
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    })
}
#[async_trait::async_trait]
impl Transport<Command> for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        let _permit = tokio::select! {biased;
            _=cancel.cancelled()=>return Err(TransportError::Retryable("Mini App preparation cancelled".into())),
            permit=self.permits.acquire()=>permit.map_err(|_| TransportError::Invalid("adapter closed".into()))?,
        };
        let request = super::io::read(self.mini_app_answer_request(command), cancel)
            .await
            .map_err(|e| match e {
                TransportError::NotFound | TransportError::NotModified => {
                    TransportError::Invalid("Mini App preparation lookup failed".into())
                }
                other => other,
            })?;
        super::io::read(self.admit(&request, None, Some(cancel)), cancel).await?;
        let bytes = super::io::mutate(
            super::io::invoke_wire::<MAX_NATIVE_RESPONSE_BYTES, _>(&self.client, &request, None),
            cancel,
        )
        .await?
        .ok_or_else(uncertain)?;
        outcome(command, bytes)
    }
}
