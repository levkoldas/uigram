//! Native guest replies through the published Grammers crate.
use super::{GrammersTransport, InvocationError, io};
use crate::{
    guest::{self, Query, Sent},
    inline::ResultItem,
    model::BotId,
    receipt::Protocol,
    transport::TransportError,
};
use async_trait::async_trait;
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

impl GrammersTransport {
    /// Prepares an inspectable request; it neither posts nor uploads media.
    pub async fn guest_answer_request(
        &self,
        query: &Query,
        result: &ResultItem,
    ) -> Result<tl::functions::messages::SetBotGuestChatResult, TransportError> {
        self.prepare_guest_answer(self.guest_query_id(query)?, result)
            .await
    }

    fn guest_query_id(&self, query: &Query) -> Result<i64, TransportError> {
        if query.scope.bot != self.bot {
            return Err(guest::invalid("guest query belongs to another bot"));
        }
        query.validate()?;
        query.id.as_mtproto().ok_or_else(|| {
            TransportError::Unsupported("native guest replies require a native query ID".into())
        })
    }

    async fn prepare_guest_answer(
        &self,
        query_id: i64,
        result: &ResultItem,
    ) -> Result<tl::functions::messages::SetBotGuestChatResult, TransportError> {
        Ok(tl::functions::messages::SetBotGuestChatResult {
            query_id,
            result: self.inline_result(result).await?,
        })
    }
}

pub(super) fn inline_dc(id: &tl::enums::InputBotInlineMessageId) -> Option<i32> {
    match id {
        tl::enums::InputBotInlineMessageId::Id(value) if value.dc_id > 0 && value.id != 0 => {
            Some(value.dc_id)
        }
        tl::enums::InputBotInlineMessageId::Id64(value)
            if value.dc_id > 0 && value.owner_id != 0 && value.id > 0 =>
        {
            Some(value.dc_id)
        }
        _ => None,
    }
}

/// Preserve the exact TL identity, including its datacenter, for later edits.
pub fn sent(id: &tl::enums::InputBotInlineMessageId) -> Result<Sent, TransportError> {
    if inline_dc(id).is_none() {
        return Err(TransportError::Uncertain(
            "guest answer returned an invalid native identity".into(),
        ));
    }
    Ok(Sent {
        inline_message_id: super::encode_inline_id(id),
    })
}

fn answer_error(error: InvocationError) -> TransportError {
    // An RPC name alone does not make a server failure a definite rejection.
    match error {
        InvocationError::Rpc(error) if error.code >= 500 => {
            TransportError::Uncertain("native guest answer returned a server error".into())
        }
        other => guest::posting_error(super::map_error(other)),
    }
}

#[async_trait]
impl guest::Transport for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn answer(
        &self,
        query: &Query,
        result: &ResultItem,
        cancel: &CancellationToken,
    ) -> Result<Sent, TransportError> {
        if cancel.is_cancelled() {
            return Err(guest::cancelled_before_dispatch());
        }
        let query_id = self.guest_query_id(query)?;
        let _permit = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(guest::cancelled_before_dispatch()),
            permit = self.permits.acquire() => permit.map_err(|_| TransportError::Invalid("adapter closed".into()))?,
        };
        let request = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(guest::cancelled_before_dispatch()),
            request = self.prepare_guest_answer(query_id, result) => request.map_err(|error| match error {
                TransportError::Uncertain(reason) => TransportError::Retryable(reason),
                TransportError::NotFound | TransportError::NotModified => TransportError::Invalid("guest preparation lookup failed".into()),
                other => other,
            })?,
        };
        io::read(self.admit(&request, None, Some(cancel)), cancel).await?;
        let response = io::mutate(
            io::invoke_exact(&self.client, &request, None, answer_error),
            cancel,
        )
        .await?;
        sent(&response)
    }
}
