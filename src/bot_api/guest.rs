//! HTTP guest replies reuse the complete inline-result mapping.
use super::{ApiError, Client, unexpected_schema};
use crate::{
    guest::{self, Query, Sent},
    inline::ResultItem,
    model::BotId,
    receipt::{HttpObject, Protocol},
    transport::TransportError,
};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Value, json};
use std::borrow::Cow;
use tokio_util::sync::CancellationToken;

pub fn answer_request(query: &Query, result: &ResultItem) -> Result<Value, TransportError> {
    query.validate()?;
    let id = query.id.as_bot_api().ok_or_else(|| {
        TransportError::Unsupported("HTTP guest replies require an HTTP query ID".into())
    })?;
    let mut params = json!({"guest_query_id": id});
    params["result"] = super::inline::result(query.scope.bot, result)?;
    Ok(params)
}

#[derive(Deserialize)]
struct WireSent<'a> {
    #[serde(borrow)]
    inline_message_id: Cow<'a, str>,
}

fn answer_error(error: ApiError) -> TransportError {
    match error {
        ApiError::Rejected { code: 408, .. } => TransportError::Uncertain(
            "guest answer returned an HTTP timeout without a posted identity".into(),
        ),
        other => guest::posting_error(other.transport_error()),
    }
}

#[async_trait]
impl guest::Transport for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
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
        if query.scope.bot != self.bot() {
            return Err(guest::invalid("guest query belongs to another bot"));
        }
        let params = self
            .encode(&answer_request(query, result)?)
            .map_err(|error| error.transport_error())?;
        let (_, sent) = self
            .with_cancellation(cancel.clone())
            .perform_decoded("answerGuestQuery", params, vec![], |_, raw| {
                let HttpObject(WireSent { inline_message_id }) =
                    serde_json::from_str(raw.get()).map_err(unexpected_schema)?;
                let inline_message_id = super::updates::encode_inline_id(&inline_message_id)
                    .map_err(|_| {
                        ApiError::Uncertain("guest answer lacks a usable HTTP identity".into())
                    })?;
                Ok(Sent { inline_message_id })
            })
            .await
            .map_err(answer_error)?;
        Ok(sent)
    }
}
