use async_trait::async_trait;
use serde::Serialize;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{ApiError, Client};
use crate::{
    callback_query::{Acknowledger, Answer, TIMEOUT, confirm, validate_answer},
    event::QueryId,
    model::BotId,
    rate::Deadline,
    receipt::Protocol,
    transport::TransportError,
};

pub(super) const METHOD: &str = "answerCallbackQuery";

#[derive(Serialize)]
struct Request<'a> {
    callback_query_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    text: Option<&'a str>,
}

fn response_error(error: ApiError) -> TransportError {
    // Do not expose a remote description, which may echo query IDs or toast text.
    match error {
        ApiError::Rejected { retry_at, code, .. } => {
            // A retry hint can pace the acknowledgement lane without proving
            // non-delivery for a request timeout or server error.
            if code == 408 || code >= 500 {
                TransportError::Uncertain(
                    "Telegram callback acknowledgement outcome is unknown".into(),
                )
            } else if retry_at != Deadline::default() {
                TransportError::FloodWait(retry_at)
            } else if code == 429 {
                TransportError::Retryable("Telegram rate limited callback acknowledgement".into())
            } else if code == 403 {
                TransportError::Forbidden("Telegram rejected callback acknowledgement".into())
            } else {
                TransportError::Invalid("Telegram rejected callback acknowledgement".into())
            }
        }
        other => other.transport_error(),
    }
}

#[async_trait]
impl Acknowledger for Client {
    async fn acknowledge(
        &self,
        bot: BotId,
        query: &QueryId,
        answer: Answer<'_>,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        let deadline = Instant::now() + TIMEOUT;
        let text = validate_answer(bot, query, Some((self.bot(), Protocol::BotApi)), answer)?;
        let params = Request {
            callback_query_id: query.as_bot_api().expect("validated Bot API query"),
            text,
        };
        let mut client = self.with_cancellation(cancel.clone());
        client.limit_deadline(deadline);
        let confirmed: bool = client
            .request_result(METHOD, &params, vec![])
            .await
            .map_err(response_error)?;
        confirm(confirmed)
    }
}
