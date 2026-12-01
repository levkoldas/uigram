use async_trait::async_trait;
use grammers_client::tl::functions::messages::SetBotCallbackAnswer;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::GrammersTransport;
use crate::{
    callback_query::{Acknowledger, Answer, TIMEOUT, confirm, validate_answer},
    event::QueryId,
    model::BotId,
    receipt::Protocol,
    time::{before_deadline, sleep_full},
    transport::TransportError,
};

fn interrupted(reason: &str, dispatched: bool) -> TransportError {
    if dispatched {
        TransportError::Uncertain(format!("callback acknowledgement {reason} after dispatch"))
    } else {
        TransportError::Retryable(format!("callback acknowledgement {reason} before dispatch"))
    }
}

#[async_trait]
impl Acknowledger for GrammersTransport {
    async fn acknowledge(
        &self,
        bot: BotId,
        query: &QueryId,
        answer: Answer<'_>,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        let deadline = Instant::now() + TIMEOUT;
        let text = validate_answer(bot, query, Some((self.bot, Protocol::Native)), answer)?;
        let mut dispatched = false;
        let work = async {
            // Preflight, uploads and rendering may hold all general permits.
            // Check and extend this lane's cooldown while holding its own permit.
            let _permit = loop {
                let permit = self
                    .ack_permits
                    .acquire()
                    .await
                    .map_err(|_| TransportError::Invalid("adapter closed".into()))?;
                let delay = self
                    .ack_rate
                    .admission_delay(bot, cancel, Some(deadline))
                    .await
                    .map_err(|error| error.transport_error("callback acknowledgement"))?;
                if delay.is_zero() {
                    break permit;
                }
                drop(permit);
                sleep_full(delay).await;
            };
            let request = SetBotCallbackAnswer {
                alert: false,
                query_id: query.as_mtproto().expect("validated native query"),
                message: text.map(str::to_owned),
                url: None,
                cache_time: 0,
            };
            if cancel.is_cancelled() {
                return Err(interrupted("cancelled", false));
            }
            if Instant::now() >= deadline {
                return Err(interrupted("deadline elapsed", false));
            }
            dispatched = true;
            let result = self.invoke_render_rpc(None, &request).await;
            if let Err(TransportError::FloodWait(until)) = &result {
                self.ack_rate.restore(bot, *until);
            }
            confirm(result?)
        };
        let reason = tokio::select! {
            biased;
            _ = cancel.cancelled() => "cancelled",
            result = before_deadline(deadline, work) => match result {
                Some(result) => return result,
                None => "deadline elapsed",
            },
        };
        Err(interrupted(reason, dispatched))
    }
}
