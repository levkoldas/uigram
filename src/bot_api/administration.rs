//! Guard-bot join query operations with the HTTP client's bounded IO and errors.
use super::Client;
use crate::{
    administration::{JoinQuery, JoinQueryResponse, JoinQueryTransport},
    model::BotId,
    transport::TransportError,
};
use serde_json::{Value, json, value::RawValue};
use tokio_util::sync::CancellationToken;

mod invites;
mod join;
pub(crate) use invites::decode_invite_state;
pub use invites::{invite_request, invite_response};
mod member;
mod moderation;
mod roster;
pub use join::join_decision_request;
pub use member::{member_request, member_response};
pub use moderation::moderation_request;
pub(super) use roster::success_response_limit;
pub use roster::{roster_request, roster_response};

fn read_result(bytes: &[u8], invalid: fn() -> TransportError) -> Result<Value, TransportError> {
    let result = crate::receipt::http_success::<&RawValue>(bytes).ok_or_else(invalid)?;
    unique_value(result.get()).map_err(|_| invalid())
}

fn unique_value(result: &str) -> Result<Value, serde_json::Error> {
    // Reject ambiguous user, role, or permission fields before Value can
    // collapse them. The original bytes remain the observation's raw evidence.
    super::updates::payload::check_unique_fields(result)?;
    serde_json::from_str(result)
}

#[async_trait::async_trait]
impl crate::operation::Transport<crate::administration::action::Command> for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> crate::receipt::Protocol {
        crate::receipt::Protocol::BotApi
    }
    async fn execute(
        &self,
        command: &crate::administration::action::Command,
        cancel: &CancellationToken,
    ) -> Result<crate::administration::action::Outcome, TransportError> {
        crate::administration::action::dispatch(
            self,
            self.bot(),
            crate::receipt::Protocol::BotApi,
            command,
            cancel,
        )
        .await
    }
}

pub fn join_query_request(
    bot: BotId,
    query: &JoinQuery,
    response: &JoinQueryResponse,
) -> Result<(&'static str, Value), TransportError> {
    query.check(bot, false)?;
    response.validate()?;
    let mut params =
        json!({"chat_join_request_query_id":query.id.as_bot_api().expect("checked HTTP query")});
    let method = match response {
        JoinQueryResponse::WebApp { url } => {
            params["web_app_url"] = json!(url);
            "sendChatJoinRequestWebApp"
        }
        response => {
            params["result"] = json!(match response {
                JoinQueryResponse::Approve => "approve",
                JoinQueryResponse::Decline => "decline",
                JoinQueryResponse::Queue => "queue",
                JoinQueryResponse::WebApp { .. } => unreachable!(),
            });
            "answerChatJoinRequestQuery"
        }
    };
    Ok((method, params))
}

async fn confirm(
    client: &Client,
    method: &str,
    params: &Value,
    cancel: &CancellationToken,
    unconfirmed: &'static str,
) -> Result<(), TransportError> {
    let confirmed: bool = client
        .with_cancellation(cancel.clone())
        .request_result(method, params, vec![])
        .await
        .map_err(|e| e.transport_error())?;
    if confirmed {
        Ok(())
    } else {
        Err(TransportError::Uncertain(unconfirmed.into()))
    }
}

#[async_trait::async_trait]
impl JoinQueryTransport for Client {
    async fn respond_to_join_query(
        &self,
        query: &JoinQuery,
        response: &JoinQueryResponse,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        let (method, params) = join_query_request(self.bot(), query, response)?;
        confirm(
            self,
            method,
            &params,
            cancel,
            "Telegram did not confirm join query response",
        )
        .await
    }
}
