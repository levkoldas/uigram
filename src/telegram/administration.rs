//! Native membership reads and administration requests.
use super::{GrammersTransport, io};
use crate::{
    administration::{JoinQuery, JoinQueryResponse, JoinQueryTransport, MAX_MEMBER_RESPONSE_BYTES},
    model::BotId,
    transport::TransportError,
};
use grammers_client::{Client, tl};
use tokio_util::sync::CancellationToken;

mod invites;
pub(crate) use invites::decode_invite_state;
pub use invites::{InviteRequest, InviteResponse, invite_request, invite_response};
mod join;
mod member;
mod moderation;
mod roster;
pub use join::join_decision_request;
pub use member::{MemberRequest, member_request, member_response};
pub use moderation::{ModerationRequest, moderation_request};
pub use roster::{RosterRequest, roster_request, roster_response};

fn decode_membership<T: tl::Deserializable + tl::Serializable>(
    bytes: &[u8],
    invalid: fn() -> TransportError,
) -> Result<T, TransportError> {
    if bytes.len() > MAX_MEMBER_RESPONSE_BYTES {
        return Err(membership_limit());
    }
    io::decode_canonical(bytes).map_err(|_| invalid())
}

fn membership_limit() -> TransportError {
    TransportError::Invalid("native membership response exceeds resource bound".into())
}

async fn read_membership<R: tl::RemoteCall>(
    client: &Client,
    request: &R,
    cancel: &CancellationToken,
) -> Result<bytes::Bytes, TransportError> {
    io::read(
        io::invoke_wire::<MAX_MEMBER_RESPONSE_BYTES, _>(client, request, None),
        cancel,
    )
    .await?
    .ok_or_else(membership_limit)
}

#[async_trait::async_trait]
impl crate::operation::Transport<crate::administration::action::Command> for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> crate::receipt::Protocol {
        crate::receipt::Protocol::Native
    }
    async fn execute(
        &self,
        command: &crate::administration::action::Command,
        cancel: &CancellationToken,
    ) -> Result<crate::administration::action::Outcome, TransportError> {
        crate::administration::action::dispatch(
            self,
            self.bot,
            crate::receipt::Protocol::Native,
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
) -> Result<tl::functions::bots::SetJoinChatResults, TransportError> {
    query.check(bot, true)?;
    response.validate()?;
    Ok(tl::functions::bots::SetJoinChatResults {
        query_id: query.id.as_mtproto().expect("checked native query"),
        result: match response {
            JoinQueryResponse::Approve => tl::enums::JoinChatBotResult::Approved,
            JoinQueryResponse::Decline => tl::enums::JoinChatBotResult::Declined,
            JoinQueryResponse::Queue => tl::enums::JoinChatBotResult::Queued,
            JoinQueryResponse::WebApp { url } => {
                tl::types::JoinChatBotResultWebView { url: url.clone() }.into()
            }
        },
    })
}

fn confirm(confirmed: bool) -> Result<(), TransportError> {
    if confirmed {
        Ok(())
    } else {
        Err(TransportError::Uncertain(
            "Telegram did not confirm join query response".into(),
        ))
    }
}
#[async_trait::async_trait]
impl JoinQueryTransport for GrammersTransport {
    async fn respond_to_join_query(
        &self,
        query: &JoinQuery,
        response: &JoinQueryResponse,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        let request = join_query_request(self.bot, query, response)?;
        let _permit = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(TransportError::Retryable("join query cancelled before dispatch".into())),
            permit = self.permits.acquire() => permit.map_err(|_| TransportError::Retryable("adapter closed".into()))?,
        };
        confirm(io::mutate_exact(&self.client, &request, cancel).await?)
    }
}
