use super::io;
use crate::{
    administration::{JoinDecision, JoinRequestTarget, JoinRequestTransport},
    model::{BotId, Peer},
    receipt::Protocol,
    telegram::{
        GrammersTransport, PeerResolver,
        mapping::{input_user, matches_peer},
    },
    transport::TransportError,
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

#[async_trait::async_trait]
impl crate::operation::Transport<crate::administration::join_batch::Command> for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn execute(
        &self,
        command: &crate::administration::join_batch::Command,
        cancel: &CancellationToken,
    ) -> Result<crate::administration::join_batch::Outcome, TransportError> {
        command.validate(self.bot, Protocol::Native)?;
        command.outcome(
            self.decide_join_request(&command.item.target, command.item.decision, cancel)
                .await,
        )
    }
}

pub fn join_decision_request(
    bot: BotId,
    target: &JoinRequestTarget,
    decision: JoinDecision,
    chat: tl::enums::InputPeer,
    user: tl::enums::InputPeer,
) -> Result<tl::functions::messages::HideChatJoinRequest, TransportError> {
    target.validate(bot, Protocol::Native)?;
    if !matches_peer(&chat, target.chat) || !matches_peer(&user, Peer::User(target.user.0)) {
        return Err(TransportError::Invalid(
            "join decision resolved a different chat or requester".into(),
        ));
    }
    Ok(tl::functions::messages::HideChatJoinRequest {
        approved: decision == JoinDecision::Approve,
        peer: chat,
        user_id: input_user(user, target.user)?,
    })
}
pub(super) async fn prepare(
    bot: BotId,
    target: &JoinRequestTarget,
    decision: JoinDecision,
    resolver: &dyn PeerResolver,
    cancel: &CancellationToken,
) -> Result<tl::functions::messages::HideChatJoinRequest, TransportError> {
    target.validate(bot, Protocol::Native)?;
    let peer = match target.chat {
        Peer::Group(chat_id) => tl::types::InputPeerChat { chat_id }.into(),
        peer => io::resolve(resolver, peer, cancel).await?,
    };
    let user = io::resolve(resolver, Peer::User(target.user.0), cancel).await?;
    join_decision_request(bot, target, decision, peer, user)
}
#[async_trait::async_trait]
impl JoinRequestTransport for GrammersTransport {
    async fn decide_join_request(
        &self,
        target: &JoinRequestTarget,
        decision: JoinDecision,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        target.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| TransportError::Retryable("adapter closed".into()))
            },
            cancel,
        )
        .await?;
        let request = prepare(self.bot, target, decision, self.resolver.as_ref(), cancel).await?;
        // RPC acknowledgement does not require a particular echoed update.
        io::acknowledge_updates(&self.client, &request, cancel).await
    }
}
