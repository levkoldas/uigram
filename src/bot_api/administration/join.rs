use crate::{
    administration::{JoinDecision, JoinRequestTarget, JoinRequestTransport},
    bot_api::{Client, updates::chat_id},
    model::BotId,
    receipt::Protocol,
    transport::TransportError,
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

#[async_trait::async_trait]
impl crate::operation::Transport<crate::administration::join_batch::Command> for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn execute(
        &self,
        command: &crate::administration::join_batch::Command,
        cancel: &CancellationToken,
    ) -> Result<crate::administration::join_batch::Outcome, TransportError> {
        command.validate(self.bot(), Protocol::BotApi)?;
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
) -> Result<(&'static str, Value), TransportError> {
    target.validate(bot, Protocol::BotApi)?;
    let chat = chat_id(target.chat)
        .map_err(|_| TransportError::Invalid("join decision chat ID overflow".into()))?;
    Ok((
        match decision {
            JoinDecision::Approve => "approveChatJoinRequest",
            JoinDecision::Decline => "declineChatJoinRequest",
        },
        json!({"chat_id":chat,"user_id":target.user.0}),
    ))
}
#[async_trait::async_trait]
impl JoinRequestTransport for Client {
    async fn decide_join_request(
        &self,
        target: &JoinRequestTarget,
        decision: JoinDecision,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        let (method, params) = join_decision_request(self.bot(), target, decision)?;
        super::confirm(
            self,
            method,
            &params,
            cancel,
            "Telegram did not confirm the join decision",
        )
        .await
    }
}
