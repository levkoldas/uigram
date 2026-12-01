//! Published Grammers suggested-post decisions in a linked monoforum.
use super::{GrammersTransport, io, mapping};
use crate::{
    event::RawFormat,
    model::{BotId, RemoteMessage, Scope, Target},
    operation::Transport,
    receipt::Protocol,
    suggested_post::{self, Action, Command, Outcome, Price, Terms},
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

/// Map validated outgoing terms. Approval/rejection are incoming observations.
pub fn input(terms: &Terms) -> tl::enums::SuggestedPost {
    tl::types::SuggestedPost {
        accepted: false,
        rejected: false,
        price: terms.price.as_ref().map(|price| match price {
            Price::Stars(amount) => tl::types::StarsAmount {
                amount: *amount,
                nanos: 0,
            }
            .into(),
            Price::Ton(amount) => tl::types::StarsTonAmount { amount: *amount }.into(),
        }),
        schedule_date: terms.send_date,
    }
    .into()
}

/// Proves the offered terms on this sent message, without claiming approval,
/// publication or settlement. A short message acknowledgement is insufficient.
pub fn confirmed(
    scope: &Scope,
    remote: &RemoteMessage,
    terms: &Terms,
    updates: &tl::enums::Updates,
) -> Result<(), TransportError> {
    let failure =
        || TransportError::Uncertain("sent message lacks matching suggested-post terms".into());
    let (Target::Chat { peer, .. }, RemoteMessage::Chat(id)) = (&scope.target, remote) else {
        return Err(failure());
    };
    let tl::enums::SuggestedPost::Post(expected) = input(terms);
    let mut found = false;
    for update in super::updates_ref(updates) {
        let raw = match update {
            tl::enums::Update::NewMessage(v) => &v.message,
            tl::enums::Update::NewChannelMessage(v) => &v.message,
            _ => continue,
        };
        if let tl::enums::Message::Message(message) = raw
            && message.id == id.0
            && super::updates::peer(&message.peer_id) == *peer
        {
            let Some(tl::enums::SuggestedPost::Post(actual)) = &message.suggested_post else {
                return Err(failure());
            };
            if !super::topic::matches(scope, message)
                || actual.price != expected.price
                || actual.schedule_date != expected.schedule_date
            {
                return Err(failure());
            }
            found = true;
        }
    }
    if found { Ok(()) } else { Err(failure()) }
}

pub fn command_request(
    bot: BotId,
    command: &Command,
    peer: tl::enums::InputPeer,
) -> Result<tl::functions::messages::ToggleSuggestedPostApproval, TransportError> {
    command.validate(bot, Protocol::Native)?;
    if !mapping::matches_peer(&peer, command.post.chat) {
        return Err(suggested_post::invalid());
    }
    let (reject, schedule_date, reject_comment) = match &command.action {
        Action::Approve { send_date } => (false, send_date.map(|n| n as i32), None),
        Action::Decline { comment } => (true, None, comment.clone()),
    };
    Ok(tl::functions::messages::ToggleSuggestedPostApproval {
        reject,
        peer,
        msg_id: command.post.message.0,
        schedule_date,
        reject_comment,
    })
}
/// Validate and retain the original boxed acknowledgement for this decision.
pub fn command_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.post.bot, Protocol::Native)?;
    suggested_post::validate_native_ack(&bytes, tl::LAYER as u32)?;
    Ok(Outcome {
        command: command.clone(),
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
        command.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| suggested_post::invalid())
            },
            cancel,
        )
        .await?;
        let peer = io::resolve(self.resolver.as_ref(), command.post.chat, cancel).await?;
        let request = command_request(self.bot, command, peer)?;
        command.validate_at(crate::text::unix_now())?;
        let bytes = io::mutate(
            io::invoke_wire::<{ suggested_post::MAX_RESPONSE_BYTES }, _>(
                &self.client,
                &request,
                None,
            ),
            cancel,
        )
        .await?
        .ok_or_else(suggested_post::uncertain)?;
        command_response(command, bytes)
    }
}
