//! Bot reaction mutations. Request preparation never mutates Telegram state.
use super::{GrammersTransport, io, mapping::matches_peer};
use crate::{
    model::{BotId, Peer},
    reaction::{Command, CustomEmojiId, Operation, Protocol, Reaction, Transport},
    transport::TransportError,
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

pub enum Request {
    Set(tl::functions::messages::SendReaction),
    RemoveFromMessage(tl::functions::messages::DeleteParticipantReaction),
    RemoveFromHistory(tl::functions::messages::DeleteParticipantReactions),
}

/// Inspectable mapping; both resolved identities must match the command.
pub fn request(
    bot: BotId,
    command: &Command,
    peer: tl::enums::InputPeer,
    participant: Option<tl::enums::InputPeer>,
) -> Result<Request, TransportError> {
    command.validate(bot, Protocol::Native)?;
    request_validated(command, peer, participant)
}

fn request_validated(
    command: &Command,
    peer: tl::enums::InputPeer,
    participant: Option<tl::enums::InputPeer>,
) -> Result<Request, TransportError> {
    if !matches_peer(&peer, command.chat) {
        return Err(TransportError::Invalid(
            "resolved a different reaction destination".into(),
        ));
    }
    let checked_participant = |value: Option<tl::enums::InputPeer>, expected: Peer| {
        value
            .filter(|value| matches_peer(value, expected))
            .ok_or_else(|| {
                TransportError::Invalid("missing or mismatched reaction participant".into())
            })
    };
    Ok(match &command.operation {
        Operation::Set {
            message,
            reactions,
            big,
        } => {
            if participant.is_some() {
                return Err(TransportError::Invalid(
                    "unexpected reaction participant".into(),
                ));
            }
            let reaction = reactions.first().map(|value| {
                vec![match value {
                    Reaction::Emoji(value) => tl::types::ReactionEmoji {
                        emoticon: value.clone(),
                    }
                    .into(),
                    Reaction::CustomEmoji(CustomEmojiId::Mtproto(id)) => {
                        tl::types::ReactionCustomEmoji { document_id: *id }.into()
                    }
                    _ => unreachable!("validated native bot reaction"),
                }]
            });
            Request::Set(tl::functions::messages::SendReaction {
                big: *big,
                add_to_recent: false,
                peer,
                msg_id: message.0,
                reaction,
            })
        }
        Operation::RemoveFromMessage {
            message,
            participant: expected,
        } => Request::RemoveFromMessage(tl::functions::messages::DeleteParticipantReaction {
            peer,
            msg_id: message.0,
            participant: checked_participant(participant, *expected)?,
        }),
        Operation::RemoveFromHistory {
            participant: expected,
            ..
        } => Request::RemoveFromHistory(tl::functions::messages::DeleteParticipantReactions {
            peer,
            participant: checked_participant(participant, *expected)?,
        }),
    })
}
fn before_cancelled() -> TransportError {
    TransportError::Retryable("reaction cancelled before dispatch".into())
}
#[async_trait::async_trait]
impl Transport for GrammersTransport {
    async fn apply_reaction(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        command.validate(self.bot, Protocol::Native)?;
        let _permit = tokio::select! {biased;
            _=cancel.cancelled()=>return Err(before_cancelled()),
            permit=self.permits.acquire()=>permit.map_err(|_|TransportError::Retryable("adapter closed".into()))?,
        };
        let resolver = self.resolver.as_ref();
        let peer = io::resolve(resolver, command.chat, cancel).await?;
        let participant = match command.operation {
            Operation::Set { .. } => None,
            Operation::RemoveFromMessage { participant, .. }
            | Operation::RemoveFromHistory { participant, .. } => {
                Some(io::resolve(resolver, participant, cancel).await?)
            }
        };
        let request = request_validated(command, peer, participant)?;
        match request {
            Request::Set(request) => io::acknowledge_updates(&self.client, &request, cancel).await,
            Request::RemoveFromMessage(request) => {
                io::acknowledge_updates(&self.client, &request, cancel).await
            }
            Request::RemoveFromHistory(request) => {
                if !io::mutate_exact(&self.client, &request, cancel).await? {
                    return Err(TransportError::Uncertain(
                        "Telegram did not confirm reaction mutation".into(),
                    ));
                }
                Ok(())
            }
        }
    }
}
