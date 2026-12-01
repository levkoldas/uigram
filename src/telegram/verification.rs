//! Verification using the published Grammers layer and the authenticated issuer.
use super::{GrammersTransport, io, mapping};
use crate::{
    event::RawFormat,
    model::BotId,
    operation::Transport,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
    verification::{self, Action, Command, Outcome},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

pub fn command_request(
    bot: BotId,
    command: &Command,
    peer: tl::enums::InputPeer,
) -> Result<tl::functions::bots::SetCustomVerification, TransportError> {
    command.validate(bot, Protocol::Native)?;
    if !mapping::matches_peer(&peer, command.peer) {
        return Err(verification::invalid(
            "verification resolver returned another peer",
        ));
    }
    let custom_description = match &command.action {
        Action::Set { description } if !description.plain.is_empty() => Some(
            tl::types::TextWithEntities {
                text: description.plain.clone(),
                entities: mapping::entities(description, &Default::default())?,
            }
            .into(),
        ),
        _ => None,
    };
    Ok(tl::functions::bots::SetCustomVerification {
        enabled: matches!(command.action, Action::Set { .. }),
        // The optional bot selector is for owners acting through user sessions.
        bot: None,
        peer,
        custom_description,
    })
}
pub fn command_response(command: &Command, acknowledged: bool) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    let outcome = Outcome {
        command: command.clone(),
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes: io::encoded(&acknowledged, verification::MAX_RESPONSE_BYTES)
                .map_err(|_| verification::uncertain())?,
        },
    };
    outcome.validate()?;
    Ok(outcome)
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
                    .map_err(|_| verification::invalid("verification transport is closed"))
            },
            cancel,
        )
        .await?;
        let peer = io::resolve(self.resolver.as_ref(), command.peer, cancel).await?;
        let request = command_request(self.bot, command, peer)?;
        let response = io::mutate_exact(&self.client, &request, cancel).await?;
        command_response(command, response)
    }
}
