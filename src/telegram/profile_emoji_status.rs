//! User-authorized emoji status changes using the published Grammers layer.
use super::{GrammersTransport, io, mapping};
use crate::{
    event::RawFormat,
    model::{BotId, Peer},
    operation::Transport,
    profile::emoji_status::{self, Action, Command, Outcome},
    reaction::CustomEmojiId,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

pub fn command_request(
    bot: BotId,
    command: &Command,
    peer: tl::enums::InputPeer,
) -> Result<tl::functions::bots::UpdateUserEmojiStatus, TransportError> {
    command.validate(bot, Protocol::Native)?;
    command.validate_at(crate::time::Clock::new().now() / 1000)?;
    let user_id = mapping::input_user(peer, command.user)?;
    let emoji_status = match &command.action {
        Action::Set {
            emoji: CustomEmojiId::Mtproto(id),
            until,
        } => tl::types::EmojiStatus {
            document_id: *id,
            until: until.map(|v| v as i32), // validated above
        }
        .into(),
        Action::Remove => tl::enums::EmojiStatus::Empty,
        _ => return Err(emoji_status::invalid("native emoji identity required")),
    };
    Ok(tl::functions::bots::UpdateUserEmojiStatus {
        user_id,
        emoji_status,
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
            bytes: io::encoded(&acknowledged, emoji_status::MAX_RESPONSE_BYTES)
                .map_err(|_| emoji_status::uncertain())?,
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
        command.validate_at(crate::time::Clock::new().now() / 1000)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| emoji_status::invalid("emoji status transport is closed"))
            },
            cancel,
        )
        .await?;
        let peer = io::resolve(self.resolver.as_ref(), Peer::User(command.user.0), cancel).await?;
        let request = command_request(self.bot, command, peer)?;
        let response = io::mutate_exact(&self.client, &request, cancel).await?;
        command_response(command, response)
    }
}
