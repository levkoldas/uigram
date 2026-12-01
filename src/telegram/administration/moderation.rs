use super::io;
use crate::{
    administration::{
        ModerationCommand, ModerationOperation, ModerationTransport, NativeAdministratorRights,
        NativeModeration, NativeRestrictions,
    },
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

/// Every variant returns Telegram Updates. These are acknowledgements, not
/// fabricated incoming events; no particular echoed update is required.
#[derive(Debug)]
pub enum ModerationRequest {
    Restrictions(tl::functions::channels::EditBanned),
    Administrator(tl::functions::channels::EditAdmin),
    RemoveBasicMember(tl::functions::messages::DeleteChatUser),
    DefaultRestrictions(tl::functions::messages::EditChatDefaultBannedRights),
    Rank(tl::functions::messages::EditChatParticipantRank),
}

fn admin_rights(rights: &NativeAdministratorRights) -> tl::enums::ChatAdminRights {
    tl::types::ChatAdminRights {
        change_info: rights.change_info,
        post_messages: rights.post_messages,
        edit_messages: rights.edit_messages,
        delete_messages: rights.delete_messages,
        ban_users: rights.ban_users,
        invite_users: rights.invite_users,
        pin_messages: rights.pin_messages,
        add_admins: rights.add_admins,
        anonymous: rights.anonymous,
        manage_call: rights.manage_call,
        other: rights.other,
        manage_topics: rights.manage_topics,
        post_stories: rights.post_stories,
        edit_stories: rights.edit_stories,
        delete_stories: rights.delete_stories,
        manage_direct_messages: rights.manage_direct_messages,
        manage_ranks: rights.manage_ranks,
        manage_linked_peers: rights.manage_linked_peers,
        manage_welcome_messages: rights.manage_welcome_messages,
    }
    .into()
}
fn banned_rights(
    rights: &NativeRestrictions,
) -> Result<tl::enums::ChatBannedRights, TransportError> {
    Ok(tl::types::ChatBannedRights {
        view_messages: rights.view_messages,
        send_messages: rights.send_messages,
        send_media: rights.send_media,
        send_stickers: rights.send_stickers,
        send_gifs: rights.send_gifs,
        send_games: rights.send_games,
        send_inline: rights.send_inline,
        embed_links: rights.embed_links,
        send_polls: rights.send_polls,
        change_info: rights.change_info,
        invite_users: rights.invite_users,
        pin_messages: rights.pin_messages,
        manage_topics: rights.manage_topics,
        send_photos: rights.send_photos,
        send_videos: rights.send_videos,
        send_roundvideos: rights.send_roundvideos,
        send_audios: rights.send_audios,
        send_voices: rights.send_voices,
        send_docs: rights.send_docs,
        send_plain: rights.send_plain,
        edit_rank: rights.edit_rank,
        send_reactions: rights.send_reactions,
        manage_linked_peers: rights.manage_linked_peers,
        until_date: i32::try_from(rights.until_date).map_err(|_| invalid())?,
    }
    .into())
}
fn invalid() -> TransportError {
    TransportError::Invalid("moderation peer mapping mismatch".into())
}
fn channel(peer: tl::enums::InputPeer) -> Result<tl::enums::InputChannel, TransportError> {
    match peer {
        tl::enums::InputPeer::Channel(peer) => Ok(tl::types::InputChannel {
            channel_id: peer.channel_id,
            access_hash: peer.access_hash,
        }
        .into()),
        tl::enums::InputPeer::ChannelFromMessage(peer) => Ok(tl::types::InputChannelFromMessage {
            peer: peer.peer,
            msg_id: peer.msg_id,
            channel_id: peer.channel_id,
        }
        .into()),
        _ => Err(invalid()),
    }
}
/// Resolved identities must match exactly. Basic removal takes no chat input;
/// other operations require a chat. Only participant operations take a participant.
pub fn moderation_request(
    bot: BotId,
    command: &ModerationCommand,
    chat: Option<tl::enums::InputPeer>,
    participant: Option<tl::enums::InputPeer>,
) -> Result<ModerationRequest, TransportError> {
    command.validate(bot, Protocol::Native)?;
    let ModerationOperation::Mtproto(operation) = &command.operation else {
        unreachable!()
    };
    match (operation.participant(), &participant) {
        (Some(expected), Some(actual)) if matches_peer(actual, expected) => {}
        (None, None) => {}
        _ => return Err(invalid()),
    }
    if let NativeModeration::RemoveBasicMember {
        user,
        revoke_history,
    } = operation
    {
        let Peer::Group(chat_id) = command.chat else {
            unreachable!()
        };
        if chat.is_some() {
            return Err(invalid());
        }
        return Ok(ModerationRequest::RemoveBasicMember(
            tl::functions::messages::DeleteChatUser {
                revoke_history: *revoke_history,
                chat_id,
                user_id: input_user(participant.expect("checked participant"), *user)?,
            },
        ));
    }
    let chat = chat
        .filter(|peer| matches_peer(peer, command.chat))
        .ok_or_else(invalid)?;
    Ok(match operation {
        NativeModeration::SetRestrictions { rights, .. } => {
            ModerationRequest::Restrictions(tl::functions::channels::EditBanned {
                channel: channel(chat)?,
                participant: participant.expect("checked participant"),
                banned_rights: banned_rights(rights)?,
            })
        }
        NativeModeration::SetAdministrator { user, rights, rank } => {
            ModerationRequest::Administrator(tl::functions::channels::EditAdmin {
                channel: channel(chat)?,
                user_id: input_user(participant.expect("checked participant"), *user)?,
                admin_rights: admin_rights(rights),
                rank: rank.clone(),
            })
        }
        NativeModeration::SetDefaultRestrictions { rights } => {
            ModerationRequest::DefaultRestrictions(
                tl::functions::messages::EditChatDefaultBannedRights {
                    peer: chat,
                    banned_rights: banned_rights(rights)?,
                },
            )
        }
        NativeModeration::SetRank { rank, .. } => {
            ModerationRequest::Rank(tl::functions::messages::EditChatParticipantRank {
                peer: chat,
                participant: participant.expect("checked participant"),
                rank: rank.clone(),
            })
        }
        NativeModeration::RemoveBasicMember { .. } => unreachable!(),
    })
}
pub(super) async fn prepare(
    bot: BotId,
    command: &ModerationCommand,
    resolver: &dyn PeerResolver,
    cancel: &CancellationToken,
) -> Result<ModerationRequest, TransportError> {
    command.validate(bot, Protocol::Native)?;
    if cancel.is_cancelled() {
        return Err(TransportError::Retryable(
            "moderation cancelled before preparation".into(),
        ));
    }
    let ModerationOperation::Mtproto(operation) = &command.operation else {
        unreachable!()
    };
    let chat = if matches!(operation, NativeModeration::RemoveBasicMember { .. }) {
        None
    } else if let Peer::Group(chat_id) = command.chat {
        Some(tl::types::InputPeerChat { chat_id }.into())
    } else {
        Some(io::resolve(resolver, command.chat, cancel).await?)
    };
    let participant = match operation.participant() {
        Some(peer) => Some(io::resolve(resolver, peer, cancel).await?),
        None => None,
    };
    moderation_request(bot, command, chat, participant)
}
#[async_trait::async_trait]
impl ModerationTransport for GrammersTransport {
    async fn moderate(
        &self,
        command: &ModerationCommand,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        command.validate(self.bot, Protocol::Native)?;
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
        let request = prepare(self.bot, command, self.resolver.as_ref(), cancel).await?;
        match request {
            ModerationRequest::Restrictions(request) => {
                io::acknowledge_updates(&self.client, &request, cancel).await
            }
            ModerationRequest::Administrator(request) => {
                io::acknowledge_updates(&self.client, &request, cancel).await
            }
            ModerationRequest::RemoveBasicMember(request) => {
                io::acknowledge_updates(&self.client, &request, cancel).await
            }
            ModerationRequest::DefaultRestrictions(request) => {
                io::acknowledge_updates(&self.client, &request, cancel).await
            }
            ModerationRequest::Rank(request) => {
                io::acknowledge_updates(&self.client, &request, cancel).await
            }
        }
    }
}
