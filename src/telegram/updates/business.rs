use super::{peer, tl};
use crate::{
    business::{
        Connection, ConnectionDetails, DeletedMessages, DeletionRights, Id, MAX_DELETED_MESSAGES,
        Rights,
    },
    event::Event,
    model::{MessageId, RemoteMessage, Target, UserId},
};

pub(super) fn update(value: &tl::enums::Update) -> Option<(Option<Target>, Option<UserId>, Event)> {
    match value {
        tl::enums::Update::BusinessBotCallbackQuery(value) => {
            if value.query_id == 0 || value.user_id <= 0 {
                return None;
            }
            Id::Mtproto(value.connection_id.clone()).validate().ok()?;
            // The pressing user is the actor. The nested message may have been
            // sent by the connected account and is only the callback destination.
            // Extract its identity independently of its media/service mapping.
            let (id, destination, reply, saved_peer) = match &value.message {
                tl::enums::Message::Message(message) => (
                    message.id,
                    &message.peer_id,
                    message.reply_to.as_ref(),
                    message.saved_peer_id.as_ref(),
                ),
                tl::enums::Message::Service(message) => (
                    message.id,
                    &message.peer_id,
                    message.reply_to.as_ref(),
                    message.saved_peer_id.as_ref(),
                ),
                tl::enums::Message::Empty(message) => {
                    (message.id, message.peer_id.as_ref()?, None, None)
                }
            };
            let destination = peer(destination);
            let native_topic = super::super::topic::incoming(destination, saved_peer).ok()?;
            let thread = super::super::topic::thread(destination, reply, native_topic).ok()?;
            if id <= 0 || destination.bare_id() <= 0 || thread.is_some_and(|id| id.0 <= 0) {
                return None;
            }
            Some((
                Some(Target::Chat {
                    peer: destination,
                    thread,
                    business_connection: Some(value.connection_id.clone()),
                    direct_topic: None,
                    native_topic,
                }),
                Some(UserId(value.user_id)),
                Event::Callback {
                    query_id: value.query_id.into(),
                    message: Some(RemoteMessage::Chat(MessageId(id))),
                    data: value.data.clone().unwrap_or_default().into(),
                    game: None,
                },
            ))
        }
        tl::enums::Update::BotBusinessConnect(value) => {
            let tl::enums::BotBusinessConnection::Connection(value) = &value.connection;
            let connection = Connection {
                id: Id::Mtproto(value.connection_id.clone()),
                user: UserId(value.user_id),
                created_at: value.date.try_into().ok()?,
                enabled: !value.disabled,
                rights: value.rights.as_ref().map(|value| {
                    let tl::enums::BusinessBotRights::Rights(value) = value;
                    Rights {
                        reply: value.reply,
                        read_messages: value.read_messages,
                        delete: DeletionRights::Mtproto {
                            sent: value.delete_sent_messages,
                            received: value.delete_received_messages,
                        },
                        edit_name: value.edit_name,
                        edit_bio: value.edit_bio,
                        edit_profile_photo: value.edit_profile_photo,
                        edit_username: value.edit_username,
                        view_gifts_and_stars: value.view_gifts,
                        convert_gifts_to_stars: value.sell_gifts,
                        change_gift_settings: value.change_gift_settings,
                        transfer_and_upgrade_gifts: value.transfer_and_upgrade_gifts,
                        transfer_stars: value.transfer_stars,
                        manage_stories: value.manage_stories,
                    }
                }),
                details: ConnectionDetails::Mtproto { dc_id: value.dc_id },
            };
            connection.validate().ok()?;
            Some((
                None,
                None,
                Event::BusinessConnectionChanged {
                    connection: Box::new(connection),
                },
            ))
        }
        tl::enums::Update::BotDeleteBusinessMessage(value) => {
            if value.messages.len() > MAX_DELETED_MESSAGES {
                return None;
            }
            let deleted = DeletedMessages {
                connection: Id::Mtproto(value.connection_id.clone()),
                peer: peer(&value.peer),
                messages: value.messages.iter().copied().map(MessageId).collect(),
            };
            deleted.validate().ok()?;
            let target = Target::Chat {
                peer: deleted.peer,
                business_connection: Some(value.connection_id.clone()),
                thread: None,
                direct_topic: None,
                native_topic: None,
            };
            Some((
                Some(target),
                None,
                Event::BusinessMessagesDeleted {
                    deleted: Box::new(deleted),
                },
            ))
        }
        _ => None,
    }
}
