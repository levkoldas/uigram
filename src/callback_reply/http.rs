//! Delivery evidence independent of the HTTP client feature.
use super::{Delivery, MAX_RESPONSE_BYTES, Query, uncertain};
use crate::{
    model::{MessageId, Peer, UserId},
    receipt::{HttpObject as Object, http_present as present, http_some as some, http_success},
    transport::TransportError,
};
use serde::Deserialize;
use serde_json::value::RawValue;

#[derive(Deserialize)]
struct User {
    id: i64,
    #[serde(default, deserialize_with = "some")]
    is_bot: Option<bool>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ChatKind {
    Private,
    Group,
    Supergroup,
    Channel,
}

#[derive(Deserialize)]
struct Chat {
    id: i64,
    #[serde(rename = "type")]
    kind: ChatKind,
    #[serde(default)]
    is_direct_messages: bool,
}

impl Chat {
    fn peer(self) -> Option<Peer> {
        match (self.kind, Peer::from_bot_api_id(self.id)?) {
            (ChatKind::Private, peer @ Peer::User(_))
            | (ChatKind::Group, peer @ Peer::Group(_))
            | (ChatKind::Channel | ChatKind::Supergroup, peer @ Peer::Channel(_)) => Some(peer),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
struct Message {
    message_id: i32,
    ephemeral_message_id: MessageId,
    from: Object<User>,
    receiver_user: Object<User>,
    chat: Object<Chat>,
    #[serde(default, deserialize_with = "some")]
    message_thread_id: Option<MessageId>,
    #[serde(default, deserialize_with = "some")]
    is_topic_message: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    business_connection_id: bool,
    #[serde(default, deserialize_with = "present")]
    sender_business_bot: bool,
    #[serde(default, deserialize_with = "present")]
    sender_chat: bool,
    #[serde(default, deserialize_with = "present")]
    receiver_chat: bool,
    #[serde(default, deserialize_with = "present")]
    direct_messages_topic: bool,
    #[serde(default, deserialize_with = "present")]
    guest_query_id: bool,
    #[serde(default, deserialize_with = "present")]
    guest_bot_caller_user: bool,
    #[serde(default, deserialize_with = "present")]
    guest_bot_caller_chat: bool,
}

pub(crate) fn response<'a>(
    query: &Query,
    bytes: &'a [u8],
) -> Result<(Delivery, &'a RawValue), TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let result: &RawValue = http_success(bytes).ok_or_else(uncertain)?;
    let Object(message): Object<Message> =
        serde_json::from_str(result.get()).map_err(|_| uncertain())?;
    let Object(chat) = message.chat;
    if message.message_id != 0
        || message.from.0.id != query.scope.bot.0
        || message.from.0.is_bot == Some(false)
        || message.receiver_user.0.id != query.actor.0
        || message.business_connection_id
        || message.sender_business_bot
        || message.sender_chat
        || message.receiver_chat
        || message.direct_messages_topic
        || message.guest_query_id
        || message.guest_bot_caller_user
        || message.guest_bot_caller_chat
        || chat.is_direct_messages
        || message
            .is_topic_message
            .is_some_and(|topic| !topic || message.message_thread_id.is_none())
        || (message.message_thread_id.is_some()
            && !matches!(chat.kind, ChatKind::Private | ChatKind::Supergroup))
    {
        return Err(uncertain());
    }
    let delivery = Delivery::new(
        chat.peer().ok_or_else(uncertain)?,
        message.message_thread_id,
        message.ephemeral_message_id,
        UserId(message.receiver_user.0.id),
    )?;
    Ok((delivery, result))
}
