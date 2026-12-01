//! Native forum roots and channel-DM topic evidence.
use crate::{
    model::{MessageId, Peer, RemoteMessage, Scope, Target, UserId},
    transport::TransportError,
};
use grammers_client::tl;

fn invalid() -> TransportError {
    TransportError::Invalid("invalid native direct-message topic".into())
}
fn uncertain() -> TransportError {
    TransportError::Uncertain("native response lacks matching direct-message topic evidence".into())
}

/// `saved_peer_id` is also used in Saved Messages. Only channel destinations
/// identify monoforum topics, and their topic peer must be a user.
pub(crate) fn incoming(
    peer: Peer,
    saved: Option<&tl::enums::Peer>,
) -> Result<Option<UserId>, TransportError> {
    if !matches!(peer, Peer::Channel(_)) {
        return Ok(None);
    }
    match saved {
        None => Ok(None),
        Some(tl::enums::Peer::User(user)) if user.user_id > 0 => Ok(Some(UserId(user.user_id))),
        Some(_) => Err(invalid()),
    }
}

fn local_reply_id(peer: Peer, reply: &tl::types::MessageReplyHeader) -> Option<i32> {
    // Other peers, scheduled messages and ephemeral messages can reuse IDs.
    if reply.reply_to_scheduled
        || reply.reply_to_ephemeral
        || reply
            .reply_to_peer_id
            .as_ref()
            .is_some_and(|source| super::updates::peer(source) != peer)
    {
        return None;
    }
    reply.reply_to_msg_id
}

/// An explicit top ID identifies the destination topic, independently of the
/// replied-to message. A forum-marked header without a valid root is malformed.
pub(crate) fn thread(
    peer: Peer,
    reply: Option<&tl::enums::MessageReplyHeader>,
    native_topic: Option<UserId>,
) -> Result<Option<MessageId>, ()> {
    let Some(tl::enums::MessageReplyHeader::Header(reply)) = reply else {
        return Ok(None);
    };
    match (native_topic, reply.forum_topic) {
        (None, true) => reply
            .reply_to_top_id
            .or_else(|| local_reply_id(peer, reply))
            .filter(|&id| id > 0)
            .map(|id| Some(MessageId(id)))
            .ok_or(()),
        // Monoforum ingress needs an explicit ordinary message-thread root.
        (Some(_), false) => Ok(reply.reply_to_top_id.map(MessageId)),
        _ => Ok(None),
    }
}

pub(crate) fn resolved(
    scope: &Scope,
    value: Option<tl::enums::InputPeer>,
) -> Result<Option<tl::enums::InputPeer>, TransportError> {
    match (scope.target.native_topic(), value) {
        (None, None) => Ok(None),
        (Some(user), Some(peer)) if super::mapping::matches_peer(&peer, Peer::User(user.0)) => {
            Ok(Some(peer))
        }
        _ => Err(invalid()),
    }
}

/// Telegram represents General like an ordinary chat, without a forum marker.
pub(super) fn specific_forum_thread(root: Option<MessageId>) -> Option<MessageId> {
    root.filter(|id| id.0 != 1)
}

/// Match the native destination, including the saved peer and an ordinary
/// message thread inside a monoforum. General requires no forum marker.
pub fn matches(scope: &Scope, message: &tl::types::Message) -> bool {
    let Target::Chat {
        peer,
        thread: expected_thread,
        native_topic,
        direct_topic: None,
        ..
    } = scope.target
    else {
        return false;
    };
    if super::updates::peer(&message.peer_id) != peer
        || incoming(peer, message.saved_peer_id.as_ref()).ok() != Some(native_topic)
    {
        return false;
    }
    let reply = message.reply_to.as_ref();
    if native_topic.is_none() {
        return thread(peer, reply, None) == Ok(specific_forum_thread(expected_thread));
    }
    let header = match reply {
        Some(tl::enums::MessageReplyHeader::Header(header)) => Some(header),
        _ => None,
    };
    match expected_thread {
        None => header.is_none_or(|h| !h.forum_topic && h.reply_to_top_id.is_none()),
        Some(root) => {
            message.id == root.0
                || header.is_some_and(|h| {
                    !h.forum_topic
                        && h.reply_to_top_id.or_else(|| local_reply_id(peer, h)) == Some(root.0)
                })
        }
    }
}

/// Require a full message for a monoforum send or edit. A short acknowledgement
/// cannot identify the saved peer or an ordinary thread inside that topic.
pub fn confirmed(
    scope: &Scope,
    remote: &RemoteMessage,
    updates: &tl::enums::Updates,
) -> Result<(), TransportError> {
    if scope.target.native_topic().is_none() {
        return Ok(());
    }
    let RemoteMessage::Chat(id) = remote else {
        return Err(uncertain());
    };
    let Target::Chat { peer, .. } = scope.target else {
        return Err(uncertain());
    };
    let mut found = false;
    for update in super::updates_ref(updates) {
        let raw = match update {
            tl::enums::Update::NewMessage(v) => &v.message,
            tl::enums::Update::NewChannelMessage(v) => &v.message,
            tl::enums::Update::EditMessage(v) => &v.message,
            tl::enums::Update::EditChannelMessage(v) => &v.message,
            _ => continue,
        };
        if let tl::enums::Message::Message(message) = raw
            && message.id == id.0
            && super::updates::peer(&message.peer_id) == peer
        {
            if !matches(scope, message) {
                return Err(uncertain());
            }
            found = true;
        }
    }
    if found { Ok(()) } else { Err(uncertain()) }
}
