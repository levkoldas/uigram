//! Wire evidence needed by the adapters and by journal replay and resolution.
use super::{MAX_RESPONSE_BYTES, invalid, uncertain};
use crate::{
    model::{MessageId, Peer},
    receipt::{HttpObject, http_present, http_some},
    transport::TransportError,
};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::borrow::Cow;

pub(crate) fn http_chat_id(peer: Peer) -> Result<i64, TransportError> {
    peer.bot_api_id()
        .ok_or_else(|| invalid("invalid Bot API game chat identity"))
}

fn http_result<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    crate::receipt::http_success(bytes).ok_or_else(uncertain)
}

pub(crate) fn http_true(bytes: &[u8]) -> Result<(), TransportError> {
    if http_result::<bool>(bytes)? {
        Ok(())
    } else {
        Err(uncertain())
    }
}

#[derive(Deserialize)]
struct JsonString<'a>(#[serde(borrow)] Cow<'a, str>);

fn discard_string<'de, D: serde::Deserializer<'de>>(de: D) -> Result<(), D::Error> {
    struct StringOnly;
    impl serde::de::Visitor<'_> for StringOnly {
        type Value = ();

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a string")
        }

        fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<(), E> {
            Ok(())
        }
    }
    de.deserialize_str(StringOnly)
}

#[derive(Deserialize)]
struct HttpChat<'a> {
    id: i64,
    #[serde(rename = "type", borrow)]
    kind: Cow<'a, str>,
    #[serde(default)]
    is_direct_messages: bool,
}

#[derive(Deserialize)]
struct HttpGame<'a> {
    #[serde(rename = "title", deserialize_with = "discard_string")]
    _title: (),
    #[serde(rename = "description", deserialize_with = "discard_string")]
    _description: (),
    #[serde(borrow)]
    photo: &'a RawValue,
    #[serde(borrow)]
    text: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct HttpMessage<'a> {
    message_id: i32,
    #[serde(borrow)]
    chat: HttpObject<HttpChat<'a>>,
    #[serde(borrow)]
    game: HttpObject<HttpGame<'a>>,
    #[serde(default, borrow, deserialize_with = "http_some")]
    business_connection_id: Option<JsonString<'a>>,
    #[serde(default, deserialize_with = "http_some")]
    message_thread_id: Option<i32>,
    #[serde(default, deserialize_with = "http_present")]
    sender_business_bot: bool,
    #[serde(default, deserialize_with = "http_present")]
    ephemeral_message_id: bool,
    #[serde(default, deserialize_with = "http_present")]
    receiver_user: bool,
    #[serde(default, deserialize_with = "http_present")]
    guest_query_id: bool,
    #[serde(default, deserialize_with = "http_present")]
    guest_bot_caller_user: bool,
    #[serde(default, deserialize_with = "http_present")]
    guest_bot_caller_chat: bool,
    #[serde(default, deserialize_with = "http_present")]
    direct_messages_topic: bool,
}

pub(crate) fn http_chat(
    bytes: &[u8],
    peer: Peer,
    message: MessageId,
    business: Option<&str>,
    text_edit: Option<(Option<MessageId>, &str)>,
) -> Result<(), TransportError> {
    let HttpObject(reply): HttpObject<HttpMessage<'_>> = http_result(bytes)?;
    let HttpObject(chat) = reply.chat;
    let HttpObject(game) = reply.game;
    if chat.id != http_chat_id(peer).map_err(|_| uncertain())?
        || chat.is_direct_messages
        || !matches!(
            (peer, chat.kind.as_ref()),
            (Peer::User(_), "private")
                | (Peer::Group(_), "group")
                | (Peer::Channel(_), "supergroup" | "channel")
        )
        || reply.message_id != message.0
        || reply.business_connection_id.as_ref().map(|s| s.0.as_ref()) != business
        || (business.is_none() && reply.sender_business_bot)
        || reply.ephemeral_message_id
        || reply.receiver_user
        || reply.guest_query_id
        || reply.guest_bot_caller_user
        || reply.guest_bot_caller_chat
        || reply.direct_messages_topic
        || !game.photo.get().starts_with('[')
    {
        return Err(uncertain());
    }
    if let Some((thread, expected)) = text_edit {
        let text = game.text.ok_or_else(uncertain)?;
        let text: JsonString<'_> = serde_json::from_str(text.get()).map_err(|_| uncertain())?;
        if reply.message_thread_id != thread.map(|id| id.0) || text.0 != expected {
            return Err(uncertain());
        }
    }
    Ok(())
}

pub(super) fn native_true(bytes: &[u8]) -> Result<(), TransportError> {
    // TL boolTrue, with no trailing bytes.
    if bytes == 0x9972_75b5u32.to_le_bytes() {
        Ok(())
    } else {
        Err(uncertain())
    }
}
