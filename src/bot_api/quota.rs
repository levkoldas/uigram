//! Classify normalized wire parameters. No inference from callback source scopes.
use super::ApiError;
use crate::{
    codec::RejectExtra,
    model::Peer,
    quota::{Destination, Request},
};
use serde::{
    Deserialize, Deserializer,
    de::{DeserializeSeed, Error, IgnoredAny, MapAccess, SeqAccess, Visitor},
};
use std::fmt;

struct ChatId(Destination);

impl<'de> Deserialize<'de> for ChatId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct IdVisitor;

        impl Visitor<'_> for IdVisitor {
            type Value = ChatId;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a Bot API chat ID or username")
            }

            fn visit_i64<E: Error>(self, id: i64) -> Result<ChatId, E> {
                Peer::from_bot_api_id(id)
                    .map(|peer| ChatId(Destination::Peer(peer)))
                    .ok_or_else(|| E::custom("invalid Bot API chat ID"))
            }

            fn visit_u64<E: Error>(self, id: u64) -> Result<ChatId, E> {
                self.visit_i64(i64::try_from(id).map_err(E::custom)?)
            }

            fn visit_str<E: Error>(self, id: &str) -> Result<ChatId, E> {
                if id.starts_with('@') {
                    Ok(ChatId(Destination::Username(id.to_owned())))
                } else {
                    self.visit_i64(id.parse().map_err(E::custom)?)
                }
            }
        }

        deserializer.deserialize_any(IdVisitor)
    }
}

struct MessageCount {
    min: u32,
    max: u32,
}

impl<'de> DeserializeSeed<'de> for MessageCount {
    type Value = u32;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<u32, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for MessageCount {
    type Value = u32;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an array of outbound messages or its JSON serialization")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<u32, A::Error> {
        for count in 0..self.max {
            if seq.next_element::<IgnoredAny>()?.is_none() {
                return if count < self.min {
                    Err(A::Error::custom("too few outbound messages"))
                } else {
                    Ok(count)
                };
            }
        }
        let _ = seq.next_element_seed(RejectExtra(None))?;
        Ok(self.max)
    }

    fn visit_str<E: Error>(self, text: &str) -> Result<u32, E> {
        // Telegram decodes string arguments once before parsing the array.
        // Borrow even escaped text from the outer parser's scratch buffer.
        let mut decoder = serde_json::Deserializer::from_str(text);
        let count = decoder.deserialize_seq(self).map_err(E::custom)?;
        decoder.end().map_err(E::custom)?;
        Ok(count)
    }
}

#[derive(Deserialize)]
#[serde(field_identifier, rename_all = "snake_case")]
enum Field {
    ChatId,
    BusinessConnectionId,
    Media,
    MessageIds,
    #[serde(other)]
    Other,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Messages {
    Single,
    Opaque,
    Media,
    MessageIds,
}

impl<'de> Visitor<'de> for Messages {
    type Value = Request;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an outbound parameter object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Request, A::Error> {
        let mut chat_id = None;
        let mut business_connection = None;
        let mut saw_media = false;
        let mut saw_ids = false;
        let mut count = None;
        while let Some(field) = map.next_key()? {
            match field {
                Field::ChatId if self != Self::Opaque => {
                    if chat_id.is_some() {
                        return Err(A::Error::duplicate_field("chat_id"));
                    }
                    chat_id = Some(map.next_value::<Option<ChatId>>()?);
                }
                Field::BusinessConnectionId if self != Self::Opaque => {
                    if business_connection.is_some() {
                        return Err(A::Error::duplicate_field("business_connection_id"));
                    }
                    business_connection = Some(map.next_value::<Option<String>>()?);
                }
                Field::Media | Field::MessageIds => {
                    let (name, seen, batch, bounds) = match field {
                        Field::Media => (
                            "media",
                            &mut saw_media,
                            Self::Media,
                            MessageCount {
                                min: 2,
                                max: crate::album::MAX_ITEMS as u32,
                            },
                        ),
                        _ => (
                            "message_ids",
                            &mut saw_ids,
                            Self::MessageIds,
                            MessageCount {
                                min: 1,
                                max: crate::forwarding::MAX_MESSAGES as u32,
                            },
                        ),
                    };
                    if std::mem::replace(seen, true) {
                        return Err(A::Error::duplicate_field(name));
                    }
                    if self == batch {
                        // Count this method's array without retaining any item.
                        count = Some(map.next_value_seed(bounds)?);
                    } else {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        let messages = match self {
            Self::Single | Self::Opaque => 1,
            Self::Media => count.ok_or_else(|| A::Error::missing_field("media"))?,
            Self::MessageIds => count.ok_or_else(|| A::Error::missing_field("message_ids"))?,
        };
        Ok(Request {
            destination: chat_id.flatten().map(|id| id.0),
            business_connection: business_connection.flatten(),
            messages,
            edit: false,
        })
    }
}

pub fn classify(method: &str, bytes: &[u8]) -> Result<Option<Request>, ApiError> {
    // Method names are ASCII case-insensitive on Telegram's wire API.
    let mut lower = [0; 32];
    let Some(lower) = lower.get_mut(..method.len()) else {
        return Ok(None);
    };
    lower.copy_from_slice(method.as_bytes());
    lower.make_ascii_lowercase();
    let (messages, edit) = match &*lower {
        b"sendmessage" | b"sendphoto" | b"sendaudio" | b"senddocument" | b"sendvideo"
        | b"sendanimation" | b"sendvoice" | b"sendvideonote" | b"sendsticker"
        | b"sendlivephoto" | b"sendpaidmedia" | b"sendlocation" | b"sendvenue" | b"sendcontact"
        | b"sendpoll" | b"senddice" | b"sendinvoice" | b"sendgame" | b"sendchecklist"
        | b"sendrichmessage" | b"sendwidget" | b"sendsharedwidget" | b"forwardmessage"
        | b"copymessage" => (Messages::Single, false),
        b"answerguestquery" | b"answerwebappquery" => (Messages::Opaque, false),
        b"sendmediagroup" => (Messages::Media, false),
        b"forwardmessages" | b"copymessages" => (Messages::MessageIds, false),
        b"editmessagetext"
        | b"editmessagecaption"
        | b"editmessagemedia"
        | b"editmessagereplymarkup"
        | b"editmessagelivelocation"
        | b"stopmessagelivelocation"
        | b"editmessagechecklist"
        | b"editephemeralmessagetext"
        | b"editephemeralmessagecaption"
        | b"editephemeralmessagemedia"
        | b"editephemeralmessagereplymarkup"
        | b"stoppoll" => (Messages::Single, true),
        _ => return Ok(None),
    };
    let invalid = || ApiError::Invalid("invalid outbound quota parameters".into());
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let mut request = deserializer
        .deserialize_map(messages)
        .map_err(|_| invalid())?;
    deserializer.end().map_err(|_| invalid())?;
    request.edit = edit;
    Ok(Some(request))
}
