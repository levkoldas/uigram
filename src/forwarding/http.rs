//! Bot API forwarding evidence, independent of the HTTP client feature.
use super::{Command, Delivery, MAX_MESSAGES, MAX_RESPONSE_BYTES, Operation, uncertain};
use crate::{
    model::{MessageId, Peer, Target},
    receipt::{HttpObject as Object, http_present as present, http_some as some, http_success},
    transport::TransportError,
};
use serde::{
    Deserialize, Deserializer,
    de::{Error, SeqAccess, Visitor},
};

#[derive(Deserialize)]
struct Id {
    message_id: i32,
}

#[derive(Deserialize)]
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
}

impl Chat {
    fn matches(self, peer: Peer) -> bool {
        peer.bot_api_id() == Some(self.id)
            && matches!(
                (self.kind, peer),
                (ChatKind::Private, Peer::User(_))
                    | (ChatKind::Group, Peer::Group(_))
                    | (ChatKind::Channel | ChatKind::Supergroup, Peer::Channel(_))
            )
    }
}

#[derive(Deserialize)]
struct DirectTopic {
    topic_id: i64,
}

#[derive(Deserialize)]
struct Message {
    message_id: i32,
    chat: Object<Chat>,
    #[serde(default, deserialize_with = "some")]
    message_thread_id: Option<i32>,
    #[serde(default, deserialize_with = "some")]
    direct_messages_topic: Option<Object<DirectTopic>>,
    #[serde(default, deserialize_with = "present")]
    business_connection_id: bool,
    #[serde(default, deserialize_with = "present")]
    sender_business_bot: bool,
    #[serde(default, deserialize_with = "present")]
    ephemeral_message_id: bool,
    #[serde(default, deserialize_with = "present")]
    receiver_user: bool,
    #[serde(default, deserialize_with = "present")]
    receiver_chat: bool,
    #[serde(default, deserialize_with = "present")]
    guest_query_id: bool,
    #[serde(default, deserialize_with = "present")]
    guest_bot_caller_user: bool,
    #[serde(default, deserialize_with = "present")]
    guest_bot_caller_chat: bool,
}

struct Ids {
    count: usize,
    ids: [MessageId; MAX_MESSAGES],
}

impl Ids {
    fn as_slice(&self) -> &[MessageId] {
        &self.ids[..self.count]
    }
}

impl<'de> Deserialize<'de> for Ids {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct IdsVisitor;
        impl<'de> Visitor<'de> for IdsVisitor {
            type Value = Ids;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a bounded array of distinct positive message IDs")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Ids, A::Error> {
                let mut ids = Ids {
                    count: 0,
                    ids: [MessageId(0); MAX_MESSAGES],
                };
                let mut previous = MessageId(0);
                let mut unordered = false;
                while let Some(Object(row)) = seq.next_element::<Object<Id>>()? {
                    let id = MessageId(row.message_id);
                    if ids.count == MAX_MESSAGES || id.0 <= 0 || id == previous {
                        return Err(A::Error::custom("invalid forwarding delivery IDs"));
                    }
                    unordered |= id < previous;
                    previous = id;
                    ids.ids[ids.count] = id;
                    ids.count += 1;
                }
                // Increasing replies already proved uniqueness. For other
                // reply orders, sort a bounded copy without changing evidence.
                if unordered
                    && !crate::operation::distinct_ids::<MAX_MESSAGES>(
                        ids.as_slice().iter().map(|id| i64::from(id.0)),
                    )
                {
                    return Err(A::Error::custom("duplicate forwarding delivery ID"));
                }
                Ok(ids)
            }
        }
        de.deserialize_seq(IdsVisitor)
    }
}

pub(super) struct Projection {
    source: Option<MessageId>,
    ids: Ids,
}

impl Projection {
    pub(super) fn deliveries(&self) -> impl ExactSizeIterator<Item = Delivery> + '_ {
        let source = self.source;
        self.ids
            .as_slice()
            .iter()
            .copied()
            .map(move |destination| Delivery {
                source,
                destination,
            })
    }

    pub(super) fn skipped(&self, command: &Command) -> Option<usize> {
        self.source
            .is_none()
            .then(|| command.messages.len() - self.ids.count)
    }
}

fn result<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, TransportError> {
    http_success(bytes).ok_or_else(uncertain)
}

// The caller has already validated the command, including source count and destination kind.
pub(super) fn project(command: &Command, bytes: &[u8]) -> Result<Projection, TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }

    let destination = match command.operation {
        Operation::ForwardOne(_) => {
            let Target::Chat {
                peer,
                thread,
                direct_topic,
                ..
            } = command.destination
            else {
                return Err(uncertain());
            };
            let Object(message) = result::<Object<Message>>(bytes)?;
            if !message.chat.0.matches(peer)
                || message.message_thread_id != thread.map(|id| id.0)
                || message.direct_messages_topic.map(|topic| topic.0.topic_id) != direct_topic
                || message.business_connection_id
                || message.sender_business_bot
                || message.ephemeral_message_id
                || message.receiver_user
                || message.receiver_chat
                || message.guest_query_id
                || message.guest_bot_caller_user
                || message.guest_bot_caller_chat
            {
                return Err(uncertain());
            }
            message.message_id
        }
        Operation::CopyOne(_) => {
            let Object(id) = result::<Object<Id>>(bytes)?;
            id.message_id
        }
        Operation::ForwardMany | Operation::CopyMany { .. } => {
            let ids: Ids = result(bytes)?;
            if ids.count > command.messages.len() {
                return Err(uncertain());
            }
            return Ok(Projection { source: None, ids });
        }
        Operation::Native { .. } => return Err(uncertain()),
    };
    if destination <= 0 {
        return Err(uncertain());
    }
    let mut ids = [MessageId(0); MAX_MESSAGES];
    ids[0] = MessageId(destination);
    Ok(Projection {
        source: Some(command.messages[0]),
        ids: Ids { count: 1, ids },
    })
}
