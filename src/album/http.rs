//! Bot API album evidence, also checked when the HTTP client is not enabled.
use super::{Command, GroupId, MAX_ITEMS, MAX_RESPONSE_BYTES, Outcome, uncertain};
use crate::{
    model::{MessageId, Peer, Target},
    receipt::{HttpObject as Object, http_present as present, http_some as some, http_success},
    transport::TransportError,
};
use serde::{
    Deserialize, Deserializer,
    de::{SeqAccess, Visitor},
};
use std::{borrow::Cow, marker::PhantomData};

#[derive(Deserialize)]
struct JsonString<'a>(#[serde(borrow)] Cow<'a, str>);

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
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
    #[serde(default, deserialize_with = "some")]
    is_direct_messages: Option<bool>,
}

impl Chat {
    fn matches(&self, peer: Peer) -> bool {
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
struct User {
    id: i64,
}

#[derive(Deserialize)]
struct Message<'a> {
    message_id: i32,
    chat: Object<Chat>,
    #[serde(borrow)]
    media_group_id: Cow<'a, str>,
    #[serde(default, deserialize_with = "some")]
    message_thread_id: Option<i32>,
    #[serde(default, deserialize_with = "some")]
    is_topic_message: Option<bool>,
    #[serde(default, deserialize_with = "some")]
    direct_messages_topic: Option<Object<DirectTopic>>,
    #[serde(borrow, default, deserialize_with = "some")]
    business_connection_id: Option<JsonString<'a>>,
    #[serde(default, deserialize_with = "some")]
    sender_business_bot: Option<Object<User>>,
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

struct Messages<'a>([Option<Message<'a>>; MAX_ITEMS]);

impl<'de: 'a, 'a> Deserialize<'de> for Messages<'a> {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct MessageArray<'a>(PhantomData<&'a str>);

        impl<'de: 'a, 'a> Visitor<'de> for MessageArray<'a> {
            type Value = Messages<'a>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "at most {MAX_ITEMS} album messages")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Messages<'a>, A::Error> {
                let mut messages = [const { None }; MAX_ITEMS];
                for slot in &mut messages {
                    let Some(Object(message)) = seq.next_element()? else {
                        return Ok(Messages(messages));
                    };
                    *slot = Some(message);
                }
                let _ = seq.next_element_seed(crate::codec::RejectExtra(None))?;
                Ok(Messages(messages))
            }
        }

        de.deserialize_seq(MessageArray(PhantomData))
    }
}

struct Projection<'a> {
    chat_kind: Option<ChatKind>,
    group: Option<Cow<'a, str>>,
    messages: [MessageId; MAX_ITEMS],
    count: usize,
}

impl Projection<'_> {
    fn ids(&self) -> &[MessageId] {
        &self.messages[..self.count]
    }
}

fn valid_group(group: &str) -> bool {
    !group.is_empty() && group.len() <= 128 && !group.chars().any(char::is_control)
}

// The caller has already validated the command including its routing and count.
fn project<'a>(command: &Command, bytes: &'a [u8]) -> Result<Projection<'a>, TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    project_messages(command, http_success(bytes).ok_or_else(uncertain)?)
}

fn project_messages<'a>(
    command: &Command,
    Messages(messages): Messages<'a>,
) -> Result<Projection<'a>, TransportError> {
    let Target::Chat {
        peer,
        thread,
        business_connection,
        direct_topic,
        ..
    } = &command.scope.target
    else {
        return Err(uncertain());
    };
    let mut projection = Projection {
        chat_kind: None,
        group: None,
        messages: [MessageId(0); MAX_ITEMS],
        count: 0,
    };
    for message in messages.into_iter().flatten() {
        let chat = message.chat.0;
        let group = message.media_group_id;
        let id = MessageId(message.message_id);
        if projection.count == command.items.len()
            || id.0 <= 0
            || projection.ids().contains(&id)
            || !chat.matches(*peer)
            || (direct_topic.is_some() && chat.kind != ChatKind::Supergroup)
            || (thread.is_some() && !matches!(chat.kind, ChatKind::Private | ChatKind::Supergroup))
            || projection.chat_kind.is_some_and(|kind| kind != chat.kind)
            || chat
                .is_direct_messages
                .is_some_and(|flag| flag != direct_topic.is_some())
            || !valid_group(&group)
            || projection
                .group
                .as_deref()
                .is_some_and(|previous| previous != group.as_ref())
            || message.message_thread_id != thread.map(|id| id.0)
            // Ordinary message threads can have an ID without being forum topics.
            || (message.is_topic_message == Some(true) && thread.is_none())
            || message.direct_messages_topic.map(|topic| topic.0.topic_id) != *direct_topic
            || message.business_connection_id.as_ref().map(|id| id.0.as_ref())
                != business_connection.as_deref()
            || message.sender_business_bot.is_some_and(|bot| {
                business_connection.is_none() || bot.0.id != command.scope.bot.0
            })
            || message.ephemeral_message_id
            || message.receiver_user
            || message.receiver_chat
            || message.guest_query_id
            || message.guest_bot_caller_user
            || message.guest_bot_caller_chat
        {
            return Err(uncertain());
        }
        projection.chat_kind = Some(chat.kind);
        if projection.group.is_none() {
            projection.group = Some(group);
        }
        projection.messages[projection.count] = id;
        projection.count += 1;
    }
    Ok(projection)
}

pub(super) fn validate(outcome: &Outcome) -> Result<(), TransportError> {
    let projection = project(&outcome.command, &outcome.raw.bytes)?;
    if outcome.deliveries.len() != projection.count {
        return Err(uncertain());
    }
    // Every raw ID is distinct. Matching each raw ID and requiring equal
    // counts rules out metadata that drops, duplicates or invents a member.
    let group = projection.group.as_deref();
    if projection.ids().iter().any(|id| {
        !outcome.deliveries.iter().any(|delivery| {
            delivery.message == *id
                && matches!(&delivery.group, Some(GroupId::BotApi(g)) if Some(g.as_str()) == group)
        })
    }) {
        return Err(uncertain());
    }
    Ok(())
}

// Both receipts were validated against the same command. Only an unthreaded
// channel peer admits two wire chat types; keep the type of known deliveries.
pub(super) fn preserves_route(outcome: &Outcome, partial: &Outcome) -> bool {
    if partial.deliveries.is_empty()
        || !matches!(
            outcome.command.scope.target,
            Target::Chat {
                peer: Peer::Channel(_),
                thread: None,
                direct_topic: None,
                ..
            }
        )
        || outcome.raw.bytes == partial.raw.bytes
    {
        return true;
    }
    match (
        project(&outcome.command, &outcome.raw.bytes),
        project(&partial.command, &partial.raw.bytes),
    ) {
        (Ok(new), Ok(old)) => new.chat_kind == old.chat_kind,
        _ => false,
    }
}

#[cfg(feature = "bot-api")]
pub(crate) fn outcome(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.scope.bot, crate::receipt::Protocol::BotApi)?;
    outcome_from_response(command, bytes, None)
}

#[cfg(feature = "bot-api")]
pub(crate) fn checked_outcome(
    command: &Command,
    bytes: bytes::Bytes,
    result: core::range::Range<usize>,
) -> Result<Outcome, TransportError> {
    outcome_from_response(command, bytes, Some(result))
}

#[cfg(feature = "bot-api")]
fn outcome_from_response(
    command: &Command,
    bytes: bytes::Bytes,
    checked_result: Option<core::range::Range<usize>>,
) -> Result<Outcome, TransportError> {
    use crate::{event::RawFormat, transport::RawResponse};

    let projection = match checked_result {
        Some(range) => {
            if bytes.len() > MAX_RESPONSE_BYTES {
                return Err(uncertain());
            }
            let messages = serde_json::from_slice(&bytes[range]).map_err(|_| uncertain())?;
            project_messages(command, messages)?
        }
        None => project(command, &bytes)?,
    };
    // The result contains destination messages, not source item keys. The
    // result order does not prove which request item produced which message.
    let deliveries = projection
        .ids()
        .iter()
        .map(|id| super::Delivery {
            item: None,
            message: *id,
            group: projection
                .group
                .as_deref()
                .map(|group| GroupId::BotApi(group.into())),
            media: vec![],
        })
        .collect();
    let unresolved = if projection.count == command.items.len() {
        vec![]
    } else {
        command.items.iter().map(|item| item.key.clone()).collect()
    };
    Ok(Outcome {
        command: command.clone(),
        deliveries,
        unresolved,
        not_sent: vec![],
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    })
}
