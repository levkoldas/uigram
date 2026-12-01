use super::{
    MessageEvidence, UpdateError, chat, invalid, message_id, message_sender, optional_field,
    str_field, string, user,
};
use crate::{
    event::{RawFormat, RawUpdate},
    reply::{self, *},
};
use bytes::Bytes;
use serde::Deserialize;
use serde_json::{Value, value::RawValue};

fn present<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    v.get(key).filter(|v| !v.is_null())
}
fn optional<'a, T: Deserialize<'a>>(v: &'a Value, key: &str) -> Result<Option<T>, UpdateError> {
    optional_field(v, key, "invalid reply field")
}
fn integer(v: &Value, key: &str) -> Result<i64, UpdateError> {
    optional(v, key)?.ok_or_else(|| invalid("missing reply integer"))
}
fn raw(value: Option<&RawValue>) -> Result<RawUpdate, UpdateError> {
    let bytes = value
        .ok_or_else(|| invalid("missing reply source"))?
        .get()
        .as_bytes();
    if bytes.len() > MAX_SNAPSHOT_BYTES {
        return Err(invalid("reply snapshot exceeds size limit"));
    }
    Ok(RawUpdate {
        format: RawFormat::BotApi,
        bytes: Bytes::copy_from_slice(bytes),
    })
}
pub(super) fn origin(v: &Value) -> Result<Origin, UpdateError> {
    Ok(match str_field(v, "type")? {
        "user" => Origin::User {
            date: integer(v, "date")?,
            user: user(v.get("sender_user"))?
                .ok_or_else(|| invalid("missing reply origin user"))?,
        },
        "hidden_user" => Origin::HiddenUser {
            date: integer(v, "date")?,
            name: string(v, "sender_user_name")?,
        },
        "chat" => Origin::Chat {
            date: integer(v, "date")?,
            chat: chat(&v["sender_chat"])?,
            signature: optional(v, "author_signature")?,
        },
        "channel" => {
            if v["chat"]["type"].as_str() != Some("channel") {
                return Err(invalid("channel origin requires a channel chat"));
            }
            Origin::Channel {
                date: integer(v, "date")?,
                chat: chat(&v["chat"])?,
                message: message_id(v, "message_id")?,
                signature: optional(v, "author_signature")?,
            }
        }
        kind => Origin::Unknown { kind: kind.into() },
    })
}
fn snapshot(
    v: &Value,
    source: &RawValue,
    bot: crate::model::BotId,
) -> Result<MessageSnapshot, UpdateError> {
    let raw = raw(Some(source))?;
    let evidence = MessageEvidence::project(v, source, false)?;
    let (text, entities) = super::text::message(v)?;
    let sender = message_sender(v)?;
    Ok(MessageSnapshot {
        forward: evidence.forward(v)?,
        rich: evidence.rich(bot)?,
        keyboard: evidence.keyboard(v)?,
        protocol: crate::receipt::Protocol::BotApi,
        peer: chat(&v["chat"])?,
        id: message_id(
            v,
            if present(v, "ephemeral_message_id").is_some() {
                "ephemeral_message_id"
            } else {
                "message_id"
            },
        )?,
        ephemeral_receiver: if present(v, "ephemeral_message_id").is_some() {
            Some(super::required_user(v.get("receiver_user"))?)
        } else {
            None
        },
        date: integer(v, "date")?,
        edit_date: optional(v, "edit_date")?,
        sender,
        thread: present(v, "message_thread_id")
            .map(|_| message_id(v, "message_thread_id"))
            .transpose()?,
        business_connection: optional(v, "business_connection_id")?,
        text: (present(v, "text").is_some() || present(v, "caption").is_some()).then_some(text),
        entities,
        is_caption: present(v, "caption").is_some(),
        widget: super::widget::received(v)?.map(Box::new),
        media: crate::bot_api::received_media::message(bot, v)
            .map_err(|_| invalid("invalid reply media"))?
            .map(Box::new),
        raw,
    })
}
pub(super) fn present_on(v: &Value) -> bool {
    [
        "reply_to_message",
        "external_reply",
        "reply_to_story",
        "quote",
        "reply_to_checklist_task_id",
        "reply_to_poll_option_id",
    ]
    .into_iter()
    .any(|key| present(v, key).is_some())
}

pub(super) fn received(
    v: &Value,
    evidence: &MessageEvidence<'_>,
    bot: crate::model::BotId,
) -> Result<Box<reply::Received>, UpdateError> {
    let message = present(v, "reply_to_message")
        .map(|v| {
            let source = evidence
                .reply_to_message
                .ok_or_else(|| invalid("missing reply message evidence"))?;
            snapshot(v, source, bot).map(Box::new)
        })
        .transpose()?;
    // A same-chat reply cannot secretly bind to a foreign/business conversation.
    if let Some(m) = &message {
        let outer_business: Option<&str> = optional(v, "business_connection_id")?;
        if m.peer != chat(&v["chat"])?
            || m.business_connection
                .as_deref()
                .is_some_and(|b| Some(b) != outer_business)
        {
            return Err(invalid("reply message belongs to a different conversation"));
        }
    }
    let external = present(v, "external_reply")
        .map(|e| {
            Ok::<_, UpdateError>(Box::new(ExternalSnapshot {
                raw: raw(evidence.external_reply)?,
                origin: origin(&e["origin"])?,
                peer: present(e, "chat").map(chat).transpose()?,
                message: present(e, "message_id")
                    .map(|_| message_id(e, "message_id"))
                    .transpose()?,
                widget: super::widget::received(e)?.map(|w| Box::new(w.into())),
                media: crate::bot_api::received_media::message(bot, e)
                    .map_err(|_| invalid("invalid external reply media"))?
                    .map(Box::new),
            }))
        })
        .transpose()?;
    let story = present(v, "reply_to_story")
        .map(|s| {
            Ok::<_, UpdateError>(StoryReference {
                peer: chat(&s["chat"])?,
                story: message_id(s, "id")?.0,
            })
        })
        .transpose()?;
    let quote = present(v, "quote")
        .map(|q| {
            let (text, entities) = super::text::text(q, "text", "entities")?.into_parts();
            let rich = present(q, "rich_texts")
                .map(|v| {
                    if !v.is_array() {
                        return Err(invalid("reply rich quote must be an array"));
                    }
                    #[derive(Deserialize)]
                    struct QuoteEvidence<'a> {
                        #[serde(borrow)]
                        rich_texts: Option<&'a RawValue>,
                    }
                    let source = evidence
                        .quote
                        .ok_or_else(|| invalid("missing quote evidence"))?;
                    let parsed: QuoteEvidence<'_> = serde_json::from_str(source.get())
                        .map_err(|_| invalid("invalid quote evidence"))?;
                    raw(parsed.rich_texts)
                })
                .transpose()?;
            Ok::<_, UpdateError>(ReceivedQuote {
                text,
                entities,
                position: Some(
                    optional(q, "position")?.ok_or_else(|| invalid("missing quote position"))?,
                ),
                manual: optional(q, "is_manual")?,
                rich,
            })
        })
        .transpose()?;
    Ok(Box::new(reply::Received::BotApi(Box::new(HttpReply {
        message,
        external,
        story,
        quote,
        checklist_task: optional(v, "reply_to_checklist_task_id")?,
        poll_option: optional(v, "reply_to_poll_option_id")?,
    }))))
}
