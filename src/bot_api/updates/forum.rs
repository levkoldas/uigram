use super::*;
use crate::forum::{Change, ChangeKind, Created, GENERAL, IconEdit};
use crate::{lifecycle::ServiceMessage, reaction::CustomEmojiId, receipt::Protocol};

pub(super) fn service(
    value: &Value,
    target: &Target,
    sender: Option<Peer>,
    edited: bool,
    outgoing: bool,
) -> Result<Option<(Target, Option<UserId>, Event)>, UpdateError> {
    let fields = [
        "forum_topic_created",
        "forum_topic_edited",
        "forum_topic_closed",
        "forum_topic_reopened",
        "general_forum_topic_hidden",
        "general_forum_topic_unhidden",
    ];
    let mut present = fields
        .into_iter()
        .filter(|key| value.get(*key).is_some_and(|v| !v.is_null()));
    let Some(field) = present.next() else {
        return Ok(None);
    };
    if present.next().is_some() || value.get("ephemeral_message_id").is_some() {
        return Err(invalid("conflicting forum service fields"));
    }
    let service = value
        .get(field)
        .filter(|v| v.is_object())
        .ok_or_else(|| invalid("invalid forum service"))?;
    let id = message_id(value, "message_id")?;
    let Target::Chat { thread, .. } = target else {
        return Err(invalid("invalid forum service context"));
    };
    let general = field.starts_with("general_");
    let created = field == "forum_topic_created";
    let topic = if general {
        GENERAL
    } else if created {
        id
    } else {
        thread.ok_or_else(|| invalid("missing forum service thread"))?
    };
    if thread.is_some_and(|n| n != topic) {
        return Err(invalid("mismatched forum service thread"));
    }
    let name = optional_string(service, "name")?;
    let icon = optional_string(service, "icon_custom_emoji_id")?;
    let kind = if created {
        let title_missing = match service.get("is_name_implicit") {
            None => false,
            Some(Value::Bool(true)) => true,
            _ => return Err(invalid("invalid forum implicit name flag")),
        };
        ChangeKind::Created(Created {
            topic,
            name: name.ok_or_else(|| invalid("missing forum name"))?,
            color: service["icon_color"]
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| invalid("invalid forum color"))?,
            icon: icon.map(CustomEmojiId::BotApi),
            title_missing,
        })
    } else {
        ChangeKind::Edited {
            name,
            icon: icon.map(|s| {
                if s.is_empty() {
                    IconEdit::Clear
                } else {
                    IconEdit::Set(CustomEmojiId::BotApi(s))
                }
            }),
            closed: match field {
                "forum_topic_closed" => Some(true),
                "forum_topic_reopened" => Some(false),
                _ => None,
            },
            hidden: match field {
                "general_forum_topic_hidden" => Some(true),
                "general_forum_topic_unhidden" => Some(false),
                _ => None,
            },
        }
    };
    let mut target = target.clone();
    if let Target::Chat { thread, .. } = &mut target {
        *thread = Some(topic);
    }
    let origin = ServiceMessage {
        protocol: Protocol::BotApi,
        target: target.clone(),
        id,
        sender,
        date: value["date"]
            .as_u64()
            .ok_or_else(|| invalid("invalid forum service date"))?,
        edited,
        outgoing,
    };
    let actor = origin.actor();
    let change = Change {
        origin,
        topic,
        kind,
    };
    Ok(Some((
        target,
        actor,
        Event::ForumTopicChanged {
            change: Box::new(change),
        },
    )))
}
