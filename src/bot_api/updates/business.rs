use super::{UpdateError, chat, invalid, required_user, string};
use crate::{
    business::{
        Connection, ConnectionDetails, DeletedMessages, DeletionRights, Id, MAX_DELETED_MESSAGES,
        Rights,
    },
    event::Event,
    model::{MessageId, Target},
};
use serde_json::Value;

pub(super) fn connection(value: &Value) -> Result<Event, UpdateError> {
    let connection = Connection {
        id: Id::BotApi(string(value, "id")?),
        user: required_user(value.get("user"))?,
        created_at: value
            .get("date")
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid("invalid business connection creation date"))?,
        enabled: value
            .get("is_enabled")
            .and_then(Value::as_bool)
            .ok_or_else(|| invalid("missing business connection enabled flag"))?,
        rights: value
            .get("rights")
            .filter(|v| !v.is_null())
            .map(rights)
            .transpose()?,
        details: ConnectionDetails::BotApi {
            user_chat_id: value
                .get("user_chat_id")
                .and_then(Value::as_i64)
                .ok_or_else(|| invalid("invalid business owner chat ID"))?,
        },
    };
    connection.validate().map_err(|e| invalid(&e.to_string()))?;
    Ok(Event::BusinessConnectionChanged {
        connection: Box::new(connection),
    })
}

fn rights(value: &Value) -> Result<Rights, UpdateError> {
    if !value.is_object() {
        return Err(invalid("invalid business rights object"));
    }
    let flag = |name: &str| match value.get(name) {
        None => Ok(false),
        Some(Value::Bool(flag)) => Ok(*flag),
        _ => Err(invalid("invalid business permission flag")),
    };
    Ok(Rights {
        reply: flag("can_reply")?,
        read_messages: flag("can_read_messages")?,
        delete: DeletionRights::BotApi {
            sent: flag("can_delete_sent_messages")?,
            all: flag("can_delete_all_messages")?,
        },
        edit_name: flag("can_edit_name")?,
        edit_bio: flag("can_edit_bio")?,
        edit_profile_photo: flag("can_edit_profile_photo")?,
        edit_username: flag("can_edit_username")?,
        view_gifts_and_stars: flag("can_view_gifts_and_stars")?,
        convert_gifts_to_stars: flag("can_convert_gifts_to_stars")?,
        change_gift_settings: flag("can_change_gift_settings")?,
        transfer_and_upgrade_gifts: flag("can_transfer_and_upgrade_gifts")?,
        transfer_stars: flag("can_transfer_stars")?,
        manage_stories: flag("can_manage_stories")?,
    })
}

pub(super) fn deleted(value: &Value) -> Result<(Target, Event), UpdateError> {
    let messages = value
        .get("message_ids")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("missing deleted business message IDs"))?;
    if messages.len() > MAX_DELETED_MESSAGES {
        return Err(invalid(
            "business deletion batch exceeds the resource bound",
        ));
    }
    let deleted = DeletedMessages {
        connection: Id::BotApi(string(value, "business_connection_id")?),
        peer: chat(
            value
                .get("chat")
                .ok_or_else(|| invalid("missing business chat"))?,
        )?,
        messages: messages
            .iter()
            .map(|id| {
                id.as_i64()
                    .and_then(|id| i32::try_from(id).ok())
                    .filter(|id| *id > 0)
                    .map(MessageId)
                    .ok_or_else(|| invalid("invalid deleted business message ID"))
            })
            .collect::<Result<_, _>>()?,
    };
    deleted.validate().map_err(|e| invalid(&e.to_string()))?;
    let target = Target::Chat {
        peer: deleted.peer,
        business_connection: Some(deleted.connection.as_str().into()),
        thread: None,
        direct_topic: None,
        native_topic: None,
    };
    Ok((
        target,
        Event::BusinessMessagesDeleted {
            deleted: Box::new(deleted),
        },
    ))
}
