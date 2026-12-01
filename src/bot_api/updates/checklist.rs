use super::{
    UpdateError, chat, invalid, message_id, optional_array, optional_field, str_field, text::text,
    user,
};
use crate::{
    checklist::*,
    event::Event,
    model::{Peer, UserId},
};
use serde::de::DeserializeOwned;
use serde_json::Value;

fn optional<T: DeserializeOwned>(value: &Value, key: &str) -> Result<Option<T>, UpdateError> {
    optional_field(value, key, "invalid checklist field")
}
fn field<T: DeserializeOwned>(value: &Value, key: &str) -> Result<T, UpdateError> {
    optional(value, key)?.ok_or_else(|| invalid("missing checklist field"))
}
fn checked_text(
    value: &Value,
    key: &str,
    entities: &str,
) -> Result<crate::text::Received, UpdateError> {
    if str_field(value, key)?.len() > MAX_RECEIVED_TEXT_BYTES {
        return Err(invalid("received checklist text exceeds resource bound"));
    }
    text(value, key, entities)
}
fn tasks(value: &Value) -> Result<(Vec<Task>, Vec<Completion>), UpdateError> {
    let values = value
        .get("tasks")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("missing checklist tasks"))?;
    if values.len() > MAX_RECEIVED_TASKS {
        return Err(invalid("checklist task bound exceeded"));
    }
    let mut tasks = Vec::with_capacity(values.len());
    let mut completions = Vec::new();
    for value in values {
        let id = field(value, "id")?;
        let completed_by_user = user(value.get("completed_by_user").filter(|v| !v.is_null()))?;
        let completed_by_chat = value
            .get("completed_by_chat")
            .filter(|v| !v.is_null())
            .map(chat)
            .transpose()?;
        if completed_by_user.is_some() && completed_by_chat.is_some() {
            return Err(invalid("ambiguous task completion actor"));
        }
        let completed_by = completed_by_user
            .map(|UserId(id)| Peer::User(id))
            .or(completed_by_chat);
        let date: u64 = optional(value, "completion_date")?.unwrap_or_default();
        if date > 0 {
            completions.push(Completion {
                task_id: id,
                completed_by,
                date,
            });
        } else if completed_by.is_some() {
            return Err(invalid("task completion actor has no completion date"));
        }
        tasks.push(Task {
            id,
            text: checked_text(value, "text", "text_entities")?,
        });
    }
    Ok((tasks, completions))
}

// The envelope or acknowledgement validates the projected definition.
pub(in crate::bot_api) fn message(value: &Value) -> Result<Received, UpdateError> {
    let (tasks, completions) = tasks(value)?;
    Ok(Received {
        title: checked_text(value, "title", "title_entities")?,
        tasks,
        completions: Some(completions),
        others_can_add_tasks: optional(value, "others_can_add_tasks")?.unwrap_or(false),
        others_can_mark_tasks_as_done: optional(value, "others_can_mark_tasks_as_done")?
            .unwrap_or(false),
    })
}

pub(super) fn event(
    value: &Value,
    sender: Option<Peer>,
    edited: bool,
    outgoing: bool,
) -> Result<Option<Event>, UpdateError> {
    let mut fields = ["checklist", "checklist_tasks_added", "checklist_tasks_done"]
        .into_iter()
        .filter_map(|name| value.get(name).filter(|v| !v.is_null()).map(|v| (name, v)));
    let Some((name, payload)) = fields.next() else {
        return Ok(None);
    };
    if fields.next().is_some()
        || !payload.is_object()
        || value
            .get("ephemeral_message_id")
            .is_some_and(|v| !v.is_null())
    {
        return Err(invalid("ambiguous or ephemeral checklist message"));
    }
    let id = message_id(value, "message_id")?;
    if name == "checklist" {
        return Ok(Some(Event::ChecklistMessage {
            id,
            sender,
            checklist: Box::new(message(payload)?),
            edited,
            outgoing,
        }));
    }
    let parent = payload
        .get("checklist_message")
        .filter(|v| !v.is_null())
        .map(|parent| {
            if parent
                .get("ephemeral_message_id")
                .is_some_and(|v| !v.is_null())
            {
                return Err(invalid("checklist parent is ephemeral"));
            }
            let date: u64 = field(parent, "date")?;
            Ok(Parent {
                peer: chat(
                    parent
                        .get("chat")
                        .ok_or_else(|| invalid("missing checklist parent chat"))?,
                )?,
                message: message_id(parent, "message_id")?,
                thread: parent
                    .get("message_thread_id")
                    .filter(|v| !v.is_null())
                    .map(|_| message_id(parent, "message_thread_id"))
                    .transpose()?,
                inaccessible: Some(date == 0),
            })
        })
        .transpose()?;
    let kind = if name == "checklist_tasks_added" {
        let (tasks, completions) = tasks(payload)?;
        ChangeKind::Added { tasks, completions }
    } else {
        let ids = |name| optional_array(payload, name, "invalid changed task IDs");
        let done = ids("marked_as_done_task_ids")?.unwrap_or_default();
        let undone = ids("marked_as_not_done_task_ids")?.unwrap_or_default();
        if done.len().saturating_add(undone.len()) > MAX_RECEIVED_TASKS {
            return Err(invalid("too many changed task identities"));
        }
        fn task_ids(ids: &[Value]) -> Result<Vec<i32>, UpdateError> {
            ids.iter()
                .map(|id| {
                    id.as_i64()
                        .and_then(|id| i32::try_from(id).ok())
                        .ok_or_else(|| invalid("invalid changed task ID"))
                })
                .collect()
        }
        ChangeKind::Completed {
            done: task_ids(done)?,
            undone: task_ids(undone)?,
        }
    };
    Ok(Some(Event::ChecklistTasksChanged {
        id,
        sender,
        change: Box::new(Change { parent, kind }),
        edited,
        outgoing,
    }))
}
