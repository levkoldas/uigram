use super::{peer, text::formatted};
use crate::{checklist::*, model::MessageId};
use grammers_client::tl;

fn checked_text(value: &tl::enums::TextWithEntities) -> Option<crate::text::Received> {
    let tl::enums::TextWithEntities::Entities(fields) = value;
    if fields.text.len() > MAX_RECEIVED_TEXT_BYTES {
        return None;
    }
    formatted(value)
}

fn task(value: &tl::enums::TodoItem) -> Option<Task> {
    let tl::enums::TodoItem::Item(value) = value;
    Some(Task {
        id: value.id,
        text: checked_text(&value.title)?,
    })
}
// The envelope or acknowledgement validates the projected definition.
pub(in crate::telegram) fn message(value: &tl::types::MessageMediaToDo) -> Option<Received> {
    let tl::enums::TodoList::List(list) = &value.todo;
    if list.list.len() > MAX_RECEIVED_TASKS
        || value
            .completions
            .as_ref()
            .is_some_and(|c| c.len() > MAX_RECEIVED_TASKS)
    {
        return None;
    }
    let completions = value.completions.as_ref().map(|values| {
        values
            .iter()
            .map(|value| {
                let tl::enums::TodoCompletion::Completion(value) = value;
                Some(Completion {
                    task_id: value.id,
                    completed_by: Some(peer(&value.completed_by)),
                    date: value.date.try_into().ok()?,
                })
            })
            .collect::<Option<Vec<_>>>()
    });
    Some(Received {
        title: checked_text(&list.title)?,
        tasks: list.list.iter().map(task).collect::<Option<Vec<_>>>()?,
        completions: match completions {
            Some(values) => Some(values?),
            None => None,
        },
        others_can_add_tasks: list.others_can_append,
        others_can_mark_tasks_as_done: list.others_can_complete,
    })
}

pub(super) fn service(message: &tl::types::MessageService) -> Option<Change> {
    let kind = match &message.action {
        tl::enums::MessageAction::TodoCompletions(value) => {
            if value
                .completed
                .len()
                .saturating_add(value.incompleted.len())
                > MAX_RECEIVED_TASKS
            {
                return None;
            }
            ChangeKind::Completed {
                done: value.completed.clone(),
                undone: value.incompleted.clone(),
            }
        }
        tl::enums::MessageAction::TodoAppendTasks(value) => {
            if value.list.len() > MAX_RECEIVED_TASKS {
                return None;
            }
            ChangeKind::Added {
                tasks: value.list.iter().map(task).collect::<Option<Vec<_>>>()?,
                completions: Vec::new(),
            }
        }
        _ => return None,
    };
    let parent = match &message.reply_to {
        Some(tl::enums::MessageReplyHeader::Header(reply)) => {
            if reply.reply_to_scheduled || reply.reply_to_ephemeral {
                return None;
            }
            reply.reply_to_msg_id.map(|id| Parent {
                peer: peer(reply.reply_to_peer_id.as_ref().unwrap_or(&message.peer_id)),
                message: MessageId(id),
                thread: reply
                    .forum_topic
                    .then_some(reply.reply_to_top_id)
                    .flatten()
                    .map(MessageId),
                inaccessible: None,
            })
        }
        _ => None,
    };
    Some(Change { parent, kind })
}
