//! Native business checklist mapping. InputMediaTodo needs no upload.
use crate::{
    checklist::Outgoing,
    model::{RemoteMessage, Scope},
    transport::TransportError,
};
use grammers_client::tl;

pub fn input(value: &Outgoing) -> Result<tl::types::InputMediaTodo, TransportError> {
    value
        .validate()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    let formatted =
        |text: &crate::text::Text| -> Result<tl::enums::TextWithEntities, TransportError> {
            Ok(tl::types::TextWithEntities {
                text: text.plain.clone(),
                entities: super::mapping::entities(text, &Default::default())?,
            }
            .into())
        };
    Ok(tl::types::InputMediaTodo {
        todo: tl::types::TodoList {
            title: formatted(&value.title)?,
            list: value
                .tasks
                .iter()
                .map(|task| {
                    Ok(tl::types::TodoItem {
                        id: task.id,
                        title: formatted(&task.text)?,
                    }
                    .into())
                })
                .collect::<Result<Vec<_>, TransportError>>()?,
            others_can_append: value.others_can_add_tasks,
            others_can_complete: value.others_can_mark_tasks_as_done,
        }
        .into(),
    })
}

pub fn confirmed(
    scope: &Scope,
    remote: &RemoteMessage,
    expected: &Outgoing,
    response: &tl::enums::Updates,
) -> Result<(), TransportError> {
    let uncertain = || {
        TransportError::Uncertain(
            "checklist response has no matching definition acknowledgement".into(),
        )
    };
    let Some(tl::enums::MessageMedia::ToDo(value)) =
        super::receipts::response_media(scope, remote, response)
    else {
        return Err(uncertain());
    };
    expected.confirm(&super::updates::checklist::message(value).ok_or_else(uncertain)?)
}
