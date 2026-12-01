//! Bot API checklist definition mapping and acknowledgement.
use crate::{checklist::Outgoing, transport::TransportError};
use serde_json::{Map, Value, json};

pub fn input(value: &Outgoing) -> Result<Value, TransportError> {
    value
        .validate()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    let mut tasks = Vec::with_capacity(value.tasks.len());
    for task in &value.tasks {
        tasks.push(Value::Object(Map::from_iter([
            ("id".into(), json!(task.id)),
            ("text".into(), json!(task.text.plain)),
            (
                "text_entities".into(),
                super::render::entity_values(&task.text),
            ),
        ])));
    }
    Ok(Value::Object(Map::from_iter([
        ("title".into(), json!(value.title.plain)),
        (
            "title_entities".into(),
            super::render::entity_values(&value.title),
        ),
        ("tasks".into(), Value::Array(tasks)),
        (
            "others_can_add_tasks".into(),
            json!(value.others_can_add_tasks),
        ),
        (
            "others_can_mark_tasks_as_done".into(),
            json!(value.others_can_mark_tasks_as_done),
        ),
    ])))
}
pub fn confirmed(expected: &Outgoing, response: &Value) -> Result<(), TransportError> {
    let received = super::updates::checklist::message(&response["checklist"]).map_err(|_| {
        TransportError::Uncertain("checklist response has no valid definition".into())
    })?;
    expected.confirm(&received)
}
