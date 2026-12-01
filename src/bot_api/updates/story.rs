use super::{UpdateError, chat, invalid, message_id, text::message_text};
use crate::story::{Reference, Shared};
use serde_json::Value;

pub(super) fn message(value: &Value) -> Result<Option<Shared>, UpdateError> {
    let Some(story) = value.get("story").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    if value
        .get("ephemeral_message_id")
        .is_some_and(|v| !v.is_null())
    {
        return Err(invalid("ephemeral story messages are not supported"));
    }
    Ok(Some(Shared {
        reference: Reference {
            owner: chat(
                story
                    .get("chat")
                    .ok_or_else(|| invalid("missing story owner"))?,
            )?,
            id: message_id(story, "id")?.0,
        },
        via_mention: None,
        state: None,
        text: message_text(value)?,
    }))
}
