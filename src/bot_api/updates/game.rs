use super::{UpdateError, invalid, message_id, string, text::optional_text};
use crate::{event::Event, game::Received, model::Peer};
use serde_json::Value;

pub(super) fn event(
    value: &Value,
    sender: Option<Peer>,
    edited: bool,
    outgoing: bool,
) -> Result<Option<Event>, UpdateError> {
    let Some(game) = value.get("game").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    if value
        .get("ephemeral_message_id")
        .is_some_and(|v| !v.is_null())
    {
        return Err(invalid("ephemeral game message"));
    }
    let photo = game
        .get("photo")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("missing game photo"))?;
    let animation = game.get("animation").filter(|v| !v.is_null());
    if animation.is_some_and(|v| !v.is_object()) {
        return Err(invalid("invalid game animation"));
    }
    let received = Received {
        native: None,
        title: string(game, "title")?,
        description: string(game, "description")?,
        text: optional_text(game, "text", "text_entities")?.unwrap_or_default(),
        has_photo: !photo.is_empty(),
        has_animation: animation.is_some(),
    };
    Ok(Some(Event::GameMessage {
        id: message_id(value, "message_id")?,
        sender,
        game: Box::new(received),
        edited,
        outgoing,
    }))
}
