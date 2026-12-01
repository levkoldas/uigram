use super::{UpdateError, invalid, optional_array, optional_field, str_field, string, user};
use crate::{
    event::{RawFormat, RawUpdate},
    text::{Entity, EntityKind, MAX_ENTITIES, Received, Text},
};
use serde::de::DeserializeOwned;
use serde_json::Value;

fn optional<T: DeserializeOwned>(value: &Value, key: &str) -> Result<Option<T>, UpdateError> {
    optional_field(value, key, "invalid text field")
}
fn field<T: DeserializeOwned>(value: &Value, key: &str) -> Result<T, UpdateError> {
    optional(value, key)?.ok_or_else(|| invalid("missing text field"))
}
fn raw(value: &Value) -> RawUpdate {
    RawUpdate {
        format: RawFormat::BotApi,
        bytes: serde_json::to_vec(value)
            .expect("JSON Value serialization")
            .into(),
    }
}

pub(super) fn message(
    value: &Value,
) -> Result<(String, crate::text::ReceivedEntities), UpdateError> {
    let observed = message_text(value)?;
    observed
        .validate_ranges()
        .map_err(|_| invalid("invalid received entity ranges"))?;
    Ok(observed.into_parts())
}

/// Preserve the entities belonging to the selected outer body/caption. Never
/// borrow entities from a reply, a forwarded message or the other text field.
pub(super) fn message_text(value: &Value) -> Result<Received, UpdateError> {
    let has = |key| value.get(key).is_some_and(|v| !v.is_null());
    let (body, entities, other) = match (has("text"), has("caption")) {
        (true, false) => ("text", "entities", "caption_entities"),
        (false, true) => ("caption", "caption_entities", "entities"),
        (false, false) => {
            for field in ["entities", "caption_entities"] {
                if optional_array(value, field, "invalid text field")?
                    .is_some_and(|v| !v.is_empty())
                {
                    return Err(invalid("entities without message text"));
                }
            }
            return Ok(Received::default());
        }
        (true, true) => return Err(invalid("message has both text and caption")),
    };
    if optional_array(value, other, "invalid text field")?.is_some_and(|v| !v.is_empty()) {
        return Err(invalid("entities belong to another message text field"));
    }
    text(value, body, entities)
}

pub(super) fn optional_text(
    value: &Value,
    key: &str,
    entities: &str,
) -> Result<Option<Received>, UpdateError> {
    if value.get(key).is_none_or(Value::is_null) {
        if optional_array(value, entities, "invalid text field")?.is_some_and(|v| !v.is_empty()) {
            return Err(invalid("entities are present without their text"));
        }
        return Ok(None);
    }
    text(value, key, entities).map(Some)
}

pub(super) fn text(value: &Value, key: &str, entities: &str) -> Result<Received, UpdateError> {
    let values = optional_array(value, entities, "invalid text field")?.unwrap_or_default();
    if values.len() > MAX_ENTITIES {
        return Err(invalid("received text entity count exceeds local bound"));
    }
    let mut result = Received {
        text: Text::plain(string(value, key)?),
        unmapped_entities: Vec::new(),
    };
    let mut opaque_ranges = Vec::new();
    for value in values {
        let offset = field(value, "offset")?;
        let length = field(value, "length")?;
        let kind = match str_field(value, "type")? {
            "bold" => EntityKind::Bold,
            "italic" => EntityKind::Italic,
            "underline" => EntityKind::Underline,
            "strikethrough" => EntityKind::Strike,
            "spoiler" => EntityKind::Spoiler,
            "code" => EntityKind::Code,
            "mention" => EntityKind::Username,
            "hashtag" => EntityKind::Hashtag,
            "cashtag" => EntityKind::Cashtag,
            "bot_command" => EntityKind::BotCommand,
            "url" => EntityKind::Url,
            "email" => EntityKind::Email,
            "phone_number" => EntityKind::Phone,
            "bank_card_number" => EntityKind::BankCard,
            "ton_address" => EntityKind::TonAddress,
            "pre" => EntityKind::Pre {
                language: optional(value, "language")?.unwrap_or_default(),
            },
            "text_link" => EntityKind::Link {
                url: string(value, "url")?,
            },
            "text_mention" => EntityKind::Mention {
                user: user(value.get("user"))?.ok_or_else(|| invalid("missing mentioned user"))?,
            },
            "custom_emoji" => EntityKind::CustomEmoji {
                document_id: str_field(value, "custom_emoji_id")?
                    .parse()
                    .map_err(|_| invalid("invalid custom emoji identity"))?,
            },
            "blockquote" => EntityKind::BlockQuote { expandable: false },
            "expandable_blockquote" => EntityKind::BlockQuote { expandable: true },
            "date_time" => EntityKind::DateTime {
                unix_time: field(value, "unix_time")?,
                format: optional(value, "date_time_format")?.unwrap_or_default(),
            },
            _ => {
                opaque_ranges.push((offset, length));
                result.unmapped_entities.push(raw(value));
                continue;
            }
        };
        result.text.entities.push(Entity {
            offset,
            length,
            kind,
        });
    }
    crate::text::validate_opaque_ranges(&result.text.plain, &opaque_ranges)
        .map_err(|_| invalid("invalid received entity ranges"))?;
    Ok(result)
}
