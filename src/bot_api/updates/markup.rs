use super::{UpdateError, invalid, optional_field};
use crate::{
    event::{RawFormat, RawUpdate},
    keyboard::received::*,
    receipt::Protocol,
};
use bytes::Bytes;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, value::RawValue};

fn present<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    v.get(key).filter(|v| !v.is_null())
}
fn optional<T: DeserializeOwned>(v: &Value, key: &str) -> Result<Option<T>, UpdateError> {
    optional_field(v, key, "invalid received keyboard field")
}
fn required<T: DeserializeOwned>(v: &Value, key: &str) -> Result<T, UpdateError> {
    optional(v, key)?.ok_or_else(|| invalid("missing received keyboard field"))
}
pub(super) fn normalized_size(v: &Value, limit: usize) -> Result<usize, UpdateError> {
    crate::codec::serialized_size(v, limit).map_err(|_| invalid("received keyboard exceeds limit"))
}

pub(super) fn received(
    message: &Value,
    source: Option<&RawValue>,
) -> Result<Option<Box<Received>>, UpdateError> {
    #[derive(Deserialize)]
    struct RawKeyboard<'a> {
        #[serde(borrow)]
        inline_keyboard: Vec<Vec<&'a RawValue>>,
    }

    let Some(v) = present(message, "reply_markup") else {
        return Ok(None);
    };
    let source = source
        .ok_or_else(|| invalid("missing keyboard source"))?
        .get()
        .as_bytes();
    if source.len() > MAX_BYTES {
        return Err(invalid("keyboard source exceeds limit"));
    }
    normalized_size(v, MAX_BYTES)?;
    let rows = v
        .get("inline_keyboard")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("received HTTP markup must be inline"))?;
    if rows.len() > crate::keyboard::MAX_ROWS {
        return Err(invalid("too many received keyboard rows"));
    }
    let force_reply = optional(v, "force_reply")?;
    // Own just the markup. Exact unknown buttons share this allocation.
    let bytes = Bytes::copy_from_slice(source);
    let (mut count, mut known_bytes, mut normalized_opaque, mut exact_opaque) = (0, 0, 0, 0);
    let mut raw: Option<RawKeyboard<'_>> = None;
    let invalid_button = |_| invalid("invalid received keyboard");
    let mut projected = Vec::with_capacity(rows.len());
    for (row_index, row) in rows.iter().enumerate() {
        let row = row
            .as_array()
            .ok_or_else(|| invalid("invalid keyboard row"))?;
        count += row.len();
        if count > crate::keyboard::MAX_BUTTONS {
            return Err(invalid("too many buttons"));
        }
        let mut buttons = Vec::with_capacity(row.len());
        for (index, v) in row.iter().enumerate() {
            let text: String = required(v, "text")?;
            let style = optional::<String>(v, "style")?.map(Style::BotApi);
            let icon: Option<String> = optional(v, "icon_custom_emoji_id")?;
            validate_button_fields(
                &text,
                icon.as_deref(),
                style.as_ref(),
                Protocol::BotApi,
                &mut known_bytes,
            )
            .map_err(invalid_button)?;
            let field = action_field(
                |key| present(v, key),
                || {
                    v.as_object().is_some_and(|object| {
                        object
                            .iter()
                            .any(|(key, value)| is_action_field(key) && !value.is_null())
                    })
                },
            )?;
            let action = if let Some((key, value)) = field {
                let action = action(key, value)?;
                validate_action(
                    &action,
                    true,
                    Protocol::BotApi,
                    &RawFormat::BotApi,
                    &mut known_bytes,
                )
                .map_err(invalid_button)?;
                action
            } else {
                add_button_bytes(&mut normalized_opaque, normalized_size(v, MAX_VALUE_BYTES)?)
                    .map_err(invalid_button)?;
                // Both views come from the same duplicate-checked JSON.
                // Only an opaque action needs the exact button spans.
                if raw.is_none() {
                    raw = Some(
                        serde_json::from_slice(&bytes)
                            .map_err(|_| invalid("invalid keyboard source"))?,
                    );
                }
                let source = raw
                    .as_ref()
                    .and_then(|raw| raw.inline_keyboard.get(row_index))
                    .and_then(|row| row.get(index))
                    .ok_or_else(|| invalid("keyboard source mismatch"))?
                    .get()
                    .as_bytes();
                add_button_bytes(&mut exact_opaque, source.len()).map_err(invalid_button)?;
                Action::Unknown(RawUpdate {
                    format: RawFormat::BotApi,
                    bytes: bytes.slice_ref(source),
                })
            };
            buttons.push(Button {
                text,
                style,
                icon,
                action,
            });
        }
        projected.push(buttons);
    }
    if known_bytes + normalized_opaque.max(exact_opaque) > MAX_BYTES {
        return Err(invalid("invalid received keyboard"));
    }
    Ok(Some(Box::new(Received {
        protocol: Protocol::BotApi,
        raw: RawUpdate {
            format: RawFormat::BotApi,
            bytes,
        },
        markup: Markup::Inline {
            rows: projected,
            force_reply,
        },
    })))
}

pub(super) fn is_action_field(key: &str) -> bool {
    !matches!(key, "text" | "style" | "icon_custom_emoji_id")
}

/// `None` denotes an opaque future action, not an absent action.
pub(super) fn action_field<T>(
    get: impl Fn(&str) -> Option<T>,
    has_other_field: impl FnOnce() -> bool,
) -> Result<Option<(&'static str, T)>, UpdateError> {
    const ACTIONS: &[&str] = &[
        "url",
        "callback_data",
        "web_app",
        "login_url",
        "switch_inline_query",
        "switch_inline_query_current_chat",
        "switch_inline_query_chosen_chat",
        "copy_text",
        "callback_game",
        "pay",
        "disabled",
    ];
    let mut fields = ACTIONS
        .iter()
        .filter_map(|&key| get(key).map(|value| (key, value)));
    let field = fields.next();
    if fields.next().is_some() {
        return Err(invalid("conflicting keyboard actions"));
    }
    if field.is_none() && !has_other_field() {
        return Err(invalid("missing keyboard action"));
    }
    Ok(field)
}

pub(super) fn action(field: &str, value: &Value) -> Result<Action, UpdateError> {
    fn decode<T: DeserializeOwned>(value: &Value) -> Result<T, UpdateError> {
        T::deserialize(value).map_err(|_| invalid("invalid received keyboard field"))
    }
    Ok(match field {
        "url" => Action::Url(decode(value)?),
        "callback_data" => Action::Callback {
            data: decode::<String>(value)?.into(),
            requires_password: None,
        },
        "web_app" => Action::WebApp(required(value, "url")?),
        "login_url" => Action::HttpLogin {
            url: required(value, "url")?,
            forward_text: optional(value, "forward_text")?,
            bot_username: optional(value, "bot_username")?,
            request_write_access: optional(value, "request_write_access")?,
        },
        "switch_inline_query" | "switch_inline_query_current_chat" => Action::SwitchInline {
            query: decode(value)?,
            current_chat: field == "switch_inline_query_current_chat",
            peers: None,
        },
        "switch_inline_query_chosen_chat" => {
            if !value.is_object() {
                return Err(invalid("invalid chosen-chat button"));
            }
            Action::ChooseInline {
                query: optional(value, "query")?,
                users: optional(value, "allow_user_chats")?,
                bots: optional(value, "allow_bot_chats")?,
                groups: optional(value, "allow_group_chats")?,
                channels: optional(value, "allow_channel_chats")?,
            }
        }
        "copy_text" => Action::CopyText(required(value, "text")?),
        "pay" => {
            if !decode::<bool>(value)? {
                return Err(invalid("invalid pay button"));
            }
            Action::Pay
        }
        "disabled" | "callback_game" => {
            if !value.is_object() {
                return Err(invalid("invalid keyboard action object"));
            }
            if field == "disabled" {
                Action::Disabled
            } else {
                Action::Game
            }
        }
        // The selectors above only return known keys.
        _ => return Err(invalid("missing keyboard action")),
    })
}
