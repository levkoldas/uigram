use crate::{keyboard::*, model::Scope, transport::TransportError};
use serde::Serialize;
use serde_json::{Value, json};

pub(super) fn validate_callbacks(keyboard: &Keyboard) -> Result<(), TransportError> {
    for button in keyboard.inline_buttons() {
        callback_text(&button.action)?;
    }
    Ok(())
}

fn callback_text(action: &ButtonAction) -> Result<Option<&str>, TransportError> {
    action
        .callback_text()
        .map_err(|_| TransportError::Invalid("HTTP callback data must be UTF-8".into()))
}

pub(super) fn markup(scope: &Scope, keyboard: &Keyboard) -> Result<Value, TransportError> {
    keyboard
        .validate_context(scope, false)
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    build_markup(keyboard)
}

/// Project a keyboard whose model context has already been checked.
pub(super) fn build_markup(keyboard: &Keyboard) -> Result<Value, TransportError> {
    Ok(match keyboard {
        Keyboard::Inline { rows, force_reply } => {
            let mut result = json!({"inline_keyboard": rows.iter().map(|row| {
                row.iter().map(inline_button).collect::<Result<Vec<_>, _>>()
            }).collect::<Result<Vec<_>, _>>()?});
            if *force_reply {
                result["force_reply"] = json!(true);
            }
            result
        }
        Keyboard::Reply(reply) => {
            let mut result = json!({
                "keyboard":reply.rows.iter().map(|row| row.iter().map(reply_button).collect::<Vec<_>>()).collect::<Vec<_>>(),
                "is_persistent":reply.persistent, "resize_keyboard":reply.resize,
                "one_time_keyboard":reply.one_time, "selective":reply.selective,
                "force_reply":reply.force_reply,
            });
            if let Some(placeholder) = &reply.placeholder {
                result["input_field_placeholder"] = json!(placeholder);
            }
            result
        }
        Keyboard::Remove { selective } => json!({"remove_keyboard":true,"selective":selective}),
        Keyboard::ForceReply {
            selective,
            placeholder,
        } => {
            let mut result = json!({"force_reply":true,"selective":selective});
            if let Some(placeholder) = placeholder {
                result["input_field_placeholder"] = json!(placeholder);
            }
            result
        }
    })
}

fn decorate(label: &str, style: Option<ButtonStyle>, icon: Option<i64>) -> Value {
    let mut value = json!({"text":label});
    if let Some(style) = style {
        value["style"] = json!(style);
    }
    if let Some(icon) = icon {
        value["icon_custom_emoji_id"] = json!(icon.to_string());
    }
    value
}

fn inline_button(button: &Button) -> Result<Value, TransportError> {
    let mut value = decorate(&button.label, button.style, button.icon);
    match &button.action {
        ButtonAction::Callback(_) => {
            let data = callback_text(&button.action)?;
            value["callback_data"] = json!(data);
        }
        ButtonAction::Url(url) => value["url"] = json!(url),
        ButtonAction::WebApp(url) => value["web_app"] = json!({"url":url}),
        ButtonAction::SwitchInline {
            query,
            current_chat,
        } => {
            value[if *current_chat {
                "switch_inline_query_current_chat"
            } else {
                "switch_inline_query"
            }] = json!(query);
        }
        ButtonAction::ChooseInline {
            query,
            users,
            bots,
            groups,
            channels,
        } => {
            value["switch_inline_query_chosen_chat"] = json!({"query":query,
                "allow_user_chats":users,"allow_bot_chats":bots,"allow_group_chats":groups,"allow_channel_chats":channels});
        }
        ButtonAction::Login(login) => value["login_url"] = object(login),
        ButtonAction::CopyText(text) => value["copy_text"] = json!({"text":text}),
        ButtonAction::Disabled => value["disabled"] = json!({}),
        ButtonAction::Pay => value["pay"] = json!(true),
        ButtonAction::Game => value["callback_game"] = json!({}),
    }
    Ok(value)
}

fn reply_button(button: &ReplyButton) -> Value {
    let mut value = decorate(&button.label, button.style, button.icon);
    match &button.action {
        ReplyAction::Text => {}
        ReplyAction::Contact => value["request_contact"] = json!(true),
        ReplyAction::Location => value["request_location"] = json!(true),
        ReplyAction::Poll(kind) => {
            value["request_poll"] = match kind {
                Some(kind) => json!({"type":kind}),
                None => json!({}),
            };
        }
        ReplyAction::WebApp(url) => value["web_app"] = json!({"url":url}),
        ReplyAction::Users(users) => value["request_users"] = object(users),
        ReplyAction::Chat(chat) => value["request_chat"] = object(chat),
        ReplyAction::ManagedBot(bot) => value["request_managed_bot"] = object(bot),
    }
    value
}

fn object(value: &impl Serialize) -> Value {
    // All call sites are concrete structs with only infallible JSON field types.
    let mut value = json!(value);
    if let Value::Object(fields) = &mut value {
        fields.retain(|_, value| !value.is_null());
    }
    value
}
