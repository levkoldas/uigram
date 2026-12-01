use super::*;
use crate::widget::{Id, Origin, Query, QueryKind, Wallet};
use base64::{Engine as _, engine::general_purpose::STANDARD};

pub(super) fn event(
    value: &Value,
    sender: Option<Peer>,
    edited: bool,
    outgoing: bool,
    guest_query: Option<crate::event::QueryId>,
) -> Result<Option<Event>, UpdateError> {
    let Some(received) = received(value)? else {
        return Ok(None);
    };
    Ok(Some(Event::WidgetMessage {
        id: message_id(value, "message_id")?,
        sender,
        widget: Box::new(received),
        edited,
        outgoing,
        guest_query,
    }))
}

pub(super) fn received(value: &Value) -> Result<Option<crate::widget::Received>, UpdateError> {
    let Some(widget) = value.get("widget").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    // Widgets occupy the message body. Nested replies/forward metadata are
    // deliberately not inspected as alternative outer content.
    if !widget.is_object()
        || [
            "ephemeral_message_id",
            "receiver_user",
            "text",
            "entities",
            "rich_message",
            "animation",
            "audio",
            "document",
            "live_photo",
            "paid_media",
            "photo",
            "sticker",
            "story",
            "video",
            "video_note",
            "voice",
            "contact",
            "dice",
            "game",
            "poll",
            "venue",
            "location",
            "invoice",
            "checklist",
            "checklist_tasks_added",
            "checklist_tasks_done",
            "successful_payment",
            "refunded_payment",
        ]
        .iter()
        .any(|key| value.get(*key).is_some_and(|v| !v.is_null()))
    {
        return Err(invalid("conflicting or ephemeral widget message"));
    }
    let dimension = |name| {
        widget
            .get(name)
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_i64()
                    .and_then(|v| i32::try_from(v).ok())
                    .ok_or_else(|| invalid("invalid widget dimension"))
            })
            .transpose()
    };
    let (caption, caption_entities) = super::text::message(value)?;
    let received = crate::widget::Received {
        protocol: crate::receipt::Protocol::BotApi,
        id: optional(widget, "id")?.map(|id| Id::BotApi(id.to_owned())),
        width: dimension("width")?,
        height: dimension("height")?,
        html: string(widget, "html")?,
        public_data: optional(widget, "public_data")?.map(str::to_owned),
        chat_data: optional(widget, "chat_data")?.map(str::to_owned),
        native: None,
        caption,
        caption_entities,
        caption_above: value
            .get("show_caption_above_media")
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_bool()
                    .ok_or_else(|| invalid("invalid widget caption placement"))
            })
            .transpose()?
            .unwrap_or(false),
    };
    received
        .validate()
        .map_err(|_| invalid("invalid received widget"))?;
    Ok(Some(received))
}

fn optional<'a>(value: &'a Value, name: &str) -> Result<Option<&'a str>, UpdateError> {
    optional_field(value, name, "invalid widget string")
}

fn wallet(value: &Value) -> Result<Wallet, UpdateError> {
    let key = optional(value, "public_key")?
        .map(|key| {
            if key.len() != 64 {
                return Err(invalid("invalid wallet public key"));
            }
            key.as_bytes()
                .as_chunks::<2>()
                .0
                .iter()
                .map(|chunk| {
                    let digit = |b: u8| (b as char).to_digit(16).map(|v| v as u8);
                    Ok(
                        (digit(chunk[0]).ok_or_else(|| invalid("invalid wallet public key"))? << 4)
                            | digit(chunk[1])
                                .ok_or_else(|| invalid("invalid wallet public key"))?,
                    )
                })
                .collect::<Result<Vec<_>, UpdateError>>()
                .map(Bytes::from)
        })
        .transpose()?;
    let state = optional(value, "state_init")?
        .map(|state| {
            if state.len() > 88 * 1024 {
                return Err(invalid("wallet state too large"));
            }
            STANDARD
                .decode(state)
                .map(Bytes::from)
                .map_err(|_| invalid("invalid wallet state encoding"))
        })
        .transpose()?;
    Ok(Wallet {
        address: string(value, "address")?,
        amount: string(value, "amount")?,
        public_key: key,
        state_init: state,
    })
}

pub(super) fn update(
    bot: BotId,
    name: &str,
    value: &Value,
) -> Result<(Option<Target>, Option<UserId>, Event), UpdateError> {
    let kind = &value["type"];
    let wallet_card = || match &kind["wallet_card"] {
        Value::Null => Ok(None),
        card => super::super::wallet::card(bot, card)
            .map(Some)
            .map_err(|_| invalid("invalid widget wallet card")),
    };
    let (query_kind, wallet_card) = match kind["type"].as_str() {
        Some("data") => {
            let card = wallet_card()?;
            let query = QueryKind::Data {
                with_wallet: card.as_ref().map(|_| true),
            };
            (query, card)
        }
        Some("sign_data") => (
            QueryKind::SignData {
                wallet: wallet(&kind["wallet"])?,
                signed_data: string(kind, "sign_data")?,
            },
            wallet_card()?,
        ),
        Some("sent_transaction") => (
            QueryKind::SentTransaction {
                wallet: wallet(&kind["wallet"])?,
                message_hash: string(kind, "msg_hash")?,
            },
            wallet_card()?,
        ),
        Some(_) => return Ok((None, None, Event::Unmapped { name: name.into() })),
        None => return Err(invalid("missing widget query type")),
    };
    let origin = if name == "shared_widget_query" {
        if [
            "chat",
            "message_id",
            "inline_message_id",
            "chat_instance",
            "chat_type",
        ]
        .iter()
        .any(|key| value.get(*key).is_some_and(|v| !v.is_null()))
        {
            return Err(invalid("shared widget query has conflicting origin"));
        }
        Origin::SharedCopy
    } else {
        let chat_instance = string(value, "chat_instance")?;
        let chat_type = optional(value, "chat_type")?.map(str::to_owned);
        let chat = value
            .get("chat")
            .filter(|v| !v.is_null())
            .map(chat)
            .transpose()?;
        let message = value
            .get("message_id")
            .filter(|v| !v.is_null())
            .map(|_| message_id(value, "message_id"))
            .transpose()?;
        let inline = optional(value, "inline_message_id")?;
        match (chat, message, inline) {
            (Some(peer), Some(message), None) => Origin::Message {
                peer,
                message,
                chat_instance,
                chat_type,
            },
            (None, None, Some(message)) => Origin::Inline {
                message: encode_inline_id(message)?,
                chat_instance,
                chat_type,
            },
            (None, None, None) => Origin::Unavailable {
                chat_instance,
                chat_type,
            },
            _ => return Err(invalid("incomplete or conflicting widget origin")),
        }
    };
    let data = str_field(value, "data")?;
    if data.is_empty() || data.len() > 64 {
        return Err(invalid("invalid widget query data"));
    }
    let query = Query {
        id: query_id(value)?,
        from: required_user(value.get("from"))?,
        origin,
        widget: optional(value, "widget_id")?.map(|id| Id::BotApi(id.to_owned())),
        kind: query_kind,
        data: Bytes::copy_from_slice(data.as_bytes()),
        wallet_card,
    };
    query
        .validate()
        .map_err(|_| invalid("invalid widget query"))?;
    Ok((
        query.origin.target(),
        Some(query.from),
        Event::WidgetQuery {
            query: Box::new(query),
        },
    ))
}
