use super::*;
use crate::paid_message::{Change, Kind, MAX_RESPONSE_BYTES};

pub(super) const FIELDS: [&str; 3] = [
    "paid_message_price_changed",
    "direct_message_price_changed",
    "paid_messages_waived",
];
pub(super) fn present(value: &Value) -> bool {
    FIELDS
        .iter()
        .any(|key| value.get(*key).is_some_and(|v| !v.is_null()))
}
pub(super) fn event(
    bot: BotId,
    value: &Value,
    sender: Option<Peer>,
    edited: bool,
    outgoing: bool,
) -> Result<Option<Event>, UpdateError> {
    let mut fields = FIELDS
        .iter()
        .filter_map(|key| value.get(*key).filter(|v| !v.is_null()).map(|v| (*key, v)));
    let Some((name, body)) = fields.next() else {
        return Ok(None);
    };
    if fields.next().is_some()
        || !body.is_object()
        || [
            "ephemeral_message_id",
            "receiver_user",
            "guest_query_id",
            "widget",
            "gift",
            "unique_gift",
            "gift_upgrade_sent",
            "ton_wallet_transfer",
            "successful_payment",
            "refunded_payment",
            "suggested_post_approved",
            "suggested_post_approval_failed",
            "suggested_post_declined",
            "suggested_post_paid",
            "suggested_post_refunded",
            "text",
            "caption",
            "photo",
            "audio",
            "document",
            "animation",
            "video",
            "video_note",
            "voice",
            "sticker",
            "live_photo",
            "rich_message",
            "paid_media",
            "invoice",
            "poll",
            "game",
            "checklist",
            "location",
            "contact",
            "venue",
            "story",
        ]
        .iter()
        .any(|key| value.get(*key).is_some_and(|v| !v.is_null()))
    {
        return Err(invalid("ambiguous or ephemeral paid-message service"));
    }
    let number = |key: &str| {
        body.get(key)
            .and_then(Value::as_i64)
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(|| invalid("invalid paid-message amount"))
    };
    let kind = match name {
        "paid_message_price_changed" => Kind::Price {
            stars: number("paid_message_star_count")?,
            broadcast_messages_allowed: None,
        },
        "direct_message_price_changed" => Kind::DirectPrice {
            enabled: body
                .get("are_direct_messages_enabled")
                .and_then(Value::as_bool)
                .ok_or_else(|| invalid("missing direct-message setting"))?,
            stars: body
                .get("direct_message_star_count")
                .filter(|v| !v.is_null())
                .map(|_| number("direct_message_star_count"))
                .transpose()?,
        },
        "paid_messages_waived" => Kind::Waived,
        _ => unreachable!("selected from FIELDS"),
    };
    let change = Change {
        bot,
        protocol: crate::receipt::Protocol::BotApi,
        kind,
        raw: crate::transport::RawResponse {
            format: RawFormat::BotApi,
            bytes: crate::codec::encode_bounded(body, MAX_RESPONSE_BYTES)
                .map_err(|_| invalid("paid-message evidence exceeds limit"))?
                .into(),
        },
    };
    change
        .validate(bot)
        .map_err(|_| invalid("invalid paid-message service"))?;
    Ok(Some(Event::PaidMessageChanged {
        id: message_id(value, "message_id")?,
        sender,
        change: Box::new(change),
        edited,
        outgoing,
    }))
}
