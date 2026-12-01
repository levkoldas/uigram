use super::{MessageEvidence, UpdateError, chat, invalid, message_id, reply, string};
use crate::{
    event::{Event, MessageMetadata},
    model::Peer,
    receipt::Protocol,
    suggested_post::{Amount, Change, ChangeKind, Info, PaidPost, Parent, RefundReason, State},
};
use serde_json::{Value, value::RawValue};

fn optional<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    v.get(key).filter(|v| !v.is_null())
}
fn integer(v: &Value, key: &str) -> Result<i64, UpdateError> {
    v.get(key)
        .and_then(Value::as_i64)
        .ok_or_else(|| invalid("missing suggested-post integer"))
}
fn amount(v: &Value, paid: bool) -> Result<Amount, UpdateError> {
    let currency = string(v, "currency")?;
    let value = match currency.as_str() {
        "XTR" if paid => {
            if optional(v, "amount").is_some() {
                return Err(invalid("Stars payment has TON amount"));
            }
            let stars = v
                .get("star_amount")
                .ok_or_else(|| invalid("missing Stars payment"))?;
            let nanos = optional(stars, "nanostar_amount")
                .map(|_| {
                    integer(stars, "nanostar_amount").and_then(|n| {
                        i32::try_from(n).map_err(|_| invalid("invalid fractional Stars"))
                    })
                })
                .transpose()?
                .unwrap_or(0);
            Amount::Stars(
                crate::stars::Amount::from_parts(integer(stars, "amount")?, nanos)
                    .map_err(|_| invalid("invalid Stars amount"))?,
            )
        }
        "XTR" => Amount::Stars(crate::stars::Amount {
            units: integer(v, "amount")?,
            nanos: 0,
        }),
        "TON" => {
            if optional(v, "star_amount").is_some() {
                return Err(invalid("TON payment has Stars amount"));
            }
            Amount::Ton {
                nanograms: integer(v, "amount")?,
            }
        }
        _ => Amount::Unknown {
            currency,
            amount: optional(v, "amount")
                .map(|_| integer(v, "amount"))
                .transpose()?,
        },
    };
    value
        .validate()
        .map_err(|_| invalid("invalid suggested-post amount"))?;
    Ok(value)
}

pub(super) fn metadata(
    name: &str,
    message: &Value,
    source: &RawValue,
    bot: crate::model::BotId,
) -> Result<Option<Box<MessageMetadata>>, UpdateError> {
    if !matches!(
        name,
        "message"
            | "edited_message"
            | "channel_post"
            | "edited_channel_post"
            | "business_message"
            | "edited_business_message"
            | "guest_message"
    ) {
        return Ok(None);
    }
    let has_reply = reply::present_on(message);
    let media = crate::bot_api::received_media::message(bot, message)
        .map_err(|_| invalid("invalid received media"))?;
    let widget = optional(message, "widget").is_some();
    let has_message_evidence = widget
        || has_reply
        || media.is_some()
        || optional(message, "reply_markup").is_some()
        || optional(message, "rich_message").is_some()
        || optional(message, "forward_origin").is_some()
        || optional(message, "is_automatic_forward").is_some();
    let ephemeral = optional(message, "ephemeral_message_id").is_some();
    let info = optional(message, "suggested_post_info");
    let paid = optional(message, "is_paid_post");
    // A live period is relative to this outer message's original date. Preserve
    // it even without post metadata. Replies also retain their outer dates.
    if !has_message_evidence
        && (name == "guest_message"
            || info.is_none()
                && paid.is_none()
                && (ephemeral || optional(message, "location").is_none())
                && optional(message, "ton_wallet_transfer").is_none()
                && !super::paid_message::present(message))
    {
        return Ok(None);
    }
    if ephemeral && (info.is_some() || paid.is_some() || widget) {
        return Err(invalid("ephemeral message has ordinary post metadata"));
    }
    let suggested_post = info
        .map(|info| {
            let state = match string(info, "state")?.as_str() {
                "pending" => State::Pending,
                "approved" => State::Approved,
                "declined" => State::Declined,
                other => State::Unknown(other.into()),
            };
            Ok::<_, UpdateError>(Info {
                state,
                price: optional(info, "price")
                    .map(|v| amount(v, false))
                    .transpose()?,
                send_date: optional(info, "send_date")
                    .map(|_| integer(info, "send_date"))
                    .transpose()?,
            })
        })
        .transpose()?;
    let evidence = MessageEvidence::project(message, source, has_reply)?;
    let metadata = MessageMetadata {
        forward: evidence.forward(message)?,
        rich: evidence.rich(bot)?,
        keyboard: evidence.keyboard(message)?,
        protocol: Protocol::BotApi,
        peer: chat(
            message
                .get("chat")
                .ok_or_else(|| invalid("missing message chat"))?,
        )?,
        id: message_id(
            message,
            if ephemeral {
                "ephemeral_message_id"
            } else {
                "message_id"
            },
        )?,
        ephemeral_receiver: if ephemeral {
            Some(super::required_user(message.get("receiver_user"))?)
        } else {
            None
        },
        date: integer(message, "date")?,
        edit_date: optional(message, "edit_date")
            .map(|_| integer(message, "edit_date"))
            .transpose()?,
        suggested_post,
        paid_post: paid
            .map(|value| {
                value
                    .as_bool()
                    .map(|is_paid_post| PaidPost::BotApi { is_paid_post })
                    .ok_or_else(|| invalid("invalid paid-post flag"))
            })
            .transpose()?,
        reply: has_reply
            .then(|| reply::received(message, &evidence, bot))
            .transpose()?,
        media: media.map(Box::new),
    };
    Ok(Some(Box::new(metadata)))
}
pub(super) fn event(
    value: &Value,
    sender: Option<Peer>,
    edited: bool,
    outgoing: bool,
) -> Result<Option<Event>, UpdateError> {
    const FIELDS: [&str; 5] = [
        "suggested_post_approved",
        "suggested_post_approval_failed",
        "suggested_post_declined",
        "suggested_post_paid",
        "suggested_post_refunded",
    ];
    let mut found = FIELDS
        .into_iter()
        .filter_map(|key| optional(value, key).map(|v| (key, v)));
    let Some((key, service)) = found.next() else {
        return Ok(None);
    };
    if found.next().is_some()
        || !service.is_object()
        || optional(value, "ephemeral_message_id").is_some()
    {
        return Err(invalid("invalid suggested-post service"));
    }
    let parent = optional(service, "suggested_post_message")
        .map(|m| {
            Ok::<Parent, UpdateError>(Parent {
                peer: chat(
                    m.get("chat")
                        .ok_or_else(|| invalid("missing suggested-post parent chat"))?,
                )?,
                message: message_id(m, "message_id")?,
            })
        })
        .transpose()?;
    let kind = match key {
        "suggested_post_approved" => ChangeKind::Approval {
            rejected: false,
            balance_too_low: false,
            comment: None,
            send_date: Some(integer(service, "send_date")?),
            price: optional(service, "price")
                .map(|p| amount(p, false))
                .transpose()?,
        },
        "suggested_post_approval_failed" => ChangeKind::Approval {
            rejected: false,
            balance_too_low: true,
            comment: None,
            send_date: None,
            price: Some(amount(
                service
                    .get("price")
                    .ok_or_else(|| invalid("missing failed-approval price"))?,
                false,
            )?),
        },
        "suggested_post_declined" => ChangeKind::Approval {
            rejected: true,
            balance_too_low: false,
            send_date: None,
            price: None,
            comment: optional(service, "comment")
                .map(|_| string(service, "comment"))
                .transpose()?,
        },
        "suggested_post_paid" => ChangeKind::Paid {
            amount: amount(service, true)?,
        },
        _ => ChangeKind::Refunded {
            reason: match string(service, "reason")?.as_str() {
                "post_deleted" => RefundReason::PostRemoved,
                "payment_refunded" => RefundReason::PayerRefund,
                other => RefundReason::Unknown(other.into()),
            },
        },
    };
    let change = Change {
        date: integer(value, "date")?,
        parent,
        native_topic: None,
        kind,
    };
    change
        .validate()
        .map_err(|_| invalid("invalid suggested-post lifecycle metadata"))?;
    Ok(Some(Event::SuggestedPostChanged {
        id: message_id(value, "message_id")?,
        sender,
        change: Box::new(change),
        edited,
        outgoing,
    }))
}
