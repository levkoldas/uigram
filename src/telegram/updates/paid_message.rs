use crate::{
    event::RawFormat,
    model::BotId,
    paid_message::{Change, Kind, MAX_RESPONSE_BYTES},
    receipt::Protocol,
    transport::RawResponse,
};
use grammers_client::tl;

pub(super) fn matches(action: &tl::enums::MessageAction) -> bool {
    matches!(
        action,
        tl::enums::MessageAction::PaidMessagesPrice(_)
            | tl::enums::MessageAction::PaidMessagesRefunded(_)
            | tl::enums::MessageAction::NoPaidMessagesTokenUsed
    )
}
pub(super) fn service(bot: BotId, action: &tl::enums::MessageAction) -> Option<Change> {
    let kind = match action {
        tl::enums::MessageAction::PaidMessagesPrice(v) => Kind::Price {
            stars: v.stars.try_into().ok()?,
            broadcast_messages_allowed: Some(v.broadcast_messages_allowed),
        },
        tl::enums::MessageAction::PaidMessagesRefunded(v) => Kind::Refunded {
            messages: v.count.try_into().ok()?,
            stars: v.stars.try_into().ok()?,
        },
        tl::enums::MessageAction::NoPaidMessagesTokenUsed => Kind::Waived,
        _ => return None,
    };
    let change = Change {
        bot,
        protocol: Protocol::Native,
        kind,
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes: super::super::io::encoded(action, MAX_RESPONSE_BYTES).ok()?,
        },
    };
    change.validate(bot).ok()?;
    Some(change)
}
