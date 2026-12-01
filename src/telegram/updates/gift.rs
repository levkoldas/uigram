use crate::{
    event::RawFormat,
    gift::{MAX_RESPONSE_BYTES, invalid, service::*},
    model::{BotId, MessageId},
    telegram::{gift as observation, io},
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;

fn number<T: TryFrom<i64>>(v: impl Into<i64>) -> Result<T, TransportError> {
    v.into().try_into().map_err(|_| invalid())
}
fn receiver(
    peer: &Option<tl::enums::Peer>,
    id: Option<i64>,
) -> Result<Option<Receiver>, TransportError> {
    match (peer, id) {
        (Some(p), Some(saved_id)) => Ok(Some(Receiver {
            peer: super::peer(p),
            saved_id,
        })),
        (None, None) => Ok(None),
        _ => Err(invalid()),
    }
}
fn parse(bot: BotId, action: &tl::enums::MessageAction) -> Result<Change, TransportError> {
    use tl::enums::MessageAction as A;
    let (gift, kind) = match action {
        A::StarGift(v) => (
            &v.gift,
            Kind::NativeRegular(NativeRegular {
                name_hidden: v.name_hidden,
                saved: v.saved,
                converted: v.converted,
                upgraded: v.upgraded,
                refunded: v.refunded,
                can_upgrade: v.can_upgrade,
                prepaid_upgrade: v.prepaid_upgrade,
                upgrade_separate: v.upgrade_separate,
                auction_acquired: v.auction_acquired,
                message: v.message.as_ref().map(observation::message).transpose()?,
                convert_stars: v.convert_stars.map(number).transpose()?,
                upgrade_message_id: v.upgrade_msg_id.map(MessageId),
                upgrade_stars: v.upgrade_stars.map(number).transpose()?,
                sender: v.from_id.as_ref().map(super::peer),
                receiver: receiver(&v.peer, v.saved_id)?,
                prepaid_upgrade_hash: v.prepaid_upgrade_hash.clone(),
                gift_message_id: v.gift_msg_id.map(MessageId),
                assigned_to: v.to_id.as_ref().map(super::peer),
                gift_number: v.gift_num.map(number).transpose()?,
            }),
        ),
        A::StarGiftUnique(v) => (
            &v.gift,
            Kind::NativeUnique(NativeUnique {
                upgrade: v.upgrade,
                transferred: v.transferred,
                saved: v.saved,
                refunded: v.refunded,
                prepaid_upgrade: v.prepaid_upgrade,
                assigned: v.assigned,
                from_offer: v.from_offer,
                craft: v.craft,
                name_hidden: v.name_hidden,
                can_export_at: v.can_export_at.map(number).transpose()?,
                transfer_stars: v.transfer_stars.map(number).transpose()?,
                sender: v.from_id.as_ref().map(super::peer),
                receiver: receiver(&v.peer, v.saved_id)?,
                resale_amount: v
                    .resale_amount
                    .as_ref()
                    .map(observation::price)
                    .transpose()?,
                can_transfer_at: v.can_transfer_at.map(number).transpose()?,
                can_resell_at: v.can_resell_at.map(number).transpose()?,
                drop_original_details_stars: v
                    .drop_original_details_stars
                    .map(number)
                    .transpose()?,
                can_craft_at: v.can_craft_at.map(number).transpose()?,
                message: v.message.as_ref().map(observation::message).transpose()?,
            }),
        ),
        A::StarGiftPurchaseOffer(v) => (
            &v.gift,
            Kind::NativeOffer {
                accepted: v.accepted,
                declined: v.declined,
                price: observation::price(&v.price)?,
                expires_at: number(v.expires_at)?,
            },
        ),
        A::StarGiftPurchaseOfferDeclined(v) => (
            &v.gift,
            Kind::NativeOfferDeclined {
                expired: v.expired,
                price: observation::price(&v.price)?,
            },
        ),
        _ => return Err(invalid()),
    };
    let change = Change {
        bot,
        gift: observation::gift(bot, gift)?,
        kind,
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes: io::encoded(action, MAX_RESPONSE_BYTES)?,
        },
    };
    change.validate(bot)?;
    Ok(change)
}
pub(super) fn service(bot: BotId, action: &tl::enums::MessageAction) -> Option<Change> {
    parse(bot, action).ok()
}
pub(super) fn matches(action: &tl::enums::MessageAction) -> bool {
    matches!(
        action,
        tl::enums::MessageAction::StarGift(_)
            | tl::enums::MessageAction::StarGiftUnique(_)
            | tl::enums::MessageAction::StarGiftPurchaseOffer(_)
            | tl::enums::MessageAction::StarGiftPurchaseOfferDeclined(_)
    )
}
