use super::{UpdateError, invalid, message_id, optional_field};
use crate::{
    event::{Event, RawFormat},
    gift::{Gift, MAX_RESPONSE_BYTES, service::*},
    model::{BotId, Peer},
    transport::RawResponse,
};
use serde::de::DeserializeOwned;
use serde_json::Value;

fn optional<T: DeserializeOwned>(v: &Value, key: &str) -> Result<Option<T>, UpdateError> {
    optional_field(v, key, "invalid gift service field")
}
fn field<T: DeserializeOwned>(v: &Value, key: &str) -> Result<T, UpdateError> {
    optional(v, key)?.ok_or_else(|| invalid("missing gift service field"))
}
pub(super) fn event(
    bot: BotId,
    value: &Value,
    sender: Option<Peer>,
    edited: bool,
    outgoing: bool,
) -> Result<Option<Event>, UpdateError> {
    let mut fields = ["gift", "gift_upgrade_sent", "unique_gift"]
        .into_iter()
        .filter_map(|k| value.get(k).filter(|v| !v.is_null()).map(|v| (k, v)));
    let Some((name, v)) = fields.next() else {
        return Ok(None);
    };
    if fields.next().is_some()
        || ["ephemeral_message_id", "receiver_user"]
            .iter()
            .any(|k| value.get(*k).is_some_and(|v| !v.is_null()))
    {
        return Err(invalid("ambiguous or ephemeral gift service"));
    }
    let bytes = crate::codec::encode_bounded(v, MAX_RESPONSE_BYTES)
        .map_err(|_| invalid("gift service exceeds size limit"))?;
    let message = super::super::gift::message(v).map_err(|_| invalid("invalid gift message"))?;
    let (gift, kind) = if name == "unique_gift" {
        let origin: String = field(v, "origin")?;
        let origin = match origin.as_str() {
            "upgrade" => Origin::Upgrade,
            "transfer" => Origin::Transfer,
            "resale" => Origin::Resale,
            "gifted_upgrade" => Origin::GiftedUpgrade,
            "offer" => Origin::Offer,
            _ => Origin::Unknown(origin),
        };
        (
            Gift::Unique(Box::new(
                super::super::gift::unique(bot, &v["gift"])
                    .map_err(|_| invalid("invalid unique gift"))?,
            )),
            Kind::HttpUnique(HttpUnique {
                origin,
                message,
                is_private: optional(v, "is_private")?,
                last_resale_currency: optional(v, "last_resale_currency")?,
                last_resale_amount: optional(v, "last_resale_amount")?,
                owned_gift_id: optional(v, "owned_gift_id")?,
                transfer_star_count: optional(v, "transfer_star_count")?,
                next_transfer_date: optional(v, "next_transfer_date")?,
            }),
        )
    } else {
        (
            Gift::Regular(Box::new(
                super::super::gift::regular(bot, &v["gift"])
                    .map_err(|_| invalid("invalid regular gift"))?,
            )),
            Kind::HttpRegular(HttpRegular {
                upgrade_sent: name == "gift_upgrade_sent",
                owned_gift_id: optional(v, "owned_gift_id")?,
                convert_star_count: optional(v, "convert_star_count")?,
                prepaid_upgrade_star_count: optional(v, "prepaid_upgrade_star_count")?,
                is_upgrade_separate: optional(v, "is_upgrade_separate")?,
                can_be_upgraded: optional(v, "can_be_upgraded")?,
                message,
                is_private: optional(v, "is_private")?,
                unique_gift_number: optional(v, "unique_gift_number")?,
            }),
        )
    };
    let change = Change {
        bot,
        gift,
        kind,
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes: bytes.into(),
        },
    };
    change
        .validate(bot)
        .map_err(|_| invalid("invalid gift service metadata"))?;
    Ok(Some(Event::GiftChanged {
        id: message_id(value, "message_id")?,
        sender,
        change: Box::new(change),
        edited,
        outgoing,
    }))
}
