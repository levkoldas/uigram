//! HTTP wallet card and transfer observation decoders.
use crate::{
    event::RawFormat,
    model::BotId,
    receipt::{BoundedSequence, HttpObject, Protocol},
    transport::{RawResponse, TransportError},
    wallet::*,
};
use serde::{
    Deserialize,
    de::{DeserializeOwned, DeserializeSeed, IgnoredAny},
};
use serde_json::{Value, value::RawValue};
fn required<T: DeserializeOwned>(v: &Value, key: &str) -> Result<T, TransportError> {
    T::deserialize(v.get(key).ok_or_else(invalid)?).map_err(|_| invalid())
}
fn optional<T: DeserializeOwned>(v: &Value, key: &str) -> Result<Option<T>, TransportError> {
    v.get(key)
        .filter(|v| !v.is_null())
        .map(|v| T::deserialize(v).map_err(|_| invalid()))
        .transpose()
}
fn raw(v: &Value) -> Result<RawResponse, TransportError> {
    Ok(RawResponse {
        format: RawFormat::BotApi,
        bytes: crate::codec::encode_bounded(v, MAX_RESPONSE_BYTES)
            .map_err(|_| invalid())?
            .into(),
    })
}
pub fn nft(bot: BotId, v: &Value) -> Result<Nft, TransportError> {
    let nft = project_nft(bot, v)?;
    nft.validate(bot, Protocol::BotApi)?;
    Ok(nft)
}

#[derive(Deserialize)]
struct WireAttribute {
    trait_type: String,
    value: String,
}

#[derive(Deserialize)]
#[serde(transparent)]
struct WireAttributes(#[serde(deserialize_with = "attributes")] Vec<Attribute>);

fn attributes<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Vec<Attribute>, D::Error> {
    BoundedSequence::new(
        MAX_ATTRIBUTES,
        |HttpObject(v): HttpObject<WireAttribute>| Attribute {
            trait_type: v.trait_type,
            value: v.value,
        },
    )
    .deserialize(de)
}

#[derive(Deserialize)]
struct WireNft<G> {
    address: String,
    collection_address: Option<String>,
    index: String,
    name: String,
    description: String,
    attributes: Option<WireAttributes>,
    gift: Option<G>,
}

impl<G> WireNft<G> {
    fn project(
        self,
        gift: impl FnOnce(G) -> Result<crate::gift::Unique, TransportError>,
    ) -> Result<Nft, TransportError> {
        Ok(Nft {
            address: self.address,
            collection_address: self.collection_address,
            index: self.index,
            name: Some(self.name),
            description: Some(self.description),
            attributes: self.attributes.map(|WireAttributes(rows)| rows),
            gift: self.gift.map(|v| gift(v).map(Box::new)).transpose()?,
            native: None,
        })
    }
}

fn project_nft(bot: BotId, v: &Value) -> Result<Nft, TransportError> {
    // The widget already has the gift's Value; avoid deserializing a second copy.
    let HttpObject(wire) =
        HttpObject::<WireNft<IgnoredAny>>::deserialize(v).map_err(|_| invalid())?;
    wire.project(|_| super::gift::unique(bot, &v["gift"]))
}

#[derive(Deserialize)]
struct WireCard<'a> {
    address: String,
    amount: String,
    #[serde(borrow)]
    stickers: &'a RawValue,
    background_nft_address: Option<String>,
}

#[derive(Deserialize)]
struct WireSticker<'a> {
    position: HttpObject<crate::story::Position>,
    #[serde(borrow)]
    nft: HttpObject<WireNft<&'a RawValue>>,
}

pub(super) fn card_from_raw(bot: BotId, raw: &RawValue) -> Result<Card, TransportError> {
    let json = raw.get();
    if json.len() > MAX_RESPONSE_BYTES {
        return Err(invalid());
    }
    super::updates::payload::check_unique_fields(json).map_err(|_| invalid())?;
    let HttpObject(wire): HttpObject<WireCard<'_>> =
        serde_json::from_str(json).map_err(|_| invalid())?;
    let mut decoder = serde_json::Deserializer::from_str(wire.stickers.get());
    let stickers = BoundedSequence::try_new(
        MAX_STICKERS,
        |HttpObject(v): HttpObject<WireSticker<'_>>| {
            let nft = v.nft.0.project(|gift| {
                let gift = serde_json::from_str(gift.get()).map_err(|_| invalid())?;
                super::gift::unique(bot, &gift)
            })?;
            Ok::<_, TransportError>(CardSticker {
                position: v.position.0,
                native_corner_radius_present: None,
                nft,
            })
        },
    )
    .deserialize(&mut decoder)
    .map_err(|_| invalid())?;
    Ok(make_card(
        bot,
        wire.address,
        wire.amount,
        stickers,
        wire.background_nft_address,
        RawResponse {
            format: RawFormat::BotApi,
            bytes: bytes::Bytes::copy_from_slice(json.as_bytes()),
        },
    ))
}

pub fn card(bot: BotId, v: &Value) -> Result<Card, TransportError> {
    let rows = v
        .get("stickers")
        .and_then(Value::as_array)
        .ok_or_else(invalid)?;
    if rows.len() > MAX_STICKERS {
        return Err(invalid());
    }
    let raw = raw(v)?;
    let mut stickers = Vec::with_capacity(rows.len());
    for v in rows {
        let HttpObject(position) = required(v, "position")?;
        stickers.push(CardSticker {
            position,
            native_corner_radius_present: None,
            nft: project_nft(bot, v.get("nft").ok_or_else(invalid)?)?,
        });
    }
    let card = make_card(
        bot,
        required(v, "address")?,
        required(v, "amount")?,
        stickers,
        optional(v, "background_nft_address")?,
        raw,
    );
    card.validate_for(bot, Protocol::BotApi)?;
    Ok(card)
}

fn make_card(
    bot: BotId,
    address: String,
    amount: String,
    stickers: Vec<CardSticker>,
    background_address: Option<String>,
    raw: RawResponse,
) -> Card {
    Card {
        address,
        amount,
        details: Some(Box::new(CardDetails {
            bot,
            data: CardData::Http {
                stickers,
                background_address,
            },
            raw,
        })),
    }
}
pub fn transfer(bot: BotId, v: &Value) -> Result<Transfer, TransportError> {
    let string = |key| v.get(key).and_then(Value::as_str).ok_or_else(invalid);
    let transaction_id = string("transaction_id")?;
    let peer_address = string("peer_address")?;
    let amount = string("amount")?;
    let comment = v
        .get("comment")
        .filter(|value| !value.is_null())
        .map(|value| value.as_str().ok_or_else(invalid))
        .transpose()?;
    let raw = raw(v)?;
    let transfer = Transfer {
        bot,
        transaction_id: transaction_id.into(),
        peer_address: peer_address.into(),
        amount: amount.into(),
        comment: Comment::Http {
            plain_text: comment.map(str::to_owned),
        },
        raw,
    };
    transfer.validate(bot)?;
    Ok(transfer)
}
