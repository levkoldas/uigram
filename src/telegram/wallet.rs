//! Native wallet card and transfer observations through published Grammers types.
use crate::{
    event::RawFormat,
    model::BotId,
    receipt::Protocol,
    story::Position,
    transport::{RawResponse, TransportError},
    wallet::*,
};
use grammers_client::tl::{self, Serializable};
fn raw(v: &impl Serializable) -> Result<RawResponse, TransportError> {
    Ok(RawResponse {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes: super::io::encoded(v, MAX_RESPONSE_BYTES)?,
    })
}
pub fn nft(bot: BotId, v: &tl::enums::wallet::NftItem) -> Result<Nft, TransportError> {
    let nft = project_nft(bot, v)?;
    nft.validate(bot, Protocol::Native)?;
    Ok(nft)
}

fn project_nft(bot: BotId, v: &tl::enums::wallet::NftItem) -> Result<Nft, TransportError> {
    let tl::enums::wallet::NftItem::Item(v) = v;
    let attributes = v
        .attributes
        .as_ref()
        .map(|attributes| {
            if attributes.len() > MAX_ATTRIBUTES {
                return Err(invalid());
            }
            Ok(attributes
                .iter()
                .map(|v| {
                    let tl::enums::wallet::NftAttribute::Attribute(v) = v;
                    Attribute {
                        trait_type: v.trait_type.clone(),
                        value: v.value.clone(),
                    }
                })
                .collect())
        })
        .transpose()?;
    let gift = v
        .gift
        .as_ref()
        .map(|v| match super::gift::gift(bot, v)? {
            crate::gift::Gift::Unique(v) => Ok(v),
            _ => Err(invalid()),
        })
        .transpose()?;
    Ok(Nft {
        address: v.address.clone(),
        collection_address: v.collection_address.clone(),
        index: v.index.clone(),
        name: v.name.clone(),
        description: v.description.clone(),
        attributes,
        gift,
        native: Some(NativeNft {
            owner_address: v.owner_address.clone(),
            image: v.image.as_ref().map(raw).transpose()?,
            image_small: v.image_small.as_ref().map(raw).transpose()?,
            content_url: v.content_url.as_ref().map(raw).transpose()?,
            lottie: v.lottie.as_ref().map(raw).transpose()?,
            extra_json: v.extra.as_ref().map(|v| {
                let tl::enums::DataJson::Json(v) = v;
                v.data.clone()
            }),
        }),
    })
}
pub fn card(bot: BotId, value: &tl::enums::wallet::Card) -> Result<Card, TransportError> {
    let tl::enums::wallet::Card::Card(v) = value;
    if v.stickers.as_ref().is_some_and(|v| v.len() > MAX_STICKERS) {
        return Err(invalid());
    }
    let raw = raw(value)?;
    let stickers = v
        .stickers
        .as_ref()
        .map(|stickers| {
            let mut projected = Vec::with_capacity(stickers.len());
            for v in stickers {
                let tl::enums::wallet::CardSticker::Sticker(v) = v;
                let tl::enums::MediaAreaCoordinates::Coordinates(p) = &v.coordinates;
                projected.push(CardSticker {
                    position: Position {
                        x_percentage: p.x,
                        y_percentage: p.y,
                        width_percentage: p.w,
                        height_percentage: p.h,
                        rotation_angle: p.rotation,
                        corner_radius_percentage: p.radius.unwrap_or(0.0),
                    },
                    native_corner_radius_present: Some(p.radius.is_some()),
                    nft: project_nft(bot, &v.nft)?,
                });
            }
            Ok::<_, TransportError>(projected)
        })
        .transpose()?;
    let card = Card {
        address: v.address.clone(),
        amount: v.balance.to_string(),
        details: Some(Box::new(CardDetails {
            bot,
            data: CardData::Native {
                stickers,
                background: v
                    .bg_nft_item
                    .as_ref()
                    .map(|v| project_nft(bot, v).map(Box::new))
                    .transpose()?,
            },
            raw,
        })),
    };
    card.validate_for(bot, Protocol::Native)?;
    Ok(card)
}
pub fn transfer(bot: BotId, value: &tl::enums::MessageAction) -> Result<Transfer, TransportError> {
    let tl::enums::MessageAction::GramTransfer(v) = value else {
        return Err(invalid());
    };
    let transfer = Transfer {
        bot,
        transaction_id: v.transaction_id.clone(),
        peer_address: v.peer_address.clone(),
        amount: v.amount.to_string(),
        comment: Comment::Native {
            text: v.comment.clone(),
            encrypted: v.comment_encrypted,
        },
        raw: raw(value)?,
    };
    transfer.validate(bot)?;
    Ok(transfer)
}
