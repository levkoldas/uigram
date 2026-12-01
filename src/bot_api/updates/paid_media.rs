use super::*;
use crate::bot_api::paid_media as wire;
use crate::{
    model::MediaKind,
    paid_media::{Data, Item, MAX_DATA_BYTES, Purchase, Received},
};

fn raw(value: &Value, remaining: usize) -> Result<Data, UpdateError> {
    let bytes = crate::codec::encode_bounded(value, remaining).map_err(|e| {
        if remaining < MAX_DATA_BYTES && e.io_error_kind() == Some(std::io::ErrorKind::FileTooLarge)
        {
            invalid("paid-media data exceeds resource limits")
        } else {
            invalid("invalid paid-media data")
        }
    })?;
    Ok(Data {
        format: RawFormat::BotApi,
        bytes: bytes.into(),
    })
}
fn item(value: &Value, bot: BotId, remaining: usize) -> Result<Item, UpdateError> {
    let kind = str_field(value, "type")?;
    if kind.is_empty() || kind.len() > 128 {
        return Err(invalid("invalid paid-media type"));
    }
    Ok(match kind {
        "preview" => {
            let (width, height, video_duration) =
                wire::preview(value).ok_or_else(|| invalid("invalid paid-media preview value"))?;
            Item::Preview {
                width,
                height,
                video_duration,
                raw: raw(value, remaining)?,
            }
        }
        "photo" | "video" | "live_photo" => {
            let field = &value[kind];
            let valid = match kind {
                "photo" => wire::photo(field, None).is_some(),
                "video" => wire::video(field, None),
                // LivePhoto carries its video fields directly. Its static photo
                // is optional, unlike the array in PaidMediaPhoto.
                _ => {
                    wire::video(field, None)
                        && field
                            .get("photo")
                            .filter(|v| !v.is_null())
                            .is_none_or(|value| wire::photo(value, None).is_some())
                }
            };
            if !valid {
                return Err(invalid("paid media has no media details"));
            }
            let raw = raw(value, remaining)?;
            Item::Media {
                kind: Some(match kind {
                    "photo" => MediaKind::Photo,
                    "video" => MediaKind::Video,
                    _ => MediaKind::LivePhoto,
                }),
                observation: Some(Box::new(
                    crate::bot_api::received_media::message(bot, value)
                        .map_err(|_| invalid("invalid paid-media observation"))?
                        .ok_or_else(|| invalid("missing paid-media observation"))?,
                )),
                raw,
            }
        }
        _ => Item::Unknown {
            raw: raw(value, remaining)?,
        },
    })
}
pub(super) fn caption(
    value: &Value,
) -> Result<(String, crate::text::ReceivedEntities), UpdateError> {
    if value.get("text").is_some_and(|v| !v.is_null()) {
        return Err(invalid("paid-media message has text instead of a caption"));
    }
    Ok(super::text::message_text(value)?.into_parts())
}
pub(super) fn observed(value: &Value, bot: BotId) -> Result<Option<Received>, UpdateError> {
    let Some(raw) = value.get("paid_media").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    if wire::CONFLICTING_MESSAGE_FIELDS
        .iter()
        .any(|key| wire::has_field(value, key))
    {
        return Err(invalid("paid media has conflicting message fields"));
    }
    let stars = raw["star_count"]
        .as_u64()
        .filter(|&stars| (1..=i64::MAX as u64).contains(&stars))
        .ok_or_else(|| invalid("invalid paid-media price"))?;
    let values = raw["paid_media"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= crate::paid_media::MAX_RECEIVED_ITEMS)
        .ok_or_else(|| invalid("invalid paid-media items"))?;
    let flag = |key: &str| {
        value
            .get(key)
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_bool()
                    .ok_or_else(|| invalid("invalid paid-message flag"))
            })
            .transpose()
    };
    let caption_above = flag("show_caption_above_media")?;
    let protected = flag("has_protected_content")?;
    let mut items = Vec::with_capacity(values.len());
    let mut remaining = MAX_DATA_BYTES;
    for value in values {
        let item = item(value, bot, remaining)?;
        remaining -= item.raw().bytes.len();
        items.push(item);
    }
    for item in &mut items {
        if let Item::Media {
            observation: Some(media),
            ..
        } = item
        {
            media.caption_above = caption_above;
            media.protected = protected;
        }
    }
    Ok(Some(Received { stars, items }))
}
pub(super) fn purchase(value: &Value) -> Result<Event, UpdateError> {
    let purchase = Purchase {
        buyer: required_user(value.get("from"))?,
        payload: string(value, "paid_media_payload")?,
    };
    purchase.validate().map_err(|e| invalid(&e.to_string()))?;
    Ok(Event::PaidMediaPurchased {
        purchase: Box::new(purchase),
    })
}
