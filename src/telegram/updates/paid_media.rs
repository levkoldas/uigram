use super::*;
use crate::paid_media::{Data, Item, MAX_DATA_BYTES, Purchase, Received};

fn raw(value: &impl Serializable, remaining: usize) -> Option<Data> {
    Some(Data {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes: super::super::io::encoded(value, remaining).ok()?,
    })
}

type Context = (BotId, Option<(Peer, MessageId)>);
fn item(
    value: &tl::enums::MessageExtendedMedia,
    context: Context,
    remaining: usize,
) -> Option<Item> {
    Some(match value {
        tl::enums::MessageExtendedMedia::Preview(v) => {
            let (width, height, video_duration) = super::super::paid_media::preview(v)?;
            Item::Preview {
                width,
                height,
                video_duration,
                raw: raw(value, remaining)?,
            }
        }
        tl::enums::MessageExtendedMedia::Media(v) => {
            use crate::model::MediaKind;
            let (bot, origin) = context;
            let observation =
                crate::telegram::received_media::media_bounded(bot, &v.media, origin, remaining)
                    .ok()?;
            let (kind, raw) = if let Some(media) = &observation {
                let kind = matches!(
                    media.kind,
                    MediaKind::Photo | MediaKind::Video | MediaKind::LivePhoto
                )
                .then_some(media.kind);
                // Both retain the same boxed MessageMedia at the same TL layer.
                let raw = Data {
                    format: media.raw.format.clone(),
                    bytes: media.raw.bytes.clone(),
                };
                (kind, raw)
            } else {
                (None, raw(&v.media, remaining)?)
            };
            Item::Media {
                kind,
                observation: observation.map(Box::new),
                raw,
            }
        }
    })
}

fn items(values: &[tl::enums::MessageExtendedMedia], context: Context) -> Option<Vec<Item>> {
    if values.is_empty() || values.len() > crate::paid_media::MAX_RECEIVED_ITEMS {
        return None;
    }
    let mut items = Vec::with_capacity(values.len());
    let mut remaining = MAX_DATA_BYTES;
    for value in values {
        let item = item(value, context, remaining)?;
        remaining -= item.raw().bytes.len();
        items.push(item);
    }
    Some(items)
}

pub(super) fn observed(
    value: &tl::types::MessageMediaPaidMedia,
    parent: &tl::types::Message,
    bot: BotId,
    origin: Option<(Peer, MessageId)>,
) -> Option<Received> {
    let stars = u64::try_from(value.stars_amount)
        .ok()
        .filter(|&stars| stars != 0)?;
    let mut value = Received {
        stars,
        items: items(&value.extended_media, (bot, origin))?,
    };
    for item in &mut value.items {
        if let Item::Media {
            observation: Some(media),
            ..
        } = item
        {
            media.caption_above = Some(parent.invert_media);
            media.protected = Some(parent.noforwards);
            media.album = parent
                .grouped_id
                .map(crate::received_media::AlbumId::Native);
        }
    }
    Some(value)
}

pub(super) fn update(
    value: &tl::enums::Update,
    bot: BotId,
) -> Option<(Option<Target>, Option<UserId>, Event)> {
    match value {
        tl::enums::Update::BotPurchasedPaidMedia(v) => {
            let purchase = Purchase {
                buyer: UserId(v.user_id),
                payload: v.payload.clone(),
            };
            purchase.validate().ok()?;
            // A server billing notice is not a message from the buyer. The
            // application can resolve its payload; no destination is provided.
            Some((
                None,
                None,
                Event::PaidMediaPurchased {
                    purchase: Box::new(purchase),
                },
            ))
        }
        tl::enums::Update::MessageExtendedMedia(v) => {
            let peer = peer(&v.peer);
            if v.msg_id <= 0 || peer.bare_id() <= 0 {
                return None;
            }
            let items = items(&v.extended_media, (bot, Some((peer, MessageId(v.msg_id)))))?;
            Some((
                Some(Target::Chat {
                    peer,
                    thread: None,
                    business_connection: None,
                    direct_topic: None,
                    native_topic: None,
                }),
                None,
                Event::ExtendedMediaChanged {
                    id: MessageId(v.msg_id),
                    items,
                },
            ))
        }
        _ => None,
    }
}
