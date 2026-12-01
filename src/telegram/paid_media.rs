//! Paid collections sent as one native message through the regular screen journal.
use crate::{
    model::*,
    paid_media::{ItemEvidence, MAX_OUTGOING_ITEMS, Outgoing},
    receipt::Protocol,
    transport::TransportError,
};
use grammers_client::tl;

fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(super) fn validate(bot: BotId, paid: &Outgoing) -> Result<(), TransportError> {
    paid.validate_protocol(Protocol::Native)?;
    for media in &paid.media {
        super::media::validate(bot, media)?;
    }
    Ok(())
}
#[derive(Clone, Copy, Default)]
pub(super) struct ItemIds {
    main: i64,
    companion: Option<i64>,
}

impl ItemIds {
    fn input(value: &tl::enums::InputMedia) -> Option<Self> {
        fn document(value: &tl::enums::InputDocument) -> Option<i64> {
            match value {
                tl::enums::InputDocument::Document(v) => Some(v.id),
                _ => None,
            }
        }
        match value {
            tl::enums::InputMedia::Photo(value) => {
                let tl::enums::InputPhoto::Photo(photo) = &value.id else {
                    return None;
                };
                Some(Self {
                    main: photo.id,
                    companion: if value.live_photo {
                        Some(document(value.video.as_ref()?)?)
                    } else {
                        None
                    },
                })
            }
            tl::enums::InputMedia::Document(value) => Some(Self {
                main: document(&value.id)?,
                companion: None,
            }),
            _ => None,
        }
    }
}

pub(super) struct Prepared {
    pub(super) input: tl::types::InputMediaPaidMedia,
    // Reference renewal may change credentials, but not the media IDs.
    pub(super) ids: [ItemIds; MAX_OUTGOING_ITEMS],
}

/// Uploads are converted before constructing the paid collection. Each
/// position must match its intended kind; caller-supplied references can be
/// renewed after a definite rejection.
pub(super) fn input(
    bot: BotId,
    paid: &Outgoing,
    media: Vec<tl::enums::InputMedia>,
) -> Result<Prepared, TransportError> {
    validate(bot, paid)?;
    if media.len() != paid.media.len() {
        return Err(invalid("paid-media preparation count mismatch"));
    }
    let mut ids = [ItemIds::default(); MAX_OUTGOING_ITEMS];
    for ((ids, actual), expected) in ids.iter_mut().zip(&media).zip(&paid.media) {
        *ids = ItemIds::input(actual)
            .filter(|_| super::media::matches_collection_item(bot, expected, actual))
            .ok_or_else(|| invalid("paid-media preparation kind or reference mismatch"))?;
    }
    Ok(Prepared {
        input: tl::types::InputMediaPaidMedia {
            stars_amount: paid.stars as i64,
            extended_media: media,
            payload: paid.payload.clone(),
        },
        ids,
    })
}

pub(super) fn preview(
    value: &tl::types::MessageExtendedMediaPreview,
) -> Option<(Option<u32>, Option<u32>, Option<u32>)> {
    let width = value.w.map(u32::try_from).transpose().ok()?;
    let height = value.h.map(u32::try_from).transpose().ok()?;
    let duration = value.video_duration.map(u32::try_from).transpose().ok()?;
    crate::paid_media::valid_preview_dimensions(width, height, true)
        .then_some((width, height, duration))
}

fn unlocked(media: &tl::enums::MessageMedia, expected: ItemIds) -> Option<MediaKind> {
    let video = |value: Option<&tl::enums::Document>, id| {
        matches!(value, Some(tl::enums::Document::Document(v))
            if v.id == id && super::received_media::document_kind(v) == MediaKind::Video)
    };
    match media {
        tl::enums::MessageMedia::Photo(v)
            if !v.spoiler
                && v.ttl_seconds.unwrap_or_default() == 0
                && matches!(&v.photo, Some(tl::enums::Photo::Photo(p)) if p.id == expected.main) =>
        {
            match (v.live_photo, expected.companion) {
                (true, Some(id)) if video(v.video.as_ref(), id) => Some(MediaKind::LivePhoto),
                (false, None) if v.video.is_none() => Some(MediaKind::Photo),
                _ => None,
            }
        }
        tl::enums::MessageMedia::Document(v)
            if !v.spoiler
                && !v.voice
                && !v.round
                && v.ttl_seconds.unwrap_or_default() == 0
                && video(v.document.as_ref(), expected.main) =>
        {
            Some(MediaKind::Video)
        }
        _ => None,
    }
}

/// Borrow the matching paid payload. Neither item projections nor resend
/// credentials are required to establish publication.
pub(super) fn confirmed<'a>(
    scope: &Scope,
    remote: &RemoteMessage,
    paid: &Outgoing,
    ids: &[ItemIds; MAX_OUTGOING_ITEMS],
    response: &'a tl::enums::Updates,
) -> Result<&'a tl::types::MessageMediaPaidMedia, TransportError> {
    let uncertain = || {
        TransportError::Uncertain("paid-media send has no matching media acknowledgement".into())
    };
    let Target::Chat { thread, .. } = &scope.target else {
        return Err(uncertain());
    };
    if !matches!(remote, RemoteMessage::Chat(id) if id.0 > 0)
        || matches!(response, tl::enums::Updates::UpdateShortSentMessage(_))
            && super::topic::specific_forum_thread(*thread).is_some()
    {
        return Err(uncertain());
    }
    let mut outgoing = true;
    let Some(tl::enums::MessageMedia::PaidMedia(value)) =
        super::receipts::response_media_with(scope, remote, response, |message| {
            outgoing &= message.out;
        })
    else {
        return Err(uncertain());
    };
    if !outgoing {
        return Err(uncertain());
    }
    paid.confirm_items(
        value.stars_amount.try_into().ok(),
        &value.extended_media,
        |index, _, item| match item {
            tl::enums::MessageExtendedMedia::Preview(value) => {
                let (_, _, video_duration) = preview(value)?;
                Some(ItemEvidence::Preview { video_duration })
            }
            tl::enums::MessageExtendedMedia::Media(value) => {
                unlocked(&value.media, ids[index]).map(ItemEvidence::Full)
            }
        },
    )?;
    Ok(value)
}
