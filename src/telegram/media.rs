//! Prepare outgoing media and decode received media for the native adapter.

mod upload;

use super::GrammersTransport;
use crate::{model::*, transport::TransportError};
use crate::{
    plan::ActionBatch,
    receipt::{MediaPart, MediaSlot},
    transfer::upload::{Batch, MeasuredReader, UploadPart},
};
use grammers_client::tl;

const LIVE_VIDEO_BYTES: u64 = 10 * 1024 * 1024;

fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}

pub(super) fn validate(bot: BotId, media: &Media) -> Result<(), TransportError> {
    if let MediaSource::Url(url) = &media.source {
        crate::text::validate_url(url, &["http", "https"]).map_err(|e| invalid(&e.to_string()))?;
    }
    if media.kind == MediaKind::VideoNote
        && media.width.zip(media.height).is_some_and(|(w, h)| w != h)
    {
        return Err(invalid("video notes require square dimensions"));
    }
    media
        .options
        .validate_bot(bot)
        .map_err(|e| invalid(&e.to_string()))?;
    media
        .options
        .validate(media)
        .map_err(|e| invalid(&e.to_string()))?;
    if media
        .options
        .start_timestamp
        .is_some_and(|v| v > i32::MAX as u64)
    {
        return Err(invalid("native video playback offset must fit i32"));
    }
    if let Some(cover) = &media.options.cover {
        match cover {
            MediaSource::Stored(_) | MediaSource::BotApi(_) => {
                return Err(invalid(
                    "native cover requires an upload, URL or native photo reference",
                ));
            }
            MediaSource::Reference(reference) => {
                super::references::validate_reference(bot, reference)?;
            }
            MediaSource::Url(url)
                if url::Url::parse(url).ok().is_none_or(|url| {
                    !matches!(url.scheme(), "http" | "https") || url.host_str().is_none()
                }) =>
            {
                return Err(invalid("invalid video cover URL"));
            }
            _ => {}
        }
    }
    if matches!(media.kind, MediaKind::Audio | MediaKind::Voice)
        && media
            .duration_seconds
            .is_some_and(|v| !v.is_finite() || v < 0.0 || v.ceil() > i32::MAX as f64)
    {
        return Err(invalid(
            "native audio duration must round up into a nonnegative i32",
        ));
    }
    if matches!(media.source, MediaSource::Stored(_)) {
        return Err(TransportError::Unsupported(
            "stored media requires assets::AssetTransport".into(),
        ));
    }
    if matches!(media.source, MediaSource::BotApi(_)) {
        return Err(TransportError::Unsupported(
            "HTTP file IDs cannot be used as native media references".into(),
        ));
    }
    if let MediaSource::Reference(reference) = &media.source {
        super::references::validate_reference(bot, reference)?;
        if reference.kind != media.kind
            && !(media.kind == MediaKind::LivePhoto && reference.kind == MediaKind::Photo)
        {
            return Err(invalid("native media reference has a different media kind"));
        }
    }
    if media.kind == MediaKind::LivePhoto && media.live_photo_video.is_none() {
        return Err(TransportError::Invalid(
            "live photo requires a paired video source".into(),
        ));
    }
    if let Some(video) = &media.live_photo_video {
        match video {
            MediaSource::Reference(video)
                if media.kind == MediaKind::LivePhoto
                    && video.bot == bot
                    && video.kind == MediaKind::Video =>
            {
                super::references::validate_reference(bot, video)?;
            }
            MediaSource::Reference(_) => {
                return Err(TransportError::Invalid("invalid live photo video".into()));
            }
            MediaSource::File(_) | MediaSource::Bytes { .. }
                if media.kind == MediaKind::LivePhoto =>
            {
                if media
                    .duration_seconds
                    .is_none_or(|d| !d.is_finite() || d <= 0.0 || d > 10.0)
                    || media.width.is_none_or(|w| w <= 0)
                    || media.height.is_none_or(|h| h <= 0)
                {
                    return Err(invalid(
                        "uploaded live-photo video requires a duration in (0, 10] seconds, width and height",
                    ));
                }
            }
            _ => {
                return Err(TransportError::Unsupported(
                    "native live-photo video requires uploaded bytes/files or a native video reference".into(),
                ));
            }
        }
    }
    if matches!(
        media.kind,
        MediaKind::Video | MediaKind::VideoNote | MediaKind::Animation
    ) && !matches!(media.source, MediaSource::Reference(_))
        && (media.duration_seconds.is_none() || media.width.is_none() || media.height.is_none())
    {
        return Err(TransportError::Invalid(
            "uploaded video requires duration, width and height".into(),
        ));
    }
    if matches!(media.kind, MediaKind::Audio | MediaKind::Voice)
        && !matches!(media.source, MediaSource::Reference(_))
        && media.duration_seconds.is_none()
    {
        return Err(TransportError::Invalid(
            "uploaded audio requires duration".into(),
        ));
    }
    if matches!(media.source, MediaSource::Url(_))
        && !matches!(media.kind, MediaKind::Photo | MediaKind::Document)
    {
        return Err(TransportError::Unsupported(
            "use uploaded or reusable media to preserve audio/video/live-photo type metadata"
                .into(),
        ));
    }
    for (video, part, source) in media.parts() {
        // Thumbnail bytes already passed the model's JPEG and size checks.
        if part != MediaPart::Thumbnail
            && let MediaSource::Bytes { data, .. } = source
        {
            upload::length(data.len() as u64, video.then_some(LIVE_VIDEO_BYTES))?;
        }
    }
    Ok(())
}

/// Match a converted upload or a caller-supplied native reference. Empty
/// credentials can reach reference recovery only for the exact source slot.
pub(super) fn matches_collection_item(
    bot: BotId,
    media: &Media,
    wire: &tl::enums::InputMedia,
) -> bool {
    fn usable(
        bot: BotId,
        kind: MediaKind,
        source: &MediaSource,
        id: i64,
        hash: i64,
        token: &[u8],
    ) -> bool {
        if id == 0 || token.len() > MediaReference::MAX_REFERENCE_BYTES {
            return false;
        }
        let MediaSource::Reference(reference) = source else {
            return !token.is_empty();
        };
        reference.id == id
            && (reference.kind == kind
                || kind == MediaKind::LivePhoto && reference.kind == MediaKind::Photo)
            && super::references::validate_reference(bot, reference).is_ok()
            && (!token.is_empty()
                || reference.access_hash == hash && reference.file_reference.is_empty())
    }

    let document = |kind, source: &MediaSource, value: &tl::enums::InputDocument| {
        matches!(value, tl::enums::InputDocument::Document(doc)
            if usable(bot, kind, source, doc.id, doc.access_hash, &doc.file_reference))
    };
    let photo = |kind, source: &MediaSource, value: &tl::enums::InputPhoto| {
        matches!(value, tl::enums::InputPhoto::Photo(photo)
            if usable(bot, kind, source, photo.id, photo.access_hash, &photo.file_reference))
    };
    match wire {
        tl::enums::InputMedia::Photo(value) => {
            matches!(media.kind, MediaKind::Photo | MediaKind::LivePhoto)
                && value.live_photo == (media.kind == MediaKind::LivePhoto)
                && value.spoiler == media.spoiler
                && value.ttl_seconds.is_none()
                && photo(media.kind, &media.source, &value.id)
                && if value.live_photo {
                    value
                        .video
                        .as_ref()
                        .zip(media.live_photo_video.as_ref())
                        .is_some_and(|(video, source)| document(MediaKind::Video, source, video))
                } else {
                    value.video.is_none()
                }
        }
        tl::enums::InputMedia::Document(value) => {
            matches!(
                media.kind,
                MediaKind::Video | MediaKind::Audio | MediaKind::Document
            ) && value.spoiler == media.spoiler
                && value.ttl_seconds.is_none()
                && document(media.kind, &media.source, &value.id)
                && match (&media.options.cover, &value.video_cover) {
                    (None, None) => true,
                    (Some(source), Some(cover)) => photo(MediaKind::Photo, source, cover),
                    _ => false,
                }
                && match (media.options.start_timestamp, value.video_timestamp) {
                    (None, None) => true,
                    (Some(expected), Some(observed)) => u64::try_from(observed) == Ok(expected),
                    _ => false,
                }
        }
        _ => false,
    }
}

/// Check file-backed upload lengths and thumbnails before committing a plan.
pub(super) async fn preflight(actions: ActionBatch<'_>) -> Result<(), TransportError> {
    for message in actions.iter().filter_map(|action| action.media_message()) {
        for media in message.content.media_items() {
            for (video, part, source) in media.parts() {
                if matches!(source, MediaSource::Bytes { .. }) {
                    continue;
                }
                if part == MediaPart::Thumbnail {
                    crate::media_options::load_thumbnail(source).await?;
                    continue;
                }
                let size = match source {
                    MediaSource::File(path) => crate::local_file::regular_len(path.clone())
                        .await
                        .map_err(upload::source_error)?,
                    _ => continue,
                };
                upload::length(size, video.then_some(LIVE_VIDEO_BYTES))?;
            }
        }
    }
    Ok(())
}

pub(super) fn document(reference: &MediaReference) -> tl::enums::InputDocument {
    tl::types::InputDocument {
        id: reference.id,
        access_hash: reference.access_hash,
        file_reference: reference.file_reference.to_vec(),
    }
    .into()
}

/// Media upload attributes preserve Telegram's distinct media types.
pub fn attributes(media: &Media) -> Vec<tl::enums::DocumentAttribute> {
    let mut attributes = Vec::new();
    if let Some(name) = &media.filename {
        attributes.push(
            tl::types::DocumentAttributeFilename {
                file_name: name.clone(),
            }
            .into(),
        );
    }
    if matches!(media.kind, MediaKind::Audio | MediaKind::Voice) {
        attributes.push(
            tl::types::DocumentAttributeAudio {
                voice: media.kind == MediaKind::Voice,
                duration: media.duration_seconds.unwrap_or_default().ceil() as i32,
                title: media.title.clone(),
                performer: media.performer.clone(),
                waveform: media
                    .options
                    .native
                    .waveform
                    .as_ref()
                    .map(|v| v.as_packed().to_vec()),
            }
            .into(),
        );
    }
    if matches!(
        media.kind,
        MediaKind::Video | MediaKind::VideoNote | MediaKind::Animation
    ) {
        attributes.push(
            tl::types::DocumentAttributeVideo {
                round_message: media.kind == MediaKind::VideoNote,
                supports_streaming: media
                    .options
                    .supports_streaming
                    .or(media.options.native.video.supports_streaming)
                    .unwrap_or(true),
                nosound: media
                    .options
                    .native
                    .video
                    .no_sound
                    .unwrap_or(media.kind == MediaKind::Animation),
                duration: media.duration_seconds.unwrap_or_default(),
                w: media.width.unwrap_or_default(),
                h: media.height.unwrap_or_default(),
                preload_prefix_size: media
                    .options
                    .native
                    .video
                    .preload_prefix_size
                    .map(|v| v as i32),
                video_start_ts: media
                    .options
                    .native
                    .video
                    .preview_timestamp
                    .map(|v| v.get()),
                video_codec: media.options.native.video.codec.clone(),
            }
            .into(),
        );
    }
    if media.kind == MediaKind::Animation {
        attributes.push(tl::enums::DocumentAttribute::Animated);
    }
    if media.kind == MediaKind::Sticker {
        attributes.push(
            tl::types::DocumentAttributeSticker {
                mask: media
                    .options
                    .native
                    .sticker
                    .as_ref()
                    .is_some_and(|v| v.mask),
                alt: media
                    .options
                    .native
                    .sticker
                    .as_ref()
                    .map(|v| v.alternative.clone())
                    .unwrap_or_default(),
                stickerset: media
                    .options
                    .native
                    .sticker
                    .as_ref()
                    .and_then(|v| v.set.as_ref())
                    .map(|set| match set {
                        crate::sticker::SetId::Name(name) => tl::types::InputStickerSetShortName {
                            short_name: name.clone(),
                        }
                        .into(),
                        crate::sticker::SetId::Native { id, access_hash } => {
                            tl::types::InputStickerSetId {
                                id: *id,
                                access_hash: *access_hash,
                            }
                            .into()
                        }
                    })
                    .unwrap_or(tl::enums::InputStickerSet::Empty),
                mask_coords: media
                    .options
                    .native
                    .sticker
                    .as_ref()
                    .and_then(|v| v.mask_position.as_ref())
                    .map(super::sticker::mask),
            }
            .into(),
        );
    }
    if let Some(size) = media.options.native.image_size {
        attributes.push(
            tl::types::DocumentAttributeImageSize {
                w: size.width as i32,
                h: size.height as i32,
            }
            .into(),
        );
    }
    if media.options.native.has_stickers {
        attributes.push(tl::enums::DocumentAttribute::HasStickers);
    }
    attributes
}

// Keep the upload/conversion boundary injectable without adding a public client
// abstraction. Tests exercise the same preparation path as the real transport.
struct Conversion {
    business: Option<String>,
    peer: tl::enums::InputPeer,
}
impl Default for Conversion {
    fn default() -> Self {
        Self {
            business: None,
            peer: tl::enums::InputPeer::Empty,
        }
    }
}
impl Conversion {
    fn request(&self, media: tl::enums::InputMedia) -> tl::functions::messages::UploadMedia {
        tl::functions::messages::UploadMedia {
            business_connection_id: self.business.clone(),
            peer: self.peer.clone(),
            media,
        }
    }
}

/// Upload-only slot identity; attachment names become owned only in progress events.
#[derive(Clone, Copy, Default)]
pub(super) struct UploadSlot<'a> {
    part: crate::receipt::MediaPart,
    attachment: Option<UploadAttachment<'a>>,
    video: bool,
}

#[derive(Clone, Copy)]
enum UploadAttachment<'a> {
    Named(&'a str),
    Paid(usize),
    Poll(crate::poll::AttachmentSlot),
}

impl<'a> UploadSlot<'a> {
    pub(super) fn named(name: &'a str) -> Self {
        Self {
            attachment: Some(UploadAttachment::Named(name)),
            ..Default::default()
        }
    }

    fn into_media_slot(self) -> MediaSlot {
        MediaSlot {
            part: self.part,
            attachment: self.attachment.map(|attachment| match attachment {
                UploadAttachment::Named(name) => name.to_owned(),
                UploadAttachment::Paid(index) => crate::paid_media::slot(index),
                UploadAttachment::Poll(slot) => slot.to_string(),
            }),
            video: self.video,
        }
    }
}

trait Io: Sync {
    fn is_business(&self) -> bool {
        false
    }
    fn conversion_request(
        &self,
        media: tl::enums::InputMedia,
    ) -> tl::functions::messages::UploadMedia {
        Conversion::default().request(media)
    }
    fn upload(
        &self,
        source: &MediaSource,
        filename: Option<&str>,
        progress: &mut Batch,
        slot: UploadSlot<'_>,
        limit: Option<u64>,
    ) -> impl Future<Output = Result<tl::enums::InputFile, TransportError>> + Send;
    fn convert(
        &self,
        request: tl::functions::messages::UploadMedia,
        sources: Vec<&MediaReference>,
    ) -> impl Future<Output = Result<tl::enums::MessageMedia, TransportError>> + Send;
}

fn before_send(error: TransportError) -> TransportError {
    match error {
        // Conversion stores media, but never posts a message or edits a target.
        TransportError::Uncertain(_) => {
            TransportError::Retryable("media conversion response lost before send".into())
        }
        TransportError::NotFound => invalid("media conversion target unavailable before send"),
        TransportError::NotModified => invalid("media conversion did not return reusable media"),
        other => other,
    }
}

fn converted_credentials(bot: BotId, id: i64, dc: i32, token: &[u8]) -> bool {
    bot.0 > 0
        && id != 0
        && dc > 0
        && (1..=MediaReference::MAX_REFERENCE_BYTES).contains(&token.len())
}

fn converted_photo(bot: BotId, raw: tl::enums::Photo) -> Option<tl::enums::InputPhoto> {
    let tl::enums::Photo::Photo(raw) = raw else {
        return None;
    };
    converted_credentials(bot, raw.id, raw.dc_id, &raw.file_reference).then(|| {
        tl::types::InputPhoto {
            id: raw.id,
            access_hash: raw.access_hash,
            file_reference: raw.file_reference,
        }
        .into()
    })
}

fn converted_document(
    bot: BotId,
    kind: MediaKind,
    raw: tl::enums::Document,
) -> Option<tl::types::InputDocument> {
    let tl::enums::Document::Document(raw) = raw else {
        return None;
    };
    (converted_credentials(bot, raw.id, raw.dc_id, &raw.file_reference)
        && super::received_media::document_kind(&raw) == kind)
        .then_some(tl::types::InputDocument {
            id: raw.id,
            access_hash: raw.access_hash,
            file_reference: raw.file_reference,
        })
}

fn converted_video(
    bot: BotId,
    raw: tl::enums::MessageMedia,
) -> Result<tl::enums::InputDocument, TransportError> {
    if let tl::enums::MessageMedia::Document(raw) = raw
        && let Some(raw) = raw.document
        && let Some(video) = converted_document(bot, MediaKind::Video, raw)
    {
        return Ok(video.into());
    }
    Err(invalid(
        "Telegram did not return a reusable live-photo video",
    ))
}

fn invalid_conversion() -> TransportError {
    invalid("Telegram returned invalid or mismatched reusable media")
}

async fn convert_media(
    io: &impl Io,
    media: &Media,
    input: tl::enums::InputMedia,
) -> Result<tl::enums::MessageMedia, TransportError> {
    let sources = super::references::media_sources(std::iter::once(media));
    io.convert(io.conversion_request(input), sources)
        .await
        .map_err(before_send)
}

async fn reusable_for_send(
    io: &impl Io,
    bot: BotId,
    media: &Media,
    mut input: tl::enums::InputMedia,
) -> Result<tl::enums::InputMedia, TransportError> {
    // Convert the main file, not its presentation. The final send still has
    // the original cover source and can renew it on a definite rejection.
    let (cover, timestamp) = match &mut input {
        tl::enums::InputMedia::UploadedDocument(v) => {
            (v.video_cover.take(), v.video_timestamp.take())
        }
        tl::enums::InputMedia::DocumentExternal(v) => {
            (v.video_cover.take(), v.video_timestamp.take())
        }
        _ => (None, None),
    };
    match convert_media(io, media, input).await? {
        tl::enums::MessageMedia::Photo(raw)
            if matches!(media.kind, MediaKind::Photo | MediaKind::LivePhoto)
                && raw.live_photo == (media.kind == MediaKind::LivePhoto) =>
        {
            let id = raw
                .photo
                .and_then(|photo| converted_photo(bot, photo))
                .ok_or_else(invalid_conversion)?;
            let video = if raw.live_photo {
                let video = raw
                    .video
                    .and_then(|video| converted_document(bot, MediaKind::Video, video))
                    .ok_or_else(|| invalid("Telegram omitted the reusable live-photo companion"))?;
                if let Some(MediaSource::Reference(expected)) = &media.live_photo_video
                    && video.id != expected.id
                {
                    return Err(invalid(
                        "Telegram returned a different live-photo companion",
                    ));
                }
                Some(video.into())
            } else {
                None
            };
            Ok(tl::types::InputMediaPhoto {
                spoiler: media.spoiler,
                live_photo: raw.live_photo,
                id,
                ttl_seconds: None,
                video,
            }
            .into())
        }
        tl::enums::MessageMedia::Document(raw) => {
            let id = raw
                .document
                .and_then(|document| converted_document(bot, media.kind, document))
                .ok_or_else(invalid_conversion)?;
            Ok(tl::types::InputMediaDocument {
                spoiler: media.spoiler,
                id: id.into(),
                video_cover: cover,
                video_timestamp: timestamp,
                ttl_seconds: None,
                query: None,
            }
            .into())
        }
        _ => Err(invalid_conversion()),
    }
}

async fn prepare_for_send(
    io: &impl Io,
    bot: BotId,
    content: &Content,
    progress: &mut Batch,
    slot: UploadSlot<'_>,
) -> Result<tl::enums::InputMedia, TransportError> {
    match content {
        Content::Media { media, .. } => {
            prepare_media_for_send(io, bot, media, progress, slot).await
        }
        Content::Widget(widget) => super::widget::input(bot, widget),
        Content::Geo(value) => super::location::input(value),
        Content::Checklist(list) => Ok(super::checklist::input(list)?.into()),
        Content::Game(game) => Ok(super::game::input(game)?.into()),
        Content::Invoice(value) => Ok(super::invoice::message_media(value)?.into()),
        Content::Contact(value) => Ok(contact(value)?.into()),
        Content::Venue(value) => Ok(venue(value)?.into()),
        Content::Location {
            latitude,
            longitude,
        } => Ok(static_location(*latitude, *longitude)),
        Content::Text { .. } | Content::Rich(_) | Content::Poll(_) | Content::PaidMedia(_) => {
            Err(invalid("text has no media"))
        }
    }
}

async fn prepare_media_for_send(
    io: &impl Io,
    bot: BotId,
    media: &Media,
    progress: &mut Batch,
    slot: UploadSlot<'_>,
) -> Result<tl::enums::InputMedia, TransportError> {
    let input = prepare_media(io, bot, media, progress, slot).await?;
    if matches!(
        input,
        tl::enums::InputMedia::UploadedPhoto(_)
            | tl::enums::InputMedia::UploadedDocument(_)
            | tl::enums::InputMedia::PhotoExternal(_)
            | tl::enums::InputMedia::DocumentExternal(_)
    ) && io.is_business()
    {
        return reusable_for_send(io, bot, media, input).await;
    }
    Ok(input)
}

async fn prepare_reusable(
    io: &impl Io,
    bot: BotId,
    media: &Media,
    progress: &mut Batch,
    slot: UploadSlot<'_>,
) -> Result<MediaReference, TransportError> {
    let input = prepare_media(io, bot, media, progress, slot).await?;
    let raw = convert_media(io, media, input).await?;
    // Only rich attachment receipts retain the download rendition. Direct TL
    // sends move the decoded token instead of projecting a download reference.
    match &raw {
        tl::enums::MessageMedia::Photo(photo) => photo
            .photo
            .as_ref()
            .and_then(|value| super::download::photo_value(bot, value, photo.live_photo, None)),
        tl::enums::MessageMedia::Document(document) => {
            super::download::document_reference(bot, document, None)
        }
        _ => None,
    }
    .filter(|r| r.kind == media.kind && r.is_reusable_by(bot))
    .ok_or_else(invalid_conversion)
}

/// Albums always convert uploads and external URLs before the final send. Already
/// reusable photos/documents retain both identity and Live Photo companion.
async fn prepare_album_item(
    io: &impl Io,
    bot: BotId,
    media: &Media,
    progress: &mut Batch,
    slot: UploadSlot<'_>,
) -> Result<tl::enums::InputMedia, TransportError> {
    let input = prepare_media(io, bot, media, progress, slot).await?;
    if matches!(
        input,
        tl::enums::InputMedia::Photo(_) | tl::enums::InputMedia::Document(_)
    ) {
        return Ok(input);
    }
    reusable_for_send(io, bot, media, input).await
}

async fn prepare_paid(
    io: &impl Io,
    bot: BotId,
    paid: &crate::paid_media::Outgoing,
    progress: &mut Batch,
) -> Result<super::paid_media::Prepared, TransportError> {
    super::paid_media::validate(bot, paid)?;
    let mut media = Vec::with_capacity(paid.media.len());
    for (index, item) in paid.media.iter().enumerate() {
        media.push(
            prepare_album_item(
                io,
                bot,
                item,
                progress,
                UploadSlot {
                    attachment: Some(UploadAttachment::Paid(index)),
                    ..Default::default()
                },
            )
            .await?,
        );
    }
    super::paid_media::input(bot, paid, media)
}

/// Poll attachments share the same upload/conversion rules as ordinary media.
/// Validate every slot before starting IO, and preserve its identity through
/// Live Photo companion uploads and business conversion.
async fn prepare_poll(
    io: &impl Io,
    scope: &Scope,
    poll: &crate::poll::Outgoing,
    progress: &mut Batch,
    users: &std::collections::BTreeMap<UserId, tl::enums::InputUser>,
) -> Result<tl::enums::InputMedia, TransportError> {
    use crate::poll::Attachment;
    super::poll::validate(scope, poll)?;
    let mut resolved = std::collections::BTreeMap::new();
    for (slot, attachment) in poll.attachments() {
        let value = match attachment {
            Attachment::Link(url) => tl::types::InputMediaWebPage {
                force_large_media: false,
                force_small_media: false,
                optional: false,
                url: url.clone(),
            }
            .into(),
            Attachment::Media(media) => {
                prepare_media_for_send(
                    io,
                    scope.bot,
                    media,
                    progress,
                    UploadSlot {
                        attachment: Some(UploadAttachment::Poll(slot)),
                        ..Default::default()
                    },
                )
                .await?
            }
            Attachment::Location {
                latitude,
                longitude,
            } => static_location(*latitude, *longitude),
            Attachment::Venue(value) => venue(value)?.into(),
        };
        resolved.insert(slot, value);
    }
    Ok(super::poll::input(scope, poll, resolved, users)?.into())
}

fn uploaded(
    media: &Media,
    file: tl::enums::InputFile,
    video: Option<tl::enums::InputDocument>,
) -> tl::enums::InputMedia {
    let stickers = (!media.options.attached_stickers.is_empty()).then(|| {
        media
            .options
            .attached_stickers
            .iter()
            .map(document)
            .collect()
    });
    if matches!(media.kind, MediaKind::Photo | MediaKind::LivePhoto) {
        tl::types::InputMediaUploadedPhoto {
            spoiler: media.spoiler,
            live_photo: media.kind == MediaKind::LivePhoto,
            file,
            stickers,
            ttl_seconds: None,
            video,
        }
        .into()
    } else {
        tl::types::InputMediaUploadedDocument {
            nosound_video: matches!(media.kind, MediaKind::Video | MediaKind::VideoNote),
            force_file: media.kind == MediaKind::Document,
            spoiler: media.spoiler,
            file,
            thumb: None,
            mime_type: media.mime_type.clone(),
            attributes: attributes(media),
            stickers,
            video_cover: None,
            video_timestamp: None,
            ttl_seconds: None,
        }
        .into()
    }
}

pub(super) fn contact(value: &Contact) -> Result<tl::types::InputMediaContact, TransportError> {
    value
        .validate()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    Ok(tl::types::InputMediaContact {
        phone_number: value.phone_number.clone(),
        first_name: value.first_name.clone(),
        last_name: value.last_name.clone().unwrap_or_default(),
        vcard: value.vcard.clone().unwrap_or_default(),
    })
}
pub(super) fn venue(value: &Venue) -> Result<tl::types::InputMediaVenue, TransportError> {
    value
        .validate()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    let (provider, id) = match (&value.foursquare, &value.google_place) {
        (Some(id), None) => ("foursquare", Some(id)),
        (None, Some(id)) => ("gplaces", Some(id)),
        (None, None) => ("", None),
        (Some(_), Some(_)) => {
            return Err(TransportError::Unsupported(
                "native venues have only one provider; choose Foursquare or Google Places".into(),
            ));
        }
    };
    Ok(tl::types::InputMediaVenue {
        geo_point: tl::types::InputGeoPoint {
            lat: value.latitude,
            long: value.longitude,
            accuracy_radius: None,
        }
        .into(),
        title: value.title.clone(),
        address: value.address.clone(),
        provider: provider.into(),
        venue_id: id.map(|v| v.id.clone()).unwrap_or_default(),
        venue_type: id.and_then(|v| v.kind.clone()).unwrap_or_default(),
    })
}

fn static_location(latitude: f64, longitude: f64) -> tl::enums::InputMedia {
    tl::types::InputMediaGeoPoint {
        geo_point: tl::types::InputGeoPoint {
            lat: latitude,
            long: longitude,
            accuracy_radius: None,
        }
        .into(),
    }
    .into()
}

async fn prepare_media(
    io: &impl Io,
    bot: BotId,
    media: &Media,
    progress: &mut Batch,
    slot: UploadSlot<'_>,
) -> Result<tl::enums::InputMedia, TransportError> {
    validate(bot, media)?;
    let is_photo = matches!(media.kind, MediaKind::Photo | MediaKind::LivePhoto);
    let live_photo = media.kind == MediaKind::LivePhoto;
    let video = match &media.live_photo_video {
        Some(MediaSource::Reference(reference)) => Some(document(reference)),
        Some(source) => {
            // The photo RPC needs InputDocument, not an uploaded-file handle.
            // Convert the companion first; do not claim delivery at this stage.
            let file = io
                .upload(
                    source,
                    None,
                    progress,
                    UploadSlot {
                        video: true,
                        ..slot
                    },
                    Some(LIVE_VIDEO_BYTES),
                )
                .await?;
            let companion = Media {
                kind: MediaKind::Video,
                source: source.clone(),
                mime_type: "video/mp4".into(),
                filename: None,
                duration_seconds: media.duration_seconds,
                width: media.width,
                height: media.height,
                performer: None,
                title: None,
                spoiler: false,
                options: crate::media_options::Options {
                    native: media.options.native.clone(),
                    ..Default::default()
                },
                live_photo_video: None,
            };
            let result = io
                .convert(
                    io.conversion_request(uploaded(&companion, file, None)),
                    Vec::new(),
                )
                .await
                .map_err(before_send)?;
            Some(converted_video(bot, result)?)
        }
        None => None,
    };
    let thumb = if let Some(source) = &media.options.thumbnail {
        let source = MediaSource::Bytes {
            data: crate::media_options::load_thumbnail(source).await?,
            filename: "thumbnail.jpg".into(),
        };
        Some(
            io.upload(
                &source,
                None,
                progress,
                UploadSlot {
                    part: crate::receipt::MediaPart::Thumbnail,
                    ..slot
                },
                Some(crate::media_options::THUMBNAIL_LIMIT - 1),
            )
            .await?,
        )
    } else {
        None
    };
    let cover = if let Some(source) = &media.options.cover {
        Some(
            prepare_cover(
                io,
                bot,
                source,
                progress,
                UploadSlot {
                    part: crate::receipt::MediaPart::Cover,
                    ..slot
                },
            )
            .await?,
        )
    } else {
        None
    };
    let timestamp = media.options.start_timestamp.map(|v| v as i32);
    let file = match &media.source {
        MediaSource::Stored(_) => {
            return Err(TransportError::Unsupported(
                "stored media requires assets::AssetTransport".into(),
            ));
        }
        MediaSource::BotApi(_) => {
            return Err(TransportError::Unsupported(
                "HTTP file ID in native upload".into(),
            ));
        }
        MediaSource::Reference(reference) => {
            return Ok(if is_photo {
                tl::types::InputMediaPhoto {
                    spoiler: media.spoiler,
                    live_photo,
                    id: photo(reference),
                    ttl_seconds: None,
                    video,
                }
                .into()
            } else {
                tl::types::InputMediaDocument {
                    spoiler: media.spoiler,
                    id: document(reference),
                    video_cover: cover,
                    video_timestamp: timestamp,
                    ttl_seconds: None,
                    query: None,
                }
                .into()
            });
        }
        MediaSource::Url(url) => {
            return Ok(if is_photo {
                tl::types::InputMediaPhotoExternal {
                    spoiler: media.spoiler,
                    url: url.clone(),
                    ttl_seconds: None,
                }
                .into()
            } else {
                tl::types::InputMediaDocumentExternal {
                    spoiler: media.spoiler,
                    url: url.clone(),
                    ttl_seconds: None,
                    video_cover: cover,
                    video_timestamp: timestamp,
                }
                .into()
            });
        }
        source @ (MediaSource::File(_) | MediaSource::Bytes { .. }) => {
            io.upload(source, media.filename.as_deref(), progress, slot, None)
                .await?
        }
    };
    let mut input = uploaded(media, file, video);
    if let tl::enums::InputMedia::UploadedDocument(document) = &mut input {
        document.thumb = thumb;
        document.video_cover = cover;
        document.video_timestamp = timestamp;
    }
    Ok(input)
}

pub(super) fn photo(reference: &MediaReference) -> tl::enums::InputPhoto {
    tl::types::InputPhoto {
        id: reference.id,
        access_hash: reference.access_hash,
        file_reference: reference.file_reference.to_vec(),
    }
    .into()
}
async fn prepare_cover(
    io: &impl Io,
    bot: BotId,
    source: &MediaSource,
    progress: &mut Batch,
    slot: UploadSlot<'_>,
) -> Result<tl::enums::InputPhoto, TransportError> {
    if let MediaSource::Reference(reference) = source {
        return Ok(photo(reference));
    }
    let input = match source {
        MediaSource::Url(url) => tl::types::InputMediaPhotoExternal {
            spoiler: false,
            url: url.clone(),
            ttl_seconds: None,
        }
        .into(),
        MediaSource::Bytes { .. } | MediaSource::File(_) => tl::types::InputMediaUploadedPhoto {
            spoiler: false,
            live_photo: false,
            file: io.upload(source, None, progress, slot, None).await?,
            stickers: None,
            ttl_seconds: None,
            video: None,
        }
        .into(),
        _ => return Err(invalid("invalid native video cover source")),
    };
    let result = io
        .convert(io.conversion_request(input), Vec::new())
        .await
        .map_err(before_send)?;
    if let tl::enums::MessageMedia::Photo(raw) = result
        && !raw.live_photo
        && let Some(photo) = raw.photo.and_then(|photo| converted_photo(bot, photo))
    {
        return Ok(photo);
    }
    Err(invalid("Telegram returned an invalid video cover"))
}

impl Io for GrammersTransport {
    async fn upload(
        &self,
        source: &MediaSource,
        filename: Option<&str>,
        progress: &mut Batch,
        slot: UploadSlot<'_>,
        limit: Option<u64>,
    ) -> Result<tl::enums::InputFile, TransportError> {
        match source {
            MediaSource::File(path) => {
                self.upload_file(path, filename, progress, slot, limit)
                    .await
            }
            MediaSource::Bytes {
                data,
                filename: original,
            } => {
                let length = upload::length(data.len() as u64, limit)?;
                // Borrow the existing buffer without a second whole-file allocation.
                self.upload_reader(
                    std::io::Cursor::new(data.as_ref()),
                    length,
                    filename.unwrap_or(original).to_owned(),
                    progress,
                    slot,
                )
                .await
            }
            _ => Err(invalid("upload requires bytes or a file")),
        }
    }

    async fn convert(
        &self,
        request: tl::functions::messages::UploadMedia,
        sources: Vec<&MediaReference>,
    ) -> Result<tl::enums::MessageMedia, TransportError> {
        self.references
            .execute(
                self.bot,
                sources,
                request,
                self.reference_source.as_ref(),
                super::references::Conversion(self),
            )
            .await
    }
}

impl GrammersTransport {
    pub(super) async fn sticker_file(
        &self,
        source: &MediaSource,
        filename: Option<&str>,
        limit: u64,
        progress: &mut Batch,
    ) -> Result<tl::enums::InputFile, TransportError> {
        Io::upload(
            self,
            source,
            filename,
            progress,
            UploadSlot::named("sticker"),
            Some(limit),
        )
        .await
    }

    pub(super) async fn fresh_file(
        &self,
        source: &MediaSource,
        filename: Option<&str>,
        limit: u64,
        slot: &str,
        progress: &mut Batch,
    ) -> Result<tl::enums::InputFile, TransportError> {
        // The domain adapter owns permissions and mutation routing. Never convert
        // this upload into reusable chat media.
        Io::upload(
            self,
            source,
            filename,
            progress,
            UploadSlot::named(slot),
            Some(limit),
        )
        .await
    }

    pub(super) async fn paid_media_input(
        &self,
        scope: &Scope,
        paid: &crate::paid_media::Outgoing,
        progress: &mut Batch,
    ) -> Result<super::paid_media::Prepared, TransportError> {
        self.references
            .validate_media(self.bot, paid.media.iter().map(AsRef::as_ref))?;
        let io = self.preparation(scope).await?;
        prepare_paid(&io, self.bot, paid, progress).await
    }
    pub(super) async fn album_media(
        &self,
        scope: &Scope,
        destination: &tl::enums::InputPeer,
        items: &[crate::album::Item],
        progress: &mut Batch,
    ) -> Result<Vec<tl::enums::InputMedia>, TransportError> {
        self.business_check(scope, super::business::Need::Reply)
            .await?;
        let conversion =
            super::business::id(scope).map_or_else(Conversion::default, |id| Conversion {
                business: Some(id.into()),
                peer: destination.clone(),
            });
        let io = Preparation {
            transport: self,
            scope,
            conversion,
        };
        let mut prepared = Vec::with_capacity(items.len());
        for item in items {
            prepared.push(
                prepare_album_item(
                    &io,
                    self.bot,
                    &item.media,
                    progress,
                    UploadSlot::named(&item.key),
                )
                .await?,
            );
        }
        Ok(prepared)
    }
    async fn preparation<'a>(
        &'a self,
        scope: &'a Scope,
    ) -> Result<Preparation<'a>, TransportError> {
        let conversion = if let Some(id) = super::business::id(scope) {
            self.business_check(scope, super::business::Need::Reply)
                .await?;
            Conversion {
                business: Some(id.into()),
                peer: self.peer(scope).await?,
            }
        } else {
            Conversion::default()
        };
        Ok(Preparation {
            transport: self,
            scope,
            conversion,
        })
    }
    pub(super) async fn input_media(
        &self,
        scope: &Scope,
        content: &Content,
        progress: &mut Batch,
        slot: UploadSlot<'_>,
    ) -> Result<tl::enums::InputMedia, TransportError> {
        self.references
            .validate_media(self.bot, content.media_items())?;
        let io = self.preparation(scope).await?;
        prepare_for_send(&io, self.bot, content, progress, slot).await
    }

    pub(super) async fn prepare_poll(
        &self,
        scope: &Scope,
        poll: &crate::poll::Outgoing,
        progress: &mut Batch,
        users: &std::collections::BTreeMap<UserId, tl::enums::InputUser>,
    ) -> Result<tl::enums::InputMedia, TransportError> {
        self.references
            .validate_media(self.bot, poll.attachments().filter_map(|(_, a)| a.media()))?;
        let io = self.preparation(scope).await?;
        prepare_poll(&io, scope, poll, progress, users).await
    }

    pub(super) async fn reusable_media(
        &self,
        scope: &Scope,
        media: &Media,
        progress: &mut Batch,
        slot: UploadSlot<'_>,
    ) -> Result<MediaReference, TransportError> {
        self.references
            .validate_media(self.bot, std::iter::once(media))?;
        let io = self.preparation(scope).await?;
        prepare_reusable(&io, self.bot, media, progress, slot).await
    }

    async fn upload_file(
        &self,
        path: &std::path::Path,
        filename: Option<&str>,
        progress: &mut Batch,
        slot: UploadSlot<'_>,
        limit: Option<u64>,
    ) -> Result<tl::enums::InputFile, TransportError> {
        let (file, size) = crate::local_file::open_regular(path.to_owned())
            .await
            .map_err(upload::source_error)?;
        let length = upload::length(size, limit)?;
        let filename = filename
            .map(str::to_owned)
            .or_else(|| path.file_name().map(|s| s.to_string_lossy().into_owned()))
            .ok_or_else(|| invalid("upload requires a filename"))?;
        self.upload_reader(file, length, filename, progress, slot)
            .await
    }

    async fn upload_reader<R: tokio::io::AsyncRead + Unpin>(
        &self,
        reader: R,
        length: usize,
        filename: String,
        progress: &mut Batch,
        slot: UploadSlot<'_>,
    ) -> Result<tl::enums::InputFile, TransportError> {
        let track = progress.start(|| UploadPart::Media(slot.into_media_slot()), length as u64);
        let mut reader = MeasuredReader::new(reader, length as u64, track);
        let uploaded = upload::stage(&self.client, &mut reader, length, filename).await?;
        reader.uploaded();
        Ok(uploaded)
    }
}

struct Preparation<'a> {
    transport: &'a GrammersTransport,
    scope: &'a Scope,
    conversion: Conversion,
}
impl Io for Preparation<'_> {
    fn is_business(&self) -> bool {
        self.conversion.business.is_some()
    }
    fn conversion_request(
        &self,
        media: tl::enums::InputMedia,
    ) -> tl::functions::messages::UploadMedia {
        self.conversion.request(media)
    }
    async fn upload(
        &self,
        source: &MediaSource,
        filename: Option<&str>,
        progress: &mut Batch,
        slot: UploadSlot<'_>,
        limit: Option<u64>,
    ) -> Result<tl::enums::InputFile, TransportError> {
        self.transport
            .business_check(self.scope, super::business::Need::Reply)
            .await?;
        self.transport
            .upload(source, filename, progress, slot, limit)
            .await
    }
    async fn convert(
        &self,
        request: tl::functions::messages::UploadMedia,
        sources: Vec<&MediaReference>,
    ) -> Result<tl::enums::MessageMedia, TransportError> {
        // Upload parts and conversion run in the bot's home DC. Unlike the final
        // send/edit, UploadMedia carries the connection explicitly, without a wrapper.
        self.transport
            .business_check(self.scope, super::business::Need::Reply)
            .await?;
        self.transport.convert(request, sources).await
    }
}
