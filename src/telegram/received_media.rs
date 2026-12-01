//! Ordinary native media observations from the published layer's generated types.
use crate::{
    event::{RawFormat, RawUpdate},
    model::{BotId, MediaKind, MessageId, Peer, ValidationError},
    receipt::Protocol,
    received_media::{invalid, *},
    transfer::download::{MAX_SELECTOR_BYTES, valid_selector},
};
use grammers_client::tl;
use std::cell::OnceCell;

fn raw(v: &impl tl::Serializable, limit: usize) -> Result<RawUpdate, ValidationError> {
    Ok(RawUpdate {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes: super::io::encoded(v, limit).map_err(|_| invalid())?,
    })
}
fn nonnegative(v: i32) -> Result<u32, ValidationError> {
    v.try_into().map_err(|_| invalid())
}
// A bounded sink cannot stop Grammers from traversing a vector after the
// byte limit is reached. Bound the nested counts before requesting raw TL.
struct Bounds {
    files: usize,
    words_left: usize,
}

impl Bounds {
    fn new(raw_limit: usize) -> Self {
        Self {
            files: 0,
            words_left: raw_limit / 4,
        }
    }

    fn vector(&mut self, len: usize) -> Result<(), ValidationError> {
        // Every visited vector element has at least one four-byte TL word.
        self.words_left = self.words_left.checked_sub(len).ok_or_else(invalid)?;
        Ok(())
    }

    fn files(&mut self, count: usize) -> Result<(), ValidationError> {
        if count > MAX_FILES - self.files {
            return Err(invalid());
        }
        self.files += count;
        Ok(())
    }

    fn renditions(
        &mut self,
        photos: &[tl::enums::PhotoSize],
        videos: &[tl::enums::VideoSize],
        projected: bool,
    ) -> Result<(), ValidationError> {
        self.vector(photos.len())?;
        self.vector(videos.len())?;
        if projected {
            self.files(photos.len() + videos.len())?;
        }
        for photo in photos {
            if let tl::enums::PhotoSize::Progressive(v) = photo {
                if projected && (v.sizes.is_empty() || v.sizes.len() > MAX_FILES) {
                    return Err(invalid());
                }
                self.vector(v.sizes.len())?;
            }
        }
        for video in videos {
            let colors = match video {
                tl::enums::VideoSize::Size(_) => continue,
                tl::enums::VideoSize::EmojiMarkup(v) => &v.background_colors,
                tl::enums::VideoSize::StickerMarkup(v) => &v.background_colors,
            };
            if projected && colors.len() > MAX_INLINE_BYTES / 4 {
                return Err(invalid());
            }
            self.vector(colors.len())?;
        }
        Ok(())
    }

    fn photo(&mut self, value: &tl::enums::Photo) -> Result<(), ValidationError> {
        match value {
            tl::enums::Photo::Empty(_) => self.files(1),
            tl::enums::Photo::Photo(v) => {
                self.renditions(&v.sizes, v.video_sizes.as_deref().unwrap_or_default(), true)
            }
        }
    }

    fn document(
        &mut self,
        value: &tl::enums::Document,
        projected: bool,
    ) -> Result<(), ValidationError> {
        if projected {
            self.files(1)?;
        }
        if let tl::enums::Document::Document(v) = value {
            if projected && (v.attributes.len() > MAX_FILES || v.mime_type.len() > 4096) {
                return Err(invalid());
            }
            self.vector(v.attributes.len())?;
            self.renditions(
                v.thumbs.as_deref().unwrap_or_default(),
                v.video_thumbs.as_deref().unwrap_or_default(),
                projected,
            )?;
        }
        Ok(())
    }
}

struct Location<'a> {
    resource: NativeResource,
    id: i64,
    hash: i64,
    reference: &'a [u8],
    owned_reference: OnceCell<bytes::Bytes>,
    dc: i32,
}
impl<'a> Location<'a> {
    fn new(
        resource: NativeResource,
        id: i64,
        hash: i64,
        reference: &'a [u8],
        dc: i32,
    ) -> Result<Self, ValidationError> {
        if reference.len() > MAX_INLINE_BYTES {
            return Err(invalid());
        }
        Ok(Self {
            resource,
            id,
            hash,
            reference,
            owned_reference: OnceCell::new(),
            dc,
        })
    }
    fn identity(&self, selector: &str) -> Identity {
        Identity::Native {
            resource: self.resource,
            id: self.id,
            access_hash: self.hash,
            file_reference: self
                .owned_reference
                .get_or_init(|| bytes::Bytes::copy_from_slice(self.reference))
                .clone(),
            dc_id: self.dc,
            selector: selector.into(),
        }
    }

    fn rendition(&self, selector: &str) -> Result<Identity, ValidationError> {
        if !valid_selector(selector) {
            return Err(invalid());
        }
        Ok(self.identity(selector))
    }
}
fn sizes(
    files: &mut Vec<File>,
    values: &[tl::enums::PhotoSize],
    location: &Location<'_>,
    role: Role,
    kind: MediaKind,
    photo_metadata: Option<(i32, bool)>,
) -> Result<(), ValidationError> {
    let (date, has_stickers) = photo_metadata.map_or((None, None), |(date, has_stickers)| {
        (Some(i64::from(date)), Some(has_stickers))
    });
    for v in values {
        let mut info = Info {
            date,
            has_stickers,
            ..Default::default()
        };
        let identity = match v {
            tl::enums::PhotoSize::Empty(v) => {
                if v.r#type.len() > MAX_SELECTOR_BYTES {
                    return Err(invalid());
                }
                Identity::Unavailable {
                    native_id: Some(location.id),
                    selector: Some(v.r#type.clone()),
                }
            }
            tl::enums::PhotoSize::Size(v) => {
                info.width = Some(nonnegative(v.w)?);
                info.height = Some(nonnegative(v.h)?);
                info.size = Some(u64::from(nonnegative(v.size)?));
                location.rendition(&v.r#type)?
            }
            tl::enums::PhotoSize::Progressive(v) => {
                info.width = Some(nonnegative(v.w)?);
                info.height = Some(nonnegative(v.h)?);
                info.progressive_sizes = v
                    .sizes
                    .iter()
                    .map(|v| nonnegative(*v))
                    .collect::<Result<_, _>>()?;
                // Prefix lengths need not arrive in increasing order. The
                // original sequence is retained in the raw TL observation.
                info.progressive_sizes.sort_unstable();
                info.size = info.progressive_sizes.last().copied().map(u64::from);
                location.rendition(&v.r#type)?
            }
            tl::enums::PhotoSize::PhotoCachedSize(v) => {
                if v.bytes.len() > MAX_INLINE_BYTES {
                    return Err(invalid());
                }
                info.width = Some(nonnegative(v.w)?);
                info.height = Some(nonnegative(v.h)?);
                info.size = Some(v.bytes.len() as u64);
                Identity::Embedded {
                    encoding: InlineEncoding::CachedImage,
                    bytes: v.bytes.clone().into(),
                }
            }
            tl::enums::PhotoSize::PhotoStrippedSize(v) => {
                if v.bytes.len() > MAX_INLINE_BYTES {
                    return Err(invalid());
                }
                Identity::Embedded {
                    encoding: InlineEncoding::StrippedJpeg,
                    bytes: v.bytes.clone().into(),
                }
            }
            tl::enums::PhotoSize::PhotoPathSize(v) => {
                if v.bytes.len() > MAX_INLINE_BYTES {
                    return Err(invalid());
                }
                Identity::Embedded {
                    encoding: InlineEncoding::VectorPath,
                    bytes: v.bytes.clone().into(),
                }
            }
        };
        files.push(File {
            role,
            kind,
            identity,
            info,
        });
    }
    Ok(())
}
fn video_sizes(
    files: &mut Vec<File>,
    values: &[tl::enums::VideoSize],
    location: &Location<'_>,
    sticker: bool,
) -> Result<(), ValidationError> {
    for v in values {
        let (identity, info, premium) = match v {
            tl::enums::VideoSize::Size(v) => (
                location.rendition(&v.r#type)?,
                Info {
                    width: Some(nonnegative(v.w)?),
                    height: Some(nonnegative(v.h)?),
                    size: Some(u64::from(nonnegative(v.size)?)),
                    start_timestamp: v.video_start_ts.map(Number::new).transpose()?,
                    ..Default::default()
                },
                // The sticker's `f` rendition is a separate Lottie effect,
                // not a video preview, despite the shared TL constructor.
                sticker && v.r#type == "f",
            ),
            _ => (
                Identity::Generated {
                    raw: raw(v, MAX_INLINE_BYTES)?,
                },
                Info::default(),
                false,
            ),
        };
        let (role, kind) = if premium {
            (Role::PremiumAnimation, MediaKind::Animation)
        } else {
            (Role::VideoThumbnail, MediaKind::Video)
        };
        files.push(File {
            role,
            kind,
            identity,
            info,
        });
    }
    Ok(())
}
fn photo(
    files: &mut Vec<File>,
    value: &tl::enums::Photo,
    role: Role,
    kind: MediaKind,
) -> Result<(), ValidationError> {
    match value {
        tl::enums::Photo::Empty(v) => {
            files.push(File {
                role,
                kind,
                identity: Identity::Unavailable {
                    native_id: Some(v.id),
                    selector: None,
                },
                info: Info::default(),
            });
            Ok(())
        }
        tl::enums::Photo::Photo(v) => {
            let location = Location::new(
                NativeResource::Photo,
                v.id,
                v.access_hash,
                &v.file_reference,
                v.dc_id,
            )?;
            sizes(
                files,
                &v.sizes,
                &location,
                role,
                kind,
                Some((v.date, v.has_stickers)),
            )?;
            video_sizes(
                files,
                v.video_sizes.as_deref().unwrap_or_default(),
                &location,
                false,
            )
        }
    }
}

fn attribute_class(attribute: &tl::enums::DocumentAttribute) -> (u8, (u8, MediaKind)) {
    use tl::enums::DocumentAttribute as A;
    let generic = (0, MediaKind::Document);
    match attribute {
        A::ImageSize(_) => (1 << 0, generic),
        A::Animated => (1 << 1, (4, MediaKind::Animation)),
        A::Sticker(_) | A::CustomEmoji(_) => (1 << 2, (6, MediaKind::Sticker)),
        // A video may also carry an audio attribute for its waveform, and a
        // silent round video may also carry the animated attribute.
        A::Video(v) if v.round_message => (1 << 3, (5, MediaKind::VideoNote)),
        A::Video(_) => (1 << 3, (3, MediaKind::Video)),
        A::Audio(v) if v.voice => (1 << 4, (2, MediaKind::Voice)),
        A::Audio(_) => (1 << 4, (1, MediaKind::Audio)),
        A::Filename(_) => (1 << 5, generic),
        A::HasStickers => (1 << 6, generic),
    }
}

pub(crate) fn document_kind(v: &tl::types::Document) -> MediaKind {
    let mut best = (0, MediaKind::Document);
    for attribute in &v.attributes {
        let (_, candidate) = attribute_class(attribute);
        if candidate.1 == MediaKind::Sticker {
            return MediaKind::Sticker;
        }
        if candidate.0 > best.0 {
            best = candidate;
        }
    }
    best.1
}

/// Auxiliary adaptive-streaming and seek-preview files are not video renditions.
pub(super) fn auxiliary_video(value: &tl::enums::Document) -> bool {
    matches!(
        value,
        tl::enums::Document::Document(document)
            if ["application/x-mpegurl", "application/x-tgstoryboard", "application/x-tgstoryboardmap"]
                .iter().any(|mime| document.mime_type.eq_ignore_ascii_case(mime))
    )
}

/// Message-level kind for a main document with no identifying attributes.
pub(super) fn message_document_hint(v: &tl::types::MessageMediaDocument) -> MediaKind {
    if v.voice {
        MediaKind::Voice
    } else if v.round {
        MediaKind::VideoNote
    } else if v.video {
        MediaKind::Video
    } else {
        MediaKind::Document
    }
}

fn sticker_set(v: &tl::enums::InputStickerSet) -> Result<Option<StickerSet>, ValidationError> {
    Ok(match v {
        tl::enums::InputStickerSet::Empty => None,
        tl::enums::InputStickerSet::Id(v) => Some(StickerSet::Native {
            id: v.id,
            access_hash: v.access_hash,
        }),
        tl::enums::InputStickerSet::ShortName(v) => Some(StickerSet::Name(v.short_name.clone())),
        _ => Some(StickerSet::Special(raw(v, MAX_INLINE_BYTES)?)),
    })
}
fn mask(v: &tl::enums::MaskCoords) -> Result<Mask, ValidationError> {
    let tl::enums::MaskCoords::Coords(v) = v;
    Ok(Mask {
        point: match v.n {
            0 => crate::sticker::MaskPoint::Forehead,
            1 => crate::sticker::MaskPoint::Eyes,
            2 => crate::sticker::MaskPoint::Mouth,
            3 => crate::sticker::MaskPoint::Chin,
            _ => return Err(invalid()),
        },
        x: Number::new(v.x)?,
        y: Number::new(v.y)?,
        scale: Number::new(v.zoom)?,
    })
}
fn document(
    files: &mut Vec<File>,
    value: &tl::enums::Document,
    role: Role,
    hint: Option<MediaKind>,
) -> Result<MediaKind, ValidationError> {
    let tl::enums::Document::Document(v) = value else {
        let tl::enums::Document::Empty(v) = value else {
            unreachable!()
        };
        let kind = hint.unwrap_or(MediaKind::Document);
        files.push(File {
            role,
            kind,
            identity: Identity::Unavailable {
                native_id: Some(v.id),
                selector: None,
            },
            info: Info::default(),
        });
        return Ok(kind);
    };
    let location = Location::new(
        NativeResource::Document,
        v.id,
        v.access_hash,
        &v.file_reference,
        v.dc_id,
    )?;
    let mut info = Info {
        date: Some(i64::from(v.date)),
        mime_type: Some(v.mime_type.clone()),
        size: Some(v.size.try_into().map_err(|_| invalid())?),
        has_stickers: Some(false),
        ..Default::default()
    };
    let mut best = (0, MediaKind::Document);
    let mut image = None;
    let mut video = None;
    let mut audio_duration = None;
    let mut seen = 0u8;
    for attribute in &v.attributes {
        use tl::enums::DocumentAttribute as A;
        let (bit, candidate) = attribute_class(attribute);
        if seen & bit != 0 {
            return Err(invalid());
        }
        seen |= bit;
        if candidate.0 > best.0 {
            best = candidate;
        }
        match attribute {
            A::ImageSize(v) => image = Some(v),
            A::Video(v) => video = Some(v),
            A::Audio(v) => {
                audio_duration = Some(v.duration);
                info.title = v.title.clone();
                info.performer = v.performer.clone();
                if v.waveform
                    .as_ref()
                    .is_some_and(|v| v.len() > MAX_INLINE_BYTES)
                {
                    return Err(invalid());
                }
                info.waveform = v.waveform.clone().map(Into::into);
            }
            A::Filename(v) => info.file_name = Some(v.file_name.clone()),
            A::HasStickers => info.has_stickers = Some(true),
            A::Sticker(s) => {
                info.sticker = Some(Sticker {
                    kind: if s.mask {
                        StickerKind::Mask
                    } else {
                        StickerKind::Regular
                    },
                    animated: Some(v.mime_type.eq_ignore_ascii_case("application/x-tgsticker")),
                    video: Some(v.mime_type.eq_ignore_ascii_case("video/webm")),
                    emoji: Some(s.alt.clone()),
                    set: sticker_set(&s.stickerset)?,
                    mask: s.mask_coords.as_ref().map(mask).transpose()?,
                    custom_emoji: None,
                    text_color: None,
                    free: None,
                })
            }
            A::CustomEmoji(s) => {
                info.sticker = Some(Sticker {
                    kind: StickerKind::CustomEmoji,
                    animated: Some(v.mime_type.eq_ignore_ascii_case("application/x-tgsticker")),
                    video: Some(v.mime_type.eq_ignore_ascii_case("video/webm")),
                    emoji: Some(s.alt.clone()),
                    set: sticker_set(&s.stickerset)?,
                    mask: None,
                    custom_emoji: Some(EmojiId::Native(v.id)),
                    text_color: Some(s.text_color),
                    free: Some(s.free),
                })
            }
            _ => {}
        }
    }
    let kind = if best.1 == MediaKind::Document {
        hint.unwrap_or(best.1)
    } else {
        best.1
    };
    // A video attribute takes precedence regardless of wire attribute order.
    if let Some(v) = video {
        info.width = Some(nonnegative(v.w)?);
        info.height = Some(nonnegative(v.h)?);
        info.start_timestamp = v.video_start_ts.map(Number::new).transpose()?;
        info.codec = v.video_codec.clone();
        info.supports_streaming = Some(v.supports_streaming);
        info.no_sound = Some(v.nosound);
        info.preload_prefix_size = v.preload_prefix_size.map(nonnegative).transpose()?;
    } else if let Some(v) = image {
        info.width = Some(nonnegative(v.w)?);
        info.height = Some(nonnegative(v.h)?);
    }
    info.duration = if matches!(kind, MediaKind::Voice | MediaKind::Audio) {
        audio_duration
            .map(|v| Number::new(f64::from(nonnegative(v)?)))
            .transpose()?
    } else {
        video.map(|v| Number::new(v.duration)).transpose()?
    };
    files.push(File {
        role,
        kind,
        identity: location.identity(""),
        info,
    });
    sizes(
        files,
        v.thumbs.as_deref().unwrap_or_default(),
        &location,
        Role::Thumbnail,
        MediaKind::Photo,
        None,
    )?;
    video_sizes(
        files,
        v.video_thumbs.as_deref().unwrap_or_default(),
        &location,
        kind == MediaKind::Sticker,
    )?;
    Ok(kind)
}

/// Extract file observations from a media constructor. The caller supplies an
/// origin only for an exact ordinary message that can be refetched with this bot.
pub fn media(
    bot: BotId,
    value: &tl::enums::MessageMedia,
    origin: Option<(Peer, MessageId)>,
) -> Result<Option<Received>, ValidationError> {
    media_bounded(bot, value, origin, MAX_BYTES)
}

pub(super) fn media_bounded(
    bot: BotId,
    value: &tl::enums::MessageMedia,
    origin: Option<(Peer, MessageId)>,
    raw_limit: usize,
) -> Result<Option<Received>, ValidationError> {
    let limit = raw_limit.min(MAX_BYTES);
    let mut bounds = Bounds::new(limit);
    let evidence;
    let mut files;
    let (kind, spoiler, ttl, no_premium, playback_timestamp) = match value {
        tl::enums::MessageMedia::Photo(v) => {
            if v.live_photo != v.video.is_some() {
                return Err(invalid());
            }
            if let Some(v) = &v.photo {
                bounds.photo(v)?;
            }
            if let Some(v) = &v.video {
                bounds.document(v, true)?;
            }
            evidence = raw(value, limit)?;
            files = Vec::with_capacity(bounds.files);
            let kind = if v.live_photo {
                MediaKind::LivePhoto
            } else {
                MediaKind::Photo
            };
            if let Some(v) = &v.photo {
                photo(&mut files, v, Role::Main, kind)?;
            }
            if let Some(v) = &v.video {
                document(&mut files, v, Role::CompanionVideo, Some(MediaKind::Video))?;
            }
            (kind, v.spoiler, v.ttl_seconds, None, None)
        }
        tl::enums::MessageMedia::Document(v) => {
            if let Some(v) = &v.document {
                bounds.document(v, true)?;
            }
            let alternates = v.alt_documents.as_deref().unwrap_or_default();
            if alternates.len() > MAX_FILES {
                return Err(invalid());
            }
            bounds.vector(alternates.len())?;
            for alternate in alternates {
                bounds.document(alternate, !auxiliary_video(alternate))?;
            }
            if let Some(v) = &v.video_cover {
                bounds.photo(v)?;
            }
            evidence = raw(value, limit)?;
            files = Vec::with_capacity(bounds.files);
            let hint = message_document_hint(v);
            let kind = v
                .document
                .as_ref()
                .map(|v| document(&mut files, v, Role::Main, Some(hint)))
                .transpose()?
                .unwrap_or(hint);
            for v in alternates {
                // Keep auxiliary documents in the raw observation only.
                if !auxiliary_video(v) {
                    document(
                        &mut files,
                        v,
                        Role::AlternativeVideo,
                        Some(MediaKind::Video),
                    )?;
                }
            }
            if let Some(v) = &v.video_cover {
                photo(&mut files, v, Role::Cover, MediaKind::Photo)?;
            }
            (
                kind,
                v.spoiler,
                v.ttl_seconds,
                (kind == MediaKind::Sticker).then_some(v.nopremium),
                v.video_timestamp
                    .map(nonnegative)
                    .transpose()?
                    .map(u64::from),
            )
        }
        _ => return Ok(None),
    };
    let result = Received {
        bot,
        protocol: Protocol::Native,
        kind,
        files,
        spoiler: Some(spoiler),
        caption_above: None,
        protected: None,
        no_premium,
        ttl_seconds: ttl.map(nonnegative).transpose()?,
        playback_timestamp,
        album: None,
        origin,
        raw: evidence,
    };
    result.validate()?;
    Ok(Some(result))
}

pub(crate) fn rich_photo(
    bot: BotId,
    value: &tl::enums::Photo,
    origin: Option<(Peer, MessageId)>,
    protected: Option<bool>,
) -> Result<Received, ValidationError> {
    let mut bounds = Bounds::new(MAX_BYTES);
    bounds.photo(value)?;
    let raw = raw(value, MAX_BYTES)?;
    let mut files = Vec::with_capacity(bounds.files);
    photo(&mut files, value, Role::Main, MediaKind::Photo)?;
    rich_asset(bot, MediaKind::Photo, files, raw, origin, protected)
}
pub(crate) fn rich_document(
    bot: BotId,
    value: &tl::enums::Document,
    origin: Option<(Peer, MessageId)>,
    protected: Option<bool>,
) -> Result<Received, ValidationError> {
    let mut bounds = Bounds::new(MAX_BYTES);
    bounds.document(value, true)?;
    let raw = raw(value, MAX_BYTES)?;
    let mut files = Vec::with_capacity(bounds.files);
    let kind = document(&mut files, value, Role::Main, None)?;
    rich_asset(bot, kind, files, raw, origin, protected)
}
fn rich_asset(
    bot: BotId,
    kind: MediaKind,
    files: Vec<File>,
    raw: RawUpdate,
    origin: Option<(Peer, MessageId)>,
    protected: Option<bool>,
) -> Result<Received, ValidationError> {
    let result = Received {
        bot,
        protocol: Protocol::Native,
        kind,
        files,
        raw,
        origin,
        protected,
        spoiler: None,
        caption_above: None,
        no_premium: None,
        ttl_seconds: None,
        playback_timestamp: None,
        album: None,
    };
    result.validate()?;
    Ok(result)
}
