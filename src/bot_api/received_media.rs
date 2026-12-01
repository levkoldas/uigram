//! Incoming HTTP media, including fields newer than the published SDK baseline.
use crate::{
    event::{RawFormat, RawUpdate},
    model::{BotId, MediaKind, ValidationError, valid_bot_api_file_id},
    receipt::Protocol,
    received_media::{invalid, *},
};
use serde::{Serialize, Serializer, de::DeserializeOwned};
use serde_json::Value;

fn present<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    v.get(key).filter(|v| !v.is_null())
}
fn optional<T: DeserializeOwned>(v: &Value, key: &str) -> Result<Option<T>, ValidationError> {
    present(v, key)
        .map(|v| T::deserialize(v).map_err(|_| invalid()))
        .transpose()
}
fn required<T: DeserializeOwned>(v: &Value, key: &str) -> Result<T, ValidationError> {
    optional(v, key)?.ok_or_else(invalid)
}
fn string<'a>(v: &'a Value, key: &str) -> Result<&'a str, ValidationError> {
    present(v, key).and_then(Value::as_str).ok_or_else(invalid)
}
fn optional_string<'a>(
    v: &'a Value,
    key: &str,
    valid: impl FnOnce(&str) -> bool,
) -> Result<Option<&'a str>, ValidationError> {
    present(v, key)
        .map(|value| {
            let value = value.as_str().ok_or_else(invalid)?;
            valid(value).then_some(value).ok_or_else(invalid)
        })
        .transpose()
}
fn media_text<'a>(v: &'a Value, key: &str) -> Result<Option<&'a str>, ValidationError> {
    optional_string(v, key, |value| value.len() <= 4096)
}
fn file_ids(v: &Value) -> Result<(&str, &str), ValidationError> {
    let file_id = string(v, "file_id")?;
    let unique_id = string(v, "file_unique_id")?;
    if !valid_bot_api_file_id(file_id) || !valid_bot_api_file_id(unique_id) {
        return Err(invalid());
    }
    Ok((file_id, unique_id))
}
fn identity((file_id, unique_id): (&str, &str)) -> Identity {
    Identity::BotApi {
        file_id: file_id.to_owned(),
        unique_id: unique_id.to_owned(),
    }
}
fn file_size(v: &Value) -> Result<Option<u64>, ValidationError> {
    let size = optional(v, "file_size")?;
    if size.is_some_and(|size| size >= 1u64 << 52) {
        return Err(invalid());
    }
    Ok(size)
}
fn dimensions(v: &Value) -> Result<(Option<u32>, Option<u32>), ValidationError> {
    Ok((Some(required(v, "width")?), Some(required(v, "height")?)))
}
fn number(v: &Value, key: &str) -> Result<Number, ValidationError> {
    Number::new(f64::from(required::<u32>(v, key)?))
}
fn push(files: &mut Vec<File>, file: File) -> Result<(), ValidationError> {
    if files.len() >= MAX_FILES {
        return Err(invalid());
    }
    files.push(file);
    Ok(())
}
struct PhotoSize<'a> {
    ids: (&'a str, &'a str),
    dimensions: (Option<u32>, Option<u32>),
    size: Option<u64>,
}
impl<'a> PhotoSize<'a> {
    fn parse(v: &'a Value) -> Result<Self, ValidationError> {
        Ok(Self {
            ids: file_ids(v)?,
            dimensions: dimensions(v)?,
            size: file_size(v)?,
        })
    }

    fn matches_alias(&self, alias: &Self) -> bool {
        // Accept a rotated file ID without mistaking it for a different rendition.
        self.ids.1 == alias.ids.1
            && self.dimensions == alias.dimensions
            && self.size.zip(alias.size).is_none_or(|(a, b)| a == b)
    }

    fn into_file(self, role: Role) -> File {
        File {
            role,
            kind: MediaKind::Photo,
            identity: identity(self.ids),
            info: Info {
                width: self.dimensions.0,
                height: self.dimensions.1,
                size: self.size,
                ..Default::default()
            },
        }
    }
}
fn thumbnail(v: &Value) -> Result<Option<PhotoSize<'_>>, ValidationError> {
    present(v, "thumbnail").map(PhotoSize::parse).transpose()
}
fn photo_sizes(v: &Value, limit: usize) -> Result<&[Value], ValidationError> {
    v.as_array()
        .filter(|v| v.len() <= limit)
        .map(Vec::as_slice)
        .ok_or_else(invalid)
}
fn photos(files: &mut Vec<File>, sizes: &[Value], role: Role) -> Result<(), ValidationError> {
    for v in sizes {
        files.push(PhotoSize::parse(v)?.into_file(role));
    }
    Ok(())
}
fn sticker(v: &Value) -> Result<Sticker, ValidationError> {
    let kind = match string(v, "type")? {
        "regular" => StickerKind::Regular,
        "mask" => StickerKind::Mask,
        "custom_emoji" => StickerKind::CustomEmoji,
        other if !other.is_empty() && other.len() <= 128 => StickerKind::Unknown(other.into()),
        _ => return Err(invalid()),
    };
    let mask = present(v, "mask_position")
        .map(|v| {
            Ok::<_, ValidationError>(Mask {
                point: match string(v, "point")? {
                    "forehead" => crate::sticker::MaskPoint::Forehead,
                    "eyes" => crate::sticker::MaskPoint::Eyes,
                    "mouth" => crate::sticker::MaskPoint::Mouth,
                    "chin" => crate::sticker::MaskPoint::Chin,
                    _ => return Err(invalid()),
                },
                x: required(v, "x_shift")?,
                y: required(v, "y_shift")?,
                scale: required(v, "scale")?,
            })
        })
        .transpose()?;
    Ok(Sticker {
        kind,
        animated: Some(required(v, "is_animated")?),
        video: Some(required(v, "is_video")?),
        emoji: media_text(v, "emoji")?.map(str::to_owned),
        set: optional_string(v, "set_name", valid_bot_api_file_id)?
            .map(|name| StickerSet::Name(name.to_owned())),
        mask,
        custom_emoji: optional_string(v, "custom_emoji_id", valid_bot_api_file_id)?
            .map(|id| EmojiId::BotApi(id.to_owned())),
        text_color: optional(v, "needs_repainting")?,
        free: None,
    })
}
fn file(
    files: &mut Vec<File>,
    v: &Value,
    role: Role,
    kind: MediaKind,
) -> Result<(), ValidationError> {
    let ids = file_ids(v)?;
    let mut info = Info {
        size: file_size(v)?,
        ..Default::default()
    };
    if matches!(
        kind,
        MediaKind::Video | MediaKind::Audio | MediaKind::Document | MediaKind::Animation
    ) {
        info.file_name = media_text(v, "file_name")?.map(str::to_owned);
    }
    if !matches!(kind, MediaKind::Sticker | MediaKind::VideoNote) {
        info.mime_type = media_text(v, "mime_type")?.map(str::to_owned);
    }
    match kind {
        MediaKind::Video | MediaKind::Animation | MediaKind::LivePhoto => {
            (info.width, info.height) = dimensions(v)?;
            info.duration = Some(number(v, "duration")?);
        }
        MediaKind::Audio | MediaKind::Voice => {
            info.duration = Some(number(v, "duration")?);
            if kind == MediaKind::Audio {
                info.title = media_text(v, "title")?.map(str::to_owned);
                info.performer = media_text(v, "performer")?.map(str::to_owned);
            }
        }
        MediaKind::VideoNote => {
            let length = required(v, "length")?;
            info.width = Some(length);
            info.height = Some(length);
            info.duration = Some(number(v, "duration")?);
        }
        MediaKind::Sticker => {
            (info.width, info.height) = dimensions(v)?;
            info.sticker = Some(sticker(v)?);
        }
        _ => {}
    }
    push(
        files,
        File {
            role,
            kind: if kind == MediaKind::LivePhoto {
                MediaKind::Video
            } else {
                kind
            },
            identity: identity(ids),
            info,
        },
    )?;
    if !matches!(kind, MediaKind::LivePhoto | MediaKind::Voice)
        && let Some(thumbnail) = thumbnail(v)?
    {
        push(files, thumbnail.into_file(Role::Thumbnail))?;
    }
    if kind == MediaKind::Video
        && let Some(value) = present(v, "cover")
    {
        let sizes = photo_sizes(value, MAX_FILES - files.len())?;
        photos(files, sizes, Role::Cover)?;
    }
    if kind == MediaKind::Video
        && let Some(values) = present(v, "qualities")
    {
        let values = photo_sizes(values, MAX_FILES - files.len())?;
        for value in values {
            let (width, height) = dimensions(value)?;
            let info = Info {
                size: file_size(value)?,
                codec: Some(media_text(value, "codec")?.ok_or_else(invalid)?.to_owned()),
                width,
                height,
                ..Default::default()
            };
            push(
                files,
                File {
                    role: Role::AlternativeVideo,
                    kind: MediaKind::Video,
                    identity: identity(file_ids(value)?),
                    info,
                },
            )?;
        }
    }
    if kind == MediaKind::Sticker
        && let Some(value) = present(v, "premium_animation")
    {
        // File.file_path is server-specific transport data, never a reusable file ID.
        push(
            files,
            File {
                role: Role::PremiumAnimation,
                kind: MediaKind::Animation,
                identity: identity(file_ids(value)?),
                info: Info {
                    size: file_size(value)?,
                    ..Default::default()
                },
            },
        )?;
    }
    Ok(())
}

fn animation_document_alias(animation: &Value, document: &Value) -> Result<(), ValidationError> {
    if file_ids(animation)?.1 != file_ids(document)?.1
        || file_size(animation)?
            .zip(file_size(document)?)
            .is_some_and(|(a, b)| a != b)
    {
        return Err(invalid());
    }
    media_text(document, "file_name")?;
    media_text(document, "mime_type")?;
    thumbnail(document)?;
    Ok(())
}

struct Selected<'a> {
    main: (&'static str, &'a Value),
    alias: Option<(&'static str, &'a Value)>,
}
impl Serialize for Selected<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(std::iter::once(self.main).chain(self.alias))
    }
}

/// Select a single bounded still-photo array from a LivePhoto and its optional
/// Message-level alias. Both spellings must identify the same renditions.
pub(super) fn live_photo_still<'a>(
    live: &'a Value,
    alias: Option<&'a Value>,
) -> Result<Option<&'a Value>, ValidationError> {
    let primary = present(live, "photo");
    let alias = alias.filter(|value| !value.is_null());
    let Some(still) = primary.or(alias) else {
        return Ok(None);
    };
    let sizes = photo_sizes(still, MAX_FILES)?;
    if primary.is_some()
        && let Some(alias) = alias
    {
        let aliases = photo_sizes(alias, MAX_FILES)?;
        if sizes.len() != aliases.len() {
            return Err(invalid());
        }
        for (size, alias) in sizes.iter().zip(aliases) {
            if !PhotoSize::parse(size)?.matches_alias(&PhotoSize::parse(alias)?) {
                return Err(invalid());
            }
        }
    }
    Ok(Some(still))
}

/// Extract ordinary media without changing message/caption event routing. Paid
/// and rich messages retain their separate domains; unknown fields remain raw.
pub fn message(bot: BotId, value: &Value) -> Result<Option<Received>, ValidationError> {
    // Keep alphabetical order in the selected raw object, with each primary
    // field preceding its documented compatibility alias.
    let mut fields = [
        ("animation", MediaKind::Animation),
        ("audio", MediaKind::Audio),
        ("document", MediaKind::Document),
        ("live_photo", MediaKind::LivePhoto),
        ("photo", MediaKind::Photo),
        ("sticker", MediaKind::Sticker),
        ("video", MediaKind::Video),
        ("video_note", MediaKind::VideoNote),
        ("voice", MediaKind::Voice),
    ]
    .into_iter()
    .filter_map(|(name, kind)| present(value, name).map(|v| (name, kind, v)));
    let Some((field, kind, v)) = fields.next() else {
        return Ok(None);
    };
    let alias = match fields.next() {
        None => None,
        Some((name, alias_kind, alias)) => {
            if fields.next().is_some() {
                return Err(invalid());
            }
            match (kind, alias_kind) {
                (MediaKind::Animation, MediaKind::Document) => animation_document_alias(v, alias)?,
                (MediaKind::LivePhoto, MediaKind::Photo) => {}
                _ => return Err(invalid()),
            }
            Some((name, alias))
        }
    };
    let spoiler = optional(value, "has_media_spoiler")?;
    let caption_above = optional(value, "show_caption_above_media")?;
    let protected = optional(value, "has_protected_content")?;
    let album = optional_string(value, "media_group_id", valid_bot_api_file_id)?
        .map(|id| AlbumId::BotApi(id.to_owned()));
    let mut received = project_selected(bot, kind, (field, v), alias)?;
    received.spoiler = spoiler;
    received.caption_above = caption_above;
    received.protected = protected;
    received.album = album;
    received.validate()?;
    Ok(Some(received))
}

/// Project an already selected field without building a synthetic message.
/// The caller supplies the enclosing metadata and validates the observation.
pub(super) fn project_selected(
    bot: BotId,
    kind: MediaKind,
    main: (&'static str, &Value),
    alias: Option<(&'static str, &Value)>,
) -> Result<Received, ValidationError> {
    if bot.0 <= 0 {
        return Err(invalid());
    }
    let (_, v) = main;
    let playback_timestamp = if kind == MediaKind::Video {
        optional(v, "start_timestamp")?
    } else {
        None
    };
    let mut files = Vec::new();
    match kind {
        MediaKind::Photo => photos(&mut files, photo_sizes(v, MAX_FILES)?, Role::Main)?,
        MediaKind::LivePhoto => {
            if let Some(photo) = live_photo_still(v, alias.map(|(_, value)| value))? {
                photos(&mut files, photo_sizes(photo, MAX_FILES - 1)?, Role::Main)?;
            }
            file(&mut files, v, Role::CompanionVideo, kind)?;
        }
        _ => file(&mut files, v, Role::Main, kind)?,
    }
    let raw = RawUpdate {
        format: RawFormat::BotApi,
        bytes: crate::codec::encode_bounded(&Selected { main, alias }, MAX_BYTES)
            .map_err(|_| invalid())?
            .into(),
    };
    Ok(Received {
        bot,
        protocol: Protocol::BotApi,
        kind,
        files,
        spoiler: None,
        caption_above: None,
        protected: None,
        no_premium: None,
        ttl_seconds: None,
        playback_timestamp,
        album: None,
        origin: None,
        raw,
    })
}
