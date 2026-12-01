//! Bounded incoming media observations. File identities are credentials, not
//! authorization to resend protected content or access a quoted conversation.
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::{
    event::{RawFormat, RawUpdate},
    model::{BotApiFile, BotId, MediaKind, MediaReference, MessageId, Peer, ValidationError},
    receipt::{MediaReceipt, MediaSlot, Protocol, ReusableMedia},
};

pub const MAX_FILES: usize = 64;
pub const MAX_BYTES: usize = 1024 * 1024;
pub const MAX_INLINE_BYTES: usize = 64 * 1024;
pub(crate) fn invalid() -> ValidationError {
    ValidationError::ReceivedMedia
}

/// A finite wire number with exact f64 round trips and reflexive equality.
/// Signed zero is canonicalized; NaN and infinity cannot enter persisted metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Number(u64);
impl Number {
    pub fn new(value: f64) -> Result<Self, ValidationError> {
        if !value.is_finite() {
            return Err(invalid());
        }
        Ok(Self(if value == 0.0 { 0.0 } else { value }.to_bits()))
    }
    pub fn get(self) -> f64 {
        f64::from_bits(self.0)
    }
}
impl Serialize for Number {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_f64(self.get())
    }
}
impl<'de> Deserialize<'de> for Number {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::new(f64::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Main,
    CompanionVideo,
    Thumbnail,
    VideoThumbnail,
    Cover,
    AlternativeVideo,
    PremiumAnimation,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NativeResource {
    Photo,
    Document,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InlineEncoding {
    CachedImage,
    StrippedJpeg,
    VectorPath,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Identity {
    Native {
        resource: NativeResource,
        id: i64,
        access_hash: i64,
        file_reference: Bytes,
        dc_id: i32,
        selector: String,
    },
    BotApi {
        file_id: String,
        unique_id: String,
    },
    Embedded {
        encoding: InlineEncoding,
        bytes: Bytes,
    },
    /// Native generated emoji/sticker previews are descriptions, not file IDs.
    Generated {
        raw: RawUpdate,
    },
    Unavailable {
        native_id: Option<i64>,
        selector: Option<String>,
    },
}
impl std::fmt::Debug for Identity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Native { .. } => "Native([redacted])",
            Self::BotApi { .. } => "BotApi([redacted])",
            Self::Embedded { .. } => "Embedded([redacted])",
            Self::Generated { .. } => "Generated([redacted])",
            Self::Unavailable { .. } => "Unavailable",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StickerKind {
    Regular,
    Mask,
    CustomEmoji,
    Unknown(String),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StickerSet {
    Native { id: i64, access_hash: i64 },
    Name(String),
    Special(RawUpdate),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EmojiId {
    Native(i64),
    BotApi(String),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mask {
    pub point: crate::sticker::MaskPoint,
    pub x: Number,
    pub y: Number,
    /// Finite observed coefficient; unlike an outgoing mask position, it need not be positive.
    pub scale: Number,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sticker {
    pub kind: StickerKind,
    pub animated: Option<bool>,
    pub video: Option<bool>,
    pub emoji: Option<String>,
    pub set: Option<StickerSet>,
    pub mask: Option<Mask>,
    pub custom_emoji: Option<EmojiId>,
    pub text_color: Option<bool>,
    pub free: Option<bool>,
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Info {
    pub date: Option<i64>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub size: Option<u64>,
    pub duration: Option<Number>,
    pub start_timestamp: Option<Number>,
    pub file_name: Option<String>,
    pub mime_type: Option<String>,
    pub title: Option<String>,
    pub performer: Option<String>,
    pub codec: Option<String>,
    pub supports_streaming: Option<bool>,
    pub no_sound: Option<bool>,
    pub has_stickers: Option<bool>,
    pub preload_prefix_size: Option<u32>,
    pub waveform: Option<Bytes>,
    pub sticker: Option<Sticker>,
    /// Progressive photo byte counts, in ascending order.
    pub progressive_sizes: Vec<u32>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct File {
    pub role: Role,
    pub kind: MediaKind,
    pub identity: Identity,
    pub info: Info,
}
impl std::fmt::Debug for File {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceivedFile")
            .field("role", &self.role)
            .field("kind", &self.kind)
            .field("size", &self.info.size)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AlbumId {
    Native(i64),
    BotApi(String),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Received {
    pub bot: BotId,
    pub protocol: Protocol,
    pub kind: MediaKind,
    /// May be empty when the protocol supplies no available rendition.
    pub files: Vec<File>,
    pub spoiler: Option<bool>,
    pub caption_above: Option<bool>,
    pub protected: Option<bool>,
    pub no_premium: Option<bool>,
    pub ttl_seconds: Option<u32>,
    /// Playback offset on the message, distinct from native file/preview start times.
    pub playback_timestamp: Option<u64>,
    pub album: Option<AlbumId>,
    /// A confirmed ordinary native message address, when available for refresh.
    pub origin: Option<(Peer, MessageId)>,
    /// One native MessageMedia, rich-catalog Photo/Document, or selected HTTP media fields. The envelope
    /// separately retains the original full update, including unknown fields.
    pub raw: RawUpdate,
}
impl std::fmt::Debug for Received {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceivedMedia")
            .field("protocol", &self.protocol)
            .field("kind", &self.kind)
            .field("files", &self.files.len())
            .finish_non_exhaustive()
    }
}

fn raw_valid(raw: &RawUpdate, protocol: Protocol, limit: usize) -> bool {
    !raw.bytes.is_empty()
        && raw.bytes.len() <= limit
        && matches!(
            (&raw.format, protocol),
            (RawFormat::BotApi, Protocol::BotApi)
                | (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
        )
}
fn text_valid(text: &str) -> bool {
    text.len() <= 4096
}
fn opaque(text: &str) -> bool {
    !text.is_empty()
        && text_valid(text)
        && !text.chars().any(|c| c.is_control() || c.is_whitespace())
}

fn native_selector_valid(file: &File, resource: NativeResource, selector: &str) -> bool {
    use NativeResource::{Document, Photo};
    match (file.role, resource) {
        (Role::Main, Document) => {
            !matches!(file.kind, MediaKind::Photo | MediaKind::LivePhoto) && selector.is_empty()
        }
        (Role::CompanionVideo | Role::AlternativeVideo, Document) => selector.is_empty(),
        (Role::Main, Photo) => {
            matches!(file.kind, MediaKind::Photo | MediaKind::LivePhoto)
                && crate::transfer::download::valid_selector(selector)
        }
        (Role::Cover, Photo)
        | (Role::Thumbnail | Role::PremiumAnimation, Document)
        | (Role::VideoThumbnail, _) => crate::transfer::download::valid_selector(selector),
        _ => false,
    }
}

impl Received {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.bot.0 <= 0
            || self.files.len() > MAX_FILES
            || !raw_valid(&self.raw, self.protocol, MAX_BYTES)
            || self.origin.is_some_and(|(peer, id)| {
                self.protocol != Protocol::Native || peer.bare_id() <= 0 || id.0 <= 0
            })
        {
            return Err(invalid());
        }
        if let Some(album) = &self.album {
            let valid = match (self.protocol, album) {
                (Protocol::Native, AlbumId::Native(id)) => *id != 0,
                (Protocol::BotApi, AlbumId::BotApi(id)) => opaque(id),
                _ => false,
            };
            if !valid {
                return Err(invalid());
            }
        }
        let main_kind = if self.protocol == Protocol::BotApi && self.kind == MediaKind::LivePhoto {
            MediaKind::Photo
        } else {
            self.kind
        };
        let primary_role = if self.kind == MediaKind::LivePhoto {
            Role::CompanionVideo
        } else {
            Role::Main
        };
        let mut inline_bytes = 0usize;
        let mut has_primary = false;
        for file in &self.files {
            let kind_valid = match file.role {
                Role::Main => file.kind == main_kind,
                Role::CompanionVideo => {
                    self.kind == MediaKind::LivePhoto && file.kind == MediaKind::Video
                }
                Role::Thumbnail => file.kind == MediaKind::Photo,
                Role::Cover => {
                    !matches!(self.kind, MediaKind::Photo | MediaKind::LivePhoto)
                        && file.kind == MediaKind::Photo
                }
                Role::VideoThumbnail | Role::AlternativeVideo => file.kind == MediaKind::Video,
                Role::PremiumAnimation => {
                    self.kind == MediaKind::Sticker && file.kind == MediaKind::Animation
                }
            };
            if !kind_valid {
                return Err(invalid());
            }
            has_primary |= file.role == primary_role;
            let info = &file.info;
            if info.width.is_some() != info.height.is_some()
                || info.date.is_some_and(|v| v < 0)
                || info.size.is_some_and(|size| size > i64::MAX as u64)
                || [info.duration, info.start_timestamp]
                    .into_iter()
                    .flatten()
                    .any(|v| v.get() < 0.0)
                || [
                    &info.file_name,
                    &info.mime_type,
                    &info.title,
                    &info.performer,
                    &info.codec,
                ]
                .into_iter()
                .flatten()
                .any(|v| !text_valid(v))
                || info
                    .waveform
                    .as_ref()
                    .is_some_and(|v| v.len() > MAX_INLINE_BYTES)
                || info.progressive_sizes.len() > MAX_FILES
                || info
                    .progressive_sizes
                    .array_windows::<2>()
                    .any(|[a, b]| a > b)
            {
                return Err(invalid());
            }
            inline_bytes += info.waveform.as_ref().map_or(0, Bytes::len);
            match &file.identity {
                Identity::Native {
                    id,
                    file_reference,
                    dc_id,
                    selector,
                    resource,
                    ..
                } => {
                    if self.protocol != Protocol::Native
                        || *id == 0
                        || *dc_id <= 0
                        || file_reference.len() > MAX_INLINE_BYTES
                        || !native_selector_valid(file, *resource, selector)
                    {
                        return Err(invalid());
                    }
                    inline_bytes += file_reference.len();
                }
                Identity::BotApi { file_id, unique_id } => {
                    if self.protocol != Protocol::BotApi || !opaque(file_id) || !opaque(unique_id) {
                        return Err(invalid());
                    }
                }
                Identity::Embedded { bytes, .. } => {
                    if self.protocol != Protocol::Native
                        || bytes.is_empty()
                        || bytes.len() > MAX_INLINE_BYTES
                    {
                        return Err(invalid());
                    }
                    inline_bytes += bytes.len();
                }
                Identity::Generated { raw } => {
                    if self.protocol != Protocol::Native
                        || raw.format != self.raw.format
                        || !raw_valid(raw, self.protocol, MAX_INLINE_BYTES)
                    {
                        return Err(invalid());
                    }
                    inline_bytes += raw.bytes.len();
                }
                Identity::Unavailable { selector, .. } => {
                    if self.protocol != Protocol::Native
                        || selector.as_ref().is_some_and(|v| v.len() > 32)
                    {
                        return Err(invalid());
                    }
                }
            }
            if let Some(sticker) = &info.sticker {
                if file.kind != MediaKind::Sticker
                    || sticker.emoji.as_ref().is_some_and(|v| !text_valid(v))
                    || matches!(&sticker.kind, StickerKind::Unknown(v) if v.is_empty() || v.len() > 128)
                    || sticker.mask.is_some() && sticker.kind != StickerKind::Mask
                {
                    return Err(invalid());
                }
                if let Some(set) = &sticker.set {
                    match set {
                        StickerSet::Native { id, .. }
                            if self.protocol == Protocol::Native && *id != 0 => {}
                        StickerSet::Name(name) if opaque(name) => {}
                        StickerSet::Special(raw)
                            if self.protocol == Protocol::Native
                                && raw.format == self.raw.format
                                && raw_valid(raw, self.protocol, MAX_INLINE_BYTES) =>
                        {
                            inline_bytes += raw.bytes.len()
                        }
                        _ => return Err(invalid()),
                    }
                }
                if let Some(id) = &sticker.custom_emoji
                    && (sticker.kind != StickerKind::CustomEmoji
                        || !match id {
                            EmojiId::Native(id) => self.protocol == Protocol::Native && *id != 0,
                            EmojiId::BotApi(id) => self.protocol == Protocol::BotApi && opaque(id),
                        })
                {
                    return Err(invalid());
                }
            }
        }
        if inline_bytes > MAX_BYTES {
            return Err(invalid());
        }
        if self.protocol == Protocol::BotApi
            && !(has_primary || self.kind == MediaKind::Photo && self.files.is_empty())
        {
            return Err(invalid());
        }
        Ok(())
    }

    /// Select one observed native network file without making it sendable media.
    /// Embedded/generated/unavailable and HTTP identities return None. Document
    /// previews require their matching full-document identity in this observation.
    pub fn native_download(
        &self,
        index: usize,
    ) -> Result<Option<crate::transfer::download::Native>, ValidationError> {
        self.validate()?;
        let file = self.files.get(index).ok_or_else(invalid)?;
        let Identity::Native {
            resource,
            id,
            access_hash,
            file_reference,
            dc_id,
            selector,
        } = &file.identity
        else {
            return Ok(None);
        };
        let kind = match resource {
            // A native Live Photo has one Photo resource, including any
            // animated preview even if no static rendition is available.
            NativeResource::Photo if self.kind == MediaKind::LivePhoto => MediaKind::LivePhoto,
            NativeResource::Photo => MediaKind::Photo,
            NativeResource::Document if selector.is_empty() => file.kind,
            NativeResource::Document => {
                let mut kind = None;
                for candidate in &self.files {
                    if let Identity::Native {
                        resource: NativeResource::Document,
                        id: other_id,
                        access_hash: other_hash,
                        file_reference: other_reference,
                        dc_id: other_dc,
                        selector: other_selector,
                    } = &candidate.identity
                        && other_selector.is_empty()
                        && other_id == id
                        && other_hash == access_hash
                        && other_dc == dc_id
                        && other_reference == file_reference
                    {
                        if kind.is_some_and(|old| old != candidate.kind) {
                            return Err(invalid());
                        }
                        kind = Some(candidate.kind);
                    }
                }
                kind.ok_or_else(invalid)?
            }
        };
        let reference = MediaReference {
            bot: self.bot,
            kind,
            id: *id,
            access_hash: *access_hash,
            file_reference: file_reference.clone(),
            dc_id: *dc_id,
            photo_size: (*resource == NativeResource::Photo).then(|| selector.clone()),
            origin: self.origin,
        };
        let target = if *resource == NativeResource::Document && !selector.is_empty() {
            crate::transfer::download::Native::thumbnail(reference, selector.clone())
        } else {
            crate::transfer::download::Native::file(reference)
        };
        target.map(Some).map_err(|_| invalid())
    }

    /// Borrow the best eligible main file and then the Live Photo companion,
    /// if present. Rank each slot by pixel area and then reported size; the
    /// last eligible observation wins a tie. No credentials are copied.
    ///
    /// Thumbnails, covers, alternate qualities, embedded or unavailable files,
    /// and custom emoji or unknown sticker subtypes are not reusable.
    pub fn reusable_files(&self) -> Result<impl Iterator<Item = &File>, ValidationError> {
        self.validate()?;
        Ok(self.select_reusable_files())
    }

    fn select_reusable_files(&self) -> impl Iterator<Item = &File> {
        let mut selected = [None, None];
        for file in &self.files {
            let slot = match file.role {
                Role::Main => &mut selected[0],
                Role::CompanionVideo => &mut selected[1],
                _ => continue,
            };
            if file.info.sticker.as_ref().is_some_and(|s| {
                matches!(s.kind, StickerKind::CustomEmoji | StickerKind::Unknown(_))
            }) {
                continue;
            }
            // Observation validation checks network identity bounds and kind.
            // A native observation may still have an expired, empty reference.
            match &file.identity {
                Identity::Native { file_reference, .. } if !file_reference.is_empty() => {}
                Identity::BotApi { .. } => {}
                _ => continue,
            }
            let rank = (
                u64::from(file.info.width.unwrap_or(0)) * u64::from(file.info.height.unwrap_or(0)),
                file.info.size.unwrap_or(0),
            );
            if slot.is_none_or(|(previous, _)| rank >= previous) {
                *slot = Some((rank, file));
            }
        }
        selected.into_iter().flatten().map(|(_, file)| file)
    }

    /// Yield owned credentials on demand for the files selected by [`Self::reusable_files`].
    /// Validate the entire observation before returning the iterator. These
    /// are file references, not proof that a new message was delivered.
    pub fn reusable(&self) -> Result<impl Iterator<Item = MediaReceipt>, ValidationError> {
        self.validate()?;
        Ok(self.reusable_validated())
    }

    /// Project owned receipts after the enclosing observation was validated.
    pub(crate) fn reusable_validated(&self) -> impl Iterator<Item = MediaReceipt> {
        self.select_reusable_files().map(|file| {
            let media = match &file.identity {
                Identity::Native {
                    resource,
                    id,
                    access_hash,
                    file_reference,
                    dc_id,
                    selector,
                } => ReusableMedia::Native(MediaReference {
                    bot: self.bot,
                    kind: file.kind,
                    id: *id,
                    access_hash: *access_hash,
                    file_reference: file_reference.clone(),
                    dc_id: *dc_id,
                    photo_size: (*resource == NativeResource::Photo).then(|| selector.clone()),
                    origin: self.origin,
                }),
                Identity::BotApi { file_id, unique_id } => ReusableMedia::BotApi(BotApiFile {
                    bot: self.bot,
                    kind: file.kind,
                    file_id: file_id.clone(),
                    file_unique_id: Some(unique_id.clone()),
                }),
                _ => unreachable!("selected a reusable network identity"),
            };
            MediaReceipt {
                slot: MediaSlot {
                    video: file.role == Role::CompanionVideo,
                    ..Default::default()
                },
                media,
            }
        })
    }
}
