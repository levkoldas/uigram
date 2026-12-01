//! Bounded profile-photo listings and exact native file-reference renewal.
use crate::{
    event::RawFormat,
    model::{BotApiFile, BotId, MediaKind, MediaReference, UserId, valid_bot_api_file_id},
    receipt::Protocol,
    sticker::SetId,
    transport::{RawResponse, TransportError},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_REPRESENTATIONS: usize = 64;
pub const MAX_INLINE_BYTES: usize = 64 * 1024;
pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
#[cfg(feature = "bot-api")]
pub(crate) fn read_error(error: TransportError) -> TransportError {
    match error {
        TransportError::Uncertain(_) => {
            TransportError::Retryable("profile photo read failed without a usable response".into())
        }
        other => other,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Selection {
    Page {
        offset: u32,
        limit: u8,
        /// Native-only filter for photo IDs below this positive ID.
        before: Option<i64>,
    },
    /// Native offset=-1, limit=1, max_id=photo_id. This is not ordinary pagination.
    Exact { photo_id: i64 },
}
impl Selection {
    pub fn limit(&self) -> usize {
        match self {
            Self::Page { limit, .. } => usize::from(*limit),
            Self::Exact { .. } => 1,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub bot: BotId,
    pub protocol: Protocol,
    pub user: UserId,
    pub selection: Selection,
}
impl Query {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0 || self.bot != bot || self.protocol != protocol || self.user.0 <= 0 {
            return Err(invalid("invalid profile-photo query identity"));
        }
        match &self.selection {
            Selection::Page {
                offset,
                limit,
                before,
            } => {
                if *offset > i32::MAX as u32
                    || !(1..=100).contains(limit)
                    || before.is_some_and(|id| id <= 0)
                {
                    return Err(invalid("invalid profile-photo page bounds"));
                }
                if protocol == Protocol::BotApi && before.is_some() {
                    return Err(TransportError::Unsupported(
                        "HTTP profile photos have no native photo-ID filter".into(),
                    ));
                }
            }
            Selection::Exact { photo_id } => {
                if *photo_id <= 0 {
                    return Err(invalid("exact profile photo requires a positive native ID"));
                }
                if protocol != Protocol::Native {
                    return Err(TransportError::Unsupported(
                        "exact profile-photo lookup requires native Telegram".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn accepts_rows(&self, total: Option<u32>, len: usize) -> bool {
        let offset = match self.selection {
            Selection::Page { offset, .. } => offset,
            Selection::Exact { .. } => 0,
        };
        len <= self.selection.limit()
            && match total {
                Some(total) => {
                    total <= i32::MAX as u32 && len <= total.saturating_sub(offset) as usize
                }
                None => self.protocol == Protocol::Native,
            }
    }
}

pub(crate) fn label(s: &str) -> bool {
    !s.is_empty() && s.len() <= 32 && !s.chars().any(char::is_control)
}
fn dimensions(width: u32, height: u32) -> bool {
    width > 0 && height > 0 && width <= i32::MAX as u32 && height <= i32::MAX as u32
}
fn native_size(size: u32) -> bool {
    size > 0 && size <= i32::MAX as u32
}
fn inline(data: &Bytes) -> bool {
    !data.is_empty() && data.len() <= MAX_INLINE_BYTES
}
fn colors(colors: &[u32]) -> bool {
    (1..=4).contains(&colors.len()) && colors.iter().all(|c| *c <= 0xFFFFFF)
}
pub(crate) fn reference_valid(reference: &MediaReference, bot: BotId) -> bool {
    reference.bot == bot
        && bot.0 > 0
        && reference.kind == MediaKind::Photo
        && reference.id != 0
        && reference.dc_id > 0
        && reference.origin.is_none()
        && reference.file_reference.len() <= MAX_INLINE_BYTES
        && reference
            .photo_size
            .as_deref()
            .is_none_or(crate::transfer::download::valid_selector)
}

/// Every published native image-size constructor, including inline previews.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Size {
    Empty {
        kind: String,
    },
    File {
        kind: String,
        width: u32,
        height: u32,
        bytes: u32,
    },
    Cached {
        kind: String,
        width: u32,
        height: u32,
        data: Bytes,
    },
    Stripped {
        kind: String,
        data: Bytes,
    },
    Progressive {
        kind: String,
        width: u32,
        height: u32,
        bytes: Vec<u32>,
    },
    Path {
        kind: String,
        data: Bytes,
    },
}
impl std::fmt::Debug for Size {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Empty { .. } => "Empty",
            Self::File { .. } => "File",
            Self::Cached { .. } => "Cached",
            Self::Stripped { .. } => "Stripped",
            Self::Progressive { .. } => "Progressive",
            Self::Path { .. } => "Path",
        };
        f.debug_struct(name)
            .field("kind", &self.kind())
            .finish_non_exhaustive()
    }
}
impl Size {
    pub fn kind(&self) -> &str {
        match self {
            Self::Empty { kind }
            | Self::File { kind, .. }
            | Self::Cached { kind, .. }
            | Self::Stripped { kind, .. }
            | Self::Progressive { kind, .. }
            | Self::Path { kind, .. } => kind,
        }
    }
    pub(crate) fn validate(&self) -> bool {
        label(self.kind())
            && match self {
                Self::Empty { .. } => true,
                Self::File {
                    width,
                    height,
                    bytes,
                    ..
                } => dimensions(*width, *height) && native_size(*bytes),
                Self::Cached {
                    width,
                    height,
                    data,
                    ..
                } => dimensions(*width, *height) && inline(data),
                Self::Stripped { data, .. } | Self::Path { data, .. } => inline(data),
                Self::Progressive {
                    width,
                    height,
                    bytes,
                    ..
                } => {
                    dimensions(*width, *height)
                        && !bytes.is_empty()
                        && bytes.len() <= MAX_REPRESENTATIONS
                        && bytes.iter().all(|n| native_size(*n))
                }
            }
    }
}
/// Special native sticker-set selectors remain available as bounded raw TL.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StickerSet {
    Known(SetId),
    Other(RawResponse),
}
impl std::fmt::Debug for StickerSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StickerSet").finish_non_exhaustive()
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Video {
    File {
        kind: String,
        width: u32,
        height: u32,
        bytes: u32,
        #[serde(serialize_with = "crate::codec::serialize_optional_finite")]
        main_frame_timestamp: Option<f64>,
    },
    EmojiMarkup {
        emoji_id: i64,
        background_colors: Vec<u32>,
    },
    StickerMarkup {
        set: StickerSet,
        document_id: i64,
        background_colors: Vec<u32>,
    },
}
impl Video {
    pub(crate) fn validate(&self) -> bool {
        match self {
            Self::File {
                kind,
                width,
                height,
                bytes,
                main_frame_timestamp,
            } => {
                label(kind)
                    && dimensions(*width, *height)
                    && native_size(*bytes)
                    && main_frame_timestamp.is_none_or(|t| t.is_finite() && t >= 0.0)
            }
            Self::EmojiMarkup {
                emoji_id,
                background_colors,
            } => *emoji_id != 0 && colors(background_colors),
            Self::StickerMarkup {
                set,
                document_id,
                background_colors,
            } => {
                *document_id != 0
                    && colors(background_colors)
                    && match set {
                        StickerSet::Known(set) => set.validate(Protocol::Native).is_ok(),
                        StickerSet::Other(raw) => {
                            raw_valid(raw, Protocol::Native) && raw.bytes.len() <= MAX_INLINE_BYTES
                        }
                    }
            }
        }
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativePhoto {
    /// Base photo identity, without a selected size or invented message origin.
    pub reference: MediaReference,
    pub date: u64,
    pub has_stickers: bool,
    pub sizes: Vec<Size>,
    /// None preserves an omitted vector; Some(empty) preserves an explicitly empty one.
    pub videos: Option<Vec<Video>>,
}
impl NativePhoto {
    /// A file or progressive image, or a rendered profile video. The reference's
    /// kind remains Photo because native videos here use InputPhotoFileLocation.
    pub fn download_reference(&self, kind: &str) -> Option<MediaReference> {
        if !crate::transfer::download::valid_selector(kind) || !self.validate(self.reference.bot) {
            return None;
        }
        if !self.has_download_size(kind) {
            return None;
        }
        let mut reference = self.reference.clone();
        reference.photo_size = Some(kind.into());
        Some(reference)
    }
    fn has_download_size(&self, kind: &str) -> bool {
        self.sizes.iter().any(|s| {
            matches!(s, Size::File { kind: k, .. } | Size::Progressive { kind: k, .. } if k == kind)
        }) || self.videos.iter().flatten().any(|v| {
            matches!(v, Video::File { kind: k, .. } if k == kind)
        })
    }
    pub(crate) fn validate(&self, bot: BotId) -> bool {
        reference_valid(&self.reference, bot)
            && self.reference.photo_size.is_none()
            && self.date <= i32::MAX as u64
            && self.sizes.len() <= MAX_REPRESENTATIONS
            && self.sizes.iter().all(Size::validate)
            && self
                .videos
                .as_ref()
                .is_none_or(|v| v.len() <= MAX_REPRESENTATIONS && v.iter().all(Video::validate))
    }

    pub(crate) fn check_renewal(&self, old: &MediaReference) -> Result<(), TransportError> {
        if old
            .photo_size
            .as_deref()
            .is_some_and(|kind| !self.has_download_size(kind))
        {
            return Err(invalid(
                "profile photo no longer supplies the selected size",
            ));
        }
        let token = &self.reference.file_reference;
        if token.is_empty() || token == &old.file_reference {
            return Err(invalid("profile lookup did not renew the file reference"));
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpSize {
    pub file: BotApiFile,
    pub width: u32,
    pub height: u32,
    pub bytes: Option<u64>,
}
impl HttpSize {
    pub(crate) fn validate(&self, bot: BotId) -> bool {
        downloadable_http_file(&self.file, bot, MediaKind::Photo)
            && dimensions(self.width, self.height)
            && self.bytes.is_none_or(|n| n > 0)
    }
}

pub(super) fn downloadable_http_file(file: &BotApiFile, bot: BotId, kind: MediaKind) -> bool {
    file.kind == kind
        && file.is_reusable_by(bot)
        && file
            .file_unique_id
            .as_deref()
            .is_some_and(valid_bot_api_file_id)
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Photo {
    /// Native photoEmpty, retained in position. It is not a reusable media handle.
    Unavailable {
        id: i64,
    },
    Native(NativePhoto),
    /// A group of HTTP renditions, with no invented native photo ID.
    Http {
        sizes: Vec<HttpSize>,
    },
}
fn raw_valid(raw: &RawResponse, protocol: Protocol) -> bool {
    !raw.bytes.is_empty()
        && raw.bytes.len() <= MAX_RESPONSE_BYTES
        && match (&raw.format, protocol) {
            (RawFormat::Mtproto { layer }, Protocol::Native) => *layer > 0,
            (RawFormat::BotApi, Protocol::BotApi) => true,
            _ => false,
        }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Page {
    pub query: Query,
    /// Server-reported count, absent only for the terminal native photos.photos result.
    /// This is a live observation, not a snapshot guarantee across pages.
    pub total: Option<u32>,
    pub photos: Vec<Photo>,
    pub raw: RawResponse,
}
impl Page {
    pub fn validate(&self) -> Result<(), TransportError> {
        let q = &self.query;
        q.validate(q.bot, q.protocol)?;
        if !q.accepts_rows(self.total, self.photos.len()) || !raw_valid(&self.raw, q.protocol) {
            return Err(invalid("invalid profile-photo page envelope"));
        }
        let mut photo_ids = std::collections::BTreeSet::new();
        for photo in &self.photos {
            let id = match (photo, q.protocol) {
                (Photo::Unavailable { id }, Protocol::Native) if *id != 0 => Some(*id),
                (Photo::Native(p), Protocol::Native) if p.validate(q.bot) => Some(p.reference.id),
                (Photo::Http { sizes }, Protocol::BotApi)
                    if (1..=4).contains(&sizes.len())
                        && sizes.iter().all(|s| s.validate(q.bot)) =>
                {
                    None
                }
                _ => return Err(invalid("invalid profile-photo observation")),
            };
            if let Some(id) = id {
                if self.photos.len() > 1 && !photo_ids.insert(id) {
                    return Err(invalid("duplicate native profile-photo identity"));
                }
                match q.selection {
                    Selection::Exact { photo_id } if id != photo_id => {
                        return Err(invalid(
                            "exact profile-photo lookup returned a different photo",
                        ));
                    }
                    Selection::Page {
                        before: Some(before),
                        ..
                    } if id >= before => {
                        return Err(invalid("profile photo violates requested ID filter"));
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }
    /// Best-effort offset continuation. Concurrent changes may shift pages; callers
    /// choose an overall page/deadline bound and must not infer a stable history.
    pub fn next_query(&self) -> Result<Option<Query>, TransportError> {
        self.validate()?;
        let Selection::Page {
            offset,
            limit,
            before,
        } = self.query.selection
        else {
            return Ok(None);
        };
        let Some(total) = self.total else {
            return Ok(None);
        };
        if self.photos.is_empty() {
            return Ok(None);
        }
        let offset = offset + self.photos.len() as u32;
        if offset >= total {
            return Ok(None);
        }
        Ok(Some(Query {
            selection: Selection::Page {
                offset,
                limit,
                before,
            },
            ..self.query.clone()
        }))
    }
    /// Exact lookup renewal for the same photo and selected size. Absence does not
    /// establish deletion and cannot be used as evidence that a sent message vanished.
    pub fn refreshed_reference(
        &self,
        old: &MediaReference,
    ) -> Result<MediaReference, TransportError> {
        self.validate()?;
        if self.query.selection != (Selection::Exact { photo_id: old.id })
            || !reference_valid(old, self.query.bot)
        {
            return Err(invalid(
                "profile renewal requires its exact native photo query",
            ));
        }
        let Some(Photo::Native(photo)) = self.photos.first() else {
            return Err(invalid(
                "profile photo is unavailable under current visibility",
            ));
        };
        photo.check_renewal(old)?;
        Ok(MediaReference {
            photo_size: old.photo_size.clone(),
            ..photo.reference.clone()
        })
    }
}
#[async_trait::async_trait]
pub trait ReadTransport: Send + Sync {
    async fn profile_photos(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Page, TransportError>;
}
