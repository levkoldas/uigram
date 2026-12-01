//! Outgoing document thumbnails and video presentation options.
//!
//! Thumbnails are fresh JPEG uploads. Covers are independent photos and can be
//! reused. Header checks do not decode or rewrite images; Telegram still validates
//! the complete image. The local thumbnail byte bound is strictly below 200,000.

use crate::model::{BotId, Media, MediaKind, MediaReference, MediaSource, ValidationError};
#[cfg(any(feature = "telegram", feature = "bot-api"))]
use bytes::Bytes;
use serde::{Deserialize, Serialize};
pub mod native;
pub use native::{Native, Waveform};

/// Optional upload attributes and per-message video presentation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Options {
    /// Native references to stickers already composited into the uploaded main
    /// photo/video. For a Live Photo this describes the photo, not its companion.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attached_stickers: Vec<MediaReference>,
    #[serde(default, skip_serializing_if = "Native::is_empty")]
    pub native: Native,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thumbnail: Option<MediaSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cover: Option<MediaSource>,
    /// Playback offset in whole seconds; distinct from a preview-frame timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_timestamp: Option<u64>,
    /// Upload attribute. Changing it requires uploading the main video again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_streaming: Option<bool>,
}

impl Options {
    pub fn is_empty(&self) -> bool {
        self.attached_stickers.is_empty()
            && self.native.is_empty()
            && self.thumbnail.is_none()
            && self.cover.is_none()
            && self.start_timestamp.is_none()
            && self.supports_streaming.is_none()
    }
    pub(crate) fn validate(&self, media: &Media) -> Result<(), ValidationError> {
        self.native.validate(media)?;
        let invalid = || ValidationError::MediaMetadata;
        if !self.attached_stickers.is_empty() {
            if self.attached_stickers.len() > MAX_ATTACHED_STICKERS
                || !matches!(
                    media.kind,
                    MediaKind::Photo
                        | MediaKind::LivePhoto
                        | MediaKind::Video
                        | MediaKind::VideoNote
                        | MediaKind::Animation
                        | MediaKind::Document
                )
                || !matches!(
                    media.source,
                    MediaSource::File(_) | MediaSource::Bytes { .. } | MediaSource::Stored(_)
                )
            {
                return Err(invalid());
            }
            for reference in &self.attached_stickers {
                crate::sticker::validate_native_reference(
                    reference,
                    reference.bot,
                    crate::receipt::Protocol::Native,
                )
                .map_err(|_| invalid())?;
            }
        }
        if (self.cover.is_some()
            || self.start_timestamp.is_some()
            || self.supports_streaming.is_some())
            && media.kind != MediaKind::Video
        {
            return Err(invalid());
        }
        if self.supports_streaming.is_some()
            && matches!(
                media.source,
                MediaSource::Reference(_) | MediaSource::BotApi(_)
            )
        {
            return Err(invalid());
        }
        if let Some(cover) = &self.cover {
            match cover {
                MediaSource::Reference(r) if r.kind != MediaKind::Photo => return Err(invalid()),
                MediaSource::BotApi(r) if r.kind != MediaKind::Photo => return Err(invalid()),
                _ => {}
            }
        }
        if let Some(source) = &self.thumbnail {
            if matches!(media.kind, MediaKind::Photo | MediaKind::LivePhoto)
                || !matches!(
                    media.source,
                    MediaSource::File(_) | MediaSource::Bytes { .. } | MediaSource::Stored(_)
                )
            {
                return Err(invalid());
            }
            match source {
                MediaSource::Bytes { data, .. } => validate_thumbnail(data)?,
                MediaSource::Stored(r) if r.size > 0 && r.size < THUMBNAIL_LIMIT => {}
                MediaSource::File(_) => {}
                _ => return Err(invalid()),
            }
        }
        Ok(())
    }
    pub(crate) fn validate_bot(&self, bot: BotId) -> Result<(), ValidationError> {
        if self
            .attached_stickers
            .iter()
            .any(|reference| reference.bot != bot)
        {
            return Err(ValidationError::MediaMetadata);
        }
        Ok(())
    }
}

/// Local per-media bound for attached sticker metadata, not a server limit.
pub const MAX_ATTACHED_STICKERS: usize = 64;

/// Conservative decimal interpretation of Telegram's “less than 200 kB”.
pub const THUMBNAIL_LIMIT: u64 = 200_000;

pub(crate) fn validate_thumbnail(bytes: &[u8]) -> Result<(), ValidationError> {
    if bytes.is_empty()
        || bytes.len() as u64 >= THUMBNAIL_LIMIT
        || imagesize::image_type(bytes).ok() != Some(imagesize::ImageType::Jpeg)
    {
        return Err(ValidationError::MediaMetadata);
    }
    let size = imagesize::blob_size(bytes).map_err(|_| ValidationError::MediaMetadata)?;
    if !(1..=320).contains(&size.width) || !(1..=320).contains(&size.height) {
        return Err(ValidationError::MediaMetadata);
    }
    Ok(())
}

#[cfg(any(feature = "telegram", feature = "bot-api"))]
fn invalid_thumbnail() -> crate::transport::TransportError {
    crate::transport::TransportError::Invalid(
        "thumbnail requires a fresh JPEG smaller than 200,000 bytes and at most 320 by 320 pixels"
            .into(),
    )
}

#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn check_thumbnail(data: &[u8]) -> Result<(), crate::transport::TransportError> {
    validate_thumbnail(data).map_err(|_| invalid_thumbnail())
}

/// Read a bounded thumbnail in one blocking job. Check both the path before
/// opening and the opened handle before reading; the path may have changed.
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) async fn load_thumbnail_file(
    path: &std::path::Path,
) -> Result<Bytes, crate::transport::TransportError> {
    use std::io::Read;
    use tokio_util::task::AbortOnDropHandle;

    let path = path.to_owned();
    AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
        let (file, length) =
            crate::local_file::open_regular_blocking(&path).map_err(|_| invalid_thumbnail())?;
        if length >= THUMBNAIL_LIMIT {
            return Err(invalid_thumbnail());
        }
        let mut bytes = Vec::with_capacity(length as usize);
        file.take(THUMBNAIL_LIMIT)
            .read_to_end(&mut bytes)
            .map_err(|_| invalid_thumbnail())?;
        check_thumbnail(&bytes)?;
        Ok(bytes.into())
    }))
    .await
    .map_err(|_| invalid_thumbnail())?
}

#[cfg(feature = "telegram")]
pub(crate) async fn load_thumbnail(
    source: &MediaSource,
) -> Result<Bytes, crate::transport::TransportError> {
    match source {
        MediaSource::Bytes { data, .. } => {
            check_thumbnail(data)?;
            Ok(data.clone())
        }
        MediaSource::File(path) => load_thumbnail_file(path).await,
        _ => Err(invalid_thumbnail()),
    }
}
