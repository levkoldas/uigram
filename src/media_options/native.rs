//! Native-only immutable document attributes. These describe supplied media;
//! they do not transcode audio, video, images or stickers.
use crate::{
    model::{Media, MediaKind, MediaSource, ValidationError},
    receipt::Protocol,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// Local resource bound, not a claim about Telegram's waveform sample limit.
pub const MAX_WAVEFORM_BYTES: usize = 1024;
/// Telegram's packed sequence of five-bit amplitude values, least significant bits first.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Waveform(Bytes);
impl std::fmt::Debug for Waveform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Waveform")
            .field("bytes", &self.0.len())
            .finish()
    }
}
impl<'de> Deserialize<'de> for Waveform {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::from_packed(Bytes::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}
impl Waveform {
    pub fn from_packed(bytes: impl Into<Bytes>) -> Result<Self, ValidationError> {
        let bytes = bytes.into();
        if bytes.len() > MAX_WAVEFORM_BYTES {
            return Err(ValidationError::MediaMetadata);
        }
        Ok(Self(bytes))
    }
    /// Packs amplitudes in 0..=31 without normalization or silent truncation.
    pub fn from_samples(samples: &[u8]) -> Result<Self, ValidationError> {
        if samples.len() > MAX_WAVEFORM_BYTES * 8 / 5 || samples.iter().any(|v| *v > 31) {
            return Err(ValidationError::MediaMetadata);
        }
        let mut packed = vec![0; (samples.len() * 5).div_ceil(8)];
        for (index, &sample) in samples.iter().enumerate() {
            let bit = index * 5;
            let byte = bit / 8;
            let shift = bit % 8;
            packed[byte] |= sample << shift;
            if shift > 3 {
                packed[byte + 1] |= sample >> (8 - shift);
            }
        }
        Self::from_packed(packed)
    }
    pub fn as_packed(&self) -> &[u8] {
        &self.0
    }
    /// The wire format carries no sample count. Padding may decode as a final zero.
    pub fn samples(&self) -> impl Iterator<Item = u8> + '_ {
        (0..self.0.len() * 8 / 5).map(|i| {
            let bit = i * 5;
            let byte = bit / 8;
            let shift = bit % 8;
            let word = u16::from(self.0[byte])
                | (u16::from(self.0.get(byte + 1).copied().unwrap_or(0)) << 8);
            ((word >> shift) & 31) as u8
        })
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageSize {
    pub width: u32,
    pub height: u32,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Video {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_sound: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_streaming: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preload_prefix_size: Option<u32>,
    /// Native floating-point preview-frame timestamp, distinct from message playback offset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview_timestamp: Option<crate::received_media::Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec: Option<String>,
}
impl Video {
    pub fn is_empty(&self) -> bool {
        self.no_sound.is_none()
            && self.supports_streaming.is_none()
            && self.preload_prefix_size.is_none()
            && self.preview_timestamp.is_none()
            && self.codec.is_none()
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sticker {
    pub alternative: String,
    pub set: Option<crate::sticker::SetId>,
    pub mask: bool,
    pub mask_position: Option<crate::sticker::MaskPosition>,
}
impl std::fmt::Debug for Sticker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sticker")
            .field("alternative", &self.alternative)
            .field("has_set", &self.set.is_some())
            .field("mask", &self.mask)
            .finish_non_exhaustive()
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Native {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waveform: Option<Waveform>,
    #[serde(default, skip_serializing_if = "Video::is_empty")]
    pub video: Video,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_size: Option<ImageSize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sticker: Option<Sticker>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_stickers: bool,
}
impl Native {
    pub fn is_empty(&self) -> bool {
        self.waveform.is_none()
            && self.video.is_empty()
            && self.image_size.is_none()
            && self.sticker.is_none()
            && !self.has_stickers
    }
    pub(crate) fn validate(&self, media: &Media) -> Result<(), ValidationError> {
        if self.is_empty() {
            return Ok(());
        }
        let invalid = || ValidationError::MediaMetadata;
        let source = if media.kind == MediaKind::LivePhoto {
            media.live_photo_video.as_ref().ok_or_else(invalid)?
        } else {
            &media.source
        };
        if !matches!(
            source,
            MediaSource::File(_) | MediaSource::Bytes { .. } | MediaSource::Stored(_)
        ) {
            return Err(invalid());
        }
        if self.waveform.is_some() && !matches!(media.kind, MediaKind::Audio | MediaKind::Voice) {
            return Err(invalid());
        }
        if !self.video.is_empty()
            && (!matches!(
                media.kind,
                MediaKind::Video
                    | MediaKind::VideoNote
                    | MediaKind::Animation
                    | MediaKind::LivePhoto
            ) || (self.video.supports_streaming.is_some()
                && media.options.supports_streaming.is_some())
                || (media.kind == MediaKind::Animation && self.video.no_sound == Some(false))
                || self
                    .video
                    .preload_prefix_size
                    .is_some_and(|v| v > i32::MAX as u32)
                || self.video.preview_timestamp.is_some_and(|v| v.get() < 0.0)
                || self.video.codec.as_ref().is_some_and(|s| {
                    s.is_empty()
                        || s.len() > 64
                        || !s
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                }))
        {
            return Err(invalid());
        }
        if let Some(size) = self.image_size
            && (!matches!(media.kind, MediaKind::Document | MediaKind::Sticker)
                || size.width == 0
                || size.height == 0
                || size.width > i32::MAX as u32
                || size.height > i32::MAX as u32)
        {
            return Err(invalid());
        }
        if let Some(sticker) = &self.sticker {
            if media.kind != MediaKind::Sticker
                || sticker.alternative.len() > 128
                || sticker.alternative.chars().any(char::is_control)
                || (!sticker.mask && sticker.mask_position.is_some())
            {
                return Err(invalid());
            }
            if let Some(set) = &sticker.set {
                set.validate(Protocol::Native).map_err(|_| invalid())?;
            }
            if let Some(position) = &sticker.mask_position {
                position.validate().map_err(|_| invalid())?;
            }
        }
        if self.has_stickers
            && !matches!(
                media.kind,
                MediaKind::Document | MediaKind::Video | MediaKind::Animation
            )
        {
            return Err(invalid());
        }
        Ok(())
    }
}
