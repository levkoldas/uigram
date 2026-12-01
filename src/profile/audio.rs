//! Bounded observations of music displayed on user profiles.
use super::photo::{HttpSize, Size, Video, downloadable_http_file};
use crate::{
    event::RawFormat,
    model::{BotApiFile, BotId, MediaKind, MediaReference, UserId},
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_TEXT_BYTES: usize = 64 * 1024;
pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn read_error(error: TransportError) -> TransportError {
    match error {
        TransportError::Uncertain(_) => {
            TransportError::Retryable("profile audio read interrupted".into())
        }
        TransportError::NotFound | TransportError::NotModified => {
            invalid("profile audio read returned no usable response")
        }
        other => other,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub bot: BotId,
    pub protocol: Protocol,
    pub user: UserId,
    pub offset: u32,
    pub limit: u8,
    /// Native conditional hash supplied by the caller for this exact query.
    /// None requests an unconditional page; zero is not a conditional hash.
    pub hash: Option<i64>,
}
impl Query {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0
            || self.bot != bot
            || self.protocol != protocol
            || self.user.0 <= 0
            || self.offset > i32::MAX as u32
            || !(1..=100).contains(&self.limit)
            || self.hash == Some(0)
        {
            return Err(invalid("invalid profile audio query"));
        }
        if protocol == Protocol::BotApi && self.hash.is_some() {
            return Err(TransportError::Unsupported(
                "HTTP profile audios have no conditional hash".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn accepts_rows(&self, total: u32, len: Option<usize>) -> bool {
        match len {
            None => self.protocol == Protocol::Native && self.hash.is_some(),
            Some(len) => {
                len <= usize::from(self.limit) && len <= total.saturating_sub(self.offset) as usize
            }
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeAudio {
    pub reference: MediaReference,
    /// Document creation time, not the time it was pinned on the profile.
    pub date: u64,
    pub bytes: u64,
    pub mime_type: String,
    pub duration: u32,
    pub title: Option<String>,
    pub performer: Option<String>,
    pub filename: Option<String>,
    pub waveform: Option<bytes::Bytes>,
    pub thumbnails: Option<Vec<Size>>,
    pub video_thumbnails: Option<Vec<Video>>,
}
impl NativeAudio {
    fn valid(&self, bot: BotId) -> bool {
        let v = self;
        reference_valid(&v.reference, bot)
            && v.date <= i32::MAX as u64
            && v.bytes > 0
            && v.bytes <= i64::MAX as u64
            && valid_mime_type(&v.mime_type)
            && v.duration <= i32::MAX as u32
            && valid_text(v.title.as_deref())
            && valid_text(v.performer.as_deref())
            && valid_text(v.filename.as_deref())
            && v.waveform
                .as_ref()
                .is_none_or(|v| v.len() <= super::photo::MAX_INLINE_BYTES)
            && v.thumbnails.as_ref().is_none_or(|v| {
                v.len() <= super::photo::MAX_REPRESENTATIONS && v.iter().all(Size::validate)
            })
            && v.video_thumbnails.as_ref().is_none_or(|v| {
                v.len() <= super::photo::MAX_REPRESENTATIONS && v.iter().all(Video::validate)
            })
    }
    /// Download an observed file-backed image or video thumbnail. Inline cached,
    /// stripped, vector and generated previews are not network file selections.
    pub fn thumbnail_download(&self, kind: &str) -> Option<crate::transfer::download::Native> {
        if !self.valid(self.reference.bot) {
            return None;
        }
        let exists = self.thumbnails.iter().flatten().any(|s| {
            matches!(s,
            Size::File { kind: k, .. } | Size::Progressive { kind: k, .. } if k == kind)
        }) || self
            .video_thumbnails
            .iter()
            .flatten()
            .any(|v| matches!(v, Video::File { kind: k, .. } if k == kind));
        if !exists {
            return None;
        }
        crate::transfer::download::Native::thumbnail(self.reference.clone(), kind.into()).ok()
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpAudio {
    pub file: BotApiFile,
    pub duration: u32,
    pub title: Option<String>,
    pub performer: Option<String>,
    pub filename: Option<String>,
    pub mime_type: Option<String>,
    pub bytes: Option<u64>,
    /// Downloadable artwork; HTTP thumbnails cannot be reused as upload thumbnails.
    pub thumbnail: Option<HttpSize>,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Audio {
    /// A native documentEmpty, retained in position without a usable file handle.
    /// Zero means Telegram did not supply a document ID.
    Unavailable {
        id: i64,
    },
    Native(NativeAudio),
    Http(HttpAudio),
}
pub(crate) fn valid_text(value: Option<&str>) -> bool {
    value.is_none_or(|v| v.len() <= MAX_TEXT_BYTES)
}

pub(crate) fn valid_mime_type(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256
}
fn reference_valid(value: &MediaReference, bot: BotId) -> bool {
    value.bot == bot
        && bot.0 > 0
        && value.kind == MediaKind::Audio
        && value.id != 0
        && value.dc_id > 0
        && value.origin.is_none()
        && value.photo_size.is_none()
        && value.file_reference.len() <= super::photo::MAX_INLINE_BYTES
}
impl Audio {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        let valid = bot.0 > 0
            && match (self, protocol) {
                (Self::Unavailable { .. }, Protocol::Native) => true,
                (Self::Native(v), Protocol::Native) => v.valid(bot),
                (Self::Http(v), Protocol::BotApi) => {
                    downloadable_http_file(&v.file, bot, MediaKind::Audio)
                        && v.duration <= i32::MAX as u32
                        && valid_text(v.title.as_deref())
                        && valid_text(v.performer.as_deref())
                        && valid_text(v.filename.as_deref())
                        && v.mime_type.as_deref().is_none_or(valid_mime_type)
                        && v.bytes.is_none_or(|v| v > 0 && v <= i64::MAX as u64)
                        && v.thumbnail.as_ref().is_none_or(|v| v.validate(bot))
                }
                _ => false,
            };
        if valid {
            Ok(())
        } else {
            Err(invalid("invalid profile audio observation"))
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Page {
    pub query: Query,
    /// Live server count; pagination does not provide a stable snapshot.
    pub total: u32,
    /// None is an explicit native not-modified response, not an empty collection.
    pub audios: Option<Vec<Audio>>,
    pub raw: RawResponse,
}
impl Page {
    pub fn validate(&self) -> Result<(), TransportError> {
        let q = &self.query;
        q.validate(q.bot, q.protocol)?;
        if self.total > i32::MAX as u32
            || self.raw.bytes.is_empty()
            || self.raw.bytes.len() > MAX_RESPONSE_BYTES
            || !matches!(
                (&self.raw.format, q.protocol),
                (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
                    | (RawFormat::BotApi, Protocol::BotApi)
            )
        {
            return Err(invalid("invalid profile audio page envelope"));
        }
        if !q.accepts_rows(self.total, self.audios.as_ref().map(Vec::len)) {
            return Err(invalid("invalid profile audio page contents"));
        }
        if let Some(audios) = &self.audios {
            let mut native_ids = std::collections::BTreeSet::new();
            let mut http_ids = std::collections::BTreeSet::new();
            for audio in audios {
                audio.validate(q.bot, q.protocol)?;
                let unique = match audio {
                    Audio::Unavailable { id: 0 } => true,
                    Audio::Unavailable { id } => native_ids.insert(*id),
                    Audio::Native(v) => native_ids.insert(v.reference.id),
                    Audio::Http(v) => {
                        http_ids.insert(v.file.file_unique_id.as_ref().expect("validated"))
                    }
                };
                if !unique {
                    return Err(invalid("duplicate profile audio identity"));
                }
            }
        }
        Ok(())
    }
    /// Best-effort continuation. A new page always clears the previous page's hash.
    pub fn next_query(&self) -> Result<Option<Query>, TransportError> {
        self.validate()?;
        let Some(audios) = &self.audios else {
            return Ok(None);
        };
        let offset = self.query.offset + audios.len() as u32;
        Ok((!audios.is_empty() && offset < self.total).then(|| Query {
            offset,
            hash: None,
            ..self.query.clone()
        }))
    }
    /// Renew only an exact matching audio from this actual page. A missing item
    /// or not-modified response cannot renew a reference or prove deletion.
    pub fn refreshed_reference(
        &self,
        old: &MediaReference,
    ) -> Result<MediaReference, TransportError> {
        self.validate()?;
        if self.query.protocol != Protocol::Native || !reference_valid(old, self.query.bot) {
            return Err(invalid("invalid profile audio renewal identity"));
        }
        let audio = self
            .audios
            .as_ref()
            .and_then(|v| {
                v.iter().find_map(|a| match a {
                    Audio::Native(v) if v.reference.id == old.id => Some(v),
                    _ => None,
                })
            })
            .ok_or_else(|| invalid("profile audio page did not supply the exact file"))?;
        if audio.reference.file_reference.is_empty()
            || audio.reference.file_reference == old.file_reference
        {
            return Err(invalid(
                "profile audio page did not renew the file reference",
            ));
        }
        Ok(audio.reference.clone())
    }
}
#[async_trait::async_trait]
pub trait ReadTransport: Send + Sync {
    async fn profile_audios(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Page, TransportError>;
}
crate::stars::redacted!(NativeAudio, HttpAudio, Audio, Page);
