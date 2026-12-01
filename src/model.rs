//! Transport-independent identities and validated declarative messages.

use std::{collections::BTreeSet, path::PathBuf, sync::Arc};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::text::Text;
mod callback;
mod cards;
mod guest;
mod sending;
mod storage_key;
mod topic;
pub use cards::{Contact, Venue, VenueId};
pub use sending::NativeSendOptions;
pub use topic::DirectTopic;

const SHA256_HEX_BYTES: usize = 64;
const MAX_VIEWPORT_BYTES: usize = 128;

// Internally tagged derives also accept positional sequences; portable
// message values use only named fields.
pub(crate) fn deserialize_tagged_map<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct TaggedMap<T>(std::marker::PhantomData<T>);

    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for TaggedMap<T> {
        type Value = T;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a tagged map")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }

    deserializer.deserialize_map(TaggedMap(std::marker::PhantomData))
}

macro_rules! id {
    ($name:ident, $inner:ty) => {
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(pub $inner);
    };
}

id!(BotId, i64);
id!(UserId, i64);
id!(MessageId, i32);

pub(crate) const MAX_BOT_ALIAS_BYTES: usize = 32;

// Existing collectible aliases can be shorter than a new basic username.
pub(crate) fn is_bot_alias(value: &str) -> bool {
    value.len() <= MAX_BOT_ALIAS_BYTES
        && value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphabetic)
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !value.ends_with('_')
        && !value.contains("__")
}

pub(crate) fn is_language_code(value: &str) -> bool {
    value.is_empty() || (value.len() == 2 && value.bytes().all(|b| b.is_ascii_lowercase()))
}

/// Bare Telegram IDs, with their peer kind preserved (never inferred from sign).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Peer {
    User(i64),
    Group(i64),
    Channel(i64),
}

impl Peer {
    const BOT_API_CHANNEL_OFFSET: i64 = 1_000_000_000_000;

    pub fn bare_id(self) -> i64 {
        match self {
            Self::User(id) | Self::Group(id) | Self::Channel(id) => id,
        }
    }

    // https://core.telegram.org/api/bots/ids
    pub(crate) fn bot_api_id(self) -> Option<i64> {
        match self {
            Self::User(id @ 1..=0xff_ffff_ffff) => Some(id),
            Self::Group(id @ 1..=999_999_999_999) => Some(-id),
            Self::Channel(id @ (1..=997_852_516_352 | 1_002_147_483_649..=3_000_000_000_000)) => {
                Some(-Self::BOT_API_CHANNEL_OFFSET - id)
            }
            _ => None,
        }
    }

    pub(crate) fn from_bot_api_id(id: i64) -> Option<Self> {
        let peer = if id >= 0 {
            Self::User(id)
        } else if id > -Self::BOT_API_CHANNEL_OFFSET {
            Self::Group(-id)
        } else {
            Self::Channel(id.checked_neg()? - Self::BOT_API_CHANNEL_OFFSET)
        };
        peer.bot_api_id().map(|_| peer)
    }
}

/// Message destinations and incoming interaction contexts. Guest contexts require
/// a query answer; ordinary chat routing is not interchangeable with them.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Target {
    Chat {
        peer: Peer,
        thread: Option<MessageId>,
        business_connection: Option<String>,
        /// HTTP direct-messages topic, distinct from a forum message/thread ID.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        direct_topic: Option<i64>,
        /// Native monoforum topic user, distinct from the HTTP topic integer.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        native_topic: Option<UserId>,
    },
    Inline {
        id: String,
    },
    /// One peerless native ephemeral callback. This is an interaction context,
    /// not a message address. Construct with Target::peerless_callback.
    Callback {
        id: String,
    },
    /// One guest invocation, isolated from ordinary chats and other queries.
    /// Construct with [`Target::guest`]; `id` is a protocol-qualified digest,
    /// not the Telegram query ID used to answer the query.
    Guest {
        id: String,
        peer: Peer,
        thread: Option<MessageId>,
    },
}

/// Application state and serialization boundary. Owner distinguishes personal
/// workflows inside shared chats; viewport distinguishes independent interfaces.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Scope {
    pub bot: BotId,
    pub target: Target,
    pub owner: Option<UserId>,
    pub viewport: String,
}

impl Scope {
    pub fn private(bot: BotId, user: UserId) -> Self {
        Self {
            bot,
            target: Target::Chat {
                peer: Peer::User(user.0),
                thread: None,
                business_connection: None,
                direct_topic: None,
                native_topic: None,
            },
            owner: Some(user),
            viewport: "main".into(),
        }
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        self.target.validate_topics()?;
        if self.bot.0 <= 0 || self.owner.is_some_and(|id| id.0 <= 0) {
            return Err(ValidationError::InvalidId);
        }
        if self.viewport.is_empty() || self.viewport.len() > MAX_VIEWPORT_BYTES {
            return Err(ValidationError::InvalidKey);
        }
        match &self.target {
            Target::Chat {
                peer,
                thread,
                business_connection,
                direct_topic,
                ..
            } => {
                if peer.bare_id() <= 0
                    || thread.is_some_and(|id| id.0 <= 0)
                    || direct_topic.is_some_and(|id| id <= 0)
                {
                    return Err(ValidationError::InvalidId);
                }
                if business_connection.as_ref().is_some_and(|s| s.is_empty()) {
                    return Err(ValidationError::InvalidId);
                }
            }
            Target::Inline { id } if id.is_empty() => return Err(ValidationError::InvalidId),
            Target::Inline { .. } => {}
            Target::Callback { id } => callback::validate(id)?,
            Target::Guest { id, peer, thread } => guest::validate(id, *peer, *thread)?,
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum RemoteMessage {
    Chat(MessageId),
    Inline(String),
    Ephemeral { id: MessageId, receiver: UserId },
}

impl RemoteMessage {
    pub(crate) fn valid_identity(&self) -> bool {
        match self {
            Self::Chat(id) => id.0 > 0,
            Self::Inline(id) => !id.is_empty(),
            Self::Ephemeral { id, receiver } => id.0 > 0 && receiver.0 > 0,
        }
    }
}

pub use crate::keyboard::{Button, ButtonAction, Keyboard};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MediaKind {
    Photo,
    Video,
    Animation,
    Document,
    Audio,
    Voice,
    VideoNote,
    Sticker,
    LivePhoto,
}

impl MediaKind {
    pub(crate) const fn supports_media_edit(self) -> bool {
        matches!(
            self,
            Self::Photo
                | Self::LivePhoto
                | Self::Video
                | Self::Animation
                | Self::Document
                | Self::Audio
        )
    }
}

/// Native MTProto media reference, deliberately distinct from HTTP Bot API file IDs.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaReference {
    pub bot: BotId,
    pub kind: MediaKind,
    pub id: i64,
    pub access_hash: i64,
    pub file_reference: Bytes,
    pub dc_id: i32,
    pub photo_size: Option<String>,
    pub origin: Option<(Peer, MessageId)>,
}

impl MediaReference {
    /// Maximum token size for a native file reference.
    pub const MAX_REFERENCE_BYTES: usize = 64 * 1024;

    /// Compare native download credentials without comparing media identity
    /// or provenance. Resend requests do not carry the DC.
    pub(crate) fn same_file_credentials(&self, other: &Self) -> bool {
        self.dc_id == other.dc_id
            && self.access_hash == other.access_hash
            && self.file_reference == other.file_reference
    }

    /// Check a native resend credential's shape and issuing bot without copying it.
    /// This does not establish freshness, access, media-kind compatibility or
    /// whether a particular download selector is usable.
    pub fn is_reusable_by(&self, bot: BotId) -> bool {
        bot.0 > 0
            && self.bot == bot
            && self.id != 0
            && self.dc_id > 0
            && !self.file_reference.is_empty()
            && self.file_reference.len() <= Self::MAX_REFERENCE_BYTES
            && self.photo_size.as_ref().is_none_or(|s| s.len() <= 32)
            && self
                .origin
                .is_none_or(|(peer, id)| peer.bare_id() > 0 && id.0 > 0)
    }
}

impl std::fmt::Debug for MediaReference {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MediaReference")
            .field("bot", &self.bot)
            .field("kind", &self.kind)
            .field("id", &self.id)
            .field("dc_id", &self.dc_id)
            .finish_non_exhaustive()
    }
}

/// Reusable HTTP Bot API file identity. File IDs belong to the issuing bot.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotApiFile {
    pub bot: BotId,
    pub kind: MediaKind,
    pub file_id: String,
    pub file_unique_id: Option<String>,
}

impl BotApiFile {
    /// Check a Bot API resend credential's shape and issuing bot without copying
    /// it. This does not establish remote access; `file_unique_id` is metadata,
    /// never a resend credential.
    pub fn is_reusable_by(&self, bot: BotId) -> bool {
        bot.0 > 0
            && self.bot == bot
            && Self::reusable_fields(&self.file_id, self.file_unique_id.as_deref())
    }

    pub(crate) fn reusable_fields(file_id: &str, file_unique_id: Option<&str>) -> bool {
        valid_bot_api_file_id(file_id) && file_unique_id.is_none_or(|s| s.len() <= 4096)
    }
}

pub(crate) fn valid_bot_api_file_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 4096
        && !value.chars().any(|c| c.is_control() || c.is_whitespace())
}

impl std::fmt::Debug for BotApiFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BotApiFile")
            .field("bot", &self.bot)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MediaSource {
    File(PathBuf),
    Bytes {
        data: Bytes,
        filename: String,
    },
    /// Immutable content in an explicitly configured asset store.
    Stored(crate::asset::Reference),
    Url(String),
    Reference(MediaReference),
    BotApi(BotApiFile),
}

impl std::fmt::Debug for MediaSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::File(path) => f.debug_tuple("File").field(path).finish(),
            Self::Bytes { data, filename } => f
                .debug_struct("Bytes")
                .field("length", &data.len())
                .field("filename", filename)
                .finish(),
            Self::Url(_) => f.write_str("Url([redacted])"),
            Self::Stored(reference) => reference.fmt(f),
            Self::Reference(r) => f
                .debug_struct("Reference")
                .field("kind", &r.kind)
                .field("id", &r.id)
                .finish_non_exhaustive(),
            Self::BotApi(file) => file.fmt(f),
        }
    }
}

/// Media content. Equality preserves the wire bits of floating-point metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Media {
    pub kind: MediaKind,
    pub source: MediaSource,
    pub mime_type: String,
    pub filename: Option<String>,
    #[serde(serialize_with = "crate::codec::serialize_optional_finite")]
    pub duration_seconds: Option<f64>,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub performer: Option<String>,
    pub title: Option<String>,
    pub spoiler: bool,
    #[serde(
        default,
        skip_serializing_if = "crate::media_options::Options::is_empty"
    )]
    pub options: crate::media_options::Options,
    /// Video paired with a live photo. Ordinary photos leave this unset.
    pub live_photo_video: Option<MediaSource>,
}

impl PartialEq for Media {
    fn eq(&self, other: &Self) -> bool {
        let Self {
            kind,
            source,
            mime_type,
            filename,
            duration_seconds,
            width,
            height,
            performer,
            title,
            spoiler,
            options,
            live_photo_video,
        } = self;
        *kind == other.kind
            && duration_seconds.map(f64::to_bits) == other.duration_seconds.map(f64::to_bits)
            && *width == other.width
            && *height == other.height
            && *spoiler == other.spoiler
            && *mime_type == other.mime_type
            && *filename == other.filename
            && *performer == other.performer
            && *title == other.title
            && *options == other.options
            && *live_photo_video == other.live_photo_video
            && *source == other.source
    }
}

impl Eq for Media {}

impl Media {
    pub(crate) fn validate_caption(&self, caption: &Text) -> Result<(), ValidationError> {
        caption.validate(1024, true)?;
        self.options.validate(self)?;
        for source in self.sources() {
            if let MediaSource::Stored(reference) = source {
                reference
                    .validate()
                    .map_err(|_| ValidationError::MediaMetadata)?;
            }
        }
        if self
            .duration_seconds
            .is_some_and(|d| !d.is_finite() || d < 0.0)
            || self.width.is_some_and(|w| w <= 0)
            || self.height.is_some_and(|h| h <= 0)
        {
            return Err(ValidationError::MediaMetadata);
        }
        let original_kind = match &self.source {
            MediaSource::Reference(reference) => Some(reference.kind),
            MediaSource::BotApi(reference) => Some(reference.kind),
            _ => None,
        };
        if original_kind.is_some_and(|kind| {
            kind != self.kind && !(self.kind == MediaKind::LivePhoto && kind == MediaKind::Photo)
        }) || (self.kind == MediaKind::LivePhoto) != self.live_photo_video.is_some()
        {
            return Err(ValidationError::MediaMetadata);
        }
        Ok(())
    }
    pub fn sources(&self) -> impl Iterator<Item = &MediaSource> {
        self.parts().map(|(_, _, source)| source)
    }
    pub fn sources_mut(&mut self) -> impl Iterator<Item = &mut MediaSource> {
        self.parts_mut().map(|(_, _, source)| source)
    }
    pub(crate) fn parts(
        &self,
    ) -> impl Iterator<Item = (bool, crate::receipt::MediaPart, &MediaSource)> {
        use crate::receipt::MediaPart::*;
        [
            (false, Main, Some(&self.source)),
            (true, Main, self.live_photo_video.as_ref()),
            (false, Thumbnail, self.options.thumbnail.as_ref()),
            (false, Cover, self.options.cover.as_ref()),
        ]
        .into_iter()
        .filter_map(|(video, part, source)| source.map(|source| (video, part, source)))
    }
    pub(crate) fn parts_mut(
        &mut self,
    ) -> impl Iterator<Item = (bool, crate::receipt::MediaPart, &mut MediaSource)> {
        use crate::receipt::MediaPart::*;
        [
            (false, Main, Some(&mut self.source)),
            (true, Main, self.live_photo_video.as_mut()),
            (false, Thumbnail, self.options.thumbnail.as_mut()),
            (false, Cover, self.options.cover.as_mut()),
        ]
        .into_iter()
        .filter_map(|(video, part, source)| source.map(|source| (video, part, source)))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Content {
    Widget(std::sync::Arc<crate::widget::Outgoing>),
    /// Full static/live location state, including optional accuracy.
    Geo(crate::location::Location),
    Game(std::sync::Arc<crate::game::Outgoing>),
    PaidMedia(std::sync::Arc<crate::paid_media::Outgoing>),
    Checklist(std::sync::Arc<crate::checklist::Outgoing>),
    Invoice(std::sync::Arc<crate::invoice::Outgoing>),
    Poll(std::sync::Arc<crate::poll::Outgoing>),
    Rich(std::sync::Arc<crate::rich::RichMessage>),
    Text {
        text: Text,
        link_preview: crate::preview::LinkPreview,
    },
    Media {
        media: std::sync::Arc<Media>,
        caption: Text,
        caption_above: bool,
    },
    Location {
        #[serde(serialize_with = "crate::codec::serialize_finite")]
        latitude: f64,
        #[serde(serialize_with = "crate::codec::serialize_finite")]
        longitude: f64,
    },
    Contact(Contact),
    Venue(Venue),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ContentEquality {
    Exact,
    WireEquivalent,
    Different,
}

/// Position of an outgoing primary media item within its message content.
/// Poll choices and paid items are indexed from zero; rich names are borrowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaPosition<'a> {
    Single,
    Paid(usize),
    Poll(crate::poll::AttachmentSlot),
    Rich(&'a str),
}

enum MediaItems<S, P, Q, R> {
    Empty,
    Single(S),
    Paid(P),
    Poll(Q),
    Rich(R),
}

impl<T, S, P, Q, R> Iterator for MediaItems<S, P, Q, R>
where
    S: Iterator<Item = T>,
    P: Iterator<Item = T>,
    Q: Iterator<Item = T>,
    R: Iterator<Item = T>,
{
    type Item = T;

    fn next(&mut self) -> Option<T> {
        match self {
            Self::Empty => None,
            Self::Single(items) => items.next(),
            Self::Paid(items) => items.next(),
            Self::Poll(items) => items.next(),
            Self::Rich(items) => items.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Empty => (0, Some(0)),
            Self::Single(items) => items.size_hint(),
            Self::Paid(items) => items.size_hint(),
            Self::Poll(items) => items.size_hint(),
            Self::Rich(items) => items.size_hint(),
        }
    }
}

impl Content {
    /// Check date entities against Telegram's rolling server-time window.
    pub fn validate_dates_at(&self, now: u64) -> Result<(), ValidationError> {
        match self {
            Self::Widget(widget) => widget.caption.validate_dates_at(now),
            Self::PaidMedia(paid) => paid.caption.validate_dates_at(now),
            Self::Checklist(list) => list.validate_dates_at(now),
            Self::Poll(poll) => poll.validate_dates_at(now),
            Self::Text { text, .. } => text.validate_dates_at(now),
            Self::Media { caption, .. } => caption.validate_dates_at(now),
            Self::Rich(rich) => rich.validate_dates_at(false, now),
            Self::Geo(_)
            | Self::Location { .. }
            | Self::Contact(_)
            | Self::Venue(_)
            | Self::Invoice(_)
            | Self::Game(_) => Ok(()),
        }
    }
    /// Visit the primary media items: paid media in item order, poll media in
    /// attachment order, and rich attachments in key order. Auxiliary files
    /// such as Live Photo videos remain part of their corresponding [`Media`].
    pub fn media_items(&self) -> impl Iterator<Item = &Media> {
        self.media_items_with_positions().map(|(_, media)| media)
    }

    /// Visit media with their typed positions, without allocating names or an
    /// intermediate collection. The order is the same as [`Self::media_items`].
    pub fn media_items_with_positions(&self) -> impl Iterator<Item = (MediaPosition<'_>, &Media)> {
        match self {
            Self::Media { media, .. } => {
                MediaItems::Single(std::iter::once((MediaPosition::Single, media.as_ref())))
            }
            Self::PaidMedia(paid) => MediaItems::Paid(
                paid.media
                    .iter()
                    .enumerate()
                    .map(|(index, media)| (MediaPosition::Paid(index), media.as_ref())),
            ),
            Self::Poll(poll) => {
                MediaItems::Poll(poll.attachments().filter_map(|(slot, attachment)| {
                    Some((MediaPosition::Poll(slot), attachment.media()?))
                }))
            }
            Self::Rich(rich) => MediaItems::Rich(
                rich.media
                    .iter()
                    .map(|(name, media)| (MediaPosition::Rich(name.as_str()), media.as_ref())),
            ),
            _ => MediaItems::Empty,
        }
    }

    /// Mutably look up a primary media item by position, without traversing
    /// other slots or converting the position to a receipt name.
    /// Returns `None` for an absent, non-media, or mismatched position.
    pub fn media_item_mut(&mut self, position: MediaPosition<'_>) -> Option<&mut Media> {
        match (self, position) {
            (Self::Media { media, .. }, MediaPosition::Single) => Some(Arc::make_mut(media)),
            (Self::PaidMedia(paid), MediaPosition::Paid(index)) => {
                paid.media.get(index)?;
                Arc::make_mut(paid).media.get_mut(index).map(Arc::make_mut)
            }
            (Self::Poll(poll), MediaPosition::Poll(slot)) => {
                poll.attachment(slot)?.media()?;
                Arc::make_mut(poll).attachment_mut(slot)?.media_mut()
            }
            (Self::Rich(rich), MediaPosition::Rich(name)) => {
                rich.media.get(name)?;
                Arc::make_mut(rich).media.get_mut(name).map(Arc::make_mut)
            }
            _ => None,
        }
    }

    /// Edit media items in the same order as [`Self::media_items`], without
    /// collecting them. Shared containers use copy-on-write when opening the
    /// iterator; an individual shared [`Media`] is copied only when yielded.
    pub fn media_items_mut(&mut self) -> impl Iterator<Item = &mut Media> {
        self.media_items_mut_if(|_| true)
    }

    pub(crate) fn media_items_mut_if(
        &mut self,
        predicate: impl Fn(&Media) -> bool + Copy,
    ) -> impl Iterator<Item = &mut Media> {
        // Do not copy a shared container unless at least one item needs mutation.
        if !self.media_items().any(predicate) {
            return MediaItems::Empty;
        }
        match self {
            Self::Media { media, .. } => {
                MediaItems::Single(std::iter::once(media).map(Arc::make_mut))
            }
            Self::PaidMedia(paid) => MediaItems::Paid(
                Arc::make_mut(paid)
                    .media
                    .iter_mut()
                    .filter(move |media| predicate(media.as_ref()))
                    .map(Arc::make_mut),
            ),
            Self::Poll(poll) => MediaItems::Poll(
                Arc::make_mut(poll)
                    .attachments_mut()
                    .filter(move |(_, attachment)| attachment.media().is_some_and(predicate))
                    .filter_map(|(_, attachment)| attachment.media_mut()),
            ),
            Self::Rich(rich) => MediaItems::Rich(
                Arc::make_mut(rich)
                    .media
                    .values_mut()
                    .filter(move |media| predicate(media.as_ref()))
                    .map(Arc::make_mut),
            ),
            _ => MediaItems::Empty,
        }
    }

    pub fn text(value: impl Into<Text>) -> Self {
        Self::text_with_preview(value, crate::preview::LinkPreview::Disabled)
    }

    pub fn text_with_preview(value: impl Into<Text>, preview: crate::preview::LinkPreview) -> Self {
        Self::Text {
            text: value.into(),
            link_preview: preview,
        }
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::Widget(widget) => widget.validate(),
            Self::Geo(value) => value.validate(),
            Self::PaidMedia(paid) => paid.validate(),
            Self::Checklist(list) => list.validate(),
            Self::Game(game) => game.validate(),
            Self::Invoice(invoice) => invoice
                .validate()
                .map_err(|e| ValidationError::Invoice(e.to_string())),
            Self::Poll(poll) => poll.validate(),
            Self::Rich(rich) => rich.validate(false),
            Self::Contact(contact) => contact.validate(),
            Self::Venue(venue) => venue.validate(),
            Self::Text { text, link_preview } => {
                text.validate(4096, false)?;
                link_preview.validate()
            }
            Self::Media { media, caption, .. } => media.validate_caption(caption),
            Self::Location {
                latitude,
                longitude,
            } => {
                if !latitude.is_finite()
                    || !longitude.is_finite()
                    || !(-90.0..=90.0).contains(latitude)
                    || !(-180.0..=180.0).contains(longitude)
                {
                    Err(ValidationError::Location)
                } else {
                    Ok(())
                }
            }
        }
    }

    pub(crate) fn compare_wire(&self, other: &Self) -> ContentEquality {
        if self == other {
            ContentEquality::Exact
        } else if crate::location::same_static_content(self, other)
            || matches!((self, other), (Self::Widget(a), Self::Widget(b))
                if a.edit_data() == b.edit_data()
                    && a.caption == b.caption
                    && a.caption_above == b.caption_above
                    && a.same_definition(b))
        {
            ContentEquality::WireEquivalent
        } else {
            ContentEquality::Different
        }
    }

    pub(crate) fn wire_eq(&self, other: &Self) -> bool {
        self.compare_wire(other) != ContentEquality::Different
    }

    pub fn editable_to(&self, next: &Self) -> bool {
        self.wire_eq(next) || self.editable_when_changed(next)
    }

    pub(crate) fn editable_when_changed(&self, next: &Self) -> bool {
        match (self, next) {
            (Self::Widget(a), Self::Widget(b)) => a.same_definition(b),
            (Self::Geo(old), Self::Geo(new)) => old.live.is_some() && old.transition(new).is_ok(),
            (Self::PaidMedia(a), Self::PaidMedia(b)) => a.same_terms(b),
            (Self::Checklist(_), Self::Checklist(_)) => true,
            (Self::Text { .. } | Self::Rich(_), Self::Text { .. } | Self::Rich(_)) => true,
            (Self::Media { media: a, .. }, Self::Media { media: b, .. }) => {
                (a.kind.supports_media_edit() && b.kind.supports_media_edit()) || a == b
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendOptions {
    pub protect_content: bool,
    pub silent: bool,
    pub reply_to: Option<MessageId>,
    /// Extended reply. Mutually exclusive with the `reply_to` shorthand.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply: Option<crate::reply::Reply>,
    /// Opaque nonzero message-effect ID; negative values are valid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<i64>,
    /// Explicit opt-in to Telegram's paid broadcast allowance. Defaults to false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paid_broadcast: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ephemeral: Option<EphemeralOptions>,
    /// Proposed price/date in a linked channel's direct-message topic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggested_post: Option<crate::suggested_post::Terms>,
    /// Native send-only controls. HTTP, inline and ephemeral requests reject them.
    #[serde(default, skip_serializing_if = "NativeSendOptions::is_empty")]
    pub native: NativeSendOptions,
}

impl SendOptions {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.native.validate()?;
        if self.ephemeral.is_some() && !self.native.is_empty() {
            return Err(ValidationError::SendOptions(
                "ephemeral requests cannot carry native chat send options",
            ));
        }
        if self.reply_to.is_some_and(|id| id.0 <= 0) || self.effect == Some(0) {
            return Err(ValidationError::InvalidId);
        }
        if self.reply_to.is_some() && self.reply.is_some() {
            return Err(ValidationError::Reply(
                "reply and reply_to are mutually exclusive",
            ));
        }
        if let Some(reply) = &self.reply {
            reply.validate()?;
        }
        if let Some(terms) = &self.suggested_post {
            terms
                .validate(crate::receipt::Protocol::Native)
                .map_err(|_| ValidationError::SuggestedPost("invalid offer price or date"))?;
            if self.ephemeral.is_some() {
                return Err(ValidationError::SuggestedPost("offers cannot be ephemeral"));
            }
        }
        Ok(())
    }
    pub fn validate_context(&self, scope: &Scope) -> Result<(), ValidationError> {
        self.validate()?;
        self.check_context(scope)
    }

    pub(crate) fn check_context(&self, scope: &Scope) -> Result<(), ValidationError> {
        self.native.validate_context(scope)?;
        if let Some(terms) = &self.suggested_post {
            terms.validate_context(scope)?;
        }
        if matches!(scope.target, Target::Guest { .. } | Target::Callback { .. }) {
            return Err(ValidationError::Reply(
                "query contexts require their dedicated answer operation",
            ));
        }
        if let Some(reply) = &self.reply {
            reply.check_context(scope, self.ephemeral.is_some())?;
        }
        if self.effect.is_some()
            && !matches!(
                scope.target,
                Target::Chat {
                    peer: Peer::User(_),
                    ..
                }
            )
        {
            return Err(ValidationError::Reply(
                "message effects require a private chat",
            ));
        }
        if matches!(scope.target, Target::Inline { .. })
            && (self.reply_to.is_some() || self.paid_broadcast)
        {
            return Err(ValidationError::Reply(
                "inline messages cannot set send-only reply or paid-broadcast options",
            ));
        }
        Ok(())
    }
    pub fn validate_dates_at(&self, now: u64) -> Result<(), ValidationError> {
        if let Some(reply) = &self.reply {
            reply.validate_dates_at(now)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EphemeralOptions {
    pub receiver: UserId,
    pub callback_query: Option<crate::event::QueryId>,
    pub replace_callback_message: bool,
}

impl EphemeralOptions {
    pub(crate) fn target_peer(target: &Target, sending: bool) -> Option<Peer> {
        match target {
            Target::Chat {
                peer,
                business_connection: None,
                direct_topic: None,
                native_topic: None,
                ..
            } if !sending || matches!(peer, Peer::Group(_) | Peer::Channel(_)) => Some(*peer),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Retention {
    #[default]
    Managed,
    /// Can be edited, but never automatically deleted or moved.
    Retain,
    /// Cannot be edited or automatically deleted.
    Immutable,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Message {
    pub key: String,
    pub content: Content,
    pub keyboard: Keyboard,
    pub options: SendOptions,
    pub retention: Retention,
}

impl Message {
    /// Static locations are managed. Live locations are retained so navigation
    /// cannot delete the message and start a new sharing session on return.
    pub fn location(key: impl Into<String>, location: crate::location::Location) -> Self {
        let retention = if location.live.is_some() {
            Retention::Retain
        } else {
            Retention::Managed
        };
        Self {
            content: Content::Geo(location),
            retention,
            ..Self::text(key, "")
        }
    }

    /// Retain widget identity and interactive state across navigation. Managed
    /// cleanup deletes the message; returning publishes a new widget instance.
    pub fn widget(key: impl Into<String>, widget: crate::widget::Outgoing) -> Self {
        Self {
            content: Content::Widget(std::sync::Arc::new(widget)),
            retention: Retention::Retain,
            ..Self::text(key, "")
        }
    }
    /// Retain game identity and scores across screen transitions. Screens edit only
    /// the launch keyboard; scoreboard text belongs to Telegram. Managed cleanup
    /// deletes the message rather than preserving that game and its scores.
    pub fn game(key: impl Into<String>, game: crate::game::Outgoing) -> Self {
        Self {
            content: Content::Game(std::sync::Arc::new(game)),
            keyboard: Keyboard::inline(vec![vec![Button::new("Play", ButtonAction::Game)]]),
            retention: Retention::Retain,
            ..Self::text(key, "")
        }
    }
    /// Retain collaborative state; edits preserve completions by stable task ID.
    /// Managed cleanup deletes the message; returning publishes a new checklist.
    pub fn checklist(key: impl Into<String>, checklist: crate::checklist::Outgoing) -> Self {
        Self {
            content: Content::Checklist(std::sync::Arc::new(checklist)),
            retention: Retention::Retain,
            ..Self::text(key, "")
        }
    }
    /// Retain purchased content across screen navigation. Price, payload and media
    /// are fixed for in-place edits; caption and inline markup may change.
    /// Managed cleanup deletes the offer message; returning publishes a new one.
    pub fn paid_media(key: impl Into<String>, paid: crate::paid_media::Outgoing) -> Self {
        Self {
            content: Content::PaidMedia(std::sync::Arc::new(paid)),
            retention: Retention::Retain,
            ..Self::text(key, "")
        }
    }
    /// Retains invoice messages unless the application explicitly chooses managed
    /// cleanup, which deletes the invoice message, not any associated payment.
    /// A later send is a new invoice message. The explicit Pay button keeps
    /// default rendering deterministic.
    pub fn invoice(key: impl Into<String>, invoice: impl Into<crate::invoice::Outgoing>) -> Self {
        Self {
            content: Content::Invoice(std::sync::Arc::new(invoice.into())),
            keyboard: Keyboard::inline(vec![vec![Button::new("Pay", ButtonAction::Pay)]]),
            retention: Retention::Retain,
            ..Self::text(key, "")
        }
    }
    /// Polls retain their messages by default so screen replacement cannot
    /// silently discard a running vote. Keep the [`crate::poll::Handle`] to stop
    /// the vote separately, or use [`crate::engine::Transition::release_retained`]
    /// to detach the message without deleting it or stopping the vote.
    pub fn poll(key: impl Into<String>, poll: crate::poll::Outgoing) -> Self {
        Self {
            content: Content::Poll(std::sync::Arc::new(poll)),
            retention: Retention::Retain,
            ..Self::text(key, "")
        }
    }

    /// Publish a disposable poll. Replacing or removing this message can delete
    /// it; publishing the poll again starts a new vote.
    pub fn managed_poll(key: impl Into<String>, poll: crate::poll::Outgoing) -> Self {
        Self::poll(key, poll).with_retention(Retention::Managed)
    }

    /// Set the reconciliation policy without changing content validation.
    /// Choosing [`Retention::Managed`] allows automatic deletion and replacement,
    /// which can lose identity or interactive state.
    pub fn with_retention(mut self, retention: Retention) -> Self {
        self.retention = retention;
        self
    }

    pub fn contact(key: impl Into<String>, contact: Contact) -> Self {
        Self {
            content: Content::Contact(contact),
            ..Self::text(key, "")
        }
    }
    pub fn venue(key: impl Into<String>, venue: Venue) -> Self {
        Self {
            content: Content::Venue(venue),
            ..Self::text(key, "")
        }
    }
    pub fn rich(key: impl Into<String>, rich: crate::rich::RichMessage) -> Self {
        Self {
            content: Content::Rich(std::sync::Arc::new(rich)),
            ..Self::text(key, "")
        }
    }
    pub fn text(key: impl Into<String>, text: impl Into<Text>) -> Self {
        Self {
            key: key.into(),
            content: Content::text(text),
            keyboard: Keyboard::default(),
            options: SendOptions::default(),
            retention: Retention::Managed,
        }
    }

    pub fn keyboard(mut self, keyboard: Keyboard) -> Self {
        self.keyboard = keyboard;
        self
    }

    /// Propose a post and retain it across navigation. Explicitly choosing
    /// `Retention::Managed` afterwards enables cleanup; deleting a paid post can
    /// affect its settlement. Existing immutable ownership is preserved.
    pub fn suggested_post(mut self, terms: crate::suggested_post::Terms) -> Self {
        self.options.suggested_post = Some(terms);
        if self.retention == Retention::Managed {
            self.retention = Retention::Retain;
        }
        self
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.key.is_empty() || self.key.len() > 128 {
            return Err(ValidationError::InvalidKey);
        }
        self.options.validate()?;
        if let Some(ephemeral) = &self.options.ephemeral
            && (ephemeral.receiver.0 <= 0
                || ephemeral
                    .callback_query
                    .as_ref()
                    .is_some_and(|query| !query.is_valid())
                || (ephemeral.replace_callback_message && ephemeral.callback_query.is_none()))
        {
            return Err(ValidationError::InvalidId);
        }
        self.content.validate()?;
        if matches!(self.content, Content::Game(_)) {
            crate::game::require_launch_button(&self.keyboard)?;
        }
        if matches!(self.content, Content::Invoice(_))
            && (!self.keyboard.is_inline()
                || (!self.keyboard.is_empty()
                    && !self
                        .keyboard
                        .inline_buttons()
                        .next()
                        .is_some_and(|b| matches!(b.action, ButtonAction::Pay))))
        {
            return Err(ValidationError::Keyboard(
                "invoice markup must be inline with a Pay button first, or empty",
            ));
        }
        self.keyboard.validate()
    }

    /// Validate a new send separately from an existing message snapshot.
    pub fn validate_send(&self) -> Result<(), ValidationError> {
        self.validate()?;
        if let Content::Geo(location) = &self.content {
            location.validate_send()?;
        }
        Ok(())
    }

    pub fn same_wire_content(&self, other: &Self) -> bool {
        self.options == other.options
            && self.keyboard == other.keyboard
            && self.content.wire_eq(&other.content)
    }

    pub fn validate_context(&self, scope: &Scope) -> Result<(), ValidationError> {
        self.validate_context_for(scope, false)
    }
    pub(crate) fn validate_callback_context(&self, scope: &Scope) -> Result<(), ValidationError> {
        self.validate_context_for(scope, true)
    }
    fn validate_context_for(
        &self,
        scope: &Scope,
        callback_only: bool,
    ) -> Result<(), ValidationError> {
        for media in self.content.media_items() {
            media.options.validate_bot(scope.bot)?;
        }
        if let Content::Widget(widget) = &self.content {
            widget.validate_context(scope, self.options.ephemeral.is_some())?;
            if self.options.suggested_post.is_some() {
                return Err(ValidationError::Widget);
            }
        }
        if crate::location::is_live(&self.content) && self.options.ephemeral.is_some() {
            return Err(ValidationError::Geo("ephemeral locations cannot be live"));
        }
        if let Content::Game(game) = &self.content {
            game.validate_context(scope, self.options.ephemeral.is_some())?;
        }
        if let Content::Checklist(list) = &self.content {
            list.validate_context(scope, self.options.ephemeral.is_some())?;
            if !self.keyboard.is_inline() {
                return Err(ValidationError::Checklist(
                    "checklists require inline keyboards",
                ));
            }
        }
        if let Content::PaidMedia(paid) = &self.content {
            paid.validate_context(scope, self.options.ephemeral.is_some())?;
        }
        if let Content::Invoice(invoice) = &self.content {
            invoice
                .validate_context(scope, self.options.ephemeral.is_some())
                .map_err(|e| ValidationError::Invoice(e.to_string()))?;
        }
        if let Content::Poll(poll) = &self.content {
            poll.validate_context(scope, self.options.ephemeral.is_some())?;
        }
        if let Content::Rich(rich) = &self.content {
            rich.validate_context(
                scope,
                self.options.ephemeral.is_some() || callback_only,
                false,
            )?;
        }
        if callback_only && matches!(scope.target, Target::Callback { .. }) {
            // Dedicated callback commands separately allow only protection;
            // this context has no address for ordinary send options.
            self.options.validate()?;
        } else {
            self.options.validate_context(scope)?;
        }
        self.keyboard
            .validate_context(scope, self.options.ephemeral.is_some() || callback_only)?;
        if self.keyboard.inline_buttons().any(|b| {
            matches!(b.action, ButtonAction::Game) && !matches!(self.content, Content::Game(_))
                || matches!(b.action, ButtonAction::Pay)
                    && !matches!(self.content, Content::Invoice(_))
        }) {
            return Err(ValidationError::Keyboard(
                "Pay and Game buttons require their corresponding message content",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Screen {
    pub id: String,
    pub messages: Vec<Message>,
}

impl Screen {
    pub fn new(id: impl Into<String>, messages: impl IntoIterator<Item = Message>) -> Self {
        Self {
            id: id.into(),
            messages: messages.into_iter().collect(),
        }
    }

    pub fn text(id: impl Into<String>, text: impl Into<Text>) -> Self {
        Self::new(id, [Message::text("body", text)])
    }

    /// Count visible structured blocks in the final layout, treating each
    /// non-rich message as one block. Valid raw rich markup makes the total unknown.
    /// This validates rich content, but does not replace full screen validation.
    pub fn visible_blocks(&self) -> Result<Option<usize>, ValidationError> {
        let mut total = Some(0);
        for message in &self.messages {
            let blocks = match &message.content {
                Content::Rich(rich) => rich.layout_metrics(false)?.map(|m| m.visible_blocks),
                _ => Some(1),
            };
            total = total.zip(blocks).map(|(total, blocks)| total + blocks);
        }
        Ok(total)
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.id.is_empty() || self.id.len() > 128 {
            return Err(ValidationError::InvalidKey);
        }
        // A strictly increasing sequence is already unique. On other
        // orders, preserve message-order validation and duplicate errors.
        if self.messages.is_sorted_by(|a, b| a.key < b.key) {
            return self.messages.iter().try_for_each(Message::validate);
        }
        // At most 28 duplicate checks for small unordered screens, without
        // allocating a tree. Large screens keep the logarithmic lookup.
        let scan_prefix = self.messages.len() <= 8;
        let mut keys = BTreeSet::new();
        for (index, message) in self.messages.iter().enumerate() {
            message.validate()?;
            let duplicate = if scan_prefix {
                self.messages[..index]
                    .iter()
                    .any(|earlier| earlier.key == message.key)
            } else {
                !keys.insert(&message.key)
            };
            if duplicate {
                return Err(ValidationError::DuplicateKey(message.key.clone()));
            }
        }
        Ok(())
    }
}

/// A structurally validated publication with its original binary byte budget.
#[derive(Debug)]
pub(crate) struct BoundedFrame {
    screen: Screen,
    max_bytes: usize,
}

impl BoundedFrame {
    pub(crate) fn new(screen: Screen, max_bytes: usize) -> Result<Self, String> {
        screen.validate().map_err(|error| error.to_string())?;
        Self::check_size(&screen, max_bytes).map_err(|error| error.to_string())?;
        Ok(Self { screen, max_bytes })
    }

    pub(crate) fn check_size(
        screen: &Screen,
        max_bytes: usize,
    ) -> Result<(), crate::codec::binary::Error> {
        crate::codec::binary::serialized_size(screen, max_bytes).map(|_| ())
    }

    pub(crate) fn into_parts(self) -> (Screen, usize) {
        (self.screen, self.max_bytes)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ObservedMessage {
    /// Shared-widget identity returned by Telegram; never synthesized from HTML.
    /// New shared widgets published inline remain `None` until a query supplies
    /// the ID. Static widgets always use `None`; shared chat sends require an ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub widget: Option<crate::widget::Id>,
    /// Confirmed external delivery constraints, preserved through later edits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adopted: Option<crate::adoption::Provenance>,
    /// Telegram poll identity, present only after authoritative confirmation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll: Option<crate::poll::Id>,
    pub remote: RemoteMessage,
    pub message: Message,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ValidationError {
    #[error("invalid actor language code")]
    ActorLanguageCode,
    #[error("invalid forum pin observation or routing context")]
    ForumPins,
    #[error("invalid chat lifecycle event")]
    Lifecycle,
    #[error("invalid received media metadata")]
    ReceivedMedia,
    #[error("invalid widget content, identity, or context")]
    Widget,
    #[error("invalid geolocation lifecycle: {0}")]
    Geo(&'static str),
    #[error("invalid sending options: {0}")]
    SendOptions(&'static str),
    #[error("invalid suggested post: {0}")]
    SuggestedPost(&'static str),
    #[error("invalid story: {0}")]
    Story(&'static str),
    #[error("invalid gift: {0}")]
    Gift(&'static str),
    #[error("invalid wallet observation or service context")]
    Wallet,
    #[error("invalid paid-message observation or service context")]
    PaidMessage,
    #[error("invalid checklist: {0}")]
    Checklist(&'static str),
    #[error("invalid game: {0}")]
    Game(&'static str),
    #[error("invalid paid media: {0}")]
    PaidMedia(&'static str),
    #[error("invalid invoice: {0}")]
    Invoice(String),
    #[error("invalid poll: {0}")]
    Poll(&'static str),
    #[error("invalid rich content: {0}")]
    Rich(String),
    #[error("invalid Telegram identity")]
    InvalidId,
    #[error("keys must be nonempty and at most 128 bytes")]
    InvalidKey,
    #[error("duplicate message key: {0}")]
    DuplicateKey(String),
    #[error("text has {actual} characters; maximum {maximum} (empty may be disallowed)")]
    TextLength { actual: usize, maximum: usize },
    #[error("entity must cover nonempty text at UTF-16 character boundaries")]
    EntityBounds,
    #[error("invalid entity metadata: {0}")]
    EntityMetadata(&'static str),
    #[error("entity ranges cross or use unsupported nesting")]
    EntityNesting,
    #[error("too many entities: {actual}; maximum {maximum}")]
    EntityCount { actual: usize, maximum: usize },
    #[error("entity type is not allowed in this text context")]
    EntityContext,
    #[error("invalid date-time format or timestamp")]
    DateTime,
    #[error("text contains a NUL character")]
    TextNul,
    #[error("invalid reply or send context: {0}")]
    Reply(&'static str),
    #[error("callback payload is {0} bytes; expected 1..=64")]
    CallbackLength(usize),
    #[error("empty keyboard row")]
    EmptyKeyboardRow,
    #[error("empty button label")]
    EmptyButtonLabel,
    #[error("invalid keyboard: {0}")]
    Keyboard(&'static str),
    #[error("invalid media metadata or reference kind")]
    MediaMetadata,
    #[error("invalid latitude or longitude")]
    Location,
    #[error("invalid contact or venue: {0}")]
    Card(&'static str),
}
