//! Inline answers and prepared messages are domain operations, not chat sends.
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use tokio_util::sync::CancellationToken;

use crate::{
    event::{Envelope, Event, QueryId, RawFormat},
    model::*,
    receipt::Protocol,
    text::Text,
    transport::TransportError,
};

pub mod callbacks;
pub mod catalog;
pub mod prepared;

const MAX_RESULT_ID_BYTES: usize = 64;
const MAX_INLINE_JSON_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_PREPARED_ID_BYTES: usize = 4096;

// A catalog replaces each logical ID with lowercase hex. Compare exact JSON
// string lengths so an escape-heavy logical ID can also shrink on the wire.
fn check_catalog_wire_size<'a>(
    mut size: usize,
    ids: impl IntoIterator<Item = &'a str>,
    exceeded: &'static str,
) -> Result<(), TransportError> {
    for id in ids {
        let old_size = crate::codec::serialized_size(&id, 2 + 6 * MAX_RESULT_ID_BYTES)
            .map_err(|_| invalid("inline result ID encoding exceeds bounds"))?;
        size = size - old_size + (2 + MAX_RESULT_ID_BYTES);
    }
    if size > MAX_INLINE_JSON_BYTES {
        return Err(invalid(exceeded));
    }
    Ok(())
}

pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn unsupported(reason: &str) -> TransportError {
    TransportError::Unsupported(reason.into())
}
pub(crate) fn bounded(value: &str, min: usize, max: usize) -> Result<(), TransportError> {
    if value.len() < min || value.len() > max || value.contains('\0') {
        return Err(invalid(
            "inline field exceeds its byte bounds or contains NUL",
        ));
    }
    Ok(())
}
pub(crate) fn url(value: &str, https: bool) -> Result<(), TransportError> {
    crate::text::validate_url(
        value,
        if https {
            &["https"]
        } else {
            &["http", "https"]
        },
    )
    .map_err(|e| invalid(&e.to_string()))
}
pub(crate) fn scope(bot: BotId) -> Scope {
    Scope {
        bot,
        target: Target::Inline {
            id: "inline-input".into(),
        },
        owner: None,
        viewport: "main".into(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Location {
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub latitude: f64,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub longitude: f64,
    #[serde(serialize_with = "crate::codec::serialize_optional_finite")]
    pub horizontal_accuracy: Option<f64>,
}
impl Location {
    pub fn validate(&self) -> Result<(), TransportError> {
        Content::Location {
            latitude: self.latitude,
            longitude: self.longitude,
        }
        .validate()
        .map_err(|e| invalid(&e.to_string()))?;
        if self
            .horizontal_accuracy
            .is_some_and(|n| !n.is_finite() || !(0.0..=1500.0).contains(&n))
        {
            return Err(invalid("invalid inline location accuracy"));
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChatType {
    Sender,
    SameBot,
    Private,
    Bot,
    Group,
    Supergroup,
    Channel,
    Unknown(String),
}

/// A transient inline query. Keep the source envelope alive until answering.
#[derive(Clone, Copy, PartialEq)]
pub struct Query<'a> {
    pub bot: BotId,
    pub id: &'a QueryId,
    pub actor: UserId,
    pub text: &'a str,
    pub offset: &'a str,
    pub chat_type: Option<&'a ChatType>,
    pub location: Option<Location>,
}
impl<'a> Query<'a> {
    /// Validate and borrow the normalized inline query without copying its data.
    pub fn from_envelope(envelope: &'a Envelope) -> Result<Self, TransportError> {
        let Event::InlineQuery {
            query_id,
            query,
            offset,
            chat_type,
            location,
        } = &envelope.event
        else {
            return Err(invalid("event is not an inline query"));
        };
        envelope
            .validate_scope()
            .map_err(|e| invalid(&e.to_string()))?;
        let value = Self {
            bot: envelope.scope.bot,
            id: query_id,
            actor: envelope
                .actor
                .ok_or_else(|| invalid("inline query lacks its actor"))?,
            text: query,
            offset,
            chat_type: chat_type.as_ref(),
            location: *location,
        };
        value.validate()?;
        if envelope.raw.as_ref().is_some_and(|raw| {
            !matches!(
                (value.protocol(), &raw.format),
                (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                    | (Protocol::BotApi, RawFormat::BotApi)
            )
        }) {
            return Err(invalid("inline query ID disagrees with adapter provenance"));
        }
        Ok(value)
    }

    /// The protocol that issued the query ID, independent of chat type.
    pub fn protocol(&self) -> Protocol {
        match self.id {
            QueryId::Mtproto(_) => Protocol::Native,
            QueryId::BotApi(_) => Protocol::BotApi,
        }
    }

    pub fn validate(&self) -> Result<(), TransportError> {
        if self.bot.0 <= 0 || self.actor.0 <= 0 || !self.id.is_valid() {
            return Err(invalid("invalid inline identity"));
        }
        if !valid_query_fields(self.text, self.offset) {
            return Err(invalid("invalid inline query text or offset"));
        }
        if let Some(location) = self.location {
            location.validate()?;
        }
        Ok(())
    }
}

pub(crate) fn valid_query_fields(text: &str, offset: &str) -> bool {
    const MAX_QUERY_CHARS: usize = 256;
    let bytes = text.len();
    // UTF-8 uses one to four bytes per scalar. Count only where byte length
    // neither proves nor rules out a valid scalar count.
    offset.len() <= 64
        && bytes <= 4 * MAX_QUERY_CHARS
        && (bytes <= MAX_QUERY_CHARS || text.chars().nth(MAX_QUERY_CHARS).is_none())
        && !offset.contains('\0')
        && !text.contains('\0')
}

impl std::fmt::Debug for Query<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InlineQuery")
            .field("bot", &self.bot)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Thumbnail {
    pub url: String,
    pub mime_type: String,
    pub width: Option<i32>,
    pub height: Option<i32>,
}
impl Thumbnail {
    pub fn jpeg(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            mime_type: "image/jpeg".into(),
            width: None,
            height: None,
        }
    }
    fn validate(&self) -> Result<(), TransportError> {
        url(&self.url, false)?;
        if !matches!(
            self.mime_type.as_str(),
            "image/jpeg" | "image/gif" | "video/mp4"
        ) || self.width.is_some_and(|n| n <= 0)
            || self.height.is_some_and(|n| n <= 0)
        {
            return Err(invalid("invalid inline thumbnail"));
        }
        Ok(())
    }
}

/// An offered result and the message actually posted when selected. Presentation
/// is inferred from the message unless explicitly supplied. New uploads must be
/// converted to reusable references before answering an inline query.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct ResultItem {
    pub id: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub url: Option<String>,
    pub thumbnail: Option<Thumbnail>,
    pub message: Message,
    /// Optional listing presentation. `message` always describes the content
    /// actually posted, including its keyboard and later render ownership.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<Presentation>,
}

/// A result preview whose selection posts an independent message. Telegram's
/// alternate input-message forms are text/rich, location, contact, venue and invoice.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub enum Presentation {
    Article,
    Media(std::sync::Arc<Media>),
    Location {
        #[serde(serialize_with = "crate::codec::serialize_finite")]
        latitude: f64,
        #[serde(serialize_with = "crate::codec::serialize_finite")]
        longitude: f64,
    },
    Contact(Contact),
    Venue(Venue),
}

impl std::fmt::Debug for Presentation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match self {
            Self::Article => "Article",
            Self::Media(_) => "Media",
            Self::Location { .. } => "Location",
            Self::Contact(_) => "Contact",
            Self::Venue(_) => "Venue",
        };
        f.debug_struct(kind).finish_non_exhaustive()
    }
}

pub(crate) enum Display<'a> {
    Article,
    Media(&'a Media),
    #[cfg_attr(
        not(any(feature = "telegram", feature = "bot-api")),
        allow(dead_code, reason = "only adapters read the coordinates")
    )]
    Location {
        latitude: f64,
        longitude: f64,
    },
    #[cfg_attr(
        not(any(feature = "telegram", feature = "bot-api")),
        allow(dead_code, reason = "only adapters read the contact payload")
    )]
    Contact(&'a Contact),
    #[cfg_attr(
        not(any(feature = "telegram", feature = "bot-api")),
        allow(dead_code, reason = "only adapters read the venue payload")
    )]
    Venue(&'a Venue),
    // Native maps game content before the shared presentation path, and
    // adapter-independent validation only needs to distinguish it from an article.
    #[cfg(feature = "bot-api")]
    Game(&'a crate::game::Outgoing),
    #[cfg(not(feature = "bot-api"))]
    Game,
}
impl std::fmt::Debug for ResultItem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InlineResult").finish_non_exhaustive()
    }
}
impl ResultItem {
    pub fn new(id: impl Into<String>, message: Message) -> Self {
        Self {
            id: id.into(),
            title: None,
            description: None,
            url: None,
            thumbnail: None,
            message,
            presentation: None,
        }
    }
    pub fn article(id: impl Into<String>, title: impl Into<String>, message: Message) -> Self {
        Self {
            title: Some(title.into()),
            ..Self::new(id, message)
        }
    }
    pub fn presented(mut self, presentation: Presentation) -> Self {
        self.presentation = Some(presentation);
        self
    }
    pub(crate) fn display(&self) -> Display<'_> {
        match &self.presentation {
            Some(Presentation::Article) => Display::Article,
            Some(Presentation::Media(media)) => Display::Media(media),
            Some(Presentation::Location {
                latitude,
                longitude,
            }) => Display::Location {
                latitude: *latitude,
                longitude: *longitude,
            },
            Some(Presentation::Contact(contact)) => Display::Contact(contact),
            Some(Presentation::Venue(venue)) => Display::Venue(venue),
            None => match &self.message.content {
                Content::Geo(value) => Display::Location {
                    latitude: value.latitude,
                    longitude: value.longitude,
                },
                Content::Media { media, .. } => Display::Media(media),
                Content::Location {
                    latitude,
                    longitude,
                } => Display::Location {
                    latitude: *latitude,
                    longitude: *longitude,
                },
                Content::Contact(contact) => Display::Contact(contact),
                Content::Venue(venue) => Display::Venue(venue),
                #[cfg(feature = "bot-api")]
                Content::Game(game) => Display::Game(game),
                #[cfg(not(feature = "bot-api"))]
                Content::Game(_) => Display::Game,
                _ => Display::Article,
            },
        }
    }
    pub(crate) fn validate_widget_protocol(
        &self,
        protocol: crate::receipt::Protocol,
    ) -> Result<(), TransportError> {
        if let Content::Widget(value) = &self.message.content {
            value
                .validate_protocol(protocol)
                .map_err(|e| invalid(&e.to_string()))?;
        }
        Ok(())
    }
    pub fn validate(&self, bot: BotId) -> Result<(), TransportError> {
        self.validate_definition(bot)?;
        self.validate_dates_at(crate::text::unix_now())
    }

    pub(crate) fn validate_dates_at(&self, now: u64) -> Result<(), TransportError> {
        self.message
            .content
            .validate_dates_at(now)
            .map_err(|e| invalid(&e.to_string()))
    }

    pub(crate) fn validate_definition(&self, bot: BotId) -> Result<(), TransportError> {
        self.validated_size(bot).map(|_| ())
    }

    fn validated_size(&self, bot: BotId) -> Result<usize, TransportError> {
        let scope = scope(bot);
        scope.validate().map_err(|e| invalid(&e.to_string()))?;
        self.validate_fields(&scope)?;
        self.serialized_size()
    }

    fn serialized_size(&self) -> Result<usize, TransportError> {
        crate::codec::serialized_size(self, MAX_INLINE_JSON_BYTES)
            .map_err(|_| invalid("inline result exceeds 1 MiB"))
    }

    pub(crate) fn same_intent(&self, other: &Self) -> Result<bool, TransportError> {
        if self != other {
            return Ok(false);
        }
        // Model equality can conflate distinct serialized coordinates or amounts.
        let digest = |result: &Self| {
            crate::codec::json_digest(result, MAX_INLINE_JSON_BYTES)
                .map_err(|_| invalid("inline result exceeds 1 MiB"))
        };
        Ok(digest(self)? == digest(other)?)
    }

    // An enclosing answer or preparation measures its aggregate JSON instead.
    fn validate_fields(&self, scope: &Scope) -> Result<(), TransportError> {
        bounded(&self.id, 1, MAX_RESULT_ID_BYTES)?;
        self.message
            .validate_send()
            .and_then(|_| self.message.validate_context(scope))
            .map_err(|e| invalid(&e.to_string()))?;
        if self.message.options != SendOptions::default() {
            return Err(unsupported("inline results cannot set chat send options"));
        }
        if let Some(presentation) = &self.presentation {
            if !matches!(
                self.message.content,
                Content::Text { .. }
                    | Content::Rich(_)
                    | Content::Geo(_)
                    | Content::Location { .. }
                    | Content::Contact(_)
                    | Content::Venue(_)
                    | Content::Invoice(_)
                    | Content::Widget(_)
            ) {
                return Err(unsupported(
                    "alternate inline content must use an input-message form",
                ));
            }
            match presentation {
                Presentation::Article => Ok(()),
                Presentation::Media(media) => media.validate_caption(&Text::default()),
                Presentation::Location {
                    latitude,
                    longitude,
                } => Content::Location {
                    latitude: *latitude,
                    longitude: *longitude,
                }
                .validate(),
                Presentation::Contact(contact) => contact.validate(),
                Presentation::Venue(venue) => venue.validate(),
            }
            .map_err(|e| invalid(&e.to_string()))?;
        }
        if matches!(self.message.content, Content::Game(_))
            && (self.title.is_some()
                || self.description.is_some()
                || self.url.is_some()
                || self.thumbnail.is_some())
        {
            return Err(unsupported(
                "inline games use BotFather metadata; listing overrides are unsupported",
            ));
        }
        for value in [&self.title, &self.description].into_iter().flatten() {
            bounded(value, 1, 4096)?;
        }
        if let Some(value) = &self.url {
            url(value, false)?;
        }
        if let Some(thumbnail) = &self.thumbnail {
            thumbnail.validate()?;
        }
        if matches!(self.display(), Display::Article | Display::Location { .. })
            && self.title.is_none()
        {
            return Err(invalid("article/location result requires a title"));
        }
        if matches!(
            self.message.content,
            Content::Poll(_) | Content::PaidMedia(_) | Content::Checklist(_)
        ) {
            return Err(unsupported(
                "polls, paid media and checklists are not inline result content",
            ));
        }
        if self.url.is_some() && !matches!(self.display(), Display::Article) {
            return Err(unsupported("result URL is an article field"));
        }
        let preview_media = match &self.presentation {
            Some(Presentation::Media(media)) => Some(media.as_ref()),
            _ => None,
        };
        for media in self.message.content.media_items().chain(preview_media) {
            match &media.source {
                MediaSource::Reference(r) if r.is_reusable_by(scope.bot) => {}
                MediaSource::BotApi(r) if r.is_reusable_by(scope.bot) => {}
                MediaSource::Url(value) => url(value, false)?,
                _ => {
                    return Err(invalid(
                        "inline media requires a matching reusable reference or public URL",
                    ));
                }
            }
        }
        if let Display::Media(media) = self.display() {
            if !media.options.is_empty() {
                return Err(unsupported(
                    "inline media results do not expose outgoing upload or video presentation options",
                ));
            }
            if media.kind == MediaKind::Video
                && media.mime_type == "text/html"
                && self.presentation.is_none()
            {
                return Err(unsupported(
                    "an HTML video preview requires explicit alternate message content",
                ));
            }
            if media.filename.is_some() {
                return Err(unsupported(
                    "inline results cannot override uploaded filenames",
                ));
            }
            if (media.performer.is_some() || media.title.is_some())
                && media.kind != MediaKind::Audio
            {
                return Err(unsupported(
                    "inline performer and media title require audio",
                ));
            }
            if matches!(media.source, MediaSource::Url(_)) {
                bounded(&media.mime_type, 1, 256)?;
                if (media.width.is_some() || media.height.is_some())
                    && !matches!(
                        media.kind,
                        MediaKind::Photo | MediaKind::Video | MediaKind::Animation
                    )
                {
                    return Err(unsupported("this inline URL type has no dimensions"));
                }
                if media.duration_seconds.is_some()
                    && !matches!(
                        media.kind,
                        MediaKind::Video
                            | MediaKind::Animation
                            | MediaKind::Audio
                            | MediaKind::Voice
                    )
                {
                    return Err(unsupported("this inline URL type has no duration"));
                }
            }
            if matches!(media.kind, MediaKind::LivePhoto | MediaKind::VideoNote) || media.spoiler {
                return Err(unsupported(
                    "inline media results do not expose live photos, video notes or spoilers",
                ));
            }
            if media.kind == MediaKind::Sticker
                && matches!(&self.message.content, Content::Media { caption, .. } if !caption.plain.is_empty())
            {
                return Err(invalid("inline stickers cannot have captions"));
            }
            if matches!(
                &self.message.content,
                Content::Media {
                    caption_above: true,
                    ..
                }
            ) && !matches!(
                media.kind,
                MediaKind::Photo | MediaKind::Video | MediaKind::Animation
            ) {
                return Err(invalid("caption placement requires visual media"));
            }
            if !matches!(media.source, MediaSource::Url(_)) && self.thumbnail.is_some() {
                return Err(unsupported(
                    "cached inline media uses Telegram's own thumbnail",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResultsButton {
    Start { text: String, parameter: String },
    WebApp { text: String, url: String },
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Answer {
    pub results: Vec<ResultItem>,
    pub cache_time: u32,
    /// Explicitly opt out to permit Telegram to share cached answers across users.
    pub personal: bool,
    pub next_offset: String,
    pub button: Option<ResultsButton>,
    /// Native-only presentation hint. None leaves the adapter's default intact.
    pub gallery: Option<bool>,
}
impl Default for Answer {
    fn default() -> Self {
        Self {
            results: vec![],
            cache_time: 300,
            personal: true,
            next_offset: String::new(),
            button: None,
            gallery: None,
        }
    }
}
impl Answer {
    pub fn validate(&self, bot: BotId) -> Result<(), TransportError> {
        self.validated_size(bot).map(|_| ())
    }

    fn validated_size(&self, bot: BotId) -> Result<usize, TransportError> {
        if self.results.len() > 50 || self.cache_time > i32::MAX as u32 {
            return Err(invalid("invalid inline result count/cache time"));
        }
        bounded(&self.next_offset, 0, 64)?;
        let scope = scope(bot);
        scope.validate().map_err(|e| invalid(&e.to_string()))?;
        let now = crate::text::unix_now();
        let mut ids = BTreeSet::new();
        for result in &self.results {
            result.validate_fields(&scope)?;
            result.validate_dates_at(now)?;
            if !ids.insert(&result.id) {
                return Err(invalid("duplicate inline result ID"));
            }
        }
        if let Some(button) = &self.button {
            match button {
                ResultsButton::Start { text, parameter } => {
                    bounded(text, 1, 256)?;
                    if parameter.is_empty()
                        || parameter.len() > 64
                        || !parameter
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                    {
                        return Err(invalid("invalid inline start parameter"));
                    }
                }
                ResultsButton::WebApp { text, url: value } => {
                    bounded(text, 1, 256)?;
                    url(value, true)?;
                }
            }
        }
        crate::codec::serialized_size(self, MAX_INLINE_JSON_BYTES)
            .map_err(|_| invalid("inline answer exceeds 1 MiB"))
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AllowedChats {
    pub users: bool,
    pub bots: bool,
    pub groups: bool,
    pub channels: bool,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Prepare {
    pub bot: BotId,
    pub user: UserId,
    pub result: ResultItem,
    pub chats: AllowedChats,
}
impl Prepare {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.validated_size()?;
        self.result.validate_dates_at(crate::text::unix_now())
    }

    fn validate_catalog_definition(&self) -> Result<(), TransportError> {
        check_catalog_wire_size(
            self.validated_size()?,
            [self.result.id.as_str()],
            "prepared message with its catalog ID exceeds 1 MiB",
        )
    }

    fn validated_size(&self) -> Result<usize, TransportError> {
        if self.user.0 <= 0 || self.chats == AllowedChats::default() {
            return Err(invalid(
                "prepared message requires a user and at least one allowed chat type",
            ));
        }
        let scope = scope(self.bot);
        scope.validate().map_err(|e| invalid(&e.to_string()))?;
        self.result.validate_fields(&scope)?;
        if self.chats.channels && matches!(self.result.message.content, Content::Widget(_)) {
            return Err(unsupported("widgets cannot be prepared for channel chats"));
        }
        crate::codec::serialized_size(self, MAX_INLINE_JSON_BYTES)
            .map_err(|_| invalid("prepared message exceeds 1 MiB"))
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Prepared {
    pub id: String,
    pub expires_at: u64,
}
impl Prepared {
    pub fn validate(&self) -> Result<(), TransportError> {
        bounded(&self.id, 1, MAX_PREPARED_ID_BYTES)
            .map_err(|_| TransportError::Uncertain("invalid prepared message response".into()))?;
        if self.expires_at == 0 {
            return Err(TransportError::Uncertain(
                "prepared message response lacks expiry".into(),
            ));
        }
        Ok(())
    }
}
impl std::fmt::Debug for Prepared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedInlineMessage")
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

/// One attempt per method. Answering a query or preparing a shareable result does
/// not confirm that a user sent it. Callers own retry policy and durable records.
#[async_trait]
pub trait Transport: Send + Sync {
    fn bot(&self) -> BotId;
    fn protocol(&self) -> Protocol;
    async fn answer(
        &self,
        query: &Query<'_>,
        answer: &Answer,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError>;
    async fn prepare(
        &self,
        request: &Prepare,
        cancel: &CancellationToken,
    ) -> Result<Prepared, TransportError>;
}
