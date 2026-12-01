//! Inspectable HTTP rendering requests and the recoverable engine transport.
//! Bot API sends have no client-provided deduplication key: lost responses remain
//! uncertain in the engine journal. This adapter never retries a request itself.
use std::borrow::Cow;

use async_trait::async_trait;
use serde::{Serialize, Serializer, de::MapAccess};
use serde_json::{Map, Value, json};

use super::{
    ApiError, Client, Upload,
    updates::{
        self,
        payload::{self, Checked, Scalar, Select},
    },
    upload::FileBudget,
};
use crate::{
    model::*,
    plan::{ActionBatch, ActionRef, EditKind},
    store::OperationId,
    text::{Entity, EntityKind, Text},
    transport::{Capabilities, Transport, TransportError},
};

type Result<T> = std::result::Result<T, TransportError>;
fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
fn unsupported(reason: &str) -> TransportError {
    TransportError::Unsupported(reason.into())
}

// Telegram Bot API's MAX_DURATION, used for send parameters and InputMedia.
const MAX_MEDIA_DURATION: f64 = 24.0 * 60.0 * 60.0;

pub(super) fn contact_fields(contact: &Contact) -> Map<String, Value> {
    let mut fields = Map::from_iter([
        ("phone_number".into(), json!(contact.phone_number)),
        ("first_name".into(), json!(contact.first_name)),
    ]);
    if let Some(value) = &contact.last_name {
        fields.insert("last_name".into(), json!(value));
    }
    if let Some(value) = &contact.vcard {
        fields.insert("vcard".into(), json!(value));
    }
    fields
}
pub(super) fn venue_fields(venue: &Venue) -> Map<String, Value> {
    let mut fields = Map::from_iter([
        ("latitude".into(), json!(venue.latitude)),
        ("longitude".into(), json!(venue.longitude)),
        ("title".into(), json!(venue.title)),
        ("address".into(), json!(venue.address)),
    ]);
    for (prefix, source) in [
        ("foursquare", &venue.foursquare),
        ("google_place", &venue.google_place),
    ] {
        if let Some(source) = source {
            fields.insert(format!("{prefix}_id"), json!(source.id));
            if let Some(kind) = &source.kind {
                fields.insert(format!("{prefix}_type"), json!(kind));
            }
        }
    }
    fields
}

/// An inspectable request. Debug deliberately omits message bodies and file IDs.
#[derive(Clone)]
pub struct Request {
    pub method: &'static str,
    pub parameters: Value,
    pub uploads: Vec<Upload>,
}
impl std::fmt::Debug for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Request")
            .field("method", &self.method)
            .field("uploads", &self.uploads.len())
            .finish_non_exhaustive()
    }
}

/// An inspectable `InputMedia` object and its matching multipart uploads.
#[must_use]
pub struct InputMedia {
    pub value: Value,
    pub uploads: Vec<Upload>,
}
impl std::fmt::Debug for InputMedia {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InputMedia")
            .field("uploads", &self.uploads.len())
            .finish_non_exhaustive()
    }
}

/// Map one media item without building a send or edit request. Use a distinct
/// attachment namespace for each item combined into one multipart request.
/// `None` uses unprefixed fields. A namespace may contain up to 107 ASCII
/// letters, digits or underscores.
pub fn input_media(
    bot: BotId,
    media: &Media,
    text: &Text,
    caption_above: bool,
    attachment_namespace: Option<&str>,
) -> Result<InputMedia> {
    if attachment_namespace.is_some_and(|name| {
        name.is_empty()
            || name.len() > 128 - "_media_file_thumbnail".len()
            || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
    }) {
        return Err(invalid("invalid InputMedia attachment namespace"));
    }
    media
        .validate_caption(text)
        .map_err(|e| invalid(&e.to_string()))?;
    media
        .options
        .validate_bot(bot)
        .map_err(|e| invalid(&e.to_string()))?;
    text.validate_dates_at(crate::text::unix_now())
        .map_err(|e| invalid(&e.to_string()))?;
    validate_media(bot, media, caption_above, !text.plain.is_empty())?;
    let mut uploads = Vec::new();
    let value = map_input_media(
        media,
        Some((text, caption_above)),
        attachment_namespace,
        &mut uploads,
    )?;
    Ok(InputMedia { value, uploads })
}

pub(super) fn map_input_media(
    media: &Media,
    text: Option<(&Text, bool)>,
    attachment_namespace: Option<&str>,
    uploads: &mut Vec<Upload>,
) -> Result<Value> {
    let media_type = match media.kind {
        MediaKind::Photo => "photo",
        MediaKind::Video => "video",
        MediaKind::Animation => "animation",
        MediaKind::Document => "document",
        MediaKind::Audio => "audio",
        MediaKind::LivePhoto => "live_photo",
        _ => return Err(unsupported("this media kind has no HTTP InputMedia object")),
    };
    let field = |source: &MediaSource, suffix: &'static str| match (source, attachment_namespace) {
        (MediaSource::File(_) | MediaSource::Bytes { .. }, Some(prefix)) => {
            Cow::Owned([prefix, "_", suffix].concat())
        }
        _ => Cow::Borrowed(suffix),
    };
    let mut value = Map::new();
    value.insert("type".into(), json!(media_type));
    let (key, photo_or_media_field) = if let Some(video) = &media.live_photo_video {
        value.insert(
            "media".into(),
            source(
                video,
                field(video, "video"),
                None,
                Some("video/mp4"),
                uploads,
            )?,
        );
        ("photo", "photo")
    } else {
        ("media", "media_file")
    };
    value.insert(
        key.into(),
        source(
            &media.source,
            field(&media.source, photo_or_media_field),
            media.filename.as_deref(),
            Some(&media.mime_type),
            uploads,
        )?,
    );
    if let Some((text, above)) = text {
        caption(&mut value, text, above);
    }
    media_fields(media, &mut value);
    if media.options.thumbnail.is_some() || media.options.cover.is_some() {
        let prefix = match attachment_namespace {
            Some(prefix) => Cow::Owned([prefix, "_media_file"].concat()),
            None => Cow::Borrowed("media_file"),
        };
        media_options(media, &prefix, &mut value, uploads)?;
    }
    Ok(Value::Object(value))
}

fn request(method: &'static str, parameters: Map<String, Value>, uploads: Vec<Upload>) -> Request {
    Request {
        method,
        parameters: Value::Object(parameters),
        uploads,
    }
}

pub fn link_preview(preview: &crate::preview::LinkPreview) -> Result<Value> {
    use crate::preview::{LinkPreview, PreviewSize};
    preview.validate().map_err(|e| invalid(&e.to_string()))?;
    Ok(match preview {
        LinkPreview::Disabled => json!({"is_disabled":true}),
        LinkPreview::Automatic { above_text } => {
            json!({"is_disabled":false,"show_above_text":above_text})
        }
        LinkPreview::Url {
            url,
            size,
            above_text,
        } => json!({
            "is_disabled":false,"url":url,"show_above_text":above_text,
            "prefer_small_media":*size == Some(PreviewSize::Small),
            "prefer_large_media":*size == Some(PreviewSize::Large),
        }),
    })
}

pub fn entities(text: &Text) -> Result<Value> {
    text.validate(4096, true)
        .map_err(|e| invalid(&e.to_string()))?;
    Ok(entity_values(text))
}

pub(super) fn entity_values(text: &Text) -> Value {
    // The inspectable request path needs a Value; transport-specific callers
    // with a typed body can serialize the same mapping straight to the wire.
    serde_json::to_value(EntityList(&text.entities))
        .expect("HTTP entities contain only string and integer fields")
}

pub(super) struct EntityList<'a>(pub(super) &'a [Entity]);

impl Serialize for EntityList<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(WireEntity::from))
    }
}

#[derive(Default, Serialize)]
struct WireEntity<'a> {
    #[serde(rename = "type")]
    name: &'static str,
    offset: u32,
    length: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    unix_time: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    date_time_format: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    language: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user: Option<MentionedUser>,
    #[serde(skip_serializing_if = "Option::is_none")]
    custom_emoji_id: Option<DecimalId>,
}

#[derive(Serialize)]
struct MentionedUser {
    id: i64,
}

struct DecimalId(i64);

impl Serialize for DecimalId {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}

impl<'a> From<&'a Entity> for WireEntity<'a> {
    fn from(entity: &'a Entity) -> Self {
        let mut wire = Self {
            offset: entity.offset,
            length: entity.length,
            ..Self::default()
        };
        wire.name = match &entity.kind {
            EntityKind::Bold => "bold",
            EntityKind::Italic => "italic",
            EntityKind::Underline => "underline",
            EntityKind::Strike => "strikethrough",
            EntityKind::Spoiler => "spoiler",
            EntityKind::Code => "code",
            EntityKind::Username => "mention",
            EntityKind::Hashtag => "hashtag",
            EntityKind::Cashtag => "cashtag",
            EntityKind::BotCommand => "bot_command",
            EntityKind::Url => "url",
            EntityKind::Email => "email",
            EntityKind::Phone => "phone_number",
            EntityKind::BankCard => "bank_card_number",
            EntityKind::TonAddress => "ton_address",
            EntityKind::DateTime { unix_time, format } => {
                wire.unix_time = Some(*unix_time);
                wire.date_time_format = Some(format);
                "date_time"
            }
            EntityKind::Pre { language } => {
                wire.language = Some(language);
                "pre"
            }
            EntityKind::Link { url } => {
                wire.url = Some(url);
                "text_link"
            }
            // Telegram's input parser reads only user.id.
            EntityKind::Mention { user } => {
                wire.user = Some(MentionedUser { id: user.0 });
                "text_mention"
            }
            EntityKind::CustomEmoji { document_id } => {
                wire.custom_emoji_id = Some(DecimalId(*document_id));
                "custom_emoji"
            }
            EntityKind::BlockQuote { expandable: true } => "expandable_blockquote",
            EntityKind::BlockQuote { expandable: false } => "blockquote",
        };
        wire
    }
}
fn validate_url(value: &str, schemes: &[&str]) -> Result<()> {
    let url = reqwest::Url::parse(value).map_err(|_| invalid("invalid URL"))?;
    if !schemes.contains(&url.scheme()) || !url.username().is_empty() || url.password().is_some() {
        return Err(invalid("unsupported URL scheme or embedded credentials"));
    }
    Ok(())
}

pub fn keyboard(scope: &Scope, keyboard: &Keyboard) -> Result<Value> {
    super::keyboard::markup(scope, keyboard)
}

pub(super) fn validate_message(scope: &Scope, message: &Message) -> Result<()> {
    validate_message_context(scope, message, true)?;
    validate_message_media(scope, message, false)
}

fn validate_message_context(scope: &Scope, message: &Message, sending: bool) -> Result<()> {
    if !message.options.native.is_empty() {
        return Err(unsupported(
            "HTTP requests cannot carry native sending options",
        ));
    }
    scope.validate().map_err(|e| invalid(&e.to_string()))?;
    message.validate().map_err(|e| invalid(&e.to_string()))?;
    let now = crate::text::unix_now();
    message
        .validate_context(scope)
        .and_then(|_| message.options.validate_dates_at(now))
        .map_err(|e| invalid(&e.to_string()))?;
    if let Some(terms) = &message.options.suggested_post {
        terms.validate_protocol_context(scope, crate::receipt::Protocol::BotApi)?;
        if matches!(
            message.content,
            Content::Game(_) | Content::Checklist(_) | Content::Poll(_)
        ) {
            return Err(unsupported("HTTP method has no suggested-post parameters"));
        }
    }
    validate_reply_parameters(scope, &message.options)?;
    message
        .content
        .validate_dates_at(now)
        .map_err(|e| invalid(&e.to_string()))?;
    super::keyboard::validate_callbacks(&message.keyboard)?;
    if let Some(ephemeral) = &message.options.ephemeral {
        if EphemeralOptions::target_peer(&scope.target, sending).is_none() {
            return Err(unsupported(
                "ephemeral sends require a group; all operations exclude business and direct-message topics",
            ));
        }
        if scope.owner.is_some_and(|owner| owner != ephemeral.receiver) {
            return Err(invalid("ephemeral recipient differs from scope owner"));
        }
        if let Some(query) = &ephemeral.callback_query
            && query.as_bot_api().is_none()
        {
            return Err(invalid("ephemeral callback must be an HTTP query ID"));
        }
    }
    match &message.content {
        Content::Widget(widget) => {
            super::widget::validate(scope.bot, widget)?;
        }
        Content::Game(game) => {
            game.validate().map_err(|e| invalid(&e.to_string()))?;
        }
        Content::Checklist(_) => {
            if message.options.paid_broadcast {
                return Err(unsupported(
                    "HTTP sendChecklist has no paid broadcast option",
                ));
            }
        }
        Content::PaidMedia(_) if message.options.effect.is_some() => {
            return Err(unsupported("HTTP sendPaidMedia has no effect option"));
        }
        Content::Invoice(invoice) => {
            invoice.validate_protocol(crate::receipt::Protocol::BotApi)?;
        }
        _ => {}
    }
    Ok(())
}

/// Check HTTP media capabilities after model validation. A callback reply
/// creates a new message, even when the source is inline.
pub(super) fn validate_message_media(
    scope: &Scope,
    message: &Message,
    callback_reply: bool,
) -> Result<()> {
    match &message.content {
        Content::PaidMedia(paid) => super::paid_media::validate(scope, paid),
        Content::Poll(poll) => super::poll::validate_media(scope, poll),
        Content::Rich(rich) => super::rich::validate_media(scope, rich, false, callback_reply),
        Content::Media {
            media,
            caption,
            caption_above,
        } => validate_media(scope.bot, media, *caption_above, !caption.plain.is_empty()),
        _ => Ok(()),
    }
}

fn validate_media_presentation(
    kind: MediaKind,
    caption_above: bool,
    has_caption: bool,
    spoiler: bool,
) -> Result<()> {
    let visual = matches!(
        kind,
        MediaKind::Photo | MediaKind::Video | MediaKind::Animation | MediaKind::LivePhoto
    );
    if (caption_above || spoiler) && !visual {
        return Err(unsupported(
            "spoilers and caption placement require visual media",
        ));
    }
    if matches!(kind, MediaKind::Sticker | MediaKind::VideoNote) && has_caption {
        return Err(unsupported("stickers and video notes cannot have captions"));
    }
    Ok(())
}

/// Check HTTP capabilities on media whose portable metadata is already valid.
pub(super) fn validate_media(
    bot: BotId,
    media: &Media,
    caption_above: bool,
    has_caption: bool,
) -> Result<()> {
    validate_media_presentation(media.kind, caption_above, has_caption, media.spoiler)?;
    if media
        .duration_seconds
        .is_some_and(|d| !(0.0..=MAX_MEDIA_DURATION).contains(&d) || d.fract() != 0.0)
    {
        return Err(invalid(
            "HTTP media duration must be whole seconds in 0..=86400",
        ));
    }
    if media.duration_seconds.is_some()
        && !matches!(
            media.kind,
            MediaKind::Video
                | MediaKind::Animation
                | MediaKind::Audio
                | MediaKind::Voice
                | MediaKind::VideoNote
        )
    {
        return Err(unsupported("this HTTP media method has no duration option"));
    }
    if (media.width.is_some() || media.height.is_some())
        && !matches!(
            media.kind,
            MediaKind::Video | MediaKind::Animation | MediaKind::VideoNote
        )
    {
        return Err(unsupported(
            "this HTTP media method has no dimensions option",
        ));
    }
    if media.kind == MediaKind::VideoNote
        && media.width.zip(media.height).is_some_and(|(w, h)| w != h)
    {
        return Err(invalid("video notes require square dimensions"));
    }
    if media.kind == MediaKind::VideoNote
        && media.duration_seconds.is_some_and(|seconds| seconds > 60.0)
    {
        return Err(invalid("HTTP video notes cannot exceed one minute"));
    }
    if (media.performer.is_some() || media.title.is_some()) && media.kind != MediaKind::Audio {
        return Err(unsupported("performer and title require audio content"));
    }
    if media.filename.is_some()
        && !matches!(
            media.source,
            MediaSource::File(_) | MediaSource::Bytes { .. }
        )
    {
        return Err(unsupported("a filename override requires a new upload"));
    }
    let kind = if media.kind == MediaKind::LivePhoto {
        MediaKind::Photo
    } else {
        media.kind
    };
    if !media.options.native.is_empty() || !media.options.attached_stickers.is_empty() {
        return Err(unsupported(
            "native document attributes are unavailable through the HTTP Bot API",
        ));
    }
    if media.options.thumbnail.is_some()
        && matches!(media.kind, MediaKind::Voice | MediaKind::Sticker)
    {
        return Err(unsupported(
            "this HTTP method has no document thumbnail option",
        ));
    }
    if let Some(thumbnail) = &media.options.thumbnail {
        validate_source(bot, MediaKind::Photo, thumbnail)?;
    }
    if let Some(cover) = &media.options.cover {
        validate_source(bot, MediaKind::Photo, cover)?;
    }
    validate_source(bot, kind, &media.source)?;
    if let Some(video) = &media.live_photo_video {
        validate_source(bot, MediaKind::Video, video)?;
    }
    if media.kind == MediaKind::LivePhoto
        && (matches!(media.source, MediaSource::Url(_))
            || matches!(media.live_photo_video, Some(MediaSource::Url(_))))
    {
        return Err(unsupported("live photos cannot be sent by URL"));
    }
    if media.kind == MediaKind::VideoNote && matches!(media.source, MediaSource::Url(_)) {
        return Err(unsupported("video notes cannot be sent by URL"));
    }
    Ok(())
}

fn validate_source(bot: BotId, kind: MediaKind, source: &MediaSource) -> Result<()> {
    match source {
        MediaSource::Stored(_) => {
            return Err(unsupported("stored media requires assets::AssetTransport"));
        }
        MediaSource::Reference(_) => {
            return Err(unsupported(
                "native MTProto references cannot be used as HTTP file IDs",
            ));
        }
        MediaSource::BotApi(file) => {
            if file.bot != bot || file.kind != kind {
                return Err(invalid(
                    "HTTP file reference has the wrong bot or media kind",
                ));
            }
            if !crate::model::valid_bot_api_file_id(&file.file_id) {
                return Err(invalid("invalid HTTP file ID"));
            }
        }
        MediaSource::Url(url) => validate_url(url, &["http", "https"])?,
        MediaSource::File(_) | MediaSource::Bytes { .. } => {}
    }
    Ok(())
}
pub(super) fn source(
    source: &MediaSource,
    field: impl Into<String>,
    filename: Option<&str>,
    mime: Option<&str>,
    uploads: &mut Vec<Upload>,
) -> Result<Value> {
    let mut upload = match source {
        MediaSource::Stored(_) => {
            return Err(unsupported("stored media requires assets::AssetTransport"));
        }
        MediaSource::BotApi(file) => return Ok(json!(file.file_id)),
        MediaSource::Url(url) => return Ok(json!(url)),
        MediaSource::Reference(_) => return Err(unsupported("native reference in HTTP request")),
        MediaSource::File(path) => Upload::file(field, path),
        MediaSource::Bytes { data, filename } => Upload::bytes(field, filename, data.clone()),
    };
    if let Some(filename) = filename {
        upload.filename = Some(filename.into());
    }
    if let Some(mime) = mime.filter(|mime| !mime.is_empty()) {
        upload.mime_type = Some(mime.into());
    }
    let reference = Value::String(["attach://", upload.field.as_str()].concat());
    uploads.push(upload);
    Ok(reference)
}
fn chat(scope: &Scope) -> Result<Map<String, Value>> {
    Ok(Map::from_iter([("chat_id".into(), json!(chat_id(scope)?))]))
}

pub(super) fn chat_id(scope: &Scope) -> Result<i64> {
    if scope.target.native_topic().is_some() {
        return Err(unsupported(
            "native topic users cannot address HTTP direct-message topics",
        ));
    }
    match &scope.target {
        Target::Chat { peer, .. } => updates::chat_id(*peer).map_err(|e| invalid(&e.to_string())),
        Target::Inline { .. } => Err(unsupported("inline messages support edits only")),
        Target::Guest { .. } | Target::Callback { .. } => Err(unsupported(
            "query contexts require their dedicated answer operation",
        )),
    }
}
fn business(scope: &Scope, parameters: &mut Map<String, Value>) {
    if let Target::Chat {
        business_connection: Some(id),
        ..
    } = &scope.target
    {
        parameters.insert("business_connection_id".into(), json!(id));
    }
}
fn caption(parameters: &mut Map<String, Value>, text: &Text, above: bool) {
    parameters.insert("caption".into(), json!(text.plain));
    parameters.insert("caption_entities".into(), entity_values(text));
    if above {
        parameters.insert("show_caption_above_media".into(), json!(true));
    }
}
pub(super) fn media_options(
    media: &Media,
    prefix: &str,
    parameters: &mut Map<String, Value>,
    uploads: &mut Vec<Upload>,
) -> Result<()> {
    if let Some(thumbnail) = &media.options.thumbnail {
        let field = format!("{prefix}_thumbnail");
        let index = uploads.len();
        let value = source(
            thumbnail,
            field,
            Some("thumbnail.jpg"),
            Some("image/jpeg"),
            uploads,
        )?;
        uploads
            .get_mut(index)
            .ok_or_else(|| invalid("thumbnail requires a fresh upload"))?
            .thumbnail = true;
        parameters.insert("thumbnail".into(), value);
    }
    if let Some(cover) = &media.options.cover {
        parameters.insert(
            "cover".into(),
            source(cover, format!("{prefix}_cover"), None, None, uploads)?,
        );
    }
    Ok(())
}

pub(super) fn media_fields(media: &Media, parameters: &mut Map<String, Value>) {
    if let Some(start) = media.options.start_timestamp {
        parameters.insert("start_timestamp".into(), json!(start));
    }
    if let Some(streaming) = media.options.supports_streaming {
        parameters.insert("supports_streaming".into(), json!(streaming));
    }
    if let Some(duration) = media.duration_seconds {
        parameters.insert("duration".into(), json!(duration as u32));
    }
    if media.kind == MediaKind::VideoNote {
        if let Some(length) = media.width.or(media.height) {
            parameters.insert("length".into(), json!(length));
        }
    } else {
        if let Some(width) = media.width {
            parameters.insert("width".into(), json!(width));
        }
        if let Some(height) = media.height {
            parameters.insert("height".into(), json!(height));
        }
    }
    if let Some(performer) = &media.performer {
        parameters.insert("performer".into(), json!(performer));
    }
    if let Some(title) = &media.title {
        parameters.insert("title".into(), json!(title));
    }
    if media.spoiler {
        parameters.insert("has_spoiler".into(), json!(true));
    }
    if media.kind == MediaKind::Document {
        parameters.insert("disable_content_type_detection".into(), json!(true));
    }
}

fn validate_reply_parameters(scope: &Scope, options: &SendOptions) -> Result<Option<i64>> {
    use crate::reply::{PollOption, ReplyMessage};
    let Some(reply) = &options.reply else {
        return Ok(None);
    };
    if matches!(reply.message, ReplyMessage::Story(_)) {
        return Err(unsupported("HTTP does not expose outbound story replies"));
    }
    let foreign_chat = reply
        .chat
        .filter(|p| !matches!(scope.target, Target::Chat { peer, .. } if peer == *p))
        .map(|peer| updates::chat_id(peer).map_err(|e| invalid(&e.to_string())))
        .transpose()?;
    if matches!(reply.poll_option, Some(PollOption::Native(_))) {
        return Err(unsupported(
            "native poll option IDs cannot be used in HTTP replies",
        ));
    }
    Ok(foreign_chat)
}

/// Pure HTTP reply mapping; fields unsupported by this protocol are rejected.
pub fn reply_parameters(scope: &Scope, options: &SendOptions) -> Result<Option<Value>> {
    use crate::reply::{PollOption, ReplyMessage};
    options
        .validate_context(scope)
        .map_err(|e| invalid(&e.to_string()))?;
    let foreign_chat = validate_reply_parameters(scope, options)?;
    let Some(reply) = &options.reply else {
        return Ok(options.reply_to.map(|id| json!({"message_id":id.0})));
    };
    let mut value = match reply.message {
        ReplyMessage::Message(id) => json!({"message_id":id.0}),
        ReplyMessage::Ephemeral(id) => json!({"ephemeral_message_id":id.0}),
        ReplyMessage::Story(_) => unreachable!("validated HTTP reply"),
    };
    if let Some(chat_id) = foreign_chat {
        value["chat_id"] = json!(chat_id);
    }
    if let Some(allow) = reply.allow_missing {
        value["allow_sending_without_reply"] = json!(allow);
    }
    if let Some(quote) = &reply.quote {
        value["quote"] = json!(quote.text.plain);
        value["quote_entities"] = entity_values(&quote.text);
        if let Some(position) = quote.position {
            value["quote_position"] = json!(position);
        }
    }
    if let Some(quote) = &reply.rich_quote {
        value["quote_rich_texts"] =
            Value::Array(quote.texts.iter().map(super::rich::text).collect());
        if let Some(position) = quote.position {
            value["quote_position"] = json!(position);
        }
    }
    if let Some(task) = reply.checklist_task {
        value["checklist_task_id"] = json!(task);
    }
    if let Some(PollOption::BotApi(id)) = &reply.poll_option {
        value["poll_option_id"] = json!(id);
    }
    Ok(Some(value))
}

pub fn send_request(scope: &Scope, message: &Message) -> Result<Request> {
    message
        .validate_send()
        .map_err(|e| invalid(&e.to_string()))?;
    validate_message(scope, message)?;
    if matches!(message.content, Content::Invoice(_))
        && matches!(
            scope.target,
            Target::Chat {
                business_connection: Some(_),
                ..
            }
        )
    {
        return Err(unsupported(
            "HTTP sendInvoice has no business connection parameter",
        ));
    }
    if let Content::Poll(poll) = &message.content {
        poll.validate_send_at(crate::text::unix_now())
            .map_err(|e| invalid(&e.to_string()))?;
    }
    if let Some(terms) = &message.options.suggested_post {
        terms.validate_at(crate::receipt::Protocol::BotApi, crate::text::unix_now())?;
    }
    let mut parameters = chat(scope)?;
    business(scope, &mut parameters);
    if let Target::Chat {
        thread,
        direct_topic,
        ..
    } = &scope.target
    {
        if let Some(thread) = thread {
            parameters.insert("message_thread_id".into(), json!(thread.0));
        }
        if let Some(topic) = direct_topic {
            parameters.insert("direct_messages_topic_id".into(), json!(topic));
        }
    }
    parameters.insert(
        "protect_content".into(),
        json!(message.options.protect_content),
    );
    parameters.insert("disable_notification".into(), json!(message.options.silent));
    if let Some(terms) = &message.options.suggested_post {
        parameters.insert(
            "suggested_post_parameters".into(),
            super::suggested_post::parameters(terms),
        );
    }
    if let Some(reply) = reply_parameters(scope, &message.options)? {
        parameters.insert("reply_parameters".into(), reply);
    }
    if message.options.paid_broadcast {
        parameters.insert("allow_paid_broadcast".into(), json!(true));
    }
    if let Some(effect) = message.options.effect {
        parameters.insert("message_effect_id".into(), json!(effect.to_string()));
    }
    if let Some(ephemeral) = &message.options.ephemeral {
        let mut value = json!({"receiver_user_id":ephemeral.receiver.0, "replace_callback_query_message":ephemeral.replace_callback_message});
        if let Some(query) = &ephemeral.callback_query {
            value["callback_query_id"] = json!(query.as_bot_api());
        }
        parameters.insert("ephemeral_message_parameters".into(), value);
    }
    if !message.keyboard.is_empty() {
        parameters.insert("reply_markup".into(), keyboard(scope, &message.keyboard)?);
    }
    content_request(scope, message, parameters)
}

pub(super) fn content_request(
    scope: &Scope,
    message: &Message,
    mut parameters: Map<String, Value>,
) -> Result<Request> {
    let mut uploads = Vec::new();
    let method = match &message.content {
        Content::Widget(widget) => {
            let (method, fields) = super::widget::fields(scope.bot, widget)?;
            parameters.extend(fields);
            method
        }
        Content::Game(game) => {
            parameters.insert("game_short_name".into(), json!(game.short_name));
            "sendGame"
        }
        Content::Checklist(list) => {
            parameters.insert("checklist".into(), super::checklist::input(list)?);
            "sendChecklist"
        }
        Content::PaidMedia(paid) => {
            parameters.extend(super::paid_media::fields(scope, paid, &mut uploads)?);
            "sendPaidMedia"
        }
        Content::Invoice(invoice) => {
            parameters.extend(super::invoice::message_fields(invoice, false)?);
            "sendInvoice"
        }
        Content::Poll(poll) => {
            parameters.extend(super::poll::fields(scope, poll, &mut uploads)?);
            "sendPoll"
        }
        Content::Rich(rich) => {
            let input = super::rich::build(rich)?;
            parameters.insert("rich_message".into(), input.value);
            uploads = input.uploads;
            "sendRichMessage"
        }
        Content::Text {
            text,
            link_preview: preview,
        } => {
            parameters.insert("text".into(), json!(text.plain));
            parameters.insert("entities".into(), entity_values(text));
            parameters.insert("link_preview_options".into(), link_preview(preview)?);
            "sendMessage"
        }
        Content::Geo(value) => {
            parameters.extend(super::location::fields(value)?);
            "sendLocation"
        }
        Content::Contact(contact) => {
            parameters.extend(contact_fields(contact));
            "sendContact"
        }
        Content::Venue(venue) => {
            parameters.extend(venue_fields(venue));
            "sendVenue"
        }
        Content::Location {
            latitude,
            longitude,
        } => {
            parameters.insert("latitude".into(), json!(latitude));
            parameters.insert("longitude".into(), json!(longitude));
            "sendLocation"
        }
        Content::Media {
            media,
            caption: text,
            caption_above,
        } => {
            let (method, field) = match media.kind {
                MediaKind::Photo => ("sendPhoto", "photo"),
                MediaKind::Video => ("sendVideo", "video"),
                MediaKind::Animation => ("sendAnimation", "animation"),
                MediaKind::Document => ("sendDocument", "document"),
                MediaKind::Audio => ("sendAudio", "audio"),
                MediaKind::Voice => ("sendVoice", "voice"),
                MediaKind::VideoNote => ("sendVideoNote", "video_note"),
                MediaKind::Sticker => ("sendSticker", "sticker"),
                MediaKind::LivePhoto => ("sendLivePhoto", "photo"),
            };
            parameters.insert(
                field.into(),
                source(
                    &media.source,
                    field,
                    media.filename.as_deref(),
                    Some(&media.mime_type),
                    &mut uploads,
                )?,
            );
            if let Some(video) = &media.live_photo_video {
                parameters.insert(
                    "live_photo".into(),
                    source(video, "live_photo", None, Some("video/mp4"), &mut uploads)?,
                );
            }
            if !matches!(media.kind, MediaKind::Sticker | MediaKind::VideoNote) {
                caption(&mut parameters, text, *caption_above);
            }
            media_fields(media, &mut parameters);
            media_options(media, field, &mut parameters, &mut uploads)?;
            method
        }
    };
    Ok(request(method, parameters, uploads))
}

fn target(scope: &Scope, remote: &RemoteMessage) -> Result<Map<String, Value>> {
    scope.validate().map_err(|e| invalid(&e.to_string()))?;
    match (&scope.target, remote) {
        (Target::Inline { id }, RemoteMessage::Inline(actual)) if id == actual => {
            let id = updates::decode_inline_id(id).map_err(|e| invalid(&e.to_string()))?;
            Ok(Map::from_iter([("inline_message_id".into(), json!(id))]))
        }
        (Target::Chat { .. }, RemoteMessage::Chat(id)) if id.0 > 0 => {
            let mut parameters = chat(scope)?;
            business(scope, &mut parameters);
            parameters.insert("message_id".into(), json!(id.0));
            Ok(parameters)
        }
        (
            Target::Chat {
                business_connection: None,
                direct_topic: None,
                native_topic: None,
                ..
            },
            RemoteMessage::Ephemeral { id, receiver },
        ) if id.0 > 0 && receiver.0 > 0 => {
            if scope.owner.is_some_and(|owner| owner != *receiver) {
                return Err(invalid("ephemeral message belongs to another scope owner"));
            }
            let mut parameters = chat(scope)?;
            parameters.insert("receiver_user_id".into(), json!(receiver.0));
            parameters.insert("ephemeral_message_id".into(), json!(id.0));
            Ok(parameters)
        }
        _ => Err(invalid("message reference does not match target")),
    }
}

pub fn edit_request(
    scope: &Scope,
    remote: &RemoteMessage,
    message: &Message,
    kind: EditKind,
) -> Result<Request> {
    validate_message_context(scope, message, false)?;
    if kind.sets_media(&message.content) {
        validate_message_media(scope, message, false)?;
    }
    if crate::widget::is_state_edit(kind) {
        let command = crate::widget::render_command(
            scope,
            remote,
            message,
            kind,
            crate::receipt::Protocol::BotApi,
        )?;
        let (method, parameters) = super::widget::command_request(scope.bot, &command)?;
        return Ok(Request {
            method,
            parameters,
            uploads: Vec::new(),
        });
    }
    if !message.keyboard.is_inline() {
        return Err(unsupported("reply keyboards require a new message"));
    }
    let ephemeral = matches!(remote, RemoteMessage::Ephemeral { .. });
    match (&message.options.ephemeral, remote) {
        (Some(options), RemoteMessage::Ephemeral { receiver, .. })
            if options.receiver == *receiver => {}
        (None, RemoteMessage::Chat(_) | RemoteMessage::Inline(_)) => {}
        _ => {
            return Err(invalid(
                "message delivery kind differs from existing remote message",
            ));
        }
    }
    let mut parameters = target(scope, remote)?;
    // An empty inline_keyboard explicitly removes the previous keyboard.
    parameters.insert("reply_markup".into(), keyboard(scope, &message.keyboard)?);
    let mut uploads = Vec::new();
    let method = match kind {
        EditKind::WidgetData | EditKind::WidgetPublicData | EditKind::WidgetChatData => {
            unreachable!("handled before keyboard editing")
        }
        EditKind::Keyboard => {
            if ephemeral {
                "editEphemeralMessageReplyMarkup"
            } else {
                "editMessageReplyMarkup"
            }
        }
        EditKind::Text => {
            match &message.content {
                Content::Text {
                    text,
                    link_preview: preview,
                } => {
                    parameters.insert("text".into(), json!(text.plain));
                    parameters.insert("entities".into(), entity_values(text));
                    parameters.insert("link_preview_options".into(), link_preview(preview)?);
                }
                Content::Rich(rich) => {
                    let input = super::rich::build(rich)?;
                    parameters.insert("rich_message".into(), input.value);
                    uploads = input.uploads;
                }
                _ => return Err(invalid("text edit requires text or rich content")),
            }
            if ephemeral {
                "editEphemeralMessageText"
            } else {
                "editMessageText"
            }
        }
        EditKind::Caption => {
            let (text, caption_above) = match &message.content {
                Content::Media {
                    media,
                    caption,
                    caption_above,
                } => {
                    validate_media_presentation(
                        media.kind,
                        *caption_above,
                        !caption.plain.is_empty(),
                        false,
                    )?;
                    (caption, caption_above)
                }
                Content::PaidMedia(paid) => (&paid.caption, &paid.caption_above),
                Content::Widget(widget) => (&widget.caption, &widget.caption_above),
                _ => return Err(invalid("caption edit requires media content")),
            };
            caption(&mut parameters, text, *caption_above);
            // False must be sent as well, to clear a previously enabled flag.
            parameters.insert("show_caption_above_media".into(), json!(caption_above));
            if ephemeral {
                "editEphemeralMessageCaption"
            } else {
                "editMessageCaption"
            }
        }
        EditKind::Media if matches!(message.content, Content::Geo(_)) => {
            let Content::Geo(value) = &message.content else {
                unreachable!()
            };
            value.validate_edit().map_err(|e| invalid(&e.to_string()))?;
            if ephemeral {
                return Err(unsupported("ephemeral locations cannot be live"));
            }
            if value.live == Some(crate::location::Live::Stopped) {
                "stopMessageLiveLocation"
            } else {
                parameters.extend(super::location::fields(value)?);
                "editMessageLiveLocation"
            }
        }
        EditKind::Media if matches!(message.content, Content::Checklist(_)) => {
            let Content::Checklist(list) = &message.content else {
                unreachable!()
            };
            parameters.insert("checklist".into(), super::checklist::input(list)?);
            "editMessageChecklist"
        }
        EditKind::Media => {
            let Content::Media {
                media,
                caption: text,
                caption_above,
            } = &message.content
            else {
                return Err(unsupported("static locations cannot be edited as media"));
            };
            let value = map_input_media(media, Some((text, *caption_above)), None, &mut uploads)?;
            parameters.insert("media".into(), value);
            if matches!(remote, RemoteMessage::Inline(_)) && !uploads.is_empty() {
                return Err(unsupported(
                    "inline edits require existing HTTP file IDs or URLs",
                ));
            }
            if ephemeral {
                "editEphemeralMessageMedia"
            } else {
                "editMessageMedia"
            }
        }
    };
    Ok(request(method, parameters, uploads))
}

pub fn delete_request(scope: &Scope, remote: &RemoteMessage) -> Result<Request> {
    let mut parameters = target(scope, remote)?;
    let method = match remote {
        RemoteMessage::Inline(_) => return Err(unsupported("inline messages cannot be deleted")),
        RemoteMessage::Ephemeral { .. } => "deleteEphemeralMessage",
        RemoteMessage::Chat(id) => {
            if let Target::Chat {
                business_connection: Some(connection),
                ..
            } = &scope.target
            {
                parameters = Map::from_iter([
                    ("business_connection_id".into(), json!(connection)),
                    ("message_ids".into(), json!([id.0])),
                ]);
                "deleteBusinessMessages"
            } else {
                "deleteMessage"
            }
        }
    };
    Ok(request(method, parameters, vec![]))
}

impl Client {
    fn scope(&self, scope: &Scope) -> Result<()> {
        if scope.target.native_topic().is_some() {
            return Err(unsupported(
                "native topic users cannot address HTTP direct-message topics",
            ));
        }
        if scope.bot != self.bot() {
            return Err(invalid("scope belongs to another bot"));
        }
        scope.validate().map_err(|e| invalid(&e.to_string()))
    }
    fn validate_batch_scope(&self, scope: &Scope, actions: ActionBatch<'_>) -> Result<()> {
        self.scope(scope)?;
        if matches!(scope.target, Target::Guest { .. } | Target::Callback { .. })
            && !actions.is_empty()
        {
            return Err(unsupported(
                "query contexts require their dedicated answer operation",
            ));
        }
        Ok(())
    }
    fn validate_action(
        &self,
        scope: &Scope,
        action: ActionRef<'_>,
    ) -> Result<Option<(Vec<Upload>, FileBudget)>> {
        let request = match action {
            ActionRef::Send { message } => send_request(scope, message)?,
            ActionRef::Edit {
                remote,
                message,
                kind,
            } => edit_request(scope, remote, message, kind)?,
            ActionRef::Delete { remote, .. } => delete_request(scope, remote)?,
            ActionRef::Adopt { remote, message } => {
                target(scope, remote)?;
                validate_message_context(scope, message, false)?;
                return Ok(None);
            }
        };
        crate::codec::check_size(&request.parameters, self.inner.config.max_request_bytes)
            .map_err(|error| super::invalid_encoding(error).transport_error())?;
        let uploads = request.uploads;
        if uploads.is_empty() {
            return Ok(None);
        }
        let config = &self.inner.config;
        FileBudget::check_count(uploads.len(), config.max_files)
            .map_err(|error| error.transport_error())?;
        let budget = FileBudget::validate(&uploads, config.max_upload_bytes)
            .map_err(|error| error.transport_error())?;
        Ok(Some((uploads, budget)))
    }
    async fn execute_render_request<Output>(
        &self,
        request: Request,
        operation: Option<OperationId>,
        classify: fn(&ApiError) -> TransportError,
        project: impl FnOnce(&str) -> std::result::Result<Output, serde_json::Error>,
    ) -> Result<Output> {
        self.with_upload_operation(operation)
            .request_projected_result(
                request.method,
                &request.parameters,
                request.uploads,
                project,
            )
            .await
            .map_err(|error| classify(&error))
    }

    /// Confirm the edit independently of any opt-in media receipt projection.
    async fn confirmed_edit(
        &self,
        scope: &Scope,
        remote: &RemoteMessage,
        message: &Message,
        kind: EditKind,
    ) -> Result<Option<Value>> {
        self.scope(scope)?;
        let request = edit_request(scope, remote, message, kind)?;
        let classify = |error: &ApiError| {
            if error.is_message_not_modified() {
                TransportError::NotModified
            } else if error.bad_request_description() == Some("message to edit not found") {
                TransportError::NotFound
            } else {
                error.transport_error()
            }
        };
        let widget = crate::widget::is_state_edit(kind);
        if widget || !matches!(remote, RemoteMessage::Chat(_)) {
            return if self
                .execute_render_request(request, None, classify, is_true)
                .await?
            {
                Ok(None)
            } else if widget {
                Err(crate::widget::control::uncertain())
            } else {
                Err(unconfirmed_edit())
            };
        }
        if !kind.sets_media(&message.content) {
            self.execute_render_request(request, None, classify, |source| {
                project_identity(source, |identity| confirm_edit(scope, remote, identity))
            })
            .await??;
            return Ok(None);
        }
        let result = self
            .execute_render_request(request, None, classify, payload::project_value)
            .await?;
        confirm_edit(scope, remote, MessageIdentity::from_value(&result))?;
        if kind == EditKind::Media {
            match &message.content {
                Content::Checklist(list) => super::checklist::confirmed(list, &result)?,
                Content::Geo(value) => super::location::confirmed(value, &result)?,
                _ => {}
            }
        }
        Ok(Some(result))
    }
}

#[derive(Clone, Copy)]
enum MessageResponse<'a> {
    Sent(Option<&'a EphemeralOptions>),
    Edited,
}

fn unconfirmed_edit() -> TransportError {
    TransportError::Uncertain(
        "successful edit response did not confirm the expected message".into(),
    )
}

fn confirm_edit(
    scope: &Scope,
    remote: &RemoteMessage,
    identity: MessageIdentity<'_>,
) -> Result<()> {
    if response_message(scope, identity, MessageResponse::Edited)? == *remote {
        Ok(())
    } else {
        Err(unconfirmed_edit())
    }
}

fn is_true(source: &str) -> std::result::Result<bool, serde_json::Error> {
    // The success envelope already established that these bytes form one value.
    // For unexpected shapes still inspect every object, matching the uniqueness
    // and schema checks of other render results.
    match source {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => payload::check_unique_fields(source).map(|()| false),
    }
}

fn project_identity<'a, T>(
    source: &'a str,
    confirm: impl FnOnce(MessageIdentity<'a>) -> T,
) -> std::result::Result<T, serde_json::Error> {
    let Checked(identity) = serde_json::from_str(source)?;
    Ok(confirm(identity))
}

type Evidence<'a> = Option<Scalar<'a>>;

fn read_scalar<'de, A: MapAccess<'de>>(
    fields: &mut A,
) -> std::result::Result<Scalar<'de>, A::Error> {
    fields
        .next_value::<Checked<_>>()
        .map(|Checked(value)| value)
}

fn evidence(value: &Value) -> Scalar<'_> {
    match value {
        Value::Number(value) => value.as_i64().map_or(Scalar::Other, Scalar::Integer),
        Value::String(value) => Scalar::Text(Cow::Borrowed(value)),
        Value::Bool(value) => Scalar::Bool(*value),
        _ => Scalar::Other,
    }
}

#[derive(Default)]
struct ChatIdentity<'a> {
    id: Option<i64>,
    kind: Evidence<'a>,
    is_direct: Evidence<'a>,
}

impl<'de> Select<'de> for ChatIdentity<'de> {
    const HAS_FIELDS: bool = true;

    fn field<A: MapAccess<'de>>(
        &mut self,
        name: &str,
        fields: &mut A,
    ) -> std::result::Result<(), A::Error> {
        match name {
            "id" => self.id = read_scalar(fields)?.integer(),
            "type" => self.kind = Some(read_scalar(fields)?),
            "is_direct_messages" => self.is_direct = Some(read_scalar(fields)?),
            _ => {
                fields.next_value::<Checked<()>>()?;
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct ObjectId<const TOPIC: bool> {
    id: Option<i64>,
}

impl<'de, const TOPIC: bool> Select<'de> for ObjectId<TOPIC> {
    const HAS_FIELDS: bool = true;

    fn field<A: MapAccess<'de>>(
        &mut self,
        name: &str,
        fields: &mut A,
    ) -> std::result::Result<(), A::Error> {
        let id_field = if TOPIC { "topic_id" } else { "id" };
        if name == id_field {
            self.id = read_scalar(fields)?.integer();
        } else {
            fields.next_value::<Checked<()>>()?;
        }
        Ok(())
    }
}

const GUEST_FIELDS: [&str; 3] = [
    "guest_query_id",
    "guest_bot_caller_user",
    "guest_bot_caller_chat",
];

#[derive(Default)]
struct MessageIdentity<'a> {
    chat: ChatIdentity<'a>,
    message_id: Option<i64>,
    business: Evidence<'a>,
    topic: Option<Option<i64>>,
    sender_bot: Option<Option<i64>>,
    has_guest_field: bool,
    thread: Evidence<'a>,
    is_topic: Evidence<'a>,
    ephemeral_id: Evidence<'a>,
    receiver: Option<Option<i64>>,
}

impl<'de> Select<'de> for MessageIdentity<'de> {
    const HAS_FIELDS: bool = true;

    fn field<A: MapAccess<'de>>(
        &mut self,
        name: &str,
        fields: &mut A,
    ) -> std::result::Result<(), A::Error> {
        match name {
            "chat" => self.chat = fields.next_value::<Checked<ChatIdentity<'de>>>()?.0,
            "message_id" => self.message_id = read_scalar(fields)?.integer(),
            "business_connection_id" => self.business = Some(read_scalar(fields)?),
            "direct_messages_topic" => {
                self.topic = Some(fields.next_value::<Checked<ObjectId<true>>>()?.0.id);
            }
            "sender_business_bot" => {
                self.sender_bot = Some(fields.next_value::<Checked<ObjectId<false>>>()?.0.id);
            }
            "message_thread_id" => self.thread = Some(read_scalar(fields)?),
            "is_topic_message" => self.is_topic = Some(read_scalar(fields)?),
            "ephemeral_message_id" => self.ephemeral_id = Some(read_scalar(fields)?),
            "receiver_user" => {
                self.receiver = Some(fields.next_value::<Checked<ObjectId<false>>>()?.0.id);
            }
            _ => {
                self.has_guest_field |= GUEST_FIELDS.contains(&name);
                fields.next_value::<Checked<()>>()?;
            }
        }
        Ok(())
    }
}

impl<'a> MessageIdentity<'a> {
    fn from_value(value: &'a Value) -> Self {
        let chat = &value["chat"];
        let get = |field| value.get(field).map(evidence);
        let object_id = |field, key| value.get(field).map(|v| v.get(key).and_then(Value::as_i64));
        Self {
            chat: ChatIdentity {
                id: chat["id"].as_i64(),
                kind: chat.get("type").map(evidence),
                is_direct: chat.get("is_direct_messages").map(evidence),
            },
            message_id: value["message_id"].as_i64(),
            business: get("business_connection_id"),
            topic: object_id("direct_messages_topic", "topic_id"),
            sender_bot: object_id("sender_business_bot", "id"),
            has_guest_field: GUEST_FIELDS.iter().any(|&field| value.get(field).is_some()),
            thread: get("message_thread_id"),
            is_topic: get("is_topic_message"),
            ephemeral_id: get("ephemeral_message_id"),
            receiver: object_id("receiver_user", "id"),
        }
    }
}

fn response_message(
    scope: &Scope,
    value: MessageIdentity<'_>,
    response: MessageResponse<'_>,
) -> Result<RemoteMessage> {
    let failure = || {
        TransportError::Uncertain("successful response has an unexpected message identity".into())
    };
    let Target::Chat {
        peer,
        thread,
        ref business_connection,
        direct_topic,
        ..
    } = scope.target
    else {
        return Err(failure());
    };
    let chat_id = updates::chat_id(peer).map_err(|_| failure())?;
    if value.chat.id != Some(chat_id)
        || value.chat.kind.is_some_and(|kind| {
            !kind.string().is_some_and(|kind| {
                updates::peer_from_chat(chat_id, &kind).is_ok_and(|actual| actual == peer)
            })
        })
        || value
            .chat
            .is_direct
            .is_some_and(|flag| flag.boolean() != Some(direct_topic.is_some()))
    {
        return Err(failure());
    }
    // A chat/message ID pair can name a different message in another namespace.
    // Read optional route fields without collapsing malformed values into absence.
    let actual_business = value
        .business
        .map(|id| id.string().ok_or_else(failure))
        .transpose()?;
    let actual_topic = value.topic.map(|id| id.ok_or_else(failure)).transpose()?;
    if actual_business.as_deref() != business_connection.as_deref()
        || actual_topic != direct_topic
        || value.sender_bot.is_some_and(|id| {
            actual_business.is_none()
                || !id.is_some_and(|id| id > 0)
                || (matches!(response, MessageResponse::Sent(_)) && id != Some(scope.bot.0))
        })
        || value.has_guest_field
    {
        return Err(failure());
    }
    let actual_thread = value
        .thread
        .map(|id| id.integer().filter(|id| *id > 0).ok_or_else(failure))
        .transpose()?;
    // Replies can carry thread metadata without an explicit thread selector.
    if thread.is_some_and(|id| actual_thread != Some(i64::from(id.0)))
        || value.is_topic.is_some_and(|flag| flag.boolean().is_none())
    {
        return Err(failure());
    }
    let positive_id = |id: Option<i64>| {
        id.and_then(|id| i32::try_from(id).ok())
            .filter(|id| *id > 0)
            .map(MessageId)
            .ok_or_else(failure)
    };
    if let MessageResponse::Sent(Some(options)) = response {
        if value.message_id != Some(0) || value.receiver.flatten() != Some(options.receiver.0) {
            return Err(failure());
        }
        Ok(RemoteMessage::Ephemeral {
            id: positive_id(value.ephemeral_id.and_then(Scalar::integer))?,
            receiver: options.receiver,
        })
    } else {
        if value.ephemeral_id.is_some() || value.receiver.is_some() {
            return Err(failure());
        }
        Ok(RemoteMessage::Chat(positive_id(value.message_id)?))
    }
}
#[async_trait]
impl Transport for Client {
    fn media_protocol(&self) -> Option<crate::receipt::Protocol> {
        Some(crate::receipt::Protocol::BotApi)
    }
    fn is_reuse_rejection(&self, error: &TransportError) -> bool {
        let TransportError::Invalid(reason) = error else {
            return false;
        };
        matches!(
            reason.to_ascii_lowercase().as_str(),
            "bad request: wrong file identifier/http url specified"
                | "bad request: wrong remote file identifier specified: wrong character in the string"
                | "bad request: file_reference_expired"
                | "bad request: file_reference_invalid"
        )
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            replay_safe_sends: false,
        }
    }
    fn validate(&self, scope: &Scope, actions: ActionBatch<'_>) -> Result<()> {
        self.validate_batch_scope(scope, actions)?;
        for action in actions.iter() {
            drop(self.validate_action(scope, action)?);
        }
        Ok(())
    }
    async fn send(
        &self,
        scope: &Scope,
        operation: OperationId,
        message: &Message,
    ) -> Result<RemoteMessage> {
        Ok(self
            .send_with_receipt(scope, operation, message)
            .await?
            .remote)
    }
    async fn send_with_receipt(
        &self,
        scope: &Scope,
        operation: OperationId,
        message: &Message,
    ) -> Result<crate::receipt::SendReceipt> {
        self.scope(scope)?;
        let request = send_request(scope, message)?;
        let operation = Some(operation);
        let response = MessageResponse::Sent(message.options.ephemeral.as_ref());
        if message.options.suggested_post.is_none()
            && matches!(
                message.content,
                Content::Text { .. }
                    | Content::Location { .. }
                    | Content::Contact(_)
                    | Content::Venue(_)
            )
        {
            let remote = self
                .execute_render_request(request, operation, ApiError::transport_error, |source| {
                    project_identity(source, |identity| {
                        response_message(scope, identity, response)
                    })
                })
                .await??;
            return Ok(crate::receipt::SendReceipt {
                remote,
                media: Vec::new(),
                widget: None,
                poll: None,
            });
        }
        let result = self
            .execute_render_request(
                request,
                operation,
                ApiError::transport_error,
                payload::project_value,
            )
            .await?;
        let remote = response_message(scope, MessageIdentity::from_value(&result), response)?;
        if let Some(terms) = &message.options.suggested_post {
            super::suggested_post::confirmed(terms, &result)?;
        }
        if matches!(message.content, Content::Game(_)) {
            super::game::confirmed(&result)?;
        }
        if let Content::Checklist(list) = &message.content {
            super::checklist::confirmed(list, &result)?;
        }
        if let Content::Invoice(invoice) = &message.content {
            super::invoice::confirmed(invoice, &result)?;
        }
        if let Content::Geo(value) = &message.content {
            super::location::confirmed(value, &result)?;
        }
        let poll = if matches!(message.content, Content::Poll(_)) {
            Some(
                super::updates::polls::poll(&result["poll"], true)
                    .map_err(|_| {
                        TransportError::Uncertain("sendPoll returned malformed poll data".into())
                    })?
                    .id,
            )
        } else {
            None
        };
        Ok(crate::receipt::SendReceipt {
            widget: match &message.content {
                Content::Widget(value) => super::widget::confirmed(value, &result)?,
                _ => None,
            },
            poll,
            remote,
            media: match &message.content {
                Content::PaidMedia(paid) => {
                    super::receipts::confirm_paid(scope.bot, paid, &result)?
                }
                _ => super::receipts::extract(scope, message, &result),
            },
        })
    }
    async fn preflight(&self, scope: &Scope, actions: ActionBatch<'_>) -> Result<()> {
        self.validate_batch_scope(scope, actions)?;
        // Finish all pure checks before inspecting any files, keeping uploads
        // grouped by request so each request retains its own byte budget.
        let mut upload_groups = Vec::new();
        for action in actions.iter() {
            if let Some(group) = self.validate_action(scope, action)? {
                upload_groups.push(group);
            }
        }
        for (uploads, mut budget) in upload_groups {
            for upload in uploads {
                upload
                    .preflight(&mut budget)
                    .await
                    .map_err(|error| error.transport_error())?;
            }
        }
        Ok(())
    }
    async fn edit(
        &self,
        scope: &Scope,
        remote: &RemoteMessage,
        message: &Message,
        kind: EditKind,
    ) -> Result<()> {
        self.confirmed_edit(scope, remote, message, kind).await?;
        Ok(())
    }
    async fn edit_with_receipt(
        &self,
        scope: &Scope,
        remote: &RemoteMessage,
        message: &Message,
        kind: EditKind,
    ) -> Result<Vec<crate::receipt::MediaReceipt>> {
        if let Some(result) = self.confirmed_edit(scope, remote, message, kind).await? {
            return Ok(super::receipts::extract(scope, message, &result));
        }
        Ok(Vec::new())
    }
    async fn delete(&self, scope: &Scope, remote: &RemoteMessage) -> Result<()> {
        self.scope(scope)?;
        if self
            .execute_render_request(
                delete_request(scope, remote)?,
                None,
                |error| {
                    if error.bad_request_description() == Some("message to delete not found") {
                        TransportError::NotFound
                    } else {
                        error.transport_error()
                    }
                },
                is_true,
            )
            .await?
        {
            Ok(())
        } else {
            Err(TransportError::Uncertain(
                "successful delete response was not true".into(),
            ))
        }
    }
}
