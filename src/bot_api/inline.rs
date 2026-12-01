//! Inspectable Bot API inline answers and Mini App prepared messages.
use super::{Client, render, rich};
use crate::{
    inline::{self, Answer, Display, Prepare, Prepared, Query, ResultItem, ResultsButton},
    model::*,
    receipt::HttpObject,
    transport::TransportError,
};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

pub fn result(bot: BotId, item: &ResultItem) -> Result<Value, TransportError> {
    item.validate(bot)?;
    lower_result(&inline::scope(bot), item)
}

// For callers that already validated the result definition and dispatch dates.
pub(super) fn lower_result(scope: &Scope, item: &ResultItem) -> Result<Value, TransportError> {
    let mut value = json!({"id":item.id});
    let kind = match item.display() {
        Display::Game(game) => {
            value["game_short_name"] = json!(game.short_name);
            "game"
        }
        Display::Article => "article",
        Display::Contact(contact) => {
            if item.title.is_some() {
                return Err(inline::unsupported(
                    "HTTP inline contacts use the contact name, not a listing title",
                ));
            }
            value
                .as_object_mut()
                .expect("object")
                .extend(render::contact_fields(contact));
            "contact"
        }
        Display::Venue(venue) => {
            if item
                .title
                .as_ref()
                .is_some_and(|title| title != &venue.title)
            {
                return Err(inline::unsupported(
                    "HTTP inline venues have one title; listing and venue titles must agree",
                ));
            }
            value
                .as_object_mut()
                .expect("object")
                .extend(render::venue_fields(venue));
            "venue"
        }
        Display::Location {
            latitude,
            longitude,
        } => {
            value["latitude"] = json!(latitude);
            value["longitude"] = json!(longitude);
            if item.presentation.is_none()
                && let Content::Geo(location) = &item.message.content
            {
                value
                    .as_object_mut()
                    .expect("object")
                    .extend(super::location::fields(location)?);
            }
            "location"
        }
        Display::Media(media) => {
            let kind = match media.kind {
                MediaKind::Photo => "photo",
                MediaKind::Video => "video",
                MediaKind::Document => "document",
                MediaKind::Audio => "audio",
                MediaKind::Voice => "voice",
                MediaKind::Sticker => "sticker",
                MediaKind::Animation if media.mime_type == "image/gif" => "gif",
                MediaKind::Animation if media.mime_type == "video/mp4" => "mpeg4_gif",
                _ => {
                    return Err(inline::unsupported(
                        "unsupported HTTP inline media type/MIME",
                    ));
                }
            };
            let prefix = if kind == "mpeg4_gif" { "mpeg4" } else { kind };
            match &media.source {
                MediaSource::BotApi(file) => {
                    if kind == "photo" && (item.title.is_some() || item.description.is_some()) {
                        return Err(inline::unsupported(
                            "Telegram drops listing titles and descriptions for cached HTTP photos",
                        ));
                    }
                    if matches!(kind, "audio" | "sticker") && item.title.is_some() {
                        return Err(inline::unsupported(
                            "cached HTTP audio/stickers have no listing title",
                        ));
                    }
                    value[format!("{prefix}_file_id")] = json!(file.file_id);
                }
                MediaSource::Url(url) => {
                    if media.kind == MediaKind::Audio
                        && let (Some(listing), Some(audio)) = (&item.title, &media.title)
                        && listing != audio
                    {
                        return Err(inline::unsupported(
                            "HTTP inline audio has one title field; listing and media titles must agree",
                        ));
                    }
                    if kind == "sticker" {
                        return Err(inline::unsupported(
                            "inline stickers require a cached file ID",
                        ));
                    }
                    let valid_mime = match kind {
                        "photo" => media.mime_type == "image/jpeg",
                        "video" => matches!(media.mime_type.as_str(), "video/mp4" | "text/html"),
                        "mpeg4_gif" => media.mime_type == "video/mp4",
                        "gif" => media.mime_type == "image/gif",
                        "audio" => media.mime_type == "audio/mpeg",
                        "voice" => {
                            matches!(media.mime_type.as_str(), "audio/ogg" | "application/ogg")
                        }
                        "document" => matches!(
                            media.mime_type.as_str(),
                            "application/pdf" | "application/zip"
                        ),
                        _ => false,
                    };
                    if !valid_mime {
                        return Err(inline::unsupported(
                            "HTTP inline URL has an unsupported MIME type",
                        ));
                    }
                    value[format!("{prefix}_url")] = json!(url);
                    if matches!(kind, "video" | "document") {
                        value["mime_type"] = json!(media.mime_type);
                    }
                    if matches!(kind, "photo" | "video" | "gif" | "mpeg4_gif") {
                        if item.thumbnail.is_none() {
                            return Err(inline::invalid(
                                "HTTP inline visual URL requires a thumbnail",
                            ));
                        }
                        match (media.width, media.height) {
                            (Some(width), Some(height)) => {
                                value[format!("{prefix}_width")] = json!(width);
                                value[format!("{prefix}_height")] = json!(height);
                            }
                            (None, None) => {}
                            _ => {
                                return Err(inline::unsupported(
                                    "HTTP inline media dimensions must be supplied together",
                                ));
                            }
                        }
                    } else if media.width.is_some() || media.height.is_some() {
                        return Err(inline::unsupported("inline media type has no dimensions"));
                    }
                    if let Some(duration) = media.duration_seconds {
                        if duration.fract() != 0.0 || duration > f64::from(i32::MAX) {
                            return Err(inline::invalid(
                                "HTTP inline duration must be whole seconds fitting i32",
                            ));
                        }
                        // TDLib only attaches duration to audio, voice and video
                        // attributes. Visual URLs need a size pair to get a video attribute.
                        match kind {
                            "video" | "mpeg4_gif" if media.width.is_none() => {
                                return Err(inline::unsupported(
                                    "HTTP inline video duration requires both media dimensions",
                                ));
                            }
                            "video" | "mpeg4_gif" | "audio" | "voice" => {}
                            _ => {
                                return Err(inline::unsupported(
                                    "this HTTP inline URL type cannot carry duration",
                                ));
                            }
                        }
                        value[format!("{prefix}_duration")] = json!(duration as i32);
                    }
                    if let Some(performer) = &media.performer {
                        if kind != "audio" {
                            return Err(inline::unsupported("inline performer is an audio field"));
                        }
                        value["performer"] = json!(performer);
                    }
                    if kind == "audio" && item.title.is_none() {
                        value["title"] =
                            json!(media.title.as_ref().ok_or_else(|| inline::invalid(
                                "inline audio URL requires a title"
                            ))?);
                    }
                }
                _ => {
                    return Err(inline::unsupported(
                        "HTTP inline media requires HTTP file IDs or public URLs",
                    ));
                }
            }
            if matches!(kind, "video" | "voice" | "document") && item.title.is_none() {
                return Err(inline::invalid(
                    "inline video/voice/document requires a title",
                ));
            }
            if kind != "sticker"
                && let Content::Media {
                    caption,
                    caption_above,
                    ..
                } = &item.message.content
            {
                value["caption"] = json!(caption.plain);
                value["caption_entities"] = render::entities(caption)?;
                if matches!(kind, "photo" | "video" | "gif" | "mpeg4_gif") {
                    value["show_caption_above_media"] = json!(caption_above);
                }
            }
            kind
        }
    };
    if kind == "article" || item.presentation.is_some() {
        value["input_message_content"] = input_message(scope, &item.message.content)?;
    }
    value["type"] = json!(kind);
    if let Some(title) = &item.title {
        value["title"] = json!(title);
    }
    if let Some(description) = &item.description {
        if !matches!(kind, "article" | "photo" | "video" | "document") {
            return Err(inline::unsupported(
                "HTTP inline result type has no description field",
            ));
        }
        value["description"] = json!(description);
    }
    if let Some(url) = &item.url {
        value["url"] = json!(url);
    }
    if let Some(thumbnail) = &item.thumbnail {
        if !matches!(
            kind,
            "article"
                | "location"
                | "contact"
                | "venue"
                | "photo"
                | "video"
                | "gif"
                | "mpeg4_gif"
                | "document"
        ) {
            return Err(inline::unsupported(
                "HTTP inline result type has no thumbnail field",
            ));
        }
        value["thumbnail_url"] = json!(thumbnail.url);
        if matches!(kind, "gif" | "mpeg4_gif") {
            value["thumbnail_mime_type"] = json!(thumbnail.mime_type);
        } else if thumbnail.mime_type != "image/jpeg" {
            return Err(inline::unsupported(
                "this HTTP inline thumbnail must be JPEG",
            ));
        }
        if matches!(
            kind,
            "article" | "location" | "contact" | "venue" | "document"
        ) {
            match (thumbnail.width, thumbnail.height) {
                (Some(width), Some(height)) => {
                    value["thumbnail_width"] = json!(width);
                    value["thumbnail_height"] = json!(height);
                }
                (None, None) => {}
                _ => {
                    return Err(inline::unsupported(
                        "HTTP inline thumbnail dimensions must be supplied together",
                    ));
                }
            }
        } else if thumbnail.width.is_some() || thumbnail.height.is_some() {
            return Err(inline::unsupported(
                "this HTTP inline thumbnail has no dimension fields",
            ));
        }
    }
    if !item.message.keyboard.is_empty() {
        value["reply_markup"] = render::keyboard(scope, &item.message.keyboard)?;
    }
    Ok(value)
}
/// The message actually sent when an independently presented result is selected.
fn input_message(scope: &Scope, content: &Content) -> Result<Value, TransportError> {
    match content {
        Content::Widget(value) => Ok(Value::Object(super::widget::fields(scope.bot, value)?.1)),
        Content::Geo(value) => Ok(Value::Object(super::location::fields(value)?)),
        Content::Text { text, link_preview } => Ok(Value::Object(Map::from_iter([
            ("message_text".into(), json!(text.plain)),
            ("entities".into(), render::entities(text)?),
            (
                "link_preview_options".into(),
                render::link_preview(link_preview)?,
            ),
        ]))),
        Content::Rich(content) => {
            let input = rich::input(scope, content, false, false)?;
            Ok(Value::Object(Map::from_iter([(
                "rich_message".into(),
                input.value,
            )])))
        }
        Content::Invoice(invoice) => Ok(Value::Object(super::invoice::message_fields(
            invoice, true,
        )?)),
        Content::Location {
            latitude,
            longitude,
        } => Ok(json!({"latitude":latitude,"longitude":longitude})),
        Content::Contact(contact) => Ok(Value::Object(render::contact_fields(contact))),
        Content::Venue(venue) => Ok(Value::Object(render::venue_fields(venue))),
        _ => Err(inline::unsupported(
            "content has no HTTP inline input-message form",
        )),
    }
}

pub fn answer_request(query: &Query<'_>, answer: &Answer) -> Result<Value, TransportError> {
    query.validate()?;
    answer.validate(query.bot)?;
    if answer.gallery.is_some() {
        return Err(inline::unsupported(
            "HTTP inline answers have no gallery switch",
        ));
    }
    let id = query
        .id
        .as_bot_api()
        .ok_or_else(|| inline::unsupported("HTTP inline answers require an HTTP query ID"))?;
    let mut results = Vec::with_capacity(answer.results.len());
    if !answer.results.is_empty() {
        let scope = inline::scope(query.bot);
        for item in &answer.results {
            results.push(lower_result(&scope, item)?);
        }
    }
    let mut value = json!({"inline_query_id":id, "cache_time":answer.cache_time,
        "is_personal":answer.personal, "next_offset":answer.next_offset});
    value["results"] = Value::Array(results);
    if let Some(button) = &answer.button {
        value["button"] = match button {
            ResultsButton::Start { text, parameter } => {
                json!({"text":text,"start_parameter":parameter})
            }
            ResultsButton::WebApp { text, url } => json!({"text":text,"web_app":{"url":url}}),
        };
    }
    Ok(value)
}
pub fn prepare_request(request: &Prepare) -> Result<Value, TransportError> {
    request.validate()?;
    let mut params = json!({"user_id":request.user.0,
        "allow_user_chats":request.chats.users,"allow_bot_chats":request.chats.bots,
        "allow_group_chats":request.chats.groups,"allow_channel_chats":request.chats.channels});
    params["result"] = lower_result(&inline::scope(request.bot), &request.result)?;
    Ok(params)
}

#[derive(Deserialize)]
struct PreparedResponse {
    id: String,
    expiration_date: u64,
}
#[async_trait]
impl inline::Transport for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> crate::receipt::Protocol {
        crate::receipt::Protocol::BotApi
    }
    async fn answer(
        &self,
        query: &Query<'_>,
        answer: &Answer,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        if query.bot != self.bot() {
            return Err(inline::invalid("inline query belongs to another bot"));
        }
        let params = answer_request(query, answer)?;
        let accepted: bool = self
            .with_cancellation(cancel.clone())
            .request_result("answerInlineQuery", &params, vec![])
            .await
            .map_err(|e| e.transport_error())?;
        if !accepted {
            return Err(TransportError::Uncertain(
                "Telegram did not confirm inline answer".into(),
            ));
        }
        Ok(())
    }
    async fn prepare(
        &self,
        request: &Prepare,
        cancel: &CancellationToken,
    ) -> Result<Prepared, TransportError> {
        if request.bot != self.bot() {
            return Err(inline::invalid("prepared message belongs to another bot"));
        }
        let params = prepare_request(request)?;
        let HttpObject(response): HttpObject<PreparedResponse> = self
            .with_cancellation(cancel.clone())
            .request_result("savePreparedInlineMessage", &params, vec![])
            .await
            .map_err(|e| e.transport_error())?;
        let value = Prepared {
            id: response.id,
            expires_at: response.expiration_date,
        };
        value.validate()?;
        Ok(value)
    }
}
