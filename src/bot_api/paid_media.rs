//! Current HTTP paid-media mapping, with the shared multipart upload path.
use super::{Upload, render};
use crate::{
    model::{Media, MediaKind, MediaSource, Scope, valid_bot_api_file_id},
    paid_media::{ItemEvidence, Outgoing, valid_preview_dimensions},
    receipt::Protocol,
    transport::TransportError,
};
use serde_json::{Map, Value, json};

pub(super) fn validate(scope: &Scope, paid: &Outgoing) -> Result<(), TransportError> {
    paid.validate_protocol(Protocol::BotApi)?;
    paid.validate_context(scope, false)
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    scope
        .validate()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    render::chat_id(scope)?;
    for item in &paid.media {
        render::validate_media(scope.bot, item, false, false)?;
        if std::iter::once(&item.source)
            .chain(item.live_photo_video.as_ref())
            .filter_map(unique_id)
            .any(|id| !valid_bot_api_file_id(id))
        {
            return Err(TransportError::Invalid(
                "invalid HTTP paid-media file identity".into(),
            ));
        }
    }
    Ok(())
}

pub fn fields(
    scope: &Scope,
    paid: &Outgoing,
    uploads: &mut Vec<Upload>,
) -> Result<Map<String, Value>, TransportError> {
    validate(scope, paid)?;
    let mut media = Vec::with_capacity(paid.media.len());
    for (index, item) in paid.media.iter().enumerate() {
        let namespace = item
            .sources()
            .any(|source| matches!(source, MediaSource::File(_) | MediaSource::Bytes { .. }))
            .then(|| format!("paid_{index}"));
        // Paid items have no caption fields; the caption belongs to the enclosing message.
        media.push(render::map_input_media(
            item,
            None,
            namespace.as_deref(),
            uploads,
        )?);
    }
    let mut value = Map::from_iter([
        ("star_count".into(), json!(paid.stars)),
        ("media".into(), Value::Array(media)),
        ("caption".into(), json!(paid.caption.plain)),
        (
            "caption_entities".into(),
            render::entity_values(&paid.caption),
        ),
        ("show_caption_above_media".into(), json!(paid.caption_above)),
    ]);
    if let Some(payload) = &paid.payload {
        value.insert("payload".into(), json!(payload));
    }
    Ok(value)
}

const ITEM_FIELDS: [&str; 3] = ["photo", "video", "live_photo"];
pub(super) const CONFLICTING_MESSAGE_FIELDS: [&str; 5] = [
    "invoice",
    "successful_payment",
    "refunded_payment",
    "ephemeral_message_id",
    "receiver_user",
];

pub(super) fn has_field(value: &Value, key: &str) -> bool {
    value.get(key).is_some_and(|v| !v.is_null())
}

pub(super) fn preview(value: &Value) -> Option<(Option<u32>, Option<u32>, Option<u32>)> {
    fn number(value: &Value, key: &str) -> Option<Option<u32>> {
        match value.get(key).filter(|v| !v.is_null()) {
            Some(value) => Some(Some(value.as_u64()?.try_into().ok()?)),
            None => Some(None),
        }
    }
    let width = number(value, "width")?;
    let height = number(value, "height")?;
    let duration = number(value, "duration")?;
    valid_preview_dimensions(width, height, false).then_some((width, height, duration))
}

fn file(value: &Value) -> Option<&str> {
    let unique_id = value["file_unique_id"]
        .as_str()
        .filter(|id| valid_bot_api_file_id(id))?;
    (value["file_id"].as_str().is_some_and(valid_bot_api_file_id)
        && value
            .get("file_size")
            .filter(|v| !v.is_null())
            .is_none_or(|v| v.as_u64().is_some()))
    .then_some(unique_id)
}

fn dimensions(value: &Value) -> bool {
    ["width", "height"].iter().all(|key| {
        value[*key]
            .as_u64()
            .is_some_and(|n| n > 0 && n <= u32::MAX.into())
    })
}

pub(super) fn photo<'a>(value: &'a Value, expected_id: Option<&str>) -> Option<&'a [Value]> {
    let sizes = value.as_array().filter(|sizes| sizes.len() <= 100)?;
    let mut found = expected_id.is_none();
    for size in sizes {
        let unique_id = file(size)?;
        if !dimensions(size) {
            return None;
        }
        found |= expected_id == Some(unique_id);
    }
    // Live photos may have no still rendition; the companion is still evidence.
    (found || sizes.is_empty()).then_some(sizes.as_slice())
}

pub(super) fn video(value: &Value, expected_id: Option<&str>) -> bool {
    file(value).is_some_and(|id| expected_id.is_none_or(|expected| expected == id))
        && dimensions(value)
        && value["duration"]
            .as_u64()
            .is_some_and(|n| n <= u32::MAX.into())
}

pub(super) fn unique_id(source: &MediaSource) -> Option<&str> {
    match source {
        MediaSource::BotApi(file) => file.file_unique_id.as_deref(),
        _ => None,
    }
}

fn item_evidence(expected: &Media, item: &Value) -> Option<ItemEvidence> {
    let kind = item["type"].as_str()?;
    if ITEM_FIELDS.iter().any(|&field| {
        field != kind && !(kind == "live_photo" && field == "photo") && has_field(item, field)
    }) {
        return None;
    }
    match kind {
        "preview" => {
            let (_, _, video_duration) = preview(item)?;
            Some(ItemEvidence::Preview { video_duration })
        }
        "photo" if !photo(&item["photo"], unique_id(&expected.source))?.is_empty() => {
            Some(ItemEvidence::Full(MediaKind::Photo))
        }
        "video" if video(&item["video"], unique_id(&expected.source)) => {
            Some(ItemEvidence::Full(MediaKind::Video))
        }
        "live_photo" => {
            let live = &item["live_photo"];
            let companion_id = expected.live_photo_video.as_ref().and_then(unique_id);
            let still = super::received_media::live_photo_still(live, item.get("photo")).ok()?;
            (video(live, companion_id)
                && still.is_none_or(|value| photo(value, unique_id(&expected.source)).is_some()))
            .then_some(ItemEvidence::Full(MediaKind::LivePhoto))
        }
        _ => None,
    }
}

/// Return the same borrowed items that proved publication for receipt extraction.
/// Unknown extension fields and optional receipt data are not reserialized.
pub fn confirmed<'a>(paid: &Outgoing, message: &'a Value) -> Result<&'a [Value], TransportError> {
    let uncertain =
        || TransportError::Uncertain("paid-media send has no valid media acknowledgement".into());
    if CONFLICTING_MESSAGE_FIELDS
        .iter()
        .copied()
        .chain([
            "text",
            "entities",
            "rich_message",
            "widget",
            "photo",
            "video",
            "live_photo",
            "audio",
            "animation",
            "document",
            "video_note",
            "voice",
            "sticker",
            "story",
            "contact",
            "dice",
            "game",
            "poll",
            "venue",
            "location",
            "checklist",
        ])
        .any(|field| has_field(message, field))
        || message
            .get("has_media_spoiler")
            .filter(|v| !v.is_null())
            .is_some_and(|v| v.as_bool() != Some(false))
    {
        return Err(uncertain());
    }
    let body = &message["paid_media"];
    let items = body["paid_media"].as_array().ok_or_else(uncertain)?;
    paid.confirm_items(
        body["star_count"].as_u64().filter(|&stars| stars <= 25000),
        items,
        |_, expected, item| item_evidence(expected, item),
    )?;
    Ok(items)
}
