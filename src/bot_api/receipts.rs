//! Best-effort extraction after the renderer has verified the delivery target.
use crate::{
    model::*,
    paid_media::{self, Outgoing},
    poll::AttachmentSlot,
    receipt::*,
    rich::{Block, Body, RichMessage},
};
use serde_json::Value;

fn field(kind: MediaKind) -> &'static str {
    match kind {
        MediaKind::Photo => "photo",
        MediaKind::Video => "video",
        MediaKind::Animation => "animation",
        MediaKind::Audio => "audio",
        MediaKind::Voice => "voice",
        MediaKind::VideoNote => "video_note",
        MediaKind::Sticker => "sticker",
        MediaKind::Document => "document",
        MediaKind::LivePhoto => "live_photo",
    }
}
fn file(
    bot: BotId,
    kind: MediaKind,
    value: &Value,
    expected_id: Option<&str>,
) -> Option<ReusableMedia> {
    fn credentials<'a>(
        value: &'a Value,
        expected_id: Option<&str>,
    ) -> Option<(&'a str, Option<&'a str>)> {
        let file_id = value["file_id"].as_str()?;
        let file_unique_id = match value.get("file_unique_id") {
            None | Some(Value::Null) => None,
            Some(value) => Some(value.as_str().filter(|id| valid_bot_api_file_id(id))?),
        };
        // Telegram can rotate the resend credential without changing the file.
        (expected_id.is_none_or(|id| Some(id) == file_unique_id) && valid_bot_api_file_id(file_id))
            .then_some((file_id, file_unique_id))
    }

    if bot.0 <= 0 {
        return None;
    }
    let (file_id, file_unique_id) = if kind == MediaKind::Photo {
        value
            .as_array()?
            .iter()
            .filter_map(|v| Some((v, credentials(v, expected_id)?)))
            .max_by_key(|(v, _)| {
                v["width"]
                    .as_u64()
                    .unwrap_or(0)
                    .saturating_mul(v["height"].as_u64().unwrap_or(0))
            })?
            .1
    } else {
        credentials(value, expected_id)?
    };
    Some(ReusableMedia::BotApi(BotApiFile {
        bot,
        kind,
        file_id: file_id.into(),
        file_unique_id: file_unique_id.map(str::to_owned),
    }))
}
fn append_media(
    bot: BotId,
    expected: &Media,
    main_field: &str,
    value: &Value,
    attachment: impl Fn() -> Option<String>,
    receipts: &mut Vec<MediaReceipt>,
) {
    use super::paid_media::unique_id;
    let kind = expected.kind;
    if kind == MediaKind::Video {
        let cover_id = expected.options.cover.as_ref().and_then(unique_id);
        if let Some(media) = file(bot, MediaKind::Photo, &value["video"]["cover"], cover_id) {
            receipts.push(MediaReceipt {
                slot: MediaSlot {
                    attachment: attachment(),
                    video: false,
                    part: MediaPart::Cover,
                },
                media,
            });
        }
    }
    let main_id = unique_id(&expected.source);
    let companion_id = expected.live_photo_video.as_ref().and_then(unique_id);
    let mut push = |video, kind, value: &Value| {
        let expected_id = if video { companion_id } else { main_id };
        if let Some(media) = file(bot, kind, value, expected_id) {
            receipts.push(MediaReceipt {
                slot: MediaSlot {
                    part: MediaPart::Main,
                    attachment: attachment(),
                    video,
                },
                media,
            });
        }
    };
    if kind == MediaKind::LivePhoto {
        if let Some(live) = value.get("live_photo").filter(|live| live.is_object()) {
            // A conflicting alias cannot prove the still credential, but
            // does not change the independent companion-video evidence.
            if let Ok(Some(still)) =
                super::received_media::live_photo_still(live, value.get("photo"))
            {
                push(false, MediaKind::Photo, still);
            }
            push(true, MediaKind::Video, live);
        }
    } else {
        push(false, kind, &value[main_field]);
    }
}

pub(super) fn confirm_paid(
    bot: BotId,
    paid: &Outgoing,
    result: &Value,
) -> Result<Vec<MediaReceipt>, crate::transport::TransportError> {
    let items = super::paid_media::confirmed(paid, result)?;
    let mut receipts = Vec::new();
    for (index, (media, item)) in paid.media.iter().zip(items).enumerate() {
        // A preview confirms publication, not the presence of reusable media.
        if item["type"].as_str() != Some("preview") {
            append_media(
                bot,
                media,
                field(media.kind),
                item,
                || Some(paid_media::slot(index)),
                &mut receipts,
            );
        }
    }
    Ok(receipts)
}

pub(super) fn extract(scope: &Scope, message: &Message, result: &Value) -> Vec<MediaReceipt> {
    let mut receipts = Vec::new();
    match &message.content {
        Content::Media { media, .. } => {
            append_media(
                scope.bot,
                media,
                field(media.kind),
                result,
                || None,
                &mut receipts,
            );
        }
        Content::Poll(expected) => {
            let poll = &result["poll"];
            let mut choice_media = None;
            for (slot, attachment) in expected.attachments() {
                let Some(media) = attachment.media() else {
                    continue;
                };
                let value = match slot {
                    AttachmentSlot::Description => &poll["media"],
                    AttachmentSlot::Explanation => &poll["explanation_media"],
                    AttachmentSlot::Choice(index) => {
                        let matched = choice_media.get_or_insert_with(|| {
                            expected.match_choice_media(
                                poll["options"].as_array().into_iter().flatten().filter_map(
                                    |row| Some((row.get("text")?.as_str()?, row.get("media"))),
                                ),
                            )
                        });
                        let Some(value) = matched.get(index).copied().flatten() else {
                            continue;
                        };
                        value
                    }
                };
                append_media(
                    scope.bot,
                    media,
                    field(media.kind),
                    value,
                    || Some(slot.to_string()),
                    &mut receipts,
                );
            }
        }
        Content::Rich(rich) => {
            if let Body::Blocks(blocks) = &rich.body
                && !rich_blocks(
                    scope.bot,
                    rich,
                    blocks,
                    &result["rich_message"]["blocks"],
                    &mut receipts,
                )
            {
                receipts.clear(); // Never guess attachment identity after a structural change.
            } else {
                retain_unambiguous_slots(&mut receipts);
            }
        }
        _ => {}
    }
    receipts
}

fn retain_unambiguous_slots(receipts: &mut Vec<MediaReceipt>) {
    if receipts.len() < 2 {
        return;
    }
    // A named attachment can occur in multiple blocks. Keep the first
    // credential unless another occurrence identifies a different file.
    let mut keep = vec![false; receipts.len()];
    let mut first = std::collections::BTreeMap::new();
    for (index, receipt) in receipts.iter().enumerate() {
        use std::collections::btree_map::Entry;
        match first.entry(&receipt.slot) {
            Entry::Vacant(entry) => {
                entry.insert(index);
                keep[index] = true;
            }
            Entry::Occupied(entry) => {
                let first = *entry.get();
                let previous = &receipts[first].media;
                let same_identity = match (previous, &receipt.media) {
                    (ReusableMedia::BotApi(a), ReusableMedia::BotApi(b)) => {
                        a.bot == b.bot
                            && a.kind == b.kind
                            && a.file_unique_id.is_some()
                            && a.file_unique_id == b.file_unique_id
                    }
                    _ => false,
                };
                if previous != &receipt.media && !same_identity {
                    keep[first] = false;
                }
            }
        }
    }
    let mut keep = keep.into_iter();
    receipts.retain(|_| keep.next().unwrap());
}

fn rich_blocks(
    bot: BotId,
    rich: &RichMessage,
    blocks: &[Block],
    output: &Value,
    receipts: &mut Vec<MediaReceipt>,
) -> bool {
    let Some(values) = output.as_array() else {
        return false;
    };
    if blocks.len() != values.len() {
        return false;
    }
    for (block, value) in blocks.iter().zip(values) {
        let expected = match block {
            Block::Paragraph(_) => "paragraph",
            Block::Heading { .. } => "heading",
            Block::Pre { .. } => "pre",
            Block::Footer(_) => "footer",
            Block::Divider => "divider",
            Block::Math(_) => "mathematical_expression",
            Block::Anchor(_) => "anchor",
            Block::Thinking(_) => "thinking",
            Block::ExpandableQuote { .. } => "expandable_blockquote",
            Block::PullQuote { .. } => "pullquote",
            Block::Table { .. } => "table",
            Block::Map { .. } => "map",
            Block::Buttons { .. } => "buttons",
            Block::List(_) => "list",
            Block::Quote { .. } => "blockquote",
            Block::Collage { .. } => "collage",
            Block::Slideshow { .. } => "slideshow",
            Block::Details { .. } => "details",
            Block::Media { id, .. } => {
                let Some(media) = rich.media.get(id) else {
                    return false;
                };
                let main_field = if media.kind == MediaKind::Voice {
                    "voice_note"
                } else {
                    field(media.kind)
                };
                if value["type"].as_str() != Some(main_field) {
                    return false;
                }
                append_media(bot, media, main_field, value, || Some(id.clone()), receipts);
                continue;
            }
        };
        if value["type"].as_str() != Some(expected) {
            return false;
        }
        match block {
            Block::List(items) => {
                let Some(values) = value["items"].as_array() else {
                    return false;
                };
                if items.len() != values.len() {
                    return false;
                }
                for (item, value) in items.iter().zip(values) {
                    if !rich_blocks(bot, rich, &item.blocks, &value["blocks"], receipts) {
                        return false;
                    }
                }
            }
            Block::Quote { blocks, .. }
            | Block::ExpandableQuote { blocks, .. }
            | Block::Details { blocks, .. }
            | Block::Collage { blocks, .. }
            | Block::Slideshow { blocks, .. }
                if !rich_blocks(bot, rich, blocks, &value["blocks"], receipts) =>
            {
                return false;
            }
            _ => {}
        }
    }
    true
}
