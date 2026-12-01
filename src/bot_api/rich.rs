//! Rich content mapping, including named multipart attachments and nested buttons.
use super::{Upload, render};
use crate::{
    model::{Media, MediaKind, MediaSource, Scope, Target},
    rich::*,
    transport::TransportError,
};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

type Result<T> = std::result::Result<T, TransportError>;

fn fields<const N: usize>(entries: [(&str, Value); N]) -> Map<String, Value> {
    let mut fields = Map::new();
    for (name, value) in entries {
        fields.insert(name.into(), value);
    }
    fields
}

fn object<const N: usize>(entries: [(&str, Value); N]) -> Value {
    Value::Object(fields(entries))
}

pub fn text(value: &RichText) -> Value {
    match value {
        RichText::Plain(value) => Value::from(value.as_str()),
        RichText::Concat(values) => Value::Array(values.iter().map(text).collect()),
        RichText::Styled { style, text: value } => {
            let kind = match style {
                Style::Bold => "bold",
                Style::Italic => "italic",
                Style::Underline => "underline",
                Style::Strike => "strikethrough",
                Style::Spoiler => "spoiler",
                Style::Code => "code",
                Style::Subscript => "subscript",
                Style::Superscript => "superscript",
                Style::Marked => "marked",
                Style::Mention => "mention",
                Style::Hashtag => "hashtag",
                Style::Cashtag => "cashtag",
                Style::BotCommand => "bot_command",
                Style::BankCard => "bank_card_number",
                Style::TonAddress => "ton_address",
            };
            object([("type", kind.into()), ("text", text(value))])
        }
        RichText::Date {
            text: value,
            unix_time,
            format,
        } => object([
            ("type", "date_time".into()),
            ("text", text(value)),
            ("unix_time", (*unix_time).into()),
            ("date_time_format", format.as_str().into()),
        ]),
        RichText::Mention { text: value, user } => object([
            ("type", "text_mention".into()),
            ("text", text(value)),
            ("user", object([("id", user.0.into())])),
        ]),
        RichText::Emoji {
            document_id,
            alternative,
        } => object([
            ("type", "custom_emoji".into()),
            ("custom_emoji_id", document_id.to_string().into()),
            ("alternative_text", alternative.as_str().into()),
        ]),
        RichText::Math(expression) => {
            json!({"type":"mathematical_expression","expression":expression})
        }
        RichText::Link {
            text: value,
            target,
        } => {
            let (kind, field, target) = match target {
                Link::Url(value) => ("url", "url", value),
                Link::Email(value) => ("email_address", "email_address", value),
                Link::Phone(value) => ("phone_number", "phone_number", value),
                Link::Anchor(value) => ("anchor_link", "anchor_name", value),
                Link::Reference(value) => ("reference_link", "reference_name", value),
            };
            object([
                ("type", kind.into()),
                ("text", text(value)),
                (field, target.as_str().into()),
            ])
        }
        RichText::Anchor(name) => json!({"type":"anchor","name":name}),
        RichText::Reference { name, text: value } => object([
            ("type", "reference".into()),
            ("name", name.as_str().into()),
            ("text", text(value)),
        ]),
        RichText::Button(value) => object([("type", "button".into()), ("button", button(value))]),
    }
}
fn align(value: Align) -> &'static str {
    match value {
        Align::Left => "left",
        Align::Center => "center",
        Align::Right => "right",
    }
}
fn caption(value: &Caption) -> Value {
    object([("text", text(&value.text)), ("credit", text(&value.credit))])
}
fn button(value: &Button) -> Value {
    let mut result = object([("text", text(&value.text))]);
    if let Some(style) = value.style {
        result["style"] = json!(style);
    }
    match &value.action {
        ButtonAction::Callback(value) => result["callback_data"] = json!(value),
        ButtonAction::Url(value) => result["url"] = json!(value),
        ButtonAction::WebApp(value) => result["web_app"] = json!({"url":value}),
        ButtonAction::CopyText(value) => result["copy_text"] = json!({"text":value}),
        ButtonAction::Disabled => result["disabled"] = json!({}),
        ButtonAction::SwitchInline {
            query,
            current_chat,
        } => {
            result[if *current_chat {
                "switch_inline_query_current_chat"
            } else {
                "switch_inline_query"
            }] = json!(query)
        }
        ButtonAction::ChooseInline {
            query,
            users,
            bots,
            groups,
            channels,
        } => {
            result["switch_inline_query_chosen_chat"] = json!({"query":query,"allow_user_chats":users,"allow_bot_chats":bots,"allow_group_chats":groups,"allow_channel_chats":channels})
        }
        ButtonAction::Login {
            url,
            forward_text,
            request_write_access,
        } => {
            result["login_url"] = json!({"url":url,"request_write_access":request_write_access});
            if let Some(value) = forward_text {
                result["login_url"]["forward_text"] = json!(value);
            }
        }
    }
    result
}
fn blocks(values: &[Block], media: &BTreeMap<&str, Value>) -> Vec<Value> {
    values.iter().map(|value| block(value, media)).collect()
}
fn block(value: &Block, media: &BTreeMap<&str, Value>) -> Value {
    match value {
        Block::Paragraph(value) => object([("type", "paragraph".into()), ("text", text(value))]),
        Block::Footer(value) => object([("type", "footer".into()), ("text", text(value))]),
        Block::Thinking(value) => object([("type", "thinking".into()), ("text", text(value))]),
        Block::Heading { size, text: value } => object([
            ("type", "heading".into()),
            ("size", (*size).into()),
            ("text", text(value)),
        ]),
        Block::Pre {
            text: value,
            language,
        } => object([
            ("type", "pre".into()),
            ("text", text(value)),
            ("language", language.as_str().into()),
        ]),
        Block::Divider => json!({"type":"divider"}),
        Block::Math(value) => json!({"type":"mathematical_expression","expression":value}),
        Block::Anchor(value) => json!({"type":"anchor","name":value}),
        Block::List(items) => object([
            ("type", "list".into()),
            (
                "items",
                Value::Array(
                    items
                        .iter()
                        .map(|item| {
                            let children = Value::Array(blocks(&item.blocks, media));
                            let mut value = fields([("blocks", children)]);
                            if let Some(checked) = item.checkbox {
                                value.insert("has_checkbox".into(), true.into());
                                value.insert("is_checked".into(), checked.into());
                            }
                            if let Some(number) = item.value {
                                value.insert("value".into(), number.into());
                            }
                            if let Some(style) = item.numbering {
                                value.insert("type".into(), style.as_str().into());
                            }
                            Value::Object(value)
                        })
                        .collect(),
                ),
            ),
        ]),
        Block::Quote {
            blocks: values,
            credit,
        } => object([
            ("type", "blockquote".into()),
            ("blocks", Value::Array(blocks(values, media))),
            ("credit", text(credit)),
        ]),
        Block::ExpandableQuote {
            blocks: values,
            credit,
        } => object([
            ("type", "expandable_blockquote".into()),
            ("blocks", Value::Array(blocks(values, media))),
            ("credit", text(credit)),
        ]),
        Block::PullQuote {
            text: value,
            credit,
        } => object([
            ("type", "pullquote".into()),
            ("text", text(value)),
            ("credit", text(credit)),
        ]),
        Block::Collage {
            blocks: values,
            caption: value,
        } => object([
            ("type", "collage".into()),
            ("blocks", Value::Array(blocks(values, media))),
            ("caption", caption(value)),
        ]),
        Block::Slideshow {
            blocks: values,
            caption: value,
        } => object([
            ("type", "slideshow".into()),
            ("blocks", Value::Array(blocks(values, media))),
            ("caption", caption(value)),
        ]),
        Block::Table {
            cells,
            caption,
            bordered,
            striped,
            compact,
        } => {
            let cells = cells
                .iter()
                .map(|row| {
                    Value::Array(
                        row.iter()
                            .map(|cell| {
                                let valign = match cell.vertical_align {
                                    VerticalAlign::Top => "top",
                                    VerticalAlign::Middle => "middle",
                                    VerticalAlign::Bottom => "bottom",
                                };
                                let mut value = fields([
                                    ("is_header", cell.header.into()),
                                    ("colspan", cell.colspan.into()),
                                    ("rowspan", cell.rowspan.into()),
                                    ("align", align(cell.align).into()),
                                    ("valign", valign.into()),
                                ]);
                                if let Some(content) = &cell.text {
                                    value.insert("text".into(), text(content));
                                }
                                Value::Object(value)
                            })
                            .collect(),
                    )
                })
                .collect();
            object([
                ("type", "table".into()),
                ("caption", text(caption)),
                ("is_bordered", (*bordered).into()),
                ("is_striped", (*striped).into()),
                ("is_compact", (*compact).into()),
                ("cells", Value::Array(cells)),
            ])
        }
        Block::Details {
            summary,
            blocks: values,
            open,
        } => object([
            ("type", "details".into()),
            ("summary", text(summary)),
            ("blocks", Value::Array(blocks(values, media))),
            ("is_open", (*open).into()),
        ]),
        Block::Map {
            latitude,
            longitude,
            zoom,
            width,
            height,
            caption: value,
        } => object([
            ("type", "map".into()),
            (
                "location",
                object([
                    ("latitude", (*latitude).into()),
                    ("longitude", (*longitude).into()),
                ]),
            ),
            ("zoom", (*zoom).into()),
            ("width", (*width).into()),
            ("height", (*height).into()),
            ("caption", caption(value)),
        ]),
        Block::Buttons {
            buttons,
            align: value,
        } => object([
            ("type", "buttons".into()),
            (
                "buttons",
                Value::Array(buttons.iter().map(button).collect()),
            ),
            ("align", align(*value).into()),
        ]),
        Block::Media { id, caption: value } => {
            let asset = &media[id.as_str()];
            let kind = asset["type"].as_str().expect("mapped media type");
            object([
                ("type", kind.into()),
                ("caption", caption(value)),
                (kind, asset.clone()),
            ])
        }
    }
}

/// A mapped `InputRichMessage` and the multipart files referenced by its value.
pub struct Input {
    pub value: Value,
    pub uploads: Vec<Upload>,
}

impl std::fmt::Debug for Input {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Input")
            .field("uploads", &self.uploads.len())
            .finish_non_exhaustive()
    }
}

/// Inline edits and draft previews permit reusable file IDs only. New uploads in
/// ordinary/ephemeral messages share the client's bounded multipart machinery.
pub fn input(scope: &Scope, rich: &RichMessage, ephemeral: bool, draft: bool) -> Result<Input> {
    rich.validate_context(scope, ephemeral, draft)
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    validate_media(scope, rich, draft, false)?;
    build(rich)
}

/// Check HTTP capability constraints after model validation, without mapping attachments.
pub(super) fn validate_media(
    scope: &Scope,
    rich: &RichMessage,
    draft: bool,
    callback_reply: bool,
) -> Result<()> {
    let reusable = draft || (!callback_reply && matches!(scope.target, Target::Inline { .. }));
    for asset in rich.media.values() {
        if reusable
            && asset
                .sources()
                .any(|source| !matches!(source, MediaSource::BotApi(_)))
        {
            return Err(TransportError::Unsupported(
                "rich drafts and inline edits require previously uploaded HTTP file IDs".into(),
            ));
        }
        asset
            .options
            .validate_bot(scope.bot)
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        render::validate_media(scope.bot, asset, false, false)?;
    }
    Ok(())
}

/// Map model- and HTTP-validated rich content.
pub(super) fn build(rich: &RichMessage) -> Result<Input> {
    let mut uploads = Vec::new();
    let media = rich.media.iter().enumerate().map(|(index, (id, asset))| {
        attachment(asset, index, &mut uploads).map(|value| (id.as_str(), value))
    });
    let mut result = fields([
        ("is_rtl", rich.right_to_left.into()),
        ("skip_entity_detection", rich.skip_entity_detection.into()),
    ]);
    match &rich.body {
        Body::Blocks(values) => {
            let media = media.collect::<Result<BTreeMap<_, _>>>()?;
            result.insert("blocks".into(), Value::Array(blocks(values, &media)));
        }
        Body::Html(source) | Body::Markdown(source) => {
            let format = if matches!(rich.body, Body::Html(_)) {
                "html"
            } else {
                "markdown"
            };
            result.insert(format.into(), source.as_str().into());
            if !rich.media.is_empty() {
                let media = media
                    .map(|attachment| {
                        attachment.map(|(id, value)| object([("id", id.into()), ("media", value)]))
                    })
                    .collect::<Result<Vec<_>>>()?;
                result.insert("media".into(), Value::Array(media));
            }
        }
    }
    Ok(Input {
        value: Value::Object(result),
        uploads,
    })
}

fn attachment(asset: &Media, index: usize, uploads: &mut Vec<Upload>) -> Result<Value> {
    let kind = match asset.kind {
        MediaKind::Photo => "photo",
        MediaKind::Video => "video",
        MediaKind::Animation => "animation",
        MediaKind::Audio => "audio",
        MediaKind::Voice => "voice_note",
        MediaKind::Document => "document",
        _ => unreachable!("validated"),
    };
    let prefix = format!("rich_{index}");
    let source = render::source(
        &asset.source,
        &prefix,
        asset.filename.as_deref(),
        Some(&asset.mime_type),
        uploads,
    )?;
    let mut value = fields([("type", kind.into()), ("media", source)]);
    render::media_fields(asset, &mut value);
    render::media_options(asset, &prefix, &mut value, uploads)?;
    Ok(Value::Object(value))
}

/// Walk the object blocks in a mapped `InputRichMessage` in depth-first preorder.
/// Raw HTML/Markdown without a `blocks` array returns `None`. Expandable
/// quotes and closed details expose their children just like open blocks.
pub fn walk_blocks(input: &Value) -> Option<impl Iterator<Item = &Value>> {
    enum Frame<'a> {
        Blocks(std::slice::Iter<'a, Value>),
        Items(std::slice::Iter<'a, Value>),
    }

    let mut current = Frame::Blocks(input.get("blocks")?.as_array()?.iter());
    let mut parents = Vec::new();
    Some(std::iter::from_fn(move || {
        loop {
            match &mut current {
                Frame::Blocks(blocks) => {
                    if let Some(block) = blocks.find(|value| value.is_object()) {
                        let child = match block.get("type").and_then(Value::as_str) {
                            Some(
                                "details"
                                | "blockquote"
                                | "expandable_blockquote"
                                | "collage"
                                | "slideshow",
                            ) => block
                                .get("blocks")
                                .and_then(Value::as_array)
                                .map(|children| Frame::Blocks(children.iter())),
                            Some("list") => block
                                .get("items")
                                .and_then(Value::as_array)
                                .map(|items| Frame::Items(items.iter())),
                            _ => None,
                        };
                        if let Some(child) = child {
                            parents.push(std::mem::replace(&mut current, child));
                        }
                        return Some(block);
                    }
                }
                Frame::Items(items) => {
                    if let Some(blocks) =
                        items.find_map(|item| item.get("blocks").and_then(Value::as_array))
                    {
                        parents.push(std::mem::replace(
                            &mut current,
                            Frame::Blocks(blocks.iter()),
                        ));
                        continue;
                    }
                }
            }
            current = parents.pop()?;
        }
    }))
}
