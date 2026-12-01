use super::{UpdateError, invalid, markup};
use crate::{
    bot_api::WireText,
    event::{RawFormat, RawUpdate},
    model::{BotId, UserId},
    receipt::Protocol,
    received_media::Number,
    rich::{Style, received::*},
};
use bytes::Bytes;
use serde::{
    Deserializer,
    de::{self, DeserializeOwned},
};
use serde_json::{Value, value::RawValue};
use std::collections::BTreeMap;
type Result<T> = std::result::Result<T, UpdateError>;
type Object<'a> = BTreeMap<String, &'a RawValue>;
fn error() -> UpdateError {
    invalid("invalid received rich content")
}
fn object(v: &RawValue) -> Result<Object<'_>> {
    serde_json::from_str(v.get()).map_err(|_| error())
}
fn present<'a>(v: &Object<'a>, key: &str) -> Option<&'a RawValue> {
    v.get(key).copied().filter(|v| v.get() != "null")
}
fn field<'a>(v: &Object<'a>, key: &str) -> Result<&'a RawValue> {
    present(v, key).ok_or_else(error)
}
fn optional<T: DeserializeOwned>(v: &Object<'_>, key: &str) -> Result<Option<T>> {
    present(v, key)
        .map(|v| serde_json::from_str(v.get()).map_err(|_| error()))
        .transpose()
}
fn required<T: DeserializeOwned>(v: &Object<'_>, key: &str) -> Result<T> {
    optional(v, key)?.ok_or_else(error)
}
fn kind<'a>(v: &Object<'a>) -> Result<WireText<'a>> {
    serde_json::from_str(field(v, "type")?.get()).map_err(|_| error())
}

fn array<'a, T>(v: &'a RawValue, project: impl FnMut(&'a RawValue) -> Result<T>) -> Result<Vec<T>> {
    struct Array<'a, F> {
        project: F,
        projection_error: &'a mut Option<UpdateError>,
    }
    impl<'de, T, F: FnMut(&'de RawValue) -> Result<T>> de::Visitor<'de> for Array<'_, F> {
        type Value = Vec<T>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a bounded rich content array")
        }

        fn visit_seq<A: de::SeqAccess<'de>>(
            mut self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut values = Vec::new();
            // Project each row directly into the result. Do not stage a
            // second array of raw slices or decode later siblings on error.
            while values.len() < MAX_NODES {
                let Some(raw) = seq.next_element()? else {
                    return Ok(values);
                };
                match (self.project)(raw) {
                    Ok(value) => values.push(value),
                    Err(error) => {
                        *self.projection_error = Some(error);
                        return Err(de::Error::custom("invalid rich content array item"));
                    }
                }
            }
            let _ = seq.next_element_seed(crate::codec::RejectExtra(None))?;
            Ok(values)
        }
    }

    let mut de = serde_json::Deserializer::from_str(v.get());
    let mut projection_error = None;
    let items = de
        .deserialize_seq(Array {
            project,
            projection_error: &mut projection_error,
        })
        .map_err(|_| projection_error.unwrap_or_else(error))?;
    de.end().map_err(|_| error())?;
    Ok(items)
}

pub(super) fn received(
    bot: BotId,
    source: &RawValue,
    protected: Option<bool>,
) -> Result<Box<Received>> {
    if source.get().len() > MAX_BYTES {
        return Err(error());
    }
    let raw = RawUpdate {
        format: RawFormat::BotApi,
        bytes: Bytes::copy_from_slice(source.get().as_bytes()),
    };
    // Project from the retained evidence so opaque children can share its bytes.
    let v: Object<'_> = serde_json::from_slice(&raw.bytes).map_err(|_| error())?;
    let mut map = Mapper {
        bot,
        protected,
        source: &raw.bytes,
        budget: Budget::default(),
        attachments: Vec::new(),
    };
    let blocks = map.blocks(field(&v, "blocks")?, 1)?;
    let result = Received {
        bot,
        protocol: Protocol::BotApi,
        right_to_left: optional(&v, "is_rtl")?,
        partial: None,
        protected,
        origin: None,
        blocks,
        attachments: map.attachments,
        raw,
    };
    result.validate().map_err(|_| error())?;
    Ok(Box::new(result))
}
struct Mapper<'a> {
    bot: BotId,
    protected: Option<bool>,
    source: &'a Bytes,
    budget: Budget,
    attachments: Vec<Attachment>,
}
impl Mapper<'_> {
    fn node(&mut self, d: usize) -> Result<()> {
        self.budget.node(d).map_err(|_| error())
    }
    fn fragment(&self, v: &RawValue) -> Result<RawUpdate> {
        let bytes = v.get().as_bytes();
        if bytes.len() > MAX_VALUE_BYTES {
            return Err(error());
        }
        Ok(RawUpdate {
            format: RawFormat::BotApi,
            bytes: self.source.slice_ref(bytes),
        })
    }

    fn unknown(&mut self, v: &RawValue) -> Result<RawUpdate> {
        let raw = self.fragment(v)?;
        self.budget.bytes(&raw.bytes).map_err(|_| error())?;
        Ok(raw)
    }

    fn text(&mut self, source: &RawValue, d: usize) -> Result<Text> {
        self.node(d)?;
        if source.get().starts_with('"') {
            return Ok(Text::Plain(
                serde_json::from_str(source.get()).map_err(|_| error())?,
            ));
        }
        if source.get().starts_with('[') {
            return Ok(Text::Concat(array(source, |v| self.text(v, d + 1))?));
        }
        let v = object(source)?;
        let WireText(kind) = kind(&v)?;
        Ok(match kind.as_ref() {
            "bold" => Text::Styled {
                style: Style::Bold,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
            },
            "italic" => Text::Styled {
                style: Style::Italic,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
            },
            "underline" => Text::Styled {
                style: Style::Underline,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
            },
            "strikethrough" => Text::Styled {
                style: Style::Strike,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
            },
            "spoiler" => Text::Styled {
                style: Style::Spoiler,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
            },
            "subscript" => Text::Styled {
                style: Style::Subscript,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
            },
            "superscript" => Text::Styled {
                style: Style::Superscript,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
            },
            "marked" => Text::Styled {
                style: Style::Marked,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
            },
            "code" => Text::Styled {
                style: Style::Code,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
            },
            "mention" => Text::Classified {
                kind: Classification::Mention,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                target: Some(required(&v, "username")?),
            },
            "hashtag" => Text::Classified {
                kind: Classification::Hashtag,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                target: Some(required(&v, "hashtag")?),
            },
            "cashtag" => Text::Classified {
                kind: Classification::Cashtag,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                target: Some(required(&v, "cashtag")?),
            },
            "bot_command" => Text::Classified {
                kind: Classification::BotCommand,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                target: Some(required(&v, "bot_command")?),
            },
            "bank_card_number" => Text::Classified {
                kind: Classification::BankCard,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                target: Some(required(&v, "bank_card_number")?),
            },
            "ton_address" => Text::Classified {
                kind: Classification::TonAddress,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                target: Some(required(&v, "address")?),
            },
            "url" => Text::Link {
                kind: LinkKind::Url,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                target: required(&v, "url")?,
                webpage: None,
            },
            "email_address" => Text::Link {
                kind: LinkKind::Email,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                target: required(&v, "email_address")?,
                webpage: None,
            },
            "phone_number" => Text::Link {
                kind: LinkKind::Phone,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                target: required(&v, "phone_number")?,
                webpage: None,
            },
            "anchor_link" => Text::Link {
                kind: LinkKind::Anchor,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                target: required(&v, "anchor_name")?,
                webpage: None,
            },
            "reference_link" => Text::Link {
                kind: LinkKind::Reference,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                target: required(&v, "reference_name")?,
                webpage: None,
            },
            "date_time" => Text::Date {
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                unix_time: required(&v, "unix_time")?,
                format: required(&v, "date_time_format")?,
            },
            "text_mention" => Text::Mention {
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
                user: UserId(required(&object(field(&v, "user")?)?, "id")?),
            },
            "custom_emoji" => Text::Emoji {
                id: required(&v, "custom_emoji_id")?,
                alternative: required(&v, "alternative_text")?,
            },
            "mathematical_expression" => Text::Math(required(&v, "expression")?),
            "anchor" => Text::Anchor {
                name: required(&v, "name")?,
                text: None,
            },
            "reference" => Text::Reference {
                name: required(&v, "name")?,
                text: Box::new(self.text(field(&v, "text")?, d + 1)?),
            },
            "button" => Text::Button(Box::new(self.button(field(&v, "button")?, d + 1)?)),
            _ => Text::Unknown(self.unknown(source)?),
        })
    }
    fn optional_text(&mut self, v: &Object<'_>, key: &str, d: usize) -> Result<Option<Text>> {
        present(v, key).map(|v| self.text(v, d)).transpose()
    }
    fn caption(&mut self, v: &Object<'_>, d: usize) -> Result<Option<Caption>> {
        present(v, "caption")
            .map(|v| {
                self.node(d)?;
                let v = object(v)?;
                Ok(Caption {
                    text: self.text(field(&v, "text")?, d + 1)?,
                    credit: self.optional_text(&v, "credit", d + 1)?,
                })
            })
            .transpose()
    }
    fn button(&mut self, source: &RawValue, d: usize) -> Result<Button> {
        self.node(d)?;
        let v = object(source)?;
        let action_field = markup::action_field(
            |key| present(&v, key),
            || {
                v.iter()
                    .any(|(key, value)| markup::is_action_field(key) && value.get() != "null")
            },
        )?;
        let action = match action_field {
            Some((key, value)) => {
                let value = serde_json::from_str(value.get()).map_err(|_| error())?;
                markup::action(key, &value)?
            }
            None => {
                let raw = self.fragment(source)?;
                // Check compact size too, without re-parsing labels of known actions.
                let value = serde_json::from_str(source.get()).map_err(|_| error())?;
                markup::normalized_size(&value, crate::keyboard::received::MAX_VALUE_BYTES)?;
                crate::keyboard::received::Action::Unknown(raw)
            }
        };
        self.budget
            .inline_action(&action, Protocol::BotApi, &RawFormat::BotApi)
            .map_err(|_| error())?;
        Ok(Button {
            text: self.text(field(&v, "text")?, d + 1)?,
            style: optional::<String>(&v, "style")?.map(ButtonStyle::BotApi),
            action,
        })
    }
    fn blocks(&mut self, v: &RawValue, d: usize) -> Result<Vec<Block>> {
        array(v, |v| self.block(v, d))
    }
    fn block(&mut self, source: &RawValue, d: usize) -> Result<Block> {
        self.node(d)?;
        let v = object(source)?;
        let WireText(kind) = kind(&v)?;
        Ok(match kind.as_ref() {
            "paragraph" => Block::Paragraph(self.text(field(&v, "text")?, d + 1)?),
            "heading" => Block::Heading {
                size: required(&v, "size")?,
                text: self.text(field(&v, "text")?, d + 1)?,
            },
            "pre" => Block::Pre {
                text: self.text(field(&v, "text")?, d + 1)?,
                language: optional(&v, "language")?,
            },
            "footer" => Block::Footer(self.text(field(&v, "text")?, d + 1)?),
            "thinking" => Block::Thinking(self.text(field(&v, "text")?, d + 1)?),
            "divider" => Block::Divider,
            "mathematical_expression" => Block::Math(required(&v, "expression")?),
            "anchor" => Block::Anchor(required(&v, "name")?),
            "list" => Block::List {
                items: array(field(&v, "items")?, |i| {
                    self.node(d + 1)?;
                    let i = object(i)?;
                    Ok(ListItem {
                        label: Some(required(&i, "label")?),
                        blocks: self.blocks(field(&i, "blocks")?, d + 2)?,
                        checkbox: optional(&i, "has_checkbox")?,
                        checked: optional(&i, "is_checked")?,
                        value: optional(&i, "value")?,
                        numbering: optional(&i, "type")?,
                    })
                })?,
                ordered: None,
            },
            "blockquote" => Block::Quote {
                blocks: self.blocks(field(&v, "blocks")?, d + 1)?,
                credit: self.optional_text(&v, "credit", d + 1)?,
            },
            "expandable_blockquote" => Block::ExpandableQuote {
                blocks: self.blocks(field(&v, "blocks")?, d + 1)?,
                credit: self.optional_text(&v, "credit", d + 1)?,
            },
            "pullquote" => Block::TextQuote {
                kind: QuoteKind::Pull,
                text: self.text(field(&v, "text")?, d + 1)?,
                credit: self.optional_text(&v, "credit", d + 1)?,
                collapsed: None,
            },
            "collage" => Block::Collage {
                blocks: self.blocks(field(&v, "blocks")?, d + 1)?,
                caption: self.caption(&v, d + 1)?,
            },
            "slideshow" => Block::Slideshow {
                blocks: self.blocks(field(&v, "blocks")?, d + 1)?,
                caption: self.caption(&v, d + 1)?,
            },
            "details" => Block::Details {
                title: self.text(field(&v, "summary")?, d + 1)?,
                blocks: self.blocks(field(&v, "blocks")?, d + 1)?,
                open: optional(&v, "is_open")?,
            },
            "table" => Block::Table {
                rows: array(field(&v, "cells")?, |r| {
                    self.node(d + 1)?;
                    array(r, |c| {
                        self.node(d + 2)?;
                        let c = object(c)?;
                        Ok(Cell {
                            text: self.optional_text(&c, "text", d + 3)?,
                            header: optional(&c, "is_header")?,
                            colspan: optional(&c, "colspan")?,
                            rowspan: optional(&c, "rowspan")?,
                            alignment: CellAlignment::BotApi {
                                horizontal: required(&c, "align")?,
                                vertical: required(&c, "valign")?,
                            },
                        })
                    })
                })?,
                caption: self.optional_text(&v, "caption", d + 1)?,
                bordered: optional(&v, "is_bordered")?,
                striped: optional(&v, "is_striped")?,
                compact: optional(&v, "is_compact")?,
            },
            "map" => {
                let location = object(field(&v, "location")?)?;
                Block::Map {
                    latitude: Number::new(required(&location, "latitude")?).map_err(|_| error())?,
                    longitude: Number::new(required(&location, "longitude")?)
                        .map_err(|_| error())?,
                    zoom: required(&v, "zoom")?,
                    width: required(&v, "width")?,
                    height: required(&v, "height")?,
                    caption: self.caption(&v, d + 1)?,
                }
            }
            "buttons" => Block::Buttons {
                buttons: array(field(&v, "buttons")?, |b| self.button(b, d + 1))?,
                alignment: Alignment::BotApi(optional(&v, "align")?),
            },
            "photo" => self.media(&v, MediaKind::Photo, "photo", d)?,
            "video" => self.media(&v, MediaKind::Video, "video", d)?,
            "animation" => self.media(&v, MediaKind::Animation, "animation", d)?,
            "audio" => self.media(&v, MediaKind::Audio, "audio", d)?,
            "document" => self.media(&v, MediaKind::Document, "document", d)?,
            "voice_note" => self.media(&v, MediaKind::Voice, "voice_note", d)?,
            _ => Block::Unknown(self.unknown(source)?),
        })
    }
    fn media(
        &mut self,
        v: &Object<'_>,
        kind: MediaKind,
        field_name: &'static str,
        d: usize,
    ) -> Result<Block> {
        if self.attachments.len() >= MAX_ATTACHMENTS {
            return Err(error());
        }
        let evidence_name = if kind == MediaKind::Voice {
            "voice"
        } else {
            field_name
        };
        let media: Value =
            serde_json::from_str(field(v, field_name)?.get()).map_err(|_| error())?;
        let mut received = crate::bot_api::received_media::project_selected(
            self.bot,
            kind.file_kind(),
            (evidence_name, &media),
            None,
        )
        .map_err(|_| error())?;
        let spoiler = optional(v, "has_spoiler")?;
        received.spoiler = spoiler;
        received.protected = self.protected;
        let attachment = AttachmentId::Http(self.attachments.len() as u32);
        self.attachments.push(Attachment {
            id: attachment.clone(),
            media: Box::new(received),
        });
        Ok(Block::Media {
            kind,
            attachment,
            caption: self.caption(v, d + 1)?,
            spoiler,
            autoplay: None,
            looping: None,
            url: None,
            webpage: None,
        })
    }
}
