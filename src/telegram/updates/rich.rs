use crate::{
    event::{RawFormat, RawUpdate},
    model::{BotId, MessageId, Peer, UserId},
    receipt::Protocol,
    received_media::Number,
    rich::{Style, received::*},
};
use grammers_client::tl;
type Result<T> = std::result::Result<T, ()>;
fn raw(v: &impl tl::Serializable, limit: usize) -> Result<RawUpdate> {
    Ok(RawUpdate {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes: crate::telegram::io::encoded(v, limit).map_err(|_| ())?,
    })
}
pub(super) fn received(
    bot: BotId,
    value: &tl::enums::RichMessage,
    origin: Option<(Peer, MessageId)>,
    protected: Option<bool>,
) -> Result<Box<Received>> {
    let tl::enums::RichMessage::Message(v) = value;
    let attachment_count = v.photos.len().saturating_add(v.documents.len());
    if attachment_count > MAX_ATTACHMENTS {
        return Err(());
    }
    let mut map = Mapper {
        budget: Budget::default(),
    };
    let blocks = map.blocks(&v.blocks, 1)?;
    let raw = raw(value, MAX_BYTES)?;
    let mut attachments = Vec::with_capacity(attachment_count);
    for p in &v.photos {
        let id = match p {
            tl::enums::Photo::Photo(p) => p.id,
            tl::enums::Photo::Empty(p) => p.id,
        };
        attachments.push(Attachment {
            id: AttachmentId::Photo(id),
            media: Box::new(
                crate::telegram::received_media::rich_photo(bot, p, origin, protected)
                    .map_err(|_| ())?,
            ),
        });
    }
    for p in &v.documents {
        let id = match p {
            tl::enums::Document::Document(p) => p.id,
            tl::enums::Document::Empty(p) => p.id,
        };
        attachments.push(Attachment {
            id: AttachmentId::Document(id),
            media: Box::new(
                crate::telegram::received_media::rich_document(bot, p, origin, protected)
                    .map_err(|_| ())?,
            ),
        });
    }
    let result = Received {
        bot,
        protocol: Protocol::Native,
        right_to_left: Some(v.rtl),
        partial: Some(v.part),
        protected,
        origin,
        blocks,
        attachments,
        raw,
    };
    result.validate().map_err(|_| ())?;
    Ok(Box::new(result))
}
struct Mapper {
    budget: Budget,
}
impl Mapper {
    fn node(&mut self, d: usize) -> Result<()> {
        self.budget.node(d).map_err(|_| ())
    }
    fn string(&mut self, value: &str) -> Result<String> {
        self.budget.bytes(value.as_bytes()).map_err(|_| ())?;
        Ok(value.to_owned())
    }
    fn optional_string(&mut self, value: &Option<String>) -> Result<Option<String>> {
        value.as_deref().map(|v| self.string(v)).transpose()
    }
    fn unknown(&mut self, value: &impl tl::Serializable) -> Result<RawUpdate> {
        let raw = raw(value, MAX_VALUE_BYTES)?;
        self.budget.bytes(&raw.bytes).map_err(|_| ())?;
        Ok(raw)
    }
    fn text(&mut self, value: &tl::enums::RichText, d: usize) -> Result<Text> {
        self.node(d)?;
        use tl::enums::RichText as T;
        Ok(match value {
            T::TextEmpty => Text::Empty,
            T::TextPlain(v) => Text::Plain(self.string(&v.text)?),
            T::TextConcat(v) => Text::Concat(
                v.texts
                    .iter()
                    .map(|v| self.text(v, d + 1))
                    .collect::<Result<_>>()?,
            ),
            T::TextBold(v) => Text::Styled {
                style: Style::Bold,
                text: Box::new(self.text(&v.text, d + 1)?),
            },
            T::TextItalic(v) => Text::Styled {
                style: Style::Italic,
                text: Box::new(self.text(&v.text, d + 1)?),
            },
            T::TextUnderline(v) => Text::Styled {
                style: Style::Underline,
                text: Box::new(self.text(&v.text, d + 1)?),
            },
            T::TextStrike(v) => Text::Styled {
                style: Style::Strike,
                text: Box::new(self.text(&v.text, d + 1)?),
            },
            T::TextFixed(v) => Text::Styled {
                style: Style::Code,
                text: Box::new(self.text(&v.text, d + 1)?),
            },
            T::TextSubscript(v) => Text::Styled {
                style: Style::Subscript,
                text: Box::new(self.text(&v.text, d + 1)?),
            },
            T::TextSuperscript(v) => Text::Styled {
                style: Style::Superscript,
                text: Box::new(self.text(&v.text, d + 1)?),
            },
            T::TextMarked(v) => Text::Styled {
                style: Style::Marked,
                text: Box::new(self.text(&v.text, d + 1)?),
            },
            T::TextSpoiler(v) => Text::Styled {
                style: Style::Spoiler,
                text: Box::new(self.text(&v.text, d + 1)?),
            },
            T::TextMention(v) => Text::Classified {
                kind: Classification::Mention,
                text: Box::new(self.text(&v.text, d + 1)?),
                target: None,
            },
            T::TextHashtag(v) => Text::Classified {
                kind: Classification::Hashtag,
                text: Box::new(self.text(&v.text, d + 1)?),
                target: None,
            },
            T::TextCashtag(v) => Text::Classified {
                kind: Classification::Cashtag,
                text: Box::new(self.text(&v.text, d + 1)?),
                target: None,
            },
            T::TextBotCommand(v) => Text::Classified {
                kind: Classification::BotCommand,
                text: Box::new(self.text(&v.text, d + 1)?),
                target: None,
            },
            T::TextBankCard(v) => Text::Classified {
                kind: Classification::BankCard,
                text: Box::new(self.text(&v.text, d + 1)?),
                target: None,
            },
            T::TextTonAddress(v) => Text::Classified {
                kind: Classification::TonAddress,
                text: Box::new(self.text(&v.text, d + 1)?),
                target: None,
            },
            T::TextAutoUrl(v) => Text::Classified {
                kind: Classification::Url,
                text: Box::new(self.text(&v.text, d + 1)?),
                target: None,
            },
            T::TextAutoEmail(v) => Text::Classified {
                kind: Classification::Email,
                text: Box::new(self.text(&v.text, d + 1)?),
                target: None,
            },
            T::TextAutoPhone(v) => Text::Classified {
                kind: Classification::Phone,
                text: Box::new(self.text(&v.text, d + 1)?),
                target: None,
            },
            T::TextUrl(v) => Text::Link {
                kind: LinkKind::Url,
                text: Box::new(self.text(&v.text, d + 1)?),
                target: self.string(&v.url)?,
                webpage: Some(v.webpage_id),
            },
            T::TextEmail(v) => Text::Link {
                kind: LinkKind::Email,
                text: Box::new(self.text(&v.text, d + 1)?),
                target: self.string(&v.email)?,
                webpage: None,
            },
            T::TextPhone(v) => Text::Link {
                kind: LinkKind::Phone,
                text: Box::new(self.text(&v.text, d + 1)?),
                target: self.string(&v.phone)?,
                webpage: None,
            },
            T::TextMentionName(v) => Text::Mention {
                text: Box::new(self.text(&v.text, d + 1)?),
                user: UserId(v.user_id),
            },
            T::TextImage(v) => Text::Image {
                document: v.document_id,
                width: v.w,
                height: v.h,
            },
            T::TextCustomEmoji(v) => {
                let id = v.document_id.to_string();
                self.budget.bytes(id.as_bytes()).map_err(|_| ())?;
                Text::Emoji {
                    id,
                    alternative: self.string(&v.alt)?,
                }
            }
            T::TextAnchor(v) => Text::Anchor {
                name: self.string(&v.name)?,
                text: Some(Box::new(self.text(&v.text, d + 1)?)),
            },
            T::TextMath(v) => Text::Math(self.string(&v.source)?),
            T::TextDiff(v) => Text::Diff {
                text: Box::new(self.text(&v.text, d + 1)?),
                old_text: Box::new(self.text(&v.old_text, d + 1)?),
            },
            T::TextDate(v) => {
                let mut format = String::new();
                for (flag, c) in [
                    (v.relative, 'r'),
                    (v.day_of_week, 'w'),
                    (v.short_date, 'd'),
                    (v.long_date, 'D'),
                    (v.short_time, 't'),
                    (v.long_time, 'T'),
                ] {
                    if flag {
                        format.push(c);
                    }
                }
                Text::Date {
                    text: Box::new(self.text(&v.text, d + 1)?),
                    unix_time: i64::from(v.date),
                    format: self.string(&format)?,
                }
            }
            T::TextButton(v) => Text::Button(Box::new(self.button(
                &v.text,
                &v.r#type,
                &v.style,
                d + 1,
            )?)),
        })
    }
    fn button(
        &mut self,
        text: &tl::enums::RichText,
        action: &tl::enums::InlineButtonType,
        style: &Option<tl::enums::RichButtonStyle>,
        d: usize,
    ) -> Result<Button> {
        self.node(d)?;
        let action = super::markup::inline(action)?;
        self.budget
            .inline_action(
                &action,
                Protocol::Native,
                &RawFormat::Mtproto {
                    layer: tl::LAYER as u32,
                },
            )
            .map_err(|_| ())?;
        Ok(Button {
            text: self.text(text, d + 1)?,
            action,
            style: style.as_ref().map(|v| {
                let tl::enums::RichButtonStyle::Style(v) = v;
                ButtonStyle::Native {
                    primary: v.bg_primary,
                    danger: v.bg_danger,
                    success: v.bg_success,
                    link: v.link,
                }
            }),
        })
    }
    fn caption(&mut self, v: &tl::enums::PageCaption, d: usize) -> Result<Option<Caption>> {
        self.node(d)?;
        let tl::enums::PageCaption::Caption(v) = v;
        Ok(Some(Caption {
            text: self.text(&v.text, d + 1)?,
            credit: Some(self.text(&v.credit, d + 1)?),
        }))
    }
    fn blocks(&mut self, blocks: &[tl::enums::PageBlock], d: usize) -> Result<Vec<Block>> {
        if blocks.len() > MAX_NODES {
            return Err(());
        }
        blocks.iter().map(|v| self.block(v, d)).collect()
    }
    fn block(&mut self, value: &tl::enums::PageBlock, d: usize) -> Result<Block> {
        self.node(d)?;
        use tl::enums::PageBlock as B;
        Ok(match value {
            B::Paragraph(v) => Block::Paragraph(self.text(&v.text, d + 1)?),
            B::Footer(v) => Block::Footer(self.text(&v.text, d + 1)?),
            B::Thinking(v) => Block::Thinking(self.text(&v.text, d + 1)?),
            B::Preformatted(v) => Block::Pre {
                text: self.text(&v.text, d + 1)?,
                language: Some(self.string(&v.language)?),
            },
            B::Heading1(v) => Block::Heading {
                size: 1,
                text: self.text(&v.text, d + 1)?,
            },
            B::Heading2(v) => Block::Heading {
                size: 2,
                text: self.text(&v.text, d + 1)?,
            },
            B::Heading3(v) => Block::Heading {
                size: 3,
                text: self.text(&v.text, d + 1)?,
            },
            B::Heading4(v) => Block::Heading {
                size: 4,
                text: self.text(&v.text, d + 1)?,
            },
            B::Heading5(v) => Block::Heading {
                size: 5,
                text: self.text(&v.text, d + 1)?,
            },
            B::Heading6(v) => Block::Heading {
                size: 6,
                text: self.text(&v.text, d + 1)?,
            },
            B::Divider => Block::Divider,
            B::Math(v) => Block::Math(self.string(&v.source)?),
            B::Anchor(v) => Block::Anchor(self.string(&v.name)?),
            B::List(v) => Block::List {
                items: v
                    .items
                    .iter()
                    .map(|v| self.item(v, d + 1))
                    .collect::<Result<_>>()?,
                ordered: None,
            },
            B::OrderedList(v) => Block::List {
                items: v
                    .items
                    .iter()
                    .map(|v| self.ordered_item(v, d + 1))
                    .collect::<Result<_>>()?,
                ordered: Some(OrderedList {
                    reversed: v.reversed,
                    start: v.start,
                    numbering: self.optional_string(&v.r#type)?,
                }),
            },
            B::BlockquoteBlocks(v) => Block::Quote {
                blocks: self.blocks(&v.blocks, d + 1)?,
                credit: Some(self.text(&v.caption, d + 1)?),
            },
            B::Blockquote(v) => Block::TextQuote {
                kind: QuoteKind::NativeBlock,
                text: self.text(&v.text, d + 1)?,
                credit: Some(self.text(&v.caption, d + 1)?),
                collapsed: Some(v.collapsed),
            },
            B::Pullquote(v) => Block::TextQuote {
                kind: QuoteKind::Pull,
                text: self.text(&v.text, d + 1)?,
                credit: Some(self.text(&v.caption, d + 1)?),
                collapsed: None,
            },
            B::Collage(v) => Block::Collage {
                blocks: self.blocks(&v.items, d + 1)?,
                caption: self.caption(&v.caption, d + 1)?,
            },
            B::Slideshow(v) => Block::Slideshow {
                blocks: self.blocks(&v.items, d + 1)?,
                caption: self.caption(&v.caption, d + 1)?,
            },
            B::Details(v) => Block::Details {
                title: self.text(&v.title, d + 1)?,
                blocks: self.blocks(&v.blocks, d + 1)?,
                open: Some(v.open),
            },
            B::Table(v) => Block::Table {
                rows: v
                    .rows
                    .iter()
                    .map(|row| {
                        self.node(d + 1)?;
                        let tl::enums::PageTableRow::Row(row) = row;
                        row.cells
                            .iter()
                            .map(|cell| {
                                self.node(d + 2)?;
                                let tl::enums::PageTableCell::Cell(c) = cell;
                                Ok(Cell {
                                    text: c
                                        .text
                                        .as_ref()
                                        .map(|t| self.text(t, d + 3))
                                        .transpose()?,
                                    header: Some(c.header),
                                    colspan: c.colspan,
                                    rowspan: c.rowspan,
                                    alignment: CellAlignment::Native {
                                        center: c.align_center,
                                        right: c.align_right,
                                        middle: c.valign_middle,
                                        bottom: c.valign_bottom,
                                    },
                                })
                            })
                            .collect::<Result<Vec<_>>>()
                    })
                    .collect::<Result<_>>()?,
                caption: Some(self.text(&v.title, d + 1)?),
                bordered: Some(v.bordered),
                striped: Some(v.striped),
                compact: Some(v.compact),
            },
            B::Map(v) => match &v.geo {
                tl::enums::GeoPoint::Point(p) => Block::Map {
                    latitude: Number::new(p.lat).map_err(|_| ())?,
                    longitude: Number::new(p.long).map_err(|_| ())?,
                    zoom: v.zoom,
                    width: v.w,
                    height: v.h,
                    caption: self.caption(&v.caption, d + 1)?,
                },
                _ => Block::Unknown(self.unknown(value)?),
            },
            B::ButtonRow(v) => Block::Buttons {
                buttons: v
                    .buttons
                    .iter()
                    .map(|b| {
                        let tl::enums::PageButton::Button(b) = b;
                        self.button(&b.text, &b.r#type, &b.style, d + 1)
                    })
                    .collect::<Result<_>>()?,
                alignment: Alignment::Native {
                    left: v.align_left,
                    center: v.align_center,
                    right: v.align_right,
                },
            },
            B::Photo(v) => Block::Media {
                kind: MediaKind::Photo,
                attachment: AttachmentId::Photo(v.photo_id),
                caption: self.caption(&v.caption, d + 1)?,
                spoiler: Some(v.spoiler),
                autoplay: None,
                looping: None,
                url: self.optional_string(&v.url)?,
                webpage: v.webpage_id,
            },
            B::Video(v) => Block::Media {
                kind: MediaKind::Video,
                attachment: AttachmentId::Document(v.video_id),
                caption: self.caption(&v.caption, d + 1)?,
                spoiler: Some(v.spoiler),
                autoplay: Some(v.autoplay),
                looping: Some(v.r#loop),
                url: None,
                webpage: None,
            },
            B::Audio(v) => Block::Media {
                kind: MediaKind::Audio,
                attachment: AttachmentId::Document(v.audio_id),
                caption: self.caption(&v.caption, d + 1)?,
                spoiler: None,
                autoplay: None,
                looping: None,
                url: None,
                webpage: None,
            },
            B::Document(v) => Block::Media {
                kind: MediaKind::Document,
                attachment: AttachmentId::Document(v.document_id),
                caption: self.caption(&v.caption, d + 1)?,
                spoiler: None,
                autoplay: None,
                looping: None,
                url: None,
                webpage: None,
            },
            _ => Block::Unknown(self.unknown(value)?),
        })
    }
    fn text_item_blocks(&mut self, text: &tl::enums::RichText, d: usize) -> Result<Vec<Block>> {
        // Native text-only items project to a paragraph node as well as text.
        self.node(d)?;
        Ok(vec![Block::Paragraph(self.text(text, d + 1)?)])
    }
    fn item(&mut self, value: &tl::enums::PageListItem, d: usize) -> Result<ListItem> {
        self.node(d)?;
        let (checkbox, checked, blocks) = match value {
            tl::enums::PageListItem::Text(v) => (
                v.checkbox,
                v.checked,
                self.text_item_blocks(&v.text, d + 1)?,
            ),
            tl::enums::PageListItem::Blocks(v) => {
                (v.checkbox, v.checked, self.blocks(&v.blocks, d + 1)?)
            }
        };
        Ok(ListItem {
            label: None,
            blocks,
            checkbox: Some(checkbox),
            checked: Some(checked),
            value: None,
            numbering: None,
        })
    }
    fn ordered_item(
        &mut self,
        value: &tl::enums::PageListOrderedItem,
        d: usize,
    ) -> Result<ListItem> {
        self.node(d)?;
        let (checkbox, checked, blocks, num, value, numbering) = match value {
            tl::enums::PageListOrderedItem::Text(v) => (
                v.checkbox,
                v.checked,
                self.text_item_blocks(&v.text, d + 1)?,
                self.optional_string(&v.num)?,
                v.value,
                self.optional_string(&v.r#type)?,
            ),
            tl::enums::PageListOrderedItem::Blocks(v) => (
                v.checkbox,
                v.checked,
                self.blocks(&v.blocks, d + 1)?,
                self.optional_string(&v.num)?,
                v.value,
                self.optional_string(&v.r#type)?,
            ),
        };
        Ok(ListItem {
            label: num,
            blocks,
            checkbox: Some(checkbox),
            checked: Some(checked),
            value,
            numbering,
        })
    }
}
