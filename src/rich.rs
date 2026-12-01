//! Transport-independent rich messages. Structured content is validated locally;
//! HTML/Markdown grammar is parsed by Telegram, not by a different Markdown dialect.
mod flat;
pub mod received;
use crate::keyboard::ButtonStyle;
use crate::model::{Content, Media, MediaKind, Peer, Scope, Target, UserId, ValidationError};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

pub(crate) const MAX_CHARACTERS: usize = 32_768;

/// Counts the structured blocks and Unicode scalar text leaves visible initially.
/// These counts do not estimate client height, wrapping, or quote clipping.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LayoutMetrics {
    pub visible_blocks: usize,
    pub visible_characters: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RichMessage {
    pub body: Body,
    /// Stable identifiers used by media blocks or tg://photo?id=... markup links.
    pub media: BTreeMap<String, Arc<Media>>,
    pub right_to_left: bool,
    pub skip_entity_detection: bool,
}
impl RichMessage {
    pub fn new(body: Body) -> Self {
        Self {
            body,
            media: BTreeMap::new(),
            right_to_left: false,
            skip_entity_detection: false,
        }
    }
    pub fn blocks(blocks: Vec<Block>) -> Self {
        Self::new(Body::Blocks(blocks))
    }
    pub fn html(html: impl Into<String>) -> Self {
        Self::new(Body::Html(html.into()))
    }
    pub fn markdown(markdown: impl Into<String>) -> Self {
        Self::new(Body::Markdown(markdown.into()))
    }
    pub fn validate(&self, draft: bool) -> Result<(), ValidationError> {
        self.inspect(draft, false, None, None).map(|_| ())
    }

    /// Validate and count the initial visible layout. Raw HTML and Markdown
    /// return `None` after validation because Telegram parses their structure.
    /// Closed details contribute the details block and summary, not their children.
    pub fn layout_metrics(&self, draft: bool) -> Result<Option<LayoutMetrics>, ValidationError> {
        Ok(self.inspect(draft, true, None, None)?.layout)
    }

    pub fn validate_dates_at(&self, draft: bool, now: u64) -> Result<(), ValidationError> {
        if let Some(date) = self.inspect(draft, false, None, None)?.max_date {
            crate::text::validate_date_at(date, now)?;
        }
        Ok(())
    }
    #[cfg(feature = "telegram")]
    pub(crate) fn visit_mentions(
        &self,
        mut visit: impl FnMut(UserId),
    ) -> Result<(), ValidationError> {
        self.inspect(false, false, None, Some(&mut visit))
            .map(|_| ())
    }

    fn inspect<'a, 'buttons, 'mentions>(
        &'a self,
        draft: bool,
        track_layout: bool,
        buttons: Option<&'buttons mut Vec<&'a Button>>,
        mentions: Option<&'mentions mut dyn FnMut(UserId)>,
    ) -> Result<Inspection<'a, 'buttons, 'mentions>, ValidationError> {
        if self.media.len() > 50 {
            return Err(invalid("at most 50 rich media attachments"));
        }
        for (id, media) in &self.media {
            if id.is_empty()
                || id.len() > 64
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            {
                return Err(invalid(
                    "media names require 1..64 ASCII letters, digits, underscores or hyphens",
                ));
            }
            if !matches!(
                media.kind,
                MediaKind::Photo
                    | MediaKind::Video
                    | MediaKind::Animation
                    | MediaKind::Audio
                    | MediaKind::Voice
                    | MediaKind::Document
            ) {
                return Err(invalid("unsupported rich attachment kind"));
            }
            media.validate_caption(&Default::default())?;
            if media.spoiler
                && !matches!(
                    media.kind,
                    MediaKind::Photo | MediaKind::Video | MediaKind::Animation
                )
            {
                return Err(invalid("spoilers require visual media"));
            }
            if media.spoiler && !matches!(self.body, Body::Blocks(_)) {
                return Err(invalid(
                    "rich HTML and Markdown require media spoilers in the markup",
                ));
            }
        }
        let mut check = Inspection {
            message: self,
            draft,
            blocks: 0,
            characters: 0,
            nodes: 0,
            buttons,
            mentions,
            max_date: None,
            layout: None,
            native_expandable_quotes: true,
        };
        match &self.body {
            Body::Blocks(blocks) => {
                if blocks.is_empty() {
                    return Err(invalid("rich blocks cannot be empty"));
                }
                check.layout = track_layout.then(LayoutMetrics::default);
                check.blocks(blocks, 1)?;
            }
            // The rendered character/block counts depend on Telegram's parser.
            // Bound source allocation without falsely counting markup as text.
            Body::Html(source) | Body::Markdown(source) => {
                if source.is_empty() || source.len() > 256 * 1024 || source.contains('\0') {
                    return Err(invalid("rich markup requires 1..262144 bytes without NUL"));
                }
            }
        }
        Ok(check)
    }
    pub fn validate_context(
        &self,
        scope: &Scope,
        ephemeral: bool,
        draft: bool,
    ) -> Result<(), ValidationError> {
        self.inspect_context(scope, ephemeral, draft, None, false)
            .map(|_| ())
    }

    /// Validate message context and indicate whether every expandable quote
    /// fits the native layer's text-only collapsed constructor.
    /// When dispatch requires the rolling date limit, reuse the maximum date
    /// found during this walk rather than traversing the message again.
    pub(crate) fn inspect_context(
        &self,
        scope: &Scope,
        ephemeral: bool,
        draft: bool,
        mentions: Option<&mut dyn FnMut(UserId)>,
        check_dates: bool,
    ) -> Result<bool, ValidationError> {
        scope.validate()?;
        let (business, direct) = match &scope.target {
            Target::Chat {
                business_connection,
                direct_topic,
                native_topic,
                ..
            } => (
                business_connection.is_some(),
                direct_topic.is_some() || native_topic.is_some(),
            ),
            _ => (false, false),
        };
        // Finish structural validation before checking a button's context.
        let mut buttons = Vec::new();
        let inspected = self.inspect(draft, false, Some(&mut buttons), mentions)?;
        let (native_expandable_quotes, max_date) =
            (inspected.native_expandable_quotes, inspected.max_date);
        for button in buttons {
            match &button.action {
                ButtonAction::WebApp(_)
                    if !matches!(
                        scope.target,
                        Target::Chat {
                            peer: Peer::User(_),
                            business_connection: None,
                            ..
                        }
                    ) =>
                {
                    return Err(invalid("rich Web App buttons require a private bot chat"));
                }
                ButtonAction::Login { .. } if ephemeral => {
                    return Err(invalid(
                        "login buttons are unavailable in ephemeral messages",
                    ));
                }
                ButtonAction::SwitchInline { .. } | ButtonAction::ChooseInline { .. }
                    if business || direct =>
                {
                    return Err(invalid(
                        "inline switch is unsupported in this rich-message context",
                    ));
                }
                _ => {}
            }
        }
        if check_dates && let Some(date) = max_date {
            crate::text::validate_date_at(date, crate::text::unix_now())?;
        }
        // Peer::Channel also represents supergroups. As with ordinary inline
        // keyboards, broadcast-only restrictions require server chat metadata.
        Ok(native_expandable_quotes)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Body {
    Html(String),
    Markdown(String),
    Blocks(Vec<Block>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RichText {
    Plain(String),
    Concat(Vec<RichText>),
    Styled {
        style: Style,
        text: Box<RichText>,
    },
    Date {
        text: Box<RichText>,
        unix_time: i32,
        format: String,
    },
    Mention {
        text: Box<RichText>,
        user: UserId,
    },
    Emoji {
        /// Opaque nonzero document ID; negative values are valid.
        document_id: i64,
        alternative: String,
    },
    Math(String),
    Link {
        text: Box<RichText>,
        target: Link,
    },
    Anchor(String),
    Reference {
        name: String,
        text: Box<RichText>,
    },
    Button(Box<Button>),
}
impl RichText {
    pub fn plain(value: impl Into<String>) -> Self {
        Self::Plain(value.into())
    }
    pub fn concat(parts: impl IntoIterator<Item = Self>) -> Self {
        Self::Concat(parts.into_iter().collect())
    }
    pub fn styled(self, style: Style) -> Self {
        Self::Styled {
            style,
            text: Box::new(self),
        }
    }
}
impl Default for RichText {
    fn default() -> Self {
        Self::Plain(String::new())
    }
}
impl From<&str> for RichText {
    fn from(value: &str) -> Self {
        Self::plain(value)
    }
}
impl From<String> for RichText {
    fn from(value: String) -> Self {
        Self::Plain(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Style {
    Bold,
    Italic,
    Underline,
    Strike,
    Spoiler,
    Code,
    Subscript,
    Superscript,
    Marked,
    Mention,
    Hashtag,
    Cashtag,
    BotCommand,
    BankCard,
    /// Automatic classification; Telegram derives the address from the child text.
    /// This does not override `RichMessage::skip_entity_detection`.
    TonAddress,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Link {
    Url(String),
    Email(String),
    Phone(String),
    Anchor(String),
    Reference(String),
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Align {
    #[default]
    Left,
    Center,
    Right,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum VerticalAlign {
    #[default]
    Top,
    Middle,
    Bottom,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Button {
    pub text: RichText,
    pub action: ButtonAction,
    pub style: Option<ButtonStyle>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ButtonAction {
    Callback(String),
    Url(String),
    WebApp(String),
    CopyText(String),
    Disabled,
    SwitchInline {
        query: String,
        current_chat: bool,
    },
    ChooseInline {
        query: String,
        users: bool,
        bots: bool,
        groups: bool,
        channels: bool,
    },
    Login {
        url: String,
        forward_text: Option<String>,
        request_write_access: bool,
    },
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Caption {
    pub text: RichText,
    pub credit: RichText,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cell {
    pub text: Option<RichText>,
    pub header: bool,
    pub colspan: u16,
    pub rowspan: u16,
    pub align: Align,
    pub vertical_align: VerticalAlign,
}
impl Cell {
    pub fn text(text: impl Into<RichText>) -> Self {
        Self {
            text: Some(text.into()),
            header: false,
            colspan: 1,
            rowspan: 1,
            align: Align::Left,
            vertical_align: VerticalAlign::Top,
        }
    }

    pub fn header(text: impl Into<RichText>) -> Self {
        Self {
            header: true,
            ..Self::text(text)
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Numbering {
    Decimal,
    LowerLatin,
    UpperLatin,
    LowerRoman,
    UpperRoman,
}
impl Numbering {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Decimal => "1",
            Self::LowerLatin => "a",
            Self::UpperLatin => "A",
            Self::LowerRoman => "i",
            Self::UpperRoman => "I",
        }
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ListItem {
    pub blocks: Vec<Block>,
    pub checkbox: Option<bool>,
    pub value: Option<i32>,
    pub numbering: Option<Numbering>,
}
impl ListItem {
    pub fn new(blocks: Vec<Block>) -> Self {
        Self {
            blocks,
            checkbox: None,
            value: None,
            numbering: None,
        }
    }

    pub fn checked(mut self, checked: bool) -> Self {
        self.checkbox = Some(checked);
        self
    }

    pub fn numbered(mut self, value: i32, numbering: Numbering) -> Self {
        self.value = Some(value);
        self.numbering = Some(numbering);
        self
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Block {
    Paragraph(RichText),
    Heading {
        size: u8,
        text: RichText,
    },
    Pre {
        text: RichText,
        language: String,
    },
    Footer(RichText),
    Divider,
    Math(String),
    Anchor(String),
    List(Vec<ListItem>),
    Quote {
        blocks: Vec<Block>,
        credit: RichText,
    },
    /// A structured HTML-style expandable blockquote. The native TL layer
    /// can represent this only when `blocks` contains a single paragraph.
    ExpandableQuote {
        blocks: Vec<Block>,
        credit: RichText,
    },
    PullQuote {
        text: RichText,
        credit: RichText,
    },
    Collage {
        blocks: Vec<Block>,
        caption: Caption,
    },
    Slideshow {
        blocks: Vec<Block>,
        caption: Caption,
    },
    Table {
        cells: Vec<Vec<Cell>>,
        caption: RichText,
        bordered: bool,
        striped: bool,
        compact: bool,
    },
    Details {
        summary: RichText,
        blocks: Vec<Block>,
        open: bool,
    },
    Map {
        #[serde(serialize_with = "crate::codec::serialize_finite")]
        latitude: f64,
        #[serde(serialize_with = "crate::codec::serialize_finite")]
        longitude: f64,
        zoom: u8,
        width: u16,
        height: u16,
        caption: Caption,
    },
    Buttons {
        buttons: Vec<Button>,
        align: Align,
    },
    Media {
        id: String,
        caption: Caption,
    },
    Thinking(RichText),
}

impl Block {
    pub fn list(items: Vec<ListItem>) -> Self {
        Self::List(items)
    }

    pub fn table(cells: Vec<Vec<Cell>>, caption: impl Into<RichText>) -> Self {
        Self::Table {
            cells,
            caption: caption.into(),
            bordered: false,
            striped: false,
            compact: false,
        }
    }

    /// Store either the expanded blocks or a single placeholder paragraph.
    ///
    /// Telegram can only disclose delivered blocks; use a typed application action
    /// to persist the open state and rerender. Ordinary eager `Details` also stores
    /// and sends its children when closed.
    pub fn lazy_details(
        summary: impl Into<RichText>,
        open: bool,
        collapsed: impl Into<RichText>,
        expanded: impl FnOnce() -> Vec<Block>,
    ) -> Self {
        Self::Details {
            summary: summary.into(),
            blocks: if open {
                expanded()
            } else {
                vec![Self::Paragraph(collapsed.into())]
            },
            open,
        }
    }
}

pub(crate) fn invalid(reason: &str) -> ValidationError {
    ValidationError::Rich(reason.into())
}
pub(crate) fn url(value: &str, schemes: &[&str]) -> Result<(), ValidationError> {
    let url = url::Url::parse(value).map_err(|_| invalid("invalid rich URL"))?;
    if !schemes.contains(&url.scheme())
        || !url.username().is_empty()
        || url.password().is_some()
        || value.chars().any(char::is_control)
    {
        return Err(invalid("unsupported rich URL scheme or credentials"));
    }
    Ok(())
}
pub(crate) use crate::text::date_format;

struct Inspection<'a, 'buttons, 'mentions> {
    message: &'a RichMessage,
    draft: bool,
    blocks: usize,
    characters: usize,
    nodes: usize,
    buttons: Option<&'buttons mut Vec<&'a Button>>,
    mentions: Option<&'mentions mut dyn FnMut(UserId)>,
    max_date: Option<i32>,
    layout: Option<LayoutMetrics>,
    native_expandable_quotes: bool,
}
impl<'a> Inspection<'a, '_, '_> {
    fn node(&mut self, depth: usize) -> Result<(), ValidationError> {
        self.nodes += 1;
        if depth > 16 || self.nodes > 131_072 {
            return Err(invalid("rich content exceeds nesting or node bounds"));
        }
        Ok(())
    }
    fn chars(&mut self, text: &str) -> Result<(), ValidationError> {
        const INVALID_TEXT: &str = "rich text exceeds 32768 characters or contains NUL";
        let remaining = MAX_CHARACTERS - self.characters;
        // Reject an impossible byte length without scanning an unbounded leaf.
        if text.len() > remaining * char::MAX_LEN_UTF8 {
            return Err(invalid(INVALID_TEXT));
        }
        let characters = text.chars().count();
        if characters > remaining || text.contains('\0') {
            return Err(invalid(INVALID_TEXT));
        }
        self.characters += characters;
        if let Some(layout) = &mut self.layout {
            layout.visible_characters += characters;
        }
        Ok(())
    }
    fn block_count(&mut self) -> Result<(), ValidationError> {
        self.blocks += 1;
        if self.blocks > 500 {
            return Err(invalid(
                "rich message exceeds 500 blocks, list items and table rows",
            ));
        }
        Ok(())
    }
    fn text(
        &mut self,
        text: &'a RichText,
        depth: usize,
        label: bool,
    ) -> Result<(), ValidationError> {
        self.node(depth)?;
        if label
            && !matches!(
                text,
                RichText::Plain(_)
                    | RichText::Concat(_)
                    | RichText::Emoji { .. }
                    | RichText::Date { .. }
            )
        {
            return Err(invalid(
                "button labels permit only plain text, emoji and dates",
            ));
        }
        match text {
            RichText::Plain(text) | RichText::Math(text) => self.chars(text)?,
            RichText::Concat(texts) => {
                for text in texts {
                    self.text(text, depth + 1, label)?;
                }
            }
            RichText::Styled { text, .. } => self.text(text, depth + 1, false)?,
            RichText::Date {
                text,
                format,
                unix_time,
            } => {
                date_format(format)?;
                if *unix_time < 0 {
                    return Err(ValidationError::DateTime);
                }
                self.max_date = Some(self.max_date.unwrap_or_default().max(*unix_time));
                self.text(text, depth + 1, label)?;
            }
            RichText::Mention { text, user } => {
                if user.0 <= 0 {
                    return Err(ValidationError::InvalidId);
                }
                if let Some(visit) = &mut self.mentions {
                    visit(*user);
                }
                self.text(text, depth + 1, false)?;
            }
            RichText::Emoji {
                document_id,
                alternative,
            } => {
                if *document_id == 0 || alternative.is_empty() {
                    return Err(invalid("invalid rich custom emoji"));
                }
                self.chars(alternative)?;
            }
            RichText::Link { text, target } => {
                match target {
                    Link::Url(value) => url(value, &["http", "https", "tg"])?,
                    Link::Email(value) | Link::Phone(value)
                        if value.is_empty() || value.contains('\0') =>
                    {
                        return Err(invalid("empty rich link target"));
                    }
                    _ => {}
                }
                self.text(text, depth + 1, false)?;
            }
            RichText::Anchor(name) => {
                if name.is_empty() {
                    return Err(invalid("empty rich anchor"));
                }
            }
            RichText::Reference { name, text } => {
                if name.is_empty() {
                    return Err(invalid("empty rich reference"));
                }
                self.text(text, depth + 1, false)?;
            }
            RichText::Button(button) => self.button(button, depth + 1)?,
        }
        Ok(())
    }
    fn button(&mut self, button: &'a Button, depth: usize) -> Result<(), ValidationError> {
        self.node(depth)?;
        let before = self.characters;
        self.text(&button.text, depth + 1, true)?;
        if self.characters == before {
            return Err(invalid("empty rich button label"));
        }
        if button.style == Some(ButtonStyle::Link)
            && !matches!(button.action, ButtonAction::Callback(_))
        {
            return Err(invalid("link style requires a callback button"));
        }
        match &button.action {
            ButtonAction::Callback(data) if data.is_empty() || data.len() > 64 => {
                return Err(ValidationError::CallbackLength(data.len()));
            }
            ButtonAction::Url(value) => url(value, &["http", "https", "tg"])?,
            ButtonAction::WebApp(value) | ButtonAction::Login { url: value, .. } => {
                url(value, &["https"])?
            }
            ButtonAction::CopyText(value) if value.is_empty() || value.chars().count() > 256 => {
                return Err(invalid("copy text requires 1..256 characters"));
            }
            ButtonAction::ChooseInline {
                users: false,
                bots: false,
                groups: false,
                channels: false,
                ..
            } => {
                return Err(invalid(
                    "chosen-chat buttons must allow at least one chat type",
                ));
            }
            _ => {}
        }
        if let Some(buttons) = &mut self.buttons {
            buttons.push(button);
        }
        Ok(())
    }
    fn caption(&mut self, caption: &'a Caption, depth: usize) -> Result<(), ValidationError> {
        self.text(&caption.text, depth, false)?;
        self.text(&caption.credit, depth, false)
    }
    fn blocks(&mut self, blocks: &'a [Block], depth: usize) -> Result<(), ValidationError> {
        for block in blocks {
            self.node(depth)?;
            self.block_count()?;
            if let Some(layout) = &mut self.layout {
                layout.visible_blocks += 1;
            }
            match block {
                Block::Paragraph(text) | Block::Footer(text) => {
                    self.text(text, depth + 1, false)?
                }
                Block::Thinking(text) => {
                    if !self.draft {
                        return Err(invalid("Thinking blocks are only valid in rich drafts"));
                    }
                    self.text(text, depth + 1, false)?;
                }
                Block::Heading { size, text } => {
                    if !(1..=6).contains(size) {
                        return Err(invalid("heading size requires 1..6"));
                    }
                    self.text(text, depth + 1, false)?;
                }
                Block::Pre { text, .. } => self.text(text, depth + 1, false)?,
                Block::Divider => {}
                Block::Math(value) => self.chars(value)?,
                Block::Anchor(name) => {
                    if name.is_empty() {
                        return Err(invalid("empty anchor"));
                    }
                }
                Block::List(items) => {
                    if items.is_empty() {
                        return Err(invalid("empty rich list"));
                    }
                    for item in items {
                        self.block_count()?;
                        self.blocks(&item.blocks, depth + 1)?;
                    }
                }
                Block::Quote { blocks, credit } | Block::ExpandableQuote { blocks, credit } => {
                    if matches!(block, Block::ExpandableQuote { .. }) {
                        self.native_expandable_quotes &=
                            matches!(blocks.as_slice(), [Block::Paragraph(_)]);
                    }
                    self.blocks(blocks, depth + 1)?;
                    self.text(credit, depth + 1, false)?;
                }
                Block::PullQuote { text, credit } => {
                    self.text(text, depth + 1, false)?;
                    self.text(credit, depth + 1, false)?;
                }
                Block::Collage { blocks, caption } | Block::Slideshow { blocks, caption } => {
                    if blocks.is_empty() || blocks.iter().any(|block| !matches!(block, Block::Media { id, .. } if self.message.media.get(id).is_some_and(|m| matches!(m.kind, MediaKind::Photo | MediaKind::Video | MediaKind::Animation)))) { return Err(invalid("collages/slideshows require photo or video blocks")); }
                    self.blocks(blocks, depth + 1)?;
                    self.caption(caption, depth + 1)?;
                }
                Block::Table { cells, caption, .. } => {
                    if cells.is_empty() {
                        return Err(invalid("empty rich table"));
                    }
                    for row in cells {
                        self.block_count()?;
                        if row.is_empty() || row.len() > 20 {
                            return Err(invalid("table rows require 1..20 cells"));
                        }
                        for cell in row {
                            if cell.colspan == 0 || cell.colspan > 20 || cell.rowspan == 0 {
                                return Err(invalid("invalid table cell span"));
                            }
                            if let Some(text) = &cell.text {
                                self.text(text, depth + 1, false)?;
                            }
                        }
                    }
                    self.text(caption, depth + 1, false)?;
                }
                Block::Details {
                    summary,
                    blocks,
                    open,
                } => {
                    self.text(summary, depth + 1, false)?;
                    if *open {
                        self.blocks(blocks, depth + 1)?;
                    } else {
                        // Validate hidden children without counting them, even if
                        // they themselves contain open details.
                        let layout = self.layout.take();
                        let result = self.blocks(blocks, depth + 1);
                        self.layout = layout;
                        result?;
                    }
                }
                Block::Map {
                    latitude,
                    longitude,
                    zoom,
                    width,
                    height,
                    caption,
                } => {
                    Content::Location {
                        latitude: *latitude,
                        longitude: *longitude,
                    }
                    .validate()?;
                    if *zoom > 24
                        || u32::from(*width) + u32::from(*height) > 10000
                        || (*width > 0
                            && *height > 0
                            && (u32::from(*width) > 20 * u32::from(*height)
                                || u32::from(*height) > 20 * u32::from(*width)))
                    {
                        return Err(invalid("invalid rich map dimensions or zoom"));
                    }
                    self.caption(caption, depth + 1)?;
                }
                Block::Buttons { buttons, .. } => {
                    if buttons.is_empty() || buttons.len() > 8 {
                        return Err(invalid("rich button rows require 1..8 buttons"));
                    }
                    for button in buttons {
                        self.button(button, depth + 1)?;
                    }
                }
                Block::Media { id, caption } => {
                    if !self.message.media.contains_key(id) {
                        return Err(invalid("unknown rich media identifier"));
                    }
                    self.caption(caption, depth + 1)?;
                }
            }
        }
        Ok(())
    }
}
