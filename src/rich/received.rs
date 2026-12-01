//! Bounded incoming rich content, independent of outgoing rendering intent.
use crate::{
    event::{RawFormat, RawUpdate},
    model::{BotId, MessageId, Peer, UserId, ValidationError},
    receipt::Protocol,
    received_media::{Number, Received as Media},
};
use serde::{Deserialize, Serialize};

pub const MAX_BYTES: usize = 1024 * 1024;
pub const MAX_VALUE_BYTES: usize = 65536;
pub const MAX_NODES: usize = 4096;
pub const MAX_DEPTH: usize = 32;
pub const MAX_ATTACHMENTS: usize = 64;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Received {
    pub bot: BotId,
    pub protocol: Protocol,
    pub right_to_left: Option<bool>,
    /// Native partial-content flag. It is not a complete-message receipt.
    pub partial: Option<bool>,
    pub protected: Option<bool>,
    pub origin: Option<(Peer, MessageId)>,
    pub blocks: Vec<Block>,
    /// Native media catalog, or one attachment per observed Bot API media block.
    pub attachments: Vec<Attachment>,
    /// Bounded source evidence; the typed blocks and attachments are projections.
    pub raw: RawUpdate,
}
impl std::fmt::Debug for Received {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceivedRich")
            .field("protocol", &self.protocol)
            .field("blocks", &self.blocks.len())
            .field("attachments", &self.attachments.len())
            .finish_non_exhaustive()
    }
}
/// An attachment reference within this observation, not a transferable file ID.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum AttachmentId {
    Photo(i64),
    Document(i64),
    /// A message-local Bot API slot, not a Telegram file ID.
    Http(u32),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attachment {
    pub id: AttachmentId,
    pub media: Box<Media>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Text {
    Empty,
    Plain(String),
    Concat(Vec<Text>),
    Styled {
        style: super::Style,
        text: Box<Text>,
    },
    Classified {
        kind: Classification,
        text: Box<Text>,
        target: Option<String>,
    },
    Link {
        kind: LinkKind,
        text: Box<Text>,
        target: String,
        webpage: Option<i64>,
    },
    Mention {
        text: Box<Text>,
        user: UserId,
    },
    Date {
        text: Box<Text>,
        unix_time: i64,
        format: String,
    },
    Emoji {
        id: String,
        alternative: String,
    },
    Image {
        document: i64,
        width: i32,
        height: i32,
    },
    Math(String),
    Anchor {
        name: String,
        text: Option<Box<Text>>,
    },
    Reference {
        name: String,
        text: Box<Text>,
    },
    Diff {
        text: Box<Text>,
        old_text: Box<Text>,
    },
    Button(Box<Button>),
    Unknown(RawUpdate),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Classification {
    Mention,
    Hashtag,
    Cashtag,
    BotCommand,
    BankCard,
    TonAddress,
    Url,
    Email,
    Phone,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LinkKind {
    Url,
    Email,
    Phone,
    Anchor,
    Reference,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ButtonStyle {
    Native {
        primary: bool,
        danger: bool,
        success: bool,
        link: bool,
    },
    BotApi(String),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Button {
    pub text: Text,
    pub action: crate::keyboard::received::Action,
    pub style: Option<ButtonStyle>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Caption {
    pub text: Text,
    pub credit: Option<Text>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListItem {
    pub label: Option<String>,
    pub blocks: Vec<Block>,
    pub checkbox: Option<bool>,
    pub checked: Option<bool>,
    pub value: Option<i32>,
    pub numbering: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderedList {
    pub reversed: bool,
    pub start: Option<i32>,
    pub numbering: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Alignment {
    Native {
        left: bool,
        center: bool,
        right: bool,
    },
    BotApi(Option<String>),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CellAlignment {
    Native {
        center: bool,
        right: bool,
        middle: bool,
        bottom: bool,
    },
    BotApi {
        horizontal: String,
        vertical: String,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cell {
    pub text: Option<Text>,
    pub header: Option<bool>,
    pub colspan: Option<i32>,
    pub rowspan: Option<i32>,
    pub alignment: CellAlignment,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QuoteKind {
    NativeBlock,
    Pull,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MediaKind {
    Photo,
    Video,
    Audio,
    Document,
    Animation,
    Voice,
}
impl MediaKind {
    pub(crate) fn file_kind(self) -> crate::model::MediaKind {
        use crate::model::MediaKind as FileKind;

        match self {
            Self::Photo => FileKind::Photo,
            Self::Video => FileKind::Video,
            Self::Audio => FileKind::Audio,
            Self::Document => FileKind::Document,
            Self::Animation => FileKind::Animation,
            Self::Voice => FileKind::Voice,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Block {
    Paragraph(Text),
    Heading {
        size: u8,
        text: Text,
    },
    Pre {
        text: Text,
        language: Option<String>,
    },
    Footer(Text),
    Divider,
    Math(String),
    Anchor(String),
    Thinking(Text),
    List {
        items: Vec<ListItem>,
        ordered: Option<OrderedList>,
    },
    Quote {
        blocks: Vec<Block>,
        credit: Option<Text>,
    },
    ExpandableQuote {
        blocks: Vec<Block>,
        credit: Option<Text>,
    },
    TextQuote {
        kind: QuoteKind,
        text: Text,
        credit: Option<Text>,
        collapsed: Option<bool>,
    },
    Collage {
        blocks: Vec<Block>,
        caption: Option<Caption>,
    },
    Slideshow {
        blocks: Vec<Block>,
        caption: Option<Caption>,
    },
    Table {
        rows: Vec<Vec<Cell>>,
        caption: Option<Text>,
        bordered: Option<bool>,
        striped: Option<bool>,
        compact: Option<bool>,
    },
    Details {
        title: Text,
        blocks: Vec<Block>,
        open: Option<bool>,
    },
    Map {
        latitude: Number,
        longitude: Number,
        zoom: i32,
        width: i32,
        height: i32,
        caption: Option<Caption>,
    },
    Buttons {
        buttons: Vec<Button>,
        alignment: Alignment,
    },
    Media {
        kind: MediaKind,
        attachment: AttachmentId,
        caption: Option<Caption>,
        spoiler: Option<bool>,
        autoplay: Option<bool>,
        looping: Option<bool>,
        url: Option<String>,
        webpage: Option<i64>,
    },
    /// Native Instant View-only/input constructors and future HTTP block types.
    Unknown(RawUpdate),
}

pub(crate) fn invalid() -> ValidationError {
    ValidationError::Rich("invalid received rich content".into())
}
#[derive(Default)]
pub(crate) struct Budget {
    nodes: usize,
    bytes: usize,
}
impl Budget {
    pub(crate) fn inline_action(
        &mut self,
        action: &crate::keyboard::received::Action,
        protocol: Protocol,
        format: &RawFormat,
    ) -> Result<(), ValidationError> {
        crate::keyboard::received::validate_action(action, true, protocol, format, &mut self.bytes)
    }
    pub(crate) fn node(&mut self, depth: usize) -> Result<(), ValidationError> {
        self.nodes = self.nodes.checked_add(1).ok_or_else(invalid)?;
        if depth > MAX_DEPTH || self.nodes > MAX_NODES {
            return Err(invalid());
        }
        Ok(())
    }
    pub(crate) fn bytes(&mut self, b: &[u8]) -> Result<(), ValidationError> {
        self.bytes = self.bytes.checked_add(b.len()).ok_or_else(invalid)?;
        if b.len() > MAX_VALUE_BYTES || self.bytes > MAX_BYTES {
            return Err(invalid());
        }
        Ok(())
    }
    fn string(&mut self, s: &str) -> Result<(), ValidationError> {
        self.bytes(s.as_bytes())
    }
    fn optional(&mut self, s: &Option<String>) -> Result<(), ValidationError> {
        if let Some(s) = s {
            self.string(s)?;
        }
        Ok(())
    }
}
mod validate;
