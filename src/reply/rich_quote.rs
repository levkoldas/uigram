//! Exact selections from structured rich messages. Telegram still verifies the
//! fragments against the current original, including its server-parsed nesting.
use crate::{
    model::ValidationError,
    rich::{Block, Body, Caption, RichMessage, RichText, Style},
    text::{MAX_QUOTE_CHARACTERS, utf16_byte_range, utf16_len, utf16_prefix_range},
};
use serde::{Deserialize, Serialize};
use std::ops::{ControlFlow, Range};

const MAX_QUOTE_FRAGMENTS: usize = 32;
// Every Unicode scalar occupies at most two UTF-16 units. Separators
// between consecutive fragments count toward the range, not the quote.
const MAX_RANGE_UNITS: u32 = (2 * MAX_QUOTE_CHARACTERS + MAX_QUOTE_FRAGMENTS - 1) as u32;
const PARTIAL_ATOMIC: &str = "rich quote must include formulas and custom emoji whole";

/// One fragment per consecutive, nonempty quotable text in source order.
/// Only the first and last fragments may be partial. The position is measured in
/// UTF-16 units in the source's quotable texts joined with LF separators.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RichQuote {
    pub texts: Vec<RichText>,
    pub position: Option<u32>,
}
impl std::fmt::Debug for RichQuote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RichQuote")
            .field("fragments", &self.texts.len())
            .field("position", &self.position)
            .finish_non_exhaustive()
    }
}
impl RichQuote {
    /// Validate shape, supported formatting and the 32-fragment / 1024-character
    /// bounds. Exact source matching requires Telegram or a known original.
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.inspect().map(|_| ())
    }

    pub fn validate_dates_at(&self, now: u64) -> Result<(), ValidationError> {
        if let Some(date) = self.inspect()?.max_date {
            crate::text::validate_date_at(date, now)?;
        }
        Ok(())
    }

    fn inspect(&self) -> Result<Check, ValidationError> {
        if self.texts.is_empty() || self.texts.len() > MAX_QUOTE_FRAGMENTS {
            return Err(invalid("rich quotes require 1..32 fragments"));
        }
        if self.position.is_some_and(|n| n > i32::MAX as u32) {
            return Err(ValidationError::EntityBounds);
        }
        let mut check = Check::default();
        for text in &self.texts {
            let before = check.characters;
            check.text(text, 1)?;
            if check.characters == before {
                return Err(invalid("rich quote fragments cannot be empty"));
            }
        }
        Ok(check)
    }

    /// Select an exact UTF-16 range from structured blocks. Empty text nodes,
    /// block buttons, anchors and dividers do not contribute to the flat source.
    /// The range includes LF separators between nonempty nodes; neither boundary
    /// may select only a separator. Formulas and custom emoji must be whole.
    ///
    /// Supported nesting is preserved, while links, inline buttons and other
    /// unsupported wrappers contribute only their visible text. Rich date
    /// wrappers may be clipped like styles, unlike flat date-time entities.
    /// Markup input requires Telegram parsing first and is rejected here. An
    /// outgoing source that Telegram normalized differently can still fail
    /// server comparison.
    pub fn from_source(
        source: &RichMessage,
        start: u32,
        length: u32,
    ) -> Result<Self, ValidationError> {
        let mut selection = Selection::new(start, length)?;
        let blocks = validated_blocks(source)?;
        let outcome = selection.scan(blocks);
        selection.finish(outcome)
    }
}

/// A validated structured message borrowed for one or more rich quote selections.
pub struct RichQuoteSource<'a> {
    nodes: Vec<PositionedNode<'a>>,
}

impl<'a> RichQuoteSource<'a> {
    /// Validate the entire source once, including blocks outside future selections.
    /// Index the nonempty quotable nodes without copying their text. Raw HTML
    /// and Markdown are not structured quote sources.
    pub fn new(source: &'a RichMessage) -> Result<Self, ValidationError> {
        let blocks = validated_blocks(source)?;
        let mut nodes = Vec::new();
        let mut start = 0;
        let _: ControlFlow<()> = visit_blocks(blocks, &mut |node| {
            // Each nonempty node consumes at least one of the source's
            // validated 32,768 scalars. UTF-16 units plus separators fit u32.
            let len = node.len();
            if len != 0 {
                let end = start + len;
                nodes.push(PositionedNode { node, start, end });
                start = end + 1;
            }
            ControlFlow::Continue(())
        });
        Ok(Self { nodes })
    }

    /// Select a contiguous UTF-16 range, with the same rules as
    /// [`RichQuote::from_source`]. Only selected fragments are copied.
    pub fn select(&self, start: u32, length: u32) -> Result<RichQuote, ValidationError> {
        let mut selection = Selection::new(start, length)?;
        // Nonempty nodes have strictly increasing ends. Skip those that
        // cannot overlap the range; Selection still checks separator edges.
        let first = self.nodes.partition_point(|node| node.end <= start);
        let outcome = self.nodes[first..]
            .iter()
            .try_for_each(|node| selection.push_indexed(node));
        selection.finish(outcome)
    }
}

fn validated_blocks(source: &RichMessage) -> Result<&[Block], ValidationError> {
    let Body::Blocks(blocks) = &source.body else {
        return Err(invalid(
            "rich quote selection requires structured source blocks",
        ));
    };
    source.validate(false)?;
    Ok(blocks)
}

type SelectionFlow = ControlFlow<Result<(), ValidationError>>;

struct Selection {
    range: Range<u32>,
    texts: Vec<RichText>,
}

impl Selection {
    fn new(start: u32, length: u32) -> Result<Self, ValidationError> {
        let end = start
            .checked_add(length)
            .filter(|end| length > 0 && *end <= i32::MAX as u32)
            .ok_or(ValidationError::EntityBounds)?;
        if length > MAX_RANGE_UNITS {
            return Err(invalid("rich quote range exceeds the character limit"));
        }
        Ok(Self {
            range: start..end,
            texts: Vec::new(),
        })
    }

    fn scan(&mut self, blocks: &[Block]) -> SelectionFlow {
        // Walk each node only as far as needed. Unlike the reusable index,
        // a one-shot selection need not measure the whole last text node.
        let mut start = 0;
        visit_blocks(blocks, &mut |node| {
            let mut end = start;
            let fragment = match node.clip(&self.range, &mut end) {
                Ok(fragment) => fragment,
                Err(error) => return ControlFlow::Break(Err(error)),
            };
            if end == start {
                return ControlFlow::Continue(());
            }
            start = end + 1;
            self.advance(fragment, end)
        })
    }

    fn push_indexed(&mut self, entry: &PositionedNode<'_>) -> SelectionFlow {
        // The index already skipped all nodes ending at or before the range.
        // If the first remaining node starts later, the range starts on LF.
        if self.texts.is_empty() && self.range.start < entry.start {
            return ControlFlow::Break(Err(ValidationError::EntityBounds));
        }
        let from = self.range.start.max(entry.start);
        let to = self.range.end.min(entry.end);
        let range = (from - entry.start)..(to - entry.start);
        match entry.node.select(range, entry.end - entry.start) {
            Ok(fragment) => self.advance(Some(fragment), entry.end),
            Err(error) => ControlFlow::Break(Err(error)),
        }
    }

    fn advance(&mut self, fragment: Option<RichText>, end: u32) -> SelectionFlow {
        if let Some(fragment) = fragment {
            if self.texts.len() == MAX_QUOTE_FRAGMENTS {
                return ControlFlow::Break(Err(invalid(
                    "rich quotes require at most 32 fragments",
                )));
            }
            self.texts.push(fragment);
            if end >= self.range.end {
                return ControlFlow::Break(Ok(()));
            }
        }
        // A selection cannot begin or end with the LF after this node.
        if end == self.range.start || end + 1 >= self.range.end {
            return ControlFlow::Break(Err(ValidationError::EntityBounds));
        }
        ControlFlow::Continue(())
    }

    fn finish(self, outcome: SelectionFlow) -> Result<RichQuote, ValidationError> {
        outcome
            .break_value()
            .ok_or(ValidationError::EntityBounds)??;
        let quote = RichQuote {
            texts: self.texts,
            position: Some(self.range.start),
        };
        quote.validate()?;
        Ok(quote)
    }
}

fn invalid(reason: &'static str) -> ValidationError {
    ValidationError::Reply(reason)
}
fn allowed(style: Style) -> bool {
    matches!(
        style,
        Style::Bold
            | Style::Italic
            | Style::Underline
            | Style::Strike
            | Style::Spoiler
            | Style::Subscript
            | Style::Superscript
    )
}

#[derive(Default)]
struct Check {
    characters: usize,
    nodes: usize,
    max_date: Option<i32>,
}
impl Check {
    fn text(&mut self, text: &RichText, depth: usize) -> Result<(), ValidationError> {
        self.nodes += 1;
        // Independent resource bounds also cover huge trees of empty text.
        if depth > 16 || self.nodes > 4096 {
            return Err(invalid("rich quote exceeds nesting or node bounds"));
        }
        match text {
            RichText::Plain(value) | RichText::Math(value) => self.chars(value)?,
            RichText::Concat(values) => {
                for value in values {
                    self.text(value, depth + 1)?;
                }
            }
            RichText::Styled { style, text } if allowed(*style) => self.text(text, depth + 1)?,
            RichText::Date {
                text,
                unix_time,
                format,
            } => {
                crate::text::date_format(format)?;
                if *unix_time < 0 {
                    return Err(ValidationError::DateTime);
                }
                self.max_date = Some(self.max_date.unwrap_or_default().max(*unix_time));
                self.text(text, depth + 1)?;
            }
            RichText::Emoji {
                document_id,
                alternative,
            } => {
                if *document_id == 0 || alternative.is_empty() {
                    return Err(invalid("invalid rich quote custom emoji"));
                }
                self.chars(alternative)?;
            }
            _ => return Err(invalid("unsupported rich quote formatting")),
        }
        Ok(())
    }
    fn chars(&mut self, text: &str) -> Result<(), ValidationError> {
        let remaining = MAX_QUOTE_CHARACTERS - self.characters;
        if text.len() <= remaining * 4 {
            let characters = text.chars().count();
            if characters <= remaining && !text.contains('\0') {
                self.characters += characters;
                return Ok(());
            }
        }
        Err(invalid(
            "rich quote exceeds 1024 characters or contains NUL",
        ))
    }
}

enum QuoteNode<'a> {
    Text(&'a RichText),
    Math(&'a str),
}

impl QuoteNode<'_> {
    fn len(&self) -> u32 {
        match self {
            Self::Text(text) => flat_len(text),
            Self::Math(value) => utf16_len(value) as u32,
        }
    }

    fn select(&self, range: Range<u32>, size: u32) -> Result<RichText, ValidationError> {
        match *self {
            Self::Text(RichText::Plain(value)) => slice_plain(value, range, size),
            Self::Text(text) => slice(text, &range, &mut 0)?.ok_or(ValidationError::EntityBounds),
            Self::Math(value) if range == (0..size) => Ok(RichText::Math(value.into())),
            Self::Math(_) => Err(invalid(PARTIAL_ATOMIC)),
        }
    }

    fn clip(&self, range: &Range<u32>, pos: &mut u32) -> Result<Option<RichText>, ValidationError> {
        match *self {
            Self::Text(text) => slice(text, range, pos),
            Self::Math(value) => {
                Ok(clip_atomic(value, range, pos)?.then(|| RichText::Math(value.into())))
            }
        }
    }
}

struct PositionedNode<'a> {
    node: QuoteNode<'a>,
    start: u32,
    end: u32,
}

// The source validator already bounded this recursion.
fn visit_blocks<'a, B>(
    blocks: &'a [Block],
    visit: &mut impl FnMut(QuoteNode<'a>) -> ControlFlow<B>,
) -> ControlFlow<B> {
    for block in blocks {
        match block {
            Block::Paragraph(text)
            | Block::Heading { text, .. }
            | Block::Pre { text, .. }
            | Block::Footer(text) => visit(QuoteNode::Text(text))?,
            Block::Math(expression) => visit(QuoteNode::Math(expression))?,
            Block::Quote { blocks, credit } | Block::ExpandableQuote { blocks, credit } => {
                visit_blocks(blocks, visit)?;
                visit(QuoteNode::Text(credit))?;
            }
            Block::PullQuote { text, credit } => {
                visit(QuoteNode::Text(text))?;
                visit(QuoteNode::Text(credit))?;
            }
            Block::List(items) => {
                for item in items {
                    visit_blocks(&item.blocks, visit)?;
                }
            }
            Block::Table { cells, caption, .. } => {
                visit(QuoteNode::Text(caption))?;
                for cell in cells.iter().flatten() {
                    if let Some(text) = &cell.text {
                        visit(QuoteNode::Text(text))?;
                    }
                }
            }
            Block::Details {
                summary, blocks, ..
            } => {
                visit(QuoteNode::Text(summary))?;
                visit_blocks(blocks, visit)?;
            }
            Block::Collage { blocks, caption } | Block::Slideshow { blocks, caption } => {
                visit_blocks(blocks, visit)?;
                visit_caption(caption, visit)?;
            }
            Block::Media { caption, .. } | Block::Map { caption, .. } => {
                visit_caption(caption, visit)?;
            }
            Block::Anchor(_) | Block::Divider | Block::Buttons { .. } | Block::Thinking(_) => {}
        }
    }
    ControlFlow::Continue(())
}
fn visit_caption<'a, B>(
    caption: &'a Caption,
    visit: &mut impl FnMut(QuoteNode<'a>) -> ControlFlow<B>,
) -> ControlFlow<B> {
    visit(QuoteNode::Text(&caption.text))?;
    visit(QuoteNode::Text(&caption.credit))
}
fn flat_len(text: &RichText) -> u32 {
    match text {
        RichText::Plain(value)
        | RichText::Math(value)
        | RichText::Emoji {
            alternative: value, ..
        } => utf16_len(value) as u32,
        RichText::Concat(values) => values.iter().map(flat_len).sum(),
        RichText::Styled { text, .. }
        | RichText::Date { text, .. }
        | RichText::Link { text, .. }
        | RichText::Mention { text, .. }
        | RichText::Reference { text, .. } => flat_len(text),
        RichText::Button(button) => flat_len(&button.text),
        RichText::Anchor(_) => 0,
    }
}

fn slice_plain(value: &str, range: Range<u32>, size: u32) -> Result<RichText, ValidationError> {
    let selected = if range == (0..size) {
        value
    } else if value.len() == size as usize {
        // Only ASCII scalars occupy as many UTF-8 bytes as UTF-16 units.
        // The indexed length proves both boundaries without scanning a prefix.
        &value[range.start as usize..range.end as usize]
    } else {
        &value[utf16_byte_range(value, range)?]
    };
    Ok(RichText::Plain(selected.into()))
}

fn clip_atomic(value: &str, range: &Range<u32>, pos: &mut u32) -> Result<bool, ValidationError> {
    let start = *pos;
    *pos += utf16_len(value) as u32;
    let from = range.start.max(start);
    let to = range.end.min(*pos);
    if from >= to {
        Ok(false)
    } else if from == start && to == *pos {
        Ok(true)
    } else {
        Err(invalid(PARTIAL_ATOMIC))
    }
}

fn slice(
    text: &RichText,
    range: &Range<u32>,
    pos: &mut u32,
) -> Result<Option<RichText>, ValidationError> {
    Ok(match text {
        RichText::Plain(value) => {
            // Stop at the selection end instead of measuring the entire leaf
            // and then starting over to resolve the selected byte range.
            let local = range.start.saturating_sub(*pos)..(range.end - *pos);
            let (bytes, units) = utf16_prefix_range(value, local)?;
            *pos += units;
            (!bytes.is_empty()).then(|| RichText::plain(&value[bytes]))
        }
        RichText::Math(value)
        | RichText::Emoji {
            alternative: value, ..
        } => clip_atomic(value, range, pos)?.then(|| text.clone()),
        RichText::Concat(values) => {
            let mut parts = Vec::new();
            for value in values {
                if *pos >= range.end {
                    break;
                }
                if let Some(fragment) = slice(value, range, pos)? {
                    parts.push(fragment);
                }
            }
            (!parts.is_empty()).then_some(RichText::Concat(parts))
        }
        RichText::Styled { style, text } => slice(text, range, pos)?.map(|text| {
            if allowed(*style) {
                text.styled(*style)
            } else {
                text
            }
        }),
        RichText::Date {
            text,
            unix_time,
            format,
        } => slice(text, range, pos)?.map(|text| RichText::Date {
            text: Box::new(text),
            unix_time: *unix_time,
            format: format.clone(),
        }),
        RichText::Mention { text, .. }
        | RichText::Link { text, .. }
        | RichText::Reference { text, .. } => slice(text, range, pos)?,
        RichText::Button(button) => slice(&button.text, range, pos)?,
        RichText::Anchor(_) => None,
    })
}
