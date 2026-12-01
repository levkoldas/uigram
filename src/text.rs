//! Portable text and entities. Character limits count Unicode scalar values;
//! entity ranges and quote positions count UTF-16 code units.
use crate::model::{UserId, ValidationError};
use serde::{Deserialize, Serialize};
use std::{cmp::Reverse, fmt, ops::Range};

mod received;
#[cfg(any(feature = "bot-api", feature = "telegram"))]
pub(crate) use received::validate_opaque_ranges;
pub use received::{Received, ReceivedEntities};

/// Resource bound, including detected entities and custom emoji. Telegram's
/// separate limit of 100 manually formatted entities excludes those categories.
pub const MAX_ENTITIES: usize = 8192;
pub const MAX_FORMATTING_ENTITIES: usize = 100;
pub(crate) const MAX_QUOTE_CHARACTERS: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntityKind {
    Bold,
    Italic,
    Underline,
    Strike,
    Spoiler,
    Code,
    Pre {
        language: String,
    },
    Link {
        url: String,
    },
    Mention {
        user: UserId,
    },
    CustomEmoji {
        /// Opaque nonzero document ID; negative values are valid.
        document_id: i64,
    },
    BlockQuote {
        expandable: bool,
    },
    DateTime {
        unix_time: i32,
        format: String,
    },
    /// A literal @username, distinct from a user-ID mention.
    Username,
    Hashtag,
    Cashtag,
    BotCommand,
    Url,
    Email,
    Phone,
    /// Automatically detected by Telegram; explicit input does not force detection.
    BankCard,
    /// An automatically detected TON address. Its value is the covered text.
    TonAddress,
}

impl EntityKind {
    pub(crate) fn automatic(&self) -> bool {
        matches!(
            self,
            Self::Username
                | Self::Hashtag
                | Self::Cashtag
                | Self::BotCommand
                | Self::Url
                | Self::Email
                | Self::Phone
                | Self::BankCard
                | Self::TonAddress
        )
    }
    fn style(&self) -> bool {
        matches!(
            self,
            Self::Bold | Self::Italic | Self::Underline | Self::Strike | Self::Spoiler
        )
    }
    fn opaque(&self) -> bool {
        matches!(self, Self::Code | Self::Pre { .. } | Self::DateTime { .. })
    }
    fn quote_allowed(&self) -> bool {
        self.style() || matches!(self, Self::CustomEmoji { .. } | Self::DateTime { .. })
    }
    fn priority(&self) -> u8 {
        if matches!(self, Self::BlockQuote { .. }) {
            0
        } else if self.opaque() {
            1
        } else if self.style() {
            3
        } else {
            2
        }
    }
    fn validate(&self, length: u32) -> Result<(), ValidationError> {
        match self {
            Self::Mention { user } if user.0 <= 0 => Err(ValidationError::InvalidId),
            Self::CustomEmoji { document_id } if *document_id == 0 => {
                Err(ValidationError::InvalidId)
            }
            Self::Pre { language }
                if language.len() > 128 || language.chars().any(char::is_control) =>
            {
                Err(ValidationError::EntityMetadata("invalid language name"))
            }
            Self::Link { url } => validate_url(url, &["http", "https", "tg", "mailto", "tel"]),
            Self::DateTime { unix_time, format } => {
                if *unix_time < 0 {
                    return Err(ValidationError::DateTime);
                }
                date_format(format)?;
                // Telegram counts date labels in UTF-16, not Unicode scalars.
                let maximum = if format.is_empty() { 127 } else { 31 };
                if length > maximum {
                    return Err(ValidationError::EntityMetadata(
                        "date-time label exceeds its UTF-16 length limit",
                    ));
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entity {
    pub offset: u32,
    pub length: u32,
    pub kind: EntityKind,
}

/// A validated entity and its half-open UTF-8 byte range in the source text.
pub struct Span<'a> {
    pub entity: &'a Entity,
    pub bytes: Range<usize>,
}

/// Plain text with optional UTF-16 entities. [`fmt::Write`] appends unstyled
/// text without changing the ranges already present. Validate before sending.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Text {
    pub plain: String,
    pub entities: Vec<Entity>,
}

impl Text {
    pub fn plain(value: impl Into<String>) -> Self {
        Self {
            plain: value.into(),
            entities: Vec::new(),
        }
    }
    /// Append literal text. Final validation checks size and formatting limits.
    pub fn push(&mut self, value: &str, style: Option<EntityKind>) {
        if let Some(kind) = style
            && !value.is_empty()
        {
            let offset = u32::try_from(utf16_len(&self.plain)).unwrap_or(u32::MAX);
            let length = u32::try_from(utf16_len(value)).unwrap_or(u32::MAX);
            self.entities.push(Entity {
                offset,
                length,
                kind,
            });
        }
        self.plain.push_str(value);
    }

    /// Deterministic validation; never trims, splits or drops supplied formatting.
    /// Source characters and entity UTF-16 units deliberately use different counts.
    pub fn validate(
        &self,
        max_characters: usize,
        allow_empty: bool,
    ) -> Result<(), ValidationError> {
        self.check_spans(max_characters, allow_empty, None)
    }

    /// Validate outgoing text and resolve its entities to UTF-8 byte ranges.
    /// Spans borrow the original entities and are ordered by start, with outer
    /// ranges first. Equal ranges use entity priority and then input order.
    /// This does not check transport-specific or rolling date restrictions.
    ///
    /// For C scalars and E entities, time is O(C + E) when already in span
    /// order or O(C + E log E) otherwise. Only unordered entities need
    /// O(E) scratch space; the nesting stack has fixed size.
    pub fn validated_spans(
        &self,
        max_characters: usize,
        allow_empty: bool,
    ) -> Result<Vec<Span<'_>>, ValidationError> {
        let mut spans = Vec::new();
        self.check_spans(max_characters, allow_empty, Some(&mut spans))?;
        Ok(spans)
    }

    fn check_spans<'a>(
        &'a self,
        max_characters: usize,
        allow_empty: bool,
        spans: Option<&mut Vec<Span<'a>>>,
    ) -> Result<(), ValidationError> {
        check_text_length(&self.plain, max_characters, allow_empty)?;
        if self.plain.contains('\0') {
            return Err(ValidationError::TextNul);
        }
        self.check_entities(spans)
    }

    fn check_entities<'a>(
        &'a self,
        mut spans: Option<&mut Vec<Span<'a>>>,
    ) -> Result<(), ValidationError> {
        if self.entities.len() > MAX_ENTITIES {
            return Err(ValidationError::EntityCount {
                actual: self.entities.len(),
                maximum: MAX_ENTITIES,
            });
        }
        if self.entities.len() > MAX_FORMATTING_ENTITIES {
            let manual = self
                .entities
                .iter()
                .filter(|e| {
                    !e.kind.automatic() && !matches!(e.kind, EntityKind::CustomEmoji { .. })
                })
                .count();
            if manual > MAX_FORMATTING_ENTITIES {
                return Err(ValidationError::EntityCount {
                    actual: manual,
                    maximum: MAX_FORMATTING_ENTITIES,
                });
            }
        }
        if self.entities.is_empty() {
            return Ok(());
        }
        // Preserve the protocol's signed UTF-16 bound without counting
        // unreferenced units when the UTF-8 length already fits.
        let max_units = i32::MAX as usize;
        if self.plain.len() > max_units && utf16_len(&self.plain) > max_units {
            return Err(ValidationError::EntityBounds);
        }
        let span_key = |entity: &Entity| {
            (
                entity.offset,
                Reverse(entity.offset + entity.length),
                entity.kind.priority(),
            )
        };
        let mut previous = None;
        let mut in_order = true;
        for entity in &self.entities {
            if entity.length == 0 || entity.offset.saturating_add(entity.length) > i32::MAX as u32 {
                return Err(ValidationError::EntityBounds);
            }
            if in_order {
                let key = span_key(entity);
                in_order = previous.is_none_or(|previous| previous <= key);
                previous = Some(key);
            }
        }
        // Appending styled fragments produces span order. Only materialize a
        // permutation when needed; the input index breaks ties.
        let mut order = Vec::new();
        if !in_order {
            order = (0..self.entities.len()).collect();
            order.sort_unstable_by_key(|&index| (span_key(&self.entities[index]), index));
        }
        if let Some(spans) = spans.as_mut() {
            spans.reserve_exact(self.entities.len());
        }

        // Valid intervals are nested or disjoint. Keep only ancestors on the
        // stack; a span with no overlapping successor can be closed immediately.
        let mut offsets = Utf16Offsets::new(&self.plain);
        let mut open = [const { None::<OpenSpan<'_>> }; MAX_NESTED_SPANS];
        let mut depth = 0;
        let mut ordered = self
            .entities
            .iter()
            .enumerate()
            .map(|(index, entity)| {
                (
                    index,
                    order.get(index).map_or(entity, |&i| &self.entities[i]),
                )
            })
            .peekable();
        while let Some((index, entity)) = ordered.next() {
            while depth != 0 {
                let Some(parent) = open[depth - 1].take_if(|parent| parent.end <= entity.offset)
                else {
                    break;
                };
                depth -= 1;
                parent.finish(&mut offsets, &mut spans)?;
            }
            let start = offsets.byte_at(entity.offset)?;
            let end = entity.offset + entity.length;
            entity.kind.validate(entity.length)?;
            for parent in open[..depth].iter().flatten() {
                if end > parent.end || !can_nest(parent.kind, &entity.kind) {
                    return Err(ValidationError::EntityNesting);
                }
            }
            if let Some(spans) = spans.as_mut() {
                spans.push(Span {
                    entity,
                    bytes: start..start,
                });
            }
            let span = OpenSpan {
                kind: &entity.kind,
                end,
                index,
            };
            if ordered.peek().is_some_and(|(_, next)| next.offset < end) {
                *open.get_mut(depth).ok_or(ValidationError::EntityNesting)? = Some(span);
                depth += 1;
            } else {
                span.finish(&mut offsets, &mut spans)?;
            }
        }
        for span in open[..depth].iter_mut().rev().filter_map(Option::take) {
            span.finish(&mut offsets, &mut spans)?;
        }
        Ok(())
    }

    pub fn validate_quote(&self) -> Result<(), ValidationError> {
        self.validate(MAX_QUOTE_CHARACTERS, true)?;
        if self.entities.iter().any(|e| !e.kind.quote_allowed()) {
            return Err(ValidationError::EntityContext);
        }
        Ok(())
    }

    /// Check Telegram's rolling date bound at adapter preflight time. Keeping the
    /// clock explicit preserves deterministic planning and testable boundaries.
    pub fn validate_dates_at(&self, unix_time: u64) -> Result<(), ValidationError> {
        for entity in &self.entities {
            if let EntityKind::DateTime {
                unix_time: date, ..
            } = entity.kind
            {
                validate_date_at(date, unix_time)?;
            }
        }
        Ok(())
    }

    /// Extract a quote using UTF-16 positions. Allowed styles are clipped; an
    /// emoji/date entity must be included whole. Non-quote entity types are omitted
    /// because Telegram excludes them from quote comparison.
    pub fn quote(&self, range: Range<u32>) -> Result<Self, ValidationError> {
        self.validate(4096, false)?;
        let bytes = utf16_byte_range(&self.plain, range.clone())?;
        let selected = &self.plain[bytes];
        check_text_length(selected, MAX_QUOTE_CHARACTERS, true)?;
        let mut entities = Vec::new();
        for entity in &self.entities {
            if !entity.kind.quote_allowed() {
                continue;
            }
            let from = entity.offset.max(range.start);
            let to = (entity.offset + entity.length).min(range.end);
            if from >= to {
                continue;
            }
            if !entity.kind.style()
                && (from != entity.offset || to != entity.offset + entity.length)
            {
                return Err(ValidationError::EntityBounds);
            }
            entities.push(Entity {
                offset: from - range.start,
                length: to - from,
                kind: entity.kind.clone(),
            });
        }
        // Intersecting validated spans with one scalar-aligned range preserves
        // nesting and disjointness. Atomic entities keep their original length
        // and metadata, and no count or size can grow.
        Ok(Self {
            plain: selected.into(),
            entities,
        })
    }
}

pub(crate) fn check_text_length(
    text: &str,
    maximum: usize,
    allow_empty: bool,
) -> Result<(), ValidationError> {
    if text.is_empty() && !allow_empty {
        return Err(ValidationError::TextLength { actual: 0, maximum });
    }
    // Every scalar consumes at least one UTF-8 byte. Count only when the
    // slice might exceed the limit, keeping exact counts in diagnostics.
    if text.len() > maximum {
        let actual = text.chars().count();
        if actual > maximum {
            return Err(ValidationError::TextLength { actual, maximum });
        }
    }
    Ok(())
}

fn can_nest(parent: &EntityKind, child: &EntityKind) -> bool {
    if std::mem::discriminant(parent) == std::mem::discriminant(child) {
        return false;
    }
    if parent.opaque() {
        return false;
    }
    if child.opaque() {
        return matches!(parent, EntityKind::BlockQuote { .. });
    }
    if matches!(parent, EntityKind::BlockQuote { .. }) {
        return !matches!(child, EntityKind::BlockQuote { .. });
    }
    parent.style() || child.style()
}

// A nesting chain can contain each of the five styles once, one block
// quote, and at most one other entity: two non-style, non-quote kinds
// cannot nest. An opaque entity cannot contain another span.
const MAX_NESTED_SPANS: usize = 7;

struct OpenSpan<'a> {
    kind: &'a EntityKind,
    end: u32,
    index: usize,
}

impl OpenSpan<'_> {
    fn finish(
        self,
        offsets: &mut Utf16Offsets<'_>,
        spans: &mut Option<&mut Vec<Span<'_>>>,
    ) -> Result<(), ValidationError> {
        let end = offsets.byte_at(self.end)?;
        if let Some(spans) = spans {
            spans[self.index].bytes.end = end;
        }
        Ok(())
    }
}

const ASCII_SCAN_MIN_BYTES: usize = 32;

/// Count [Telegram's UTF-16 units](https://core.telegram.org/api/entities#computing-entity-length)
/// in O(n) time and O(1) space without transcoding the UTF-8 input.
pub(crate) fn utf16_len(text: &str) -> usize {
    // Skip the separate ASCII scan for short labels and styled fragments.
    if text.len() < ASCII_SCAN_MIN_BYTES {
        return text.chars().map(char::len_utf16).sum();
    }
    if text.is_ascii() {
        return text.len();
    }

    const WORD_BYTES: usize = size_of::<usize>();
    const BYTE_LSBS: usize = usize::from_ne_bytes([1; WORD_BYTES]);
    let (words, tail) = text.as_bytes().as_chunks::<WORD_BYTES>();
    let mut total = 0;
    // Count one unit per UTF-8 leading byte and one extra for each four-byte
    // sequence. At most two units per byte let 127 words accumulate without
    // carrying between byte lanes, even when a scalar straddles two words.
    for chunk in words.chunks(127) {
        let mut lanes = 0;
        for word in chunk {
            let word = usize::from_ne_bytes(*word);
            let leading = (!(word >> 7) | (word >> 6)) & BYTE_LSBS;
            let supplementary = (word >> 7) & (word >> 6) & (word >> 5) & (word >> 4) & BYTE_LSBS;
            lanes += leading + supplementary;
        }
        total += lanes
            .to_ne_bytes()
            .into_iter()
            .map(usize::from)
            .sum::<usize>();
    }
    total
        + tail
            .iter()
            .map(|&byte| usize::from(byte & 0xc0 != 0x80) + usize::from(byte >= 0xf0))
            .sum::<usize>()
}

#[derive(Clone)]
struct Utf16Offsets<'a> {
    chars: std::str::Chars<'a>,
    text_len: usize,
    units: u32,
}

impl<'a> Utf16Offsets<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            chars: text.chars(),
            text_len: text.len(),
            units: 0,
        }
    }

    /// Advance to a scalar boundary; also rejects offsets inside a surrogate pair.
    fn byte_at(&mut self, wanted: u32) -> Result<usize, ValidationError> {
        // The remaining bytes upper-bound the remaining UTF-16 units.
        if wanted.saturating_sub(self.units) as usize > self.chars.as_str().len() {
            return Err(ValidationError::EntityBounds);
        }
        let byte = self.byte_at_or_end(wanted)?;
        if self.units < wanted {
            return Err(ValidationError::EntityBounds);
        }
        Ok(byte)
    }

    fn byte_at_or_end(&mut self, wanted: u32) -> Result<usize, ValidationError> {
        let mut remaining = wanted
            .checked_sub(self.units)
            .ok_or(ValidationError::EntityBounds)?;
        while remaining as usize >= ASCII_SCAN_MIN_BYTES {
            let rest = self.chars.as_str();
            // At a scalar boundary the UTF-16 length cannot exceed the
            // UTF-8 byte length, so this bulk step cannot pass the target.
            let end = rest.floor_char_boundary(remaining as usize);
            let (prefix, tail) = rest.split_at(end);
            let units = utf16_len(prefix) as u32;
            self.units += units;
            remaining -= units;
            self.chars = tail.chars();
            if tail.is_empty() {
                return Ok(self.text_len);
            }
        }
        while self.units < wanted {
            let Some(ch) = self.chars.next() else {
                break;
            };
            self.units = self
                .units
                .checked_add(ch.len_utf16() as u32)
                .ok_or(ValidationError::EntityBounds)?;
        }
        if self.units > wanted {
            return Err(ValidationError::EntityBounds);
        }
        Ok(self.text_len - self.chars.as_str().len())
    }
}

pub(crate) fn utf16_byte_range(
    text: &str,
    range: Range<u32>,
) -> Result<Range<usize>, ValidationError> {
    // A UTF-16 offset cannot exceed the UTF-8 byte length.
    if range.end as usize > text.len() {
        return Err(ValidationError::EntityBounds);
    }
    let end = range.end;
    let (bytes, units) = utf16_prefix_range(text, range)?;
    if units < end {
        return Err(ValidationError::EntityBounds);
    }
    Ok(bytes)
}

/// Resolve a range within a rich-text leaf, clamping at its end if necessary.
/// Return the bytes and the number of UTF-16 units advanced from the start of
/// the leaf. An offset inside a surrogate pair is never clamped.
pub(crate) fn utf16_prefix_range(
    text: &str,
    range: Range<u32>,
) -> Result<(Range<usize>, u32), ValidationError> {
    if range.start > range.end {
        return Err(ValidationError::EntityBounds);
    }
    // Within an ASCII prefix the byte and UTF-16 offsets agree.
    let end = (range.end as usize).min(text.len());
    if text.as_bytes()[..end].is_ascii() {
        return Ok(((range.start as usize).min(end)..end, end as u32));
    }
    let mut offsets = Utf16Offsets::new(text);
    let start = offsets.byte_at_or_end(range.start)?;
    let end = offsets.byte_at_or_end(range.end)?;
    Ok((start..end, offsets.units))
}

pub(crate) fn validate_url(value: &str, schemes: &[&str]) -> Result<(), ValidationError> {
    if value.is_empty() || value.len() > 8192 || value.chars().any(char::is_control) {
        return Err(ValidationError::EntityMetadata("invalid URL"));
    }
    let parsed =
        url::Url::parse(value).map_err(|_| ValidationError::EntityMetadata("invalid URL"))?;
    if !schemes.contains(&parsed.scheme())
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return Err(ValidationError::EntityMetadata(
            "unsupported URL scheme or credentials",
        ));
    }
    Ok(())
}

/// Canonical Bot API grammar: `r|w?[dD]?[tT]?`, shared with rich text.
pub(crate) fn date_format(format: &str) -> Result<[bool; 6], ValidationError> {
    if format == "r" {
        return Ok([true, false, false, false, false, false]);
    }
    let mut chars = format.chars().peekable();
    let mut flags = [false; 6];
    if chars.next_if_eq(&'w').is_some() {
        flags[5] = true;
    }
    if chars.next_if_eq(&'d').is_some() {
        flags[3] = true;
    } else if chars.next_if_eq(&'D').is_some() {
        flags[4] = true;
    }
    if chars.next_if_eq(&'t').is_some() {
        flags[1] = true;
    } else if chars.next_if_eq(&'T').is_some() {
        flags[2] = true;
    }
    if chars.next().is_some() {
        return Err(ValidationError::DateTime);
    }
    Ok(flags)
}

pub(crate) fn validate_date_at(date: i32, now: u64) -> Result<(), ValidationError> {
    if date < 0 || date as u64 > now.saturating_add(1098 * 86400) {
        return Err(ValidationError::DateTime);
    }
    Ok(())
}

pub(crate) fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

impl fmt::Write for Text {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.plain.push_str(value);
        Ok(())
    }
}

impl From<&str> for Text {
    fn from(value: &str) -> Self {
        Self::plain(value)
    }
}
impl From<String> for Text {
    fn from(value: String) -> Self {
        Self::plain(value)
    }
}
