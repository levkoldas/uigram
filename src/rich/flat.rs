use super::{Link, MAX_CHARACTERS, RichText, Style, invalid};
use crate::{
    model::ValidationError,
    text::{EntityKind, Span, Text},
};
use std::{iter::Peekable, ops::Range};

impl TryFrom<&Text> for RichText {
    type Error = ValidationError;

    /// Translate portable inline entities without discarding unsupported
    /// formatting. Message- and transport-specific restrictions still apply.
    /// Uses [Telegram's UTF-16 endpoints](https://core.telegram.org/api/entities).
    /// Time is O(C + E log E) and space O(E + D) excluding the output, for
    /// C scalars, E entities and a maximum nesting depth D.
    fn try_from(value: &Text) -> Result<Self, Self::Error> {
        let mut spans = value
            .validated_spans(MAX_CHARACTERS, true)?
            .into_iter()
            .peekable();
        convert(&value.plain, 0, value.plain.len(), &mut spans)
    }
}

// Validated spans are bounded in depth, nested or disjoint, and outermost first.
// Only allocate a parts vector when there is more than one part to retain.
fn convert<'a>(
    source: &str,
    start: usize,
    end: usize,
    spans: &mut Peekable<impl Iterator<Item = Span<'a>>>,
) -> Result<RichText, ValidationError> {
    let Some(first) = spans.next_if(|span| span.bytes.start < end) else {
        return Ok(RichText::plain(&source[start..end]));
    };
    let leading = &source[start..first.bytes.start];
    let mut cursor = first.bytes.end;
    let first = convert_span(source, first, spans)?;
    if leading.is_empty() && cursor == end {
        return Ok(first);
    }

    let mut parts = Vec::new();
    if !leading.is_empty() {
        parts.push(RichText::plain(leading));
    }
    parts.push(first);
    // An endpoint equal to the next start is disjoint, not nested.
    while let Some(span) = spans.next_if(|span| span.bytes.start < end) {
        if cursor < span.bytes.start {
            parts.push(RichText::plain(&source[cursor..span.bytes.start]));
        }
        cursor = span.bytes.end;
        parts.push(convert_span(source, span, spans)?);
    }
    if cursor < end {
        parts.push(RichText::plain(&source[cursor..end]));
    }
    Ok(RichText::Concat(parts))
}

fn convert_span<'a>(
    source: &str,
    span: Span<'a>,
    spans: &mut Peekable<impl Iterator<Item = Span<'a>>>,
) -> Result<RichText, ValidationError> {
    use EntityKind as E;
    let kind = &span.entity.kind;
    if let E::CustomEmoji { document_id } = kind {
        return custom_emoji(source, span.bytes, *document_id, spans);
    }
    // Reject unsupported wrappers before converting and then discarding
    // their contents, and copy metadata only after the child succeeds.
    let mut child = || convert(source, span.bytes.start, span.bytes.end, spans);
    if let Some(style) = style(kind) {
        return Ok(child()?.styled(style));
    }
    Ok(match kind {
        E::Mention { user } => RichText::Mention {
            text: Box::new(child()?),
            user: *user,
        },
        E::DateTime { unix_time, format } => RichText::Date {
            text: Box::new(child()?),
            unix_time: *unix_time,
            format: format.clone(),
        },
        E::Link { url }
            if url
                .trim_ascii_start()
                .split_once(':')
                .is_some_and(|(scheme, _)| {
                    ["http", "https", "tg"]
                        .iter()
                        .any(|allowed| scheme.eq_ignore_ascii_case(allowed))
                }) =>
        {
            RichText::Link {
                text: Box::new(child()?),
                target: Link::Url(url.clone()),
            }
        }
        _ => return Err(unrepresentable()),
    })
}

fn unrepresentable() -> ValidationError {
    invalid("entity has no portable inline rich representation")
}

fn style(kind: &EntityKind) -> Option<Style> {
    use EntityKind as E;
    Some(match kind {
        E::Bold => Style::Bold,
        E::Italic => Style::Italic,
        E::Underline => Style::Underline,
        E::Strike => Style::Strike,
        E::Spoiler => Style::Spoiler,
        E::Code => Style::Code,
        _ => return None,
    })
}

fn custom_emoji<'a>(
    source: &str,
    bytes: Range<usize>,
    document_id: i64,
    spans: &mut Peekable<impl Iterator<Item = Span<'a>>>,
) -> Result<RichText, ValidationError> {
    // A validated child of an emoji is a style. Preserve styles that cover
    // the whole glyph without constructing a partial alternative tree.
    if let Some(span) = spans.next_if(|span| span.bytes.start < bytes.end) {
        if span.bytes != bytes {
            return Err(unrepresentable());
        }
        let style = style(&span.entity.kind).expect("validated custom emoji child is a style");
        return Ok(custom_emoji(source, bytes, document_id, spans)?.styled(style));
    }
    Ok(RichText::Emoji {
        document_id,
        alternative: source[bytes].into(),
    })
}
