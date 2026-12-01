use super::*;
use crate::{
    model::MediaKind as FileKind,
    received_media::{File, Identity, NativeResource},
};
use std::num::NonZeroI64;

const _: () = assert!(MAX_ATTACHMENTS <= u64::BITS as usize);
const MISSING_ATTACHMENT: u8 = u8::MAX;

impl Received {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.bot.0 <= 0
            || !raw_valid(&self.raw, self.protocol, MAX_BYTES)
            || self.attachments.len() > MAX_ATTACHMENTS
            || self.protocol == Protocol::BotApi
                && (self.partial.is_some() || self.origin.is_some())
            || self
                .origin
                .is_some_and(|(p, id)| p.bare_id() <= 0 || id.0 <= 0)
        {
            return Err(invalid());
        }
        let mut check = Check {
            received: self,
            attachment_positions: [MISSING_ATTACHMENT; MAX_ATTACHMENTS],
            http_references: 0,
            budget: Budget::default(),
        };
        let mut attachment_bytes = 0usize;
        for (position, attachment) in self.attachments.iter().enumerate() {
            check.identity(&attachment.id)?;
            let media = attachment.media.as_ref();
            if media.bot != self.bot
                || media.protocol != self.protocol
                || media.origin != self.origin
                || media.protected != self.protected
                || media.raw.format != self.raw.format
            {
                return Err(invalid());
            }
            media.validate()?;
            let native = match attachment.id {
                AttachmentId::Photo(id) => Some((NativeResource::Photo, id)),
                AttachmentId::Document(id) => Some((NativeResource::Document, id)),
                AttachmentId::Http(_) => None,
            };
            if let Some((expected_resource, expected_id)) = native {
                if (media.kind == FileKind::Photo) != (expected_resource == NativeResource::Photo) {
                    return Err(invalid());
                }
                for file in &media.files {
                    match &file.identity {
                        Identity::Native { resource, id, .. }
                            if (*resource, *id) != (expected_resource, expected_id) =>
                        {
                            return Err(invalid());
                        }
                        Identity::Unavailable {
                            native_id: Some(id),
                            ..
                        } if *id != expected_id => {
                            return Err(invalid());
                        }
                        _ => {}
                    }
                }
            }
            attachment_bytes = attachment_bytes
                .checked_add(media.raw.bytes.len())
                .ok_or_else(invalid)?;
            if attachment_bytes > MAX_BYTES {
                return Err(invalid());
            }
            if let AttachmentId::Http(slot) = attachment.id {
                if std::mem::replace(
                    &mut check.attachment_positions[slot as usize],
                    position as u8,
                ) != MISSING_ATTACHMENT
                {
                    return Err(invalid());
                }
            } else {
                check.attachment_positions[position] = position as u8;
            }
        }
        if self.protocol == Protocol::Native {
            let positions = &mut check.attachment_positions[..self.attachments.len()];
            let id_at = |&position: &u8| &self.attachments[usize::from(position)].id;
            positions.sort_unstable_by_key(id_at);
            if positions.array_windows().any(|[a, b]| id_at(a) == id_at(b)) {
                return Err(invalid());
            }
        }
        check.blocks(&self.blocks, 1)?;
        if self.protocol == Protocol::BotApi
            && check.http_references.count_ones() as usize != self.attachments.len()
        {
            return Err(invalid());
        }
        Ok(())
    }
    pub fn validate_for(&self, bot: BotId) -> Result<(), ValidationError> {
        if self.bot != bot {
            return Err(invalid());
        }
        self.validate()
    }
    /// Resolve a reference from this validated observation without guessing
    /// from another media namespace. A native reference may have no catalog row.
    pub fn attachment(&self, id: &AttachmentId) -> Option<&Media> {
        self.attachments
            .iter()
            .find(|a| &a.id == id)
            .map(|a| a.media.as_ref())
    }
}
fn raw_valid(raw: &RawUpdate, p: Protocol, limit: usize) -> bool {
    !raw.bytes.is_empty()
        && raw.bytes.len() <= limit
        && matches!(
            (p, &raw.format),
            (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                | (Protocol::BotApi, RawFormat::BotApi)
        )
}
struct Check<'a> {
    received: &'a Received,
    // HTTP uses a direct slot table; native uses the prefix sorted by ID.
    // Each entry refers to a row in the original, unmodified observation.
    attachment_positions: [u8; MAX_ATTACHMENTS],
    http_references: u64,
    budget: Budget,
}
impl Check<'_> {
    fn identity(&self, id: &AttachmentId) -> Result<(), ValidationError> {
        match id {
            AttachmentId::Photo(id) | AttachmentId::Document(id)
                if self.received.protocol == Protocol::Native && *id != 0 =>
            {
                Ok(())
            }
            AttachmentId::Http(id)
                if self.received.protocol == Protocol::BotApi && *id < MAX_ATTACHMENTS as u32 =>
            {
                Ok(())
            }
            _ => Err(invalid()),
        }
    }

    fn native_reference(&self, id: &AttachmentId, kind: MediaKind) -> Result<(), ValidationError> {
        if !matches!(
            (id, kind),
            (AttachmentId::Photo(_), MediaKind::Photo)
                | (
                    AttachmentId::Document(_),
                    MediaKind::Video | MediaKind::Audio | MediaKind::Document
                )
        ) {
            return Err(invalid());
        }
        // Video and audio page blocks are also used for animations and voice
        // notes respectively. A missing or empty catalog entry gives no type
        // evidence for the document and cannot supply a reusable identity.
        let attachments = &self.received.attachments;
        let ordered = &self.attachment_positions[..attachments.len()];
        let Ok(index) =
            ordered.binary_search_by(|&position| attachments[usize::from(position)].id.cmp(id))
        else {
            return Ok(());
        };
        let media = &attachments[usize::from(ordered[index])].media;
        if media.kind != kind.file_kind()
            && !matches!(
                (kind, media.kind),
                (MediaKind::Video, FileKind::Animation) | (MediaKind::Audio, FileKind::Voice)
            )
            && !matches!(
                media.files.as_slice(),
                [File {
                    identity: Identity::Unavailable {
                        native_id: Some(_),
                        selector: None,
                    },
                    ..
                }]
            )
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn http_reference(
        &mut self,
        slot: u32,
        kind: MediaKind,
        spoiler: Option<bool>,
    ) -> Result<(), ValidationError> {
        let position = usize::from(self.attachment_positions[slot as usize]);
        let Some(attachment) = self.received.attachments.get(position) else {
            return Err(invalid());
        };
        let bit = 1u64 << slot;
        if attachment.media.kind != kind.file_kind()
            || attachment.media.spoiler != spoiler
            || self.http_references & bit != 0
        {
            return Err(invalid());
        }
        self.http_references |= bit;
        Ok(())
    }

    fn raw(&mut self, raw: &RawUpdate) -> Result<(), ValidationError> {
        if raw.format != self.received.raw.format
            || !raw_valid(raw, self.received.protocol, MAX_VALUE_BYTES)
        {
            return Err(invalid());
        }
        self.budget.bytes(&raw.bytes)
    }
    fn text(&mut self, text: &Text, depth: usize) -> Result<(), ValidationError> {
        self.budget.node(depth)?;
        match text {
            Text::Empty => {}
            Text::Plain(s) | Text::Math(s) => self.budget.string(s)?,
            Text::Concat(v) => {
                for t in v {
                    self.text(t, depth + 1)?;
                }
            }
            Text::Styled { text, .. } => self.text(text, depth + 1)?,
            Text::Classified { text, target, .. } => {
                self.text(text, depth + 1)?;
                self.budget.optional(target)?;
            }
            Text::Link {
                kind,
                text,
                target,
                webpage,
            } => {
                if webpage.is_some()
                    && (*kind != LinkKind::Url || self.received.protocol != Protocol::Native)
                {
                    return Err(invalid());
                }
                self.budget.string(target)?;
                self.text(text, depth + 1)?;
            }
            Text::Mention { text, user } => {
                if user.0 <= 0 {
                    return Err(invalid());
                }
                self.text(text, depth + 1)?;
            }
            Text::Date { text, format, .. } => {
                self.text(text, depth + 1)?;
                self.budget.string(format)?;
            }
            Text::Emoji { id, alternative } => {
                // Both the native long and the Bot API decimal string carry
                // a signed document ID; only zero is a sentinel.
                if id.len() > 20 || id.starts_with('+') || id.parse::<NonZeroI64>().is_err() {
                    return Err(invalid());
                }
                self.budget.string(id)?;
                self.budget.string(alternative)?;
            }
            Text::Image {
                document,
                width,
                height,
            } => {
                if self.received.protocol != Protocol::Native
                    || *document == 0
                    || *width <= 0
                    || *height <= 0
                {
                    return Err(invalid());
                }
                self.native_reference(&AttachmentId::Document(*document), MediaKind::Document)?;
            }
            Text::Anchor { name, text } => {
                self.budget.string(name)?;
                if let Some(t) = text {
                    self.text(t, depth + 1)?;
                }
            }
            Text::Reference { name, text } => {
                self.budget.string(name)?;
                self.text(text, depth + 1)?;
            }
            Text::Diff { text, old_text } => {
                if self.received.protocol != Protocol::Native {
                    return Err(invalid());
                }
                self.text(text, depth + 1)?;
                self.text(old_text, depth + 1)?;
            }
            Text::Button(b) => self.button(b, depth + 1)?,
            Text::Unknown(raw) => self.raw(raw)?,
        }
        Ok(())
    }
    fn optional_text(&mut self, t: &Option<Text>, d: usize) -> Result<(), ValidationError> {
        if let Some(t) = t {
            self.text(t, d)?;
        }
        Ok(())
    }
    fn caption(&mut self, c: &Option<Caption>, d: usize) -> Result<(), ValidationError> {
        if let Some(c) = c {
            self.budget.node(d)?;
            self.text(&c.text, d + 1)?;
            self.optional_text(&c.credit, d + 1)?;
        }
        Ok(())
    }
    fn button(&mut self, b: &Button, d: usize) -> Result<(), ValidationError> {
        self.budget.node(d)?;
        self.text(&b.text, d + 1)?;
        self.budget
            .inline_action(&b.action, self.received.protocol, &self.received.raw.format)?;
        match &b.style {
            Some(ButtonStyle::Native { .. }) if self.received.protocol != Protocol::Native => {
                return Err(invalid());
            }
            Some(ButtonStyle::BotApi(s)) => {
                if self.received.protocol != Protocol::BotApi {
                    return Err(invalid());
                }
                self.budget.string(s)?;
            }
            _ => {}
        }
        Ok(())
    }
    fn blocks(&mut self, blocks: &[Block], d: usize) -> Result<(), ValidationError> {
        for b in blocks {
            self.block(b, d)?;
        }
        Ok(())
    }
    fn block(&mut self, b: &Block, d: usize) -> Result<(), ValidationError> {
        self.budget.node(d)?;
        match b {
            Block::Paragraph(t) | Block::Footer(t) | Block::Thinking(t) => self.text(t, d + 1)?,
            Block::Heading { size, text } => {
                if !(1..=6).contains(size) {
                    return Err(invalid());
                }
                self.text(text, d + 1)?;
            }
            Block::Pre { text, language } => {
                self.text(text, d + 1)?;
                self.budget.optional(language)?;
            }
            Block::Divider => {}
            Block::Math(s) | Block::Anchor(s) => self.budget.string(s)?,
            Block::List { items, ordered } => {
                if let Some(order) = ordered {
                    if self.received.protocol != Protocol::Native {
                        return Err(invalid());
                    }
                    self.budget.optional(&order.numbering)?;
                }
                for i in items {
                    self.budget.node(d + 1)?;
                    self.budget.optional(&i.label)?;
                    self.budget.optional(&i.numbering)?;
                    self.blocks(&i.blocks, d + 2)?;
                }
            }
            Block::Quote { blocks, credit } => {
                self.blocks(blocks, d + 1)?;
                self.optional_text(credit, d + 1)?;
            }
            Block::ExpandableQuote { blocks, credit } => {
                if self.received.protocol != Protocol::BotApi {
                    return Err(invalid());
                }
                self.blocks(blocks, d + 1)?;
                self.optional_text(credit, d + 1)?;
            }
            Block::TextQuote {
                kind,
                text,
                credit,
                collapsed,
            } => {
                if (*kind == QuoteKind::NativeBlock || collapsed.is_some())
                    && self.received.protocol != Protocol::Native
                {
                    return Err(invalid());
                }
                self.text(text, d + 1)?;
                self.optional_text(credit, d + 1)?;
            }
            Block::Collage { blocks, caption } | Block::Slideshow { blocks, caption } => {
                self.blocks(blocks, d + 1)?;
                self.caption(caption, d + 1)?;
            }
            Block::Table { rows, caption, .. } => {
                self.optional_text(caption, d + 1)?;
                for row in rows {
                    self.budget.node(d + 1)?;
                    for c in row {
                        self.budget.node(d + 2)?;
                        self.optional_text(&c.text, d + 3)?;
                        if c.colspan.is_some_and(|v| v <= 0) || c.rowspan.is_some_and(|v| v <= 0) {
                            return Err(invalid());
                        }
                        match &c.alignment {
                            CellAlignment::Native { .. }
                                if self.received.protocol != Protocol::Native =>
                            {
                                return Err(invalid());
                            }
                            CellAlignment::BotApi {
                                horizontal,
                                vertical,
                            } => {
                                if self.received.protocol != Protocol::BotApi {
                                    return Err(invalid());
                                }
                                self.budget.string(horizontal)?;
                                self.budget.string(vertical)?;
                            }
                            _ => {}
                        }
                    }
                }
            }
            Block::Details { title, blocks, .. } => {
                self.text(title, d + 1)?;
                self.blocks(blocks, d + 1)?;
            }
            Block::Map {
                latitude,
                longitude,
                zoom,
                width,
                height,
                caption,
            } => {
                if latitude.get().abs() > 90.0
                    || longitude.get().abs() > 180.0
                    || *zoom < 0
                    || *width <= 0
                    || *height <= 0
                {
                    return Err(invalid());
                }
                self.caption(caption, d + 1)?;
            }
            Block::Buttons { buttons, alignment } => {
                match alignment {
                    Alignment::Native { .. } if self.received.protocol != Protocol::Native => {
                        return Err(invalid());
                    }
                    Alignment::BotApi(v) => {
                        if self.received.protocol != Protocol::BotApi {
                            return Err(invalid());
                        }
                        self.budget.optional(v)?;
                    }
                    _ => {}
                }
                for b in buttons {
                    self.button(b, d + 1)?;
                }
            }
            Block::Media {
                kind,
                attachment,
                caption,
                spoiler,
                autoplay,
                looping,
                url,
                webpage,
            } => {
                self.identity(attachment)?;
                match *attachment {
                    AttachmentId::Http(slot) => {
                        if autoplay.is_some()
                            || looping.is_some()
                            || url.is_some()
                            || webpage.is_some()
                        {
                            return Err(invalid());
                        }
                        self.http_reference(slot, *kind, *spoiler)?;
                    }
                    _ => {
                        if *kind != MediaKind::Video && (autoplay.is_some() || looping.is_some())
                            || *kind != MediaKind::Photo && (url.is_some() || webpage.is_some())
                            || url.is_some() != webpage.is_some()
                            || !matches!(kind, MediaKind::Photo | MediaKind::Video)
                                && spoiler.is_some()
                        {
                            return Err(invalid());
                        }
                        self.native_reference(attachment, *kind)?;
                    }
                }
                self.caption(caption, d + 1)?;
                self.budget.optional(url)?;
            }
            Block::Unknown(raw) => self.raw(raw)?,
        }
        Ok(())
    }
}
