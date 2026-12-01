//! Outgoing configuration is separate from received identities and vote counts.
use crate::{
    model::{Content, Media, MediaKind, Peer, Scope, Target, ValidationError, Venue},
    text::{EntityKind, Text},
};
use serde::{Deserialize, Serialize};
use std::{fmt, sync::Arc};

pub const MAX_SEND_OPTIONS: usize = 12;
pub const MAX_OPEN_SECONDS: u32 = 2_628_000;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Attachment {
    Media(Arc<Media>),
    Location {
        #[serde(serialize_with = "crate::codec::serialize_finite")]
        latitude: f64,
        #[serde(serialize_with = "crate::codec::serialize_finite")]
        longitude: f64,
    },
    Venue(Box<Venue>),
    /// Available on options only. The server fetches the linked resource.
    Link(String),
}
impl Attachment {
    pub fn media(&self) -> Option<&Media> {
        if let Self::Media(media) = self {
            Some(media)
        } else {
            None
        }
    }
    pub fn media_mut(&mut self) -> Option<&mut Media> {
        if let Self::Media(media) = self {
            Some(Arc::make_mut(media))
        } else {
            None
        }
    }
    fn validate(&self, option: bool) -> Result<(), ValidationError> {
        match self {
            Self::Media(media) => {
                let allowed = match media.kind {
                    MediaKind::Photo
                    | MediaKind::LivePhoto
                    | MediaKind::Video
                    | MediaKind::Animation => true,
                    MediaKind::Sticker => option,
                    MediaKind::Audio | MediaKind::Document => !option,
                    _ => false,
                };
                if !allowed {
                    return Err(ValidationError::Poll(
                        "media kind is not supported in this poll slot",
                    ));
                }
                media.validate_caption(&Text::default())
            }
            Self::Location {
                latitude,
                longitude,
            } => Content::Location {
                latitude: *latitude,
                longitude: *longitude,
            }
            .validate(),
            Self::Venue(value) => value.validate(),
            Self::Link(url) if option => crate::text::validate_url(url, &["http", "https"]),
            Self::Link(_) => Err(ValidationError::Poll(
                "links are supported on poll options only",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InputChoice {
    pub text: Text,
    pub media: Option<Attachment>,
}
impl InputChoice {
    pub fn new(text: impl Into<Text>) -> Self {
        Self {
            text: text.into(),
            media: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Mode {
    Regular,
    Quiz {
        correct: Vec<u32>,
        explanation: Text,
        media: Option<Attachment>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Closing {
    AfterSeconds(u32),
    AtUnixTime(i64),
}

/// A position in an outgoing poll definition, not a Telegram option identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AttachmentSlot {
    Description,
    Explanation,
    /// The zero-based position in [`Outgoing::choices`], including empty slots.
    Choice(usize),
}

impl fmt::Display for AttachmentSlot {
    /// Stable attachment name used in upload progress and media receipts.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Description => f.write_str("description"),
            Self::Explanation => f.write_str("explanation"),
            Self::Choice(index) => write!(f, "option:{index}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Outgoing {
    pub question: Text,
    pub choices: Vec<InputChoice>,
    pub mode: Mode,
    pub anonymous: bool,
    pub multiple_answers: bool,
    /// None selects Telegram's regular=true / quiz=false default.
    pub allows_revoting: Option<bool>,
    pub shuffle_answers: bool,
    pub allow_adding_options: bool,
    pub hide_results_until_close: bool,
    pub members_only: bool,
    pub countries: Vec<String>,
    pub closing: Option<Closing>,
    /// Create a closed preview. Closing an existing poll is a domain operation,
    /// not a content replacement that would destroy its votes.
    pub closed: bool,
    pub description: Text,
    pub media: Option<Attachment>,
}
impl Outgoing {
    pub fn new(question: impl Into<Text>, choices: impl IntoIterator<Item = InputChoice>) -> Self {
        Self {
            question: question.into(),
            choices: choices.into_iter().collect(),
            mode: Mode::Regular,
            anonymous: true,
            multiple_answers: false,
            allows_revoting: None,
            shuffle_answers: false,
            allow_adding_options: false,
            hide_results_until_close: false,
            members_only: false,
            countries: Vec::new(),
            closing: None,
            closed: false,
            description: Text::default(),
            media: None,
        }
    }
    pub fn quiz(&self) -> bool {
        matches!(self.mode, Mode::Quiz { .. })
    }
    pub fn revoting(&self) -> bool {
        self.allows_revoting.unwrap_or(!self.quiz())
    }
    pub fn texts(&self) -> impl Iterator<Item = &Text> {
        let explanation = match &self.mode {
            Mode::Quiz { explanation, .. } => Some(explanation),
            _ => None,
        };
        std::iter::once(&self.question)
            .chain(self.choices.iter().map(|v| &v.text))
            .chain(std::iter::once(&self.description))
            .chain(explanation)
    }
    /// Visit present attachments in description, explanation, then choice
    /// order. Choice indices refer to the full definition, not server IDs.
    pub fn attachments(&self) -> impl Iterator<Item = (AttachmentSlot, &Attachment)> {
        let explanation = match &self.mode {
            Mode::Quiz { media, .. } => media.as_ref(),
            Mode::Regular => None,
        };
        self.media
            .iter()
            .map(|media| (AttachmentSlot::Description, media))
            .chain(explanation.map(|media| (AttachmentSlot::Explanation, media)))
            .chain(
                self.choices
                    .iter()
                    .enumerate()
                    .filter_map(|(index, choice)| {
                        Some((AttachmentSlot::Choice(index), choice.media.as_ref()?))
                    }),
            )
    }

    /// Visit present attachments in the same order as [`Self::attachments`].
    pub fn attachments_mut(&mut self) -> impl Iterator<Item = (AttachmentSlot, &mut Attachment)> {
        let explanation = match &mut self.mode {
            Mode::Quiz { media, .. } => media.as_mut(),
            Mode::Regular => None,
        };
        self.media
            .iter_mut()
            .map(|media| (AttachmentSlot::Description, media))
            .chain(explanation.map(|media| (AttachmentSlot::Explanation, media)))
            .chain(
                self.choices
                    .iter_mut()
                    .enumerate()
                    .filter_map(|(index, choice)| {
                        Some((AttachmentSlot::Choice(index), choice.media.as_mut()?))
                    }),
            )
    }

    pub(crate) fn attachment(&self, slot: AttachmentSlot) -> Option<&Attachment> {
        match slot {
            AttachmentSlot::Description => self.media.as_ref(),
            AttachmentSlot::Explanation => match &self.mode {
                Mode::Quiz { media, .. } => media.as_ref(),
                Mode::Regular => None,
            },
            AttachmentSlot::Choice(index) => self.choices.get(index)?.media.as_ref(),
        }
    }

    /// Look up an existing attachment without traversing the poll.
    pub fn attachment_mut(&mut self, slot: AttachmentSlot) -> Option<&mut Attachment> {
        match slot {
            AttachmentSlot::Description => self.media.as_mut(),
            AttachmentSlot::Explanation => match &mut self.mode {
                Mode::Quiz { media, .. } => media.as_mut(),
                Mode::Regular => None,
            },
            AttachmentSlot::Choice(index) => self.choices.get_mut(index)?.media.as_mut(),
        }
    }

    // Telegram can shuffle or append choices. Duplicate labels cannot
    // establish a safe attachment pairing, even if the positions agree.
    #[cfg(any(feature = "bot-api", feature = "telegram"))]
    pub(crate) fn match_choice_media<'raw, T: 'raw>(
        &self,
        rows: impl Iterator<Item = (&'raw str, Option<&'raw T>)>,
    ) -> [Option<&'raw T>; MAX_SEND_OPTIONS] {
        let mut matched = [None; MAX_SEND_OPTIONS];
        let mut labels = [("", 0); MAX_SEND_OPTIONS];
        let Some(labels) = labels.get_mut(..self.choices.len()) else {
            return matched;
        };
        for (index, (slot, choice)) in labels.iter_mut().zip(&self.choices).enumerate() {
            *slot = (choice.text.plain.as_str(), index);
        }
        labels.sort_unstable_by_key(|&(text, _)| text);
        // Mark ineligible labels as already seen. A second returned row also
        // clears the match even if one of the rows has no media.
        let mut seen = [false; MAX_SEND_OPTIONS];
        for (position, &(text, index)) in labels.iter().enumerate() {
            seen[index] = (position > 0 && labels[position - 1].0 == text)
                || labels.get(position + 1).is_some_and(|next| next.0 == text)
                || self.choices[index]
                    .media
                    .as_ref()
                    .and_then(Attachment::media)
                    .is_none();
        }
        if seen[..labels.len()].contains(&false) {
            for (label, media) in rows {
                if let Ok(position) = labels.binary_search_by_key(&label, |&(text, _)| text) {
                    let index = labels[position].1;
                    matched[index] = if std::mem::replace(&mut seen[index], true) {
                        None
                    } else {
                        media
                    };
                }
            }
        }
        matched
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        poll_text(&self.question, 300)?;
        if !(1..=MAX_SEND_OPTIONS).contains(&self.choices.len()) {
            return Err(ValidationError::Poll("expected 1..=12 options"));
        }
        for choice in &self.choices {
            poll_text(&choice.text, 100)?;
            if let Some(media) = &choice.media {
                media.validate(true)?;
            }
        }
        self.description.validate(1024, true)?;
        if let Some(media) = &self.media {
            media.validate(false)?;
        }
        if let Mode::Quiz {
            correct,
            explanation,
            media,
        } = &self.mode
        {
            if correct.len() > self.choices.len()
                || correct
                    .last()
                    .is_none_or(|&id| id >= self.choices.len() as u32)
                || !correct.is_sorted_by(|a, b| a < b)
            {
                return Err(ValidationError::Poll(
                    "quiz correct positions must be nonempty, increasing and within the option list",
                ));
            }
            explanation.validate(200, true)?;
            if explanation.plain.chars().filter(|c| *c == '\n').count() > 2 {
                return Err(ValidationError::Poll(
                    "quiz explanations allow at most two line feeds",
                ));
            }
            if let Some(media) = media {
                media.validate(false)?;
            }
        }
        if self.allow_adding_options && (self.anonymous || self.quiz()) {
            return Err(ValidationError::Poll(
                "added options require a non-anonymous regular poll",
            ));
        }
        let mut countries = [0u32; 26];
        if self.countries.len() > 12
            || self.countries.iter().any(|c| {
                let &[first, second] = c.as_bytes() else {
                    return true;
                };
                if !first.is_ascii_uppercase() || !second.is_ascii_uppercase() {
                    return true;
                }
                let row = &mut countries[usize::from(first - b'A')];
                let mask = 1u32 << (second - b'A');
                let duplicate = *row & mask != 0;
                *row |= mask;
                duplicate
            })
        {
            return Err(ValidationError::Poll(
                "country codes must be distinct uppercase two-letter codes, at most twelve",
            ));
        }
        match self.closing {
            Some(Closing::AfterSeconds(seconds)) if !(5..=MAX_OPEN_SECONDS).contains(&seconds) => {
                return Err(ValidationError::Poll(
                    "poll period must be 5..=2628000 seconds",
                ));
            }
            Some(Closing::AtUnixTime(time)) if time < 0 => {
                return Err(ValidationError::Poll("invalid close timestamp"));
            }
            _ => {}
        }
        Ok(())
    }
    pub fn validate_context(&self, scope: &Scope, ephemeral: bool) -> Result<(), ValidationError> {
        let Target::Chat {
            peer,
            direct_topic: None,
            native_topic: None,
            ..
        } = scope.target
        else {
            return Err(ValidationError::Poll(
                "polls require an ordinary chat or topic",
            ));
        };
        if ephemeral {
            return Err(ValidationError::Poll("polls cannot be ephemeral"));
        }
        if (self.members_only || !self.countries.is_empty()) && !matches!(peer, Peer::Channel(_)) {
            return Err(ValidationError::Poll(
                "voter restrictions require a channel",
            ));
        }
        Ok(())
    }
    pub fn validate_dates_at(&self, now: u64) -> Result<(), ValidationError> {
        for text in self.texts() {
            text.validate_dates_at(now)?;
        }
        Ok(())
    }
    /// Only creation checks the relative closing window. Later keyboard edits
    /// remain possible after the poll's configured closing date has passed.
    pub fn validate_send_at(&self, now: u64) -> Result<(), ValidationError> {
        self.validate()?;
        self.validate_dates_at(now)?;
        if let Some(Closing::AtUnixTime(time)) = self.closing {
            let ahead = u64::try_from(time)
                .ok()
                .and_then(|time| time.checked_sub(now));
            if !ahead.is_some_and(|n| (5..=u64::from(MAX_OPEN_SECONDS)).contains(&n)) {
                return Err(ValidationError::Poll(
                    "close timestamp must be 5..=2628000 seconds in the future",
                ));
            }
        }
        Ok(())
    }
}
fn poll_text(text: &Text, limit: usize) -> Result<(), ValidationError> {
    text.validate(limit, false)?;
    if text
        .entities
        .iter()
        .any(|e| !matches!(e.kind, EntityKind::CustomEmoji { .. }))
    {
        return Err(ValidationError::EntityContext);
    }
    Ok(())
}
