//! Received polls and incremental results. IDs are protocol-specific; option
//! positions are never identities. Apply updates in delivery order within a bot.
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

use crate::{
    event::RawUpdate,
    model::{MessageId, Peer, Target},
};

/// A resource bound for retained options, not a Telegram sending limit.
pub const MAX_OPTIONS: usize = 4096;

/// Aggregate raw attachment bytes projected from one received poll observation.
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) const MAX_MEDIA_BYTES: usize = 1024 * 1024;

mod control;
mod outgoing;
pub use control::{Controls, Handle, Stopped};
pub use outgoing::{
    Attachment, AttachmentSlot, Closing, InputChoice, MAX_OPEN_SECONDS, MAX_SEND_OPTIONS, Mode,
    Outgoing,
};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Id {
    Mtproto(i64),
    BotApi(String),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum OptionId {
    Mtproto(Bytes),
    BotApi(String),
}

pub use crate::text::Received as FormattedText;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MediaKind {
    Animation,
    Audio,
    Document,
    Link,
    LivePhoto,
    Location,
    Photo,
    Sticker,
    Venue,
    Video,
    Unknown,
}

/// Nested MessageMedia (TL) or parsed PollMedia (JSON). This does not claim a
/// reusable upload reference or confer access to a file. Unknown variants survive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Media {
    pub kind: MediaKind,
    pub raw: RawUpdate,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Choice {
    pub id: OptionId,
    pub text: FormattedText,
    pub media: Option<Media>,
    pub added_by: Option<Peer>,
    pub added_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    Regular,
    Quiz,
    Unknown(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Definition {
    pub question: FormattedText,
    pub choices: Vec<Choice>,
    pub kind: Kind,
    pub closed: bool,
    pub anonymous: bool,
    pub multiple_answers: bool,
    /// Optional because archived HTTP updates predate these fields.
    pub allows_revoting: Option<bool>,
    pub members_only: Option<bool>,
    /// These flags are currently exposed by MTProto, not incoming HTTP Poll.
    pub open_answers: Option<bool>,
    pub shuffle_answers: Option<bool>,
    pub hide_results_until_close: Option<bool>,
    pub creator: Option<bool>,
    pub countries: Option<Vec<String>>,
    pub open_period: Option<u32>,
    pub close_date: Option<i64>,
    pub native_hash: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum VoterCount {
    Known(u32),
    /// HTTP documents zero as also meaning unavailable. Do not turn it into a
    /// confirmed zero or preserve a previously known count as if still current.
    ZeroOrUnknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChoiceResult {
    pub id: OptionId,
    pub voters: Option<VoterCount>,
    pub chosen: Option<bool>,
    /// Native false is unknown; HTTP's complete correct_option_ids can prove false.
    pub correct: Option<bool>,
    pub recent_voters: Option<Vec<Peer>>,
}

/// Every absent field means "not supplied", not zero/false/empty. Entries are
/// patches by persistent option ID, not a replacement indexed by position.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Results {
    pub choices: Option<Vec<ChoiceResult>>,
    pub total_voters: Option<u32>,
    pub recent_voters: Option<Vec<Peer>>,
    pub explanation: Option<FormattedText>,
    pub explanation_media: Option<Media>,
    pub has_unread_votes: Option<bool>,
    pub can_view_stats: Option<bool>,
    /// A full native zero-voter result retracts our vote if the option rows are
    /// omitted or explicitly empty.
    #[serde(default)]
    pub reset_chosen: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Description {
    pub text: FormattedText,
    pub media: Option<Media>,
}

/// The message route reported by Telegram, before application scope resolution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Origin {
    pub target: Target,
    pub message: MessageId,
}

/// A parent poll message identified by a service event. This is evidence of a
/// reference, not permission to fetch, edit or close that message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Parent {
    pub origin: Origin,
    /// HTTP distinguishes inaccessible messages by date == 0. Native reply
    /// headers do not establish availability, so this remains None.
    pub inaccessible: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OptionChangeKind {
    Added,
    Deleted,
}

/// A service notification, not a result patch. Neither protocol requires it to
/// contain a poll ID or a current complete definition. Do not infer positions,
/// counts, or the option's original author from the service-message sender.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OptionChange {
    pub kind: OptionChangeKind,
    pub choice: Choice,
    pub parent: Option<Parent>,
}

impl OptionChange {
    pub fn validate(&self) -> Result<(), Error> {
        self.choice.id.validate()?;
        if self.choice.added_by.is_some_and(|p| p.bare_id() <= 0) {
            return Err(Error::InvalidId);
        }
        check_text(&self.choice.text)?;
        if let Some(parent) = &self.parent {
            parent.origin.validate()?;
        }
        Ok(())
    }
}

impl Origin {
    pub fn validate(&self) -> Result<(), Error> {
        let Target::Chat {
            peer,
            thread,
            ref business_connection,
            ..
        } = self.target
        else {
            return Err(Error::InvalidId);
        };
        if peer.bare_id() <= 0
            || self.message.0 <= 0
            || thread.is_some_and(|id| id.0 <= 0)
            || business_connection.as_ref().is_some_and(String::is_empty)
            || self.target.validate_topics().is_err()
        {
            return Err(Error::InvalidId);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Update {
    pub id: Id,
    pub definition: Option<Definition>,
    pub results: Results,
    /// Only message-bearing updates provide a description. A standalone result
    /// must not erase a description previously received with the message.
    pub description: Option<Description>,
    pub origin: Option<Origin>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectedChoice {
    pub id: OptionId,
    pub position: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Vote {
    pub poll: Id,
    /// May be a channel/group. Never use it to infer the poll's destination.
    pub voter: Peer,
    /// Empty means retraction. This is the voter's replacement selection, not
    /// a counter increment; aggregation requires prior per-voter state.
    pub choices: Vec<SelectedChoice>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("poll identity or option protocol does not match")]
    Identity,
    #[error("duplicate poll option identity or vote position")]
    Duplicate,
    #[error("poll option resource bound exceeded")]
    Capacity,
    #[error("invalid poll identifier")]
    InvalidId,
    #[error("poll result refers to an option outside its supplied definition")]
    UnknownOption,
    #[error("invalid received poll entity ranges")]
    EntityRanges,
}

impl Id {
    pub fn validate(&self) -> Result<(), Error> {
        match self {
            // Zero is a placeholder in outgoing native poll constructors.
            Self::Mtproto(0) => Err(Error::InvalidId),
            Self::BotApi(id) if id.is_empty() || id.len() > 4096 || id.contains('\0') => {
                Err(Error::InvalidId)
            }
            _ => Ok(()),
        }
    }
    fn option(&self, id: &OptionId) -> Result<(), Error> {
        match (self, id) {
            (Self::Mtproto(_), OptionId::Mtproto(bytes))
                if !bytes.is_empty() && bytes.len() <= 4096 =>
            {
                Ok(())
            }
            (Self::BotApi(_), OptionId::BotApi(value))
                if !value.is_empty() && value.len() <= 4096 && !value.contains('\0') =>
            {
                Ok(())
            }
            _ => Err(Error::Identity),
        }
    }
}

impl OptionId {
    pub fn validate(&self) -> Result<(), Error> {
        match self {
            Self::Mtproto(bytes) if !bytes.is_empty() && bytes.len() <= 4096 => Ok(()),
            Self::BotApi(value)
                if !value.is_empty() && value.len() <= 4096 && !value.contains('\0') =>
            {
                Ok(())
            }
            _ => Err(Error::InvalidId),
        }
    }
}

enum DefinitionIds<'a> {
    Ordered(&'a [Choice]),
    Indexed(BTreeSet<&'a OptionId>),
}

impl DefinitionIds<'_> {
    fn contains(&self, id: &OptionId) -> bool {
        match self {
            Self::Ordered(choices) => choices.binary_search_by(|choice| choice.id.cmp(id)).is_ok(),
            Self::Indexed(ids) => ids.contains(id),
        }
    }
}

fn check_text(text: &FormattedText) -> Result<(), Error> {
    text.validate_ranges().map_err(|_| Error::EntityRanges)
}

impl Update {
    pub fn validate(&self) -> Result<(), Error> {
        let ids = self.definition_ids()?;
        if let Some(patches) = &self.results.choices
            && !patches.is_empty()
            && !self.definition.as_ref().is_some_and(|definition| {
                // A full snapshot in definition order already proved the
                // validity, uniqueness and membership of every patch ID.
                definition
                    .choices
                    .iter()
                    .map(|v| &v.id)
                    .eq(patches.iter().map(|v| &v.id))
            })
        {
            let mut seen = BTreeSet::new();
            self.check_patches(|id, _| seen.insert(id))?;
            return self.check_evidence(ids.as_ref());
        }
        self.check_evidence(None)
    }

    fn definition_ids(&self) -> Result<Option<DefinitionIds<'_>>, Error> {
        self.id.validate()?;
        let Some(definition) = &self.definition else {
            return Ok(None);
        };
        let choices = &definition.choices;
        if choices.len() > MAX_OPTIONS {
            return Err(Error::Capacity);
        }
        let ids = choices.iter().map(|choice| &choice.id);
        if choices.is_sorted_by(|a, b| a.id < b.id) {
            check_ids(&self.id, ids, |_, _| true)?;
            return Ok(Some(DefinitionIds::Ordered(choices)));
        }
        let mut indexed = BTreeSet::new();
        check_ids(&self.id, ids, |id, _| indexed.insert(id))?;
        Ok(Some(DefinitionIds::Indexed(indexed)))
    }

    fn check_patches<'a>(
        &'a self,
        insert: impl FnMut(&'a OptionId, usize) -> bool,
    ) -> Result<(), Error> {
        if let Some(choices) = &self.results.choices {
            check_ids(&self.id, choices.iter().map(|v| &v.id), insert)?;
        }
        Ok(())
    }

    fn check_evidence(&self, definition: Option<&DefinitionIds<'_>>) -> Result<(), Error> {
        if let (Some(ids), Some(choices)) = (definition, &self.results.choices)
            && choices.iter().any(|v| !ids.contains(&v.id))
        {
            return Err(Error::UnknownOption);
        }
        if let Some(origin) = &self.origin {
            origin.validate()?;
        }
        if let Some(definition) = &self.definition {
            check_text(&definition.question)?;
            for choice in &definition.choices {
                check_text(&choice.text)?;
            }
        }
        if let Some(explanation) = &self.results.explanation {
            check_text(explanation)?;
        }
        if let Some(description) = &self.description {
            check_text(&description.text)?;
        }
        Ok(())
    }
}

impl Vote {
    pub fn validate(&self) -> Result<(), Error> {
        self.poll.validate()?;
        if self.voter.bare_id() <= 0 {
            return Err(Error::InvalidId);
        }
        let mut ids = BTreeSet::new();
        check_ids(&self.poll, self.choices.iter().map(|v| &v.id), |id, _| {
            ids.insert(id)
        })?;
        let mut positions = BTreeSet::new();
        if self.choices.iter().any(|v| !positions.insert(v.position)) {
            return Err(Error::Duplicate);
        }
        Ok(())
    }
}

fn check_ids<'a>(
    poll: &Id,
    ids: impl Iterator<Item = &'a OptionId>,
    mut insert: impl FnMut(&'a OptionId, usize) -> bool,
) -> Result<(), Error> {
    for (i, id) in ids.enumerate() {
        poll.option(id)?;
        if !insert(id, i) {
            return Err(Error::Duplicate);
        }
        if i >= MAX_OPTIONS {
            return Err(Error::Capacity);
        }
    }
    Ok(())
}

/// Application-owned, serializable poll state. Partition by bot/account and poll
/// ID; personal choices belong to that account. This reducer is order-sensitive
/// and does not invent a global version, infer votes, or perform storage writes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    pub id: Id,
    pub definition: Option<Definition>,
    pub results: Results,
    pub description: Option<Description>,
}

enum PatchPositions {
    // No retained rows, or their IDs match the patches in order.
    Direct,
    ById(Vec<Option<usize>>),
}

impl State {
    pub fn new(id: Id) -> Result<Self, Error> {
        id.validate()?;
        Ok(Self {
            id,
            definition: None,
            results: Results::default(),
            description: None,
        })
    }

    /// Atomic on failure. Definitions remove obsolete results and preserve those
    /// of surviving IDs across reorder. Results for as-yet-unknown IDs are kept
    /// within MAX_OPTIONS until the next complete definition arrives.
    pub fn apply(&mut self, update: &Update) -> Result<(), Error> {
        let positions = self.prepare_merge(update)?;
        self.merge(
            update.definition.clone(),
            update.results.clone(),
            update.description.clone(),
            positions,
        );
        Ok(())
    }

    /// Apply an owned update with the same atomicity as [`Self::apply`],
    /// transferring its definition and result payloads instead of cloning them.
    pub fn apply_owned(&mut self, update: Update) -> Result<(), Error> {
        let positions = self.prepare_merge(&update)?;
        self.merge(
            update.definition,
            update.results,
            update.description,
            positions,
        );
        Ok(())
    }

    fn prepare_merge(&mut self, update: &Update) -> Result<PatchPositions, Error> {
        if self.id != update.id {
            return Err(Error::Identity);
        }
        let Some(choices) = self.results.choices.as_deref().filter(|v| !v.is_empty()) else {
            // No existing results need indexing or pruning. A full ordered
            // snapshot can use its validated definition to prove patch IDs.
            update.validate()?;
            return Ok(PatchPositions::Direct);
        };
        if let Some(patches) = &update.results.choices
            && choices.len() == patches.len()
            && choices
                .iter()
                .zip(patches)
                .all(|(old, new)| old.id == new.id)
        {
            // Validation checks that each patch belongs to a supplied
            // definition. With the same IDs there is nothing to prune or add.
            update.validate()?;
            return Ok(PatchPositions::Direct);
        }
        let definition = update.definition_ids()?;
        let mut patches = BTreeMap::new();
        update.check_patches(|id, i| patches.insert(id, i).is_none())?;
        update.check_evidence(definition.as_ref())?;
        let mut positions = Vec::new();
        if update
            .results
            .choices
            .as_ref()
            .is_some_and(|incoming| !incoming.is_empty() || choices.len() > MAX_OPTIONS)
        {
            positions.resize(patches.len(), None);
            let mut retained = 0;
            let mut matched = 0;
            for choice in choices {
                if definition
                    .as_ref()
                    .is_none_or(|ids| ids.contains(&choice.id))
                {
                    if let Some(&patch) = patches.get(&choice.id) {
                        matched += usize::from(positions[patch].replace(retained).is_none());
                    }
                    retained += 1;
                }
            }
            if retained > MAX_OPTIONS - (patches.len() - matched) {
                return Err(Error::Capacity);
            }
        }
        // Nothing below this point can reject the update.
        if let Some(ids) = definition
            && let Some(choices) = &mut self.results.choices
        {
            choices.retain(|choice| ids.contains(&choice.id));
        }
        Ok(PatchPositions::ById(positions))
    }

    fn merge(
        &mut self,
        definition: Option<Definition>,
        results: Results,
        description: Option<Description>,
        positions: PatchPositions,
    ) {
        replace(&mut self.definition, definition);
        if results.reset_chosen
            && let Some(choices) = &mut self.results.choices
        {
            for choice in choices {
                choice.chosen = Some(false);
            }
        }
        if let Some(patches) = results.choices {
            let choices = self.results.choices.get_or_insert_with(Vec::new);
            if choices.is_empty() {
                *choices = patches;
            } else {
                match positions {
                    PatchPositions::Direct => {
                        for (choice, patch) in choices.iter_mut().zip(patches) {
                            merge_choice(choice, patch);
                        }
                    }
                    PatchPositions::ById(positions) => {
                        for (patch, index) in patches.into_iter().zip(positions) {
                            if let Some(index) = index {
                                merge_choice(&mut choices[index], patch);
                            } else {
                                choices.push(patch);
                            }
                        }
                    }
                }
            }
        }
        replace(&mut self.results.total_voters, results.total_voters);
        replace(&mut self.results.recent_voters, results.recent_voters);
        replace(&mut self.results.explanation, results.explanation);
        replace(
            &mut self.results.explanation_media,
            results.explanation_media,
        );
        replace(&mut self.results.has_unread_votes, results.has_unread_votes);
        replace(&mut self.results.can_view_stats, results.can_view_stats);
        replace(&mut self.description, description);
    }
}

fn merge_choice(choice: &mut ChoiceResult, patch: ChoiceResult) {
    replace(&mut choice.voters, patch.voters);
    replace(&mut choice.chosen, patch.chosen);
    replace(&mut choice.correct, patch.correct);
    replace(&mut choice.recent_voters, patch.recent_voters);
}

fn replace<T>(old: &mut Option<T>, new: Option<T>) {
    if new.is_some() {
        *old = new;
    }
}
