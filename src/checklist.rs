//! Collaborative checklists with stable task identities and separate completion state.
use crate::{
    model::{MessageId, Peer, Scope, Target, ValidationError},
    text::{Entity, EntityKind, Received as ReceivedText, Text},
    transport::TransportError,
};
use serde::{Deserialize, Serialize};

pub const MAX_SEND_TASKS: usize = 30;
/// Retained-resource limit, independent of current server sending limits.
pub const MAX_RECEIVED_TASKS: usize = 4096;
const MAX_RECEIVED_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_RECEIVED_TEXT_BYTES: usize = 65_536;
const MAX_TITLE_CHARACTERS: usize = 255;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputTask {
    /// Positive and unique within the current list. Preserve IDs across edits.
    pub id: i32,
    pub text: Text,
}
impl InputTask {
    pub fn new(id: i32, text: impl Into<Text>) -> Self {
        Self {
            id,
            text: text.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outgoing {
    pub title: Text,
    pub tasks: Vec<InputTask>,
    pub others_can_add_tasks: bool,
    pub others_can_mark_tasks_as_done: bool,
}
impl Outgoing {
    pub fn new(title: impl Into<Text>, tasks: impl IntoIterator<Item = InputTask>) -> Self {
        Self {
            title: title.into(),
            tasks: tasks.into_iter().collect(),
            others_can_add_tasks: false,
            others_can_mark_tasks_as_done: false,
        }
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.title.validate(MAX_TITLE_CHARACTERS, false)?;
        if self.tasks.is_empty() || self.tasks.len() > MAX_SEND_TASKS {
            return Err(invalid("a checklist requires 1..=30 tasks"));
        }
        ids(self.tasks.iter().map(|task| task.id))?;
        for task in &self.tasks {
            task.text.validate(100, false)?;
            if task.text.plain.contains('\n') {
                // Telegram's checklist mapping replaces task line breaks with
                // spaces. Reject before sending a definition we cannot confirm.
                return Err(invalid("checklist task text must be on one line"));
            }
        }
        for text in self.texts() {
            if text
                .entities
                .iter()
                .any(|e| formatting_index(&e.kind).is_none())
            {
                return Err(invalid("unsupported checklist formatting entity"));
            }
        }
        Ok(())
    }
    pub fn texts(&self) -> impl Iterator<Item = &Text> {
        std::iter::once(&self.title).chain(self.tasks.iter().map(|task| &task.text))
    }
    pub fn validate_dates_at(&self, now: u64) -> Result<(), ValidationError> {
        for text in self.texts() {
            text.validate_dates_at(now)?;
        }
        Ok(())
    }
    pub fn validate_context(&self, scope: &Scope, ephemeral: bool) -> Result<(), ValidationError> {
        scope.validate()?;
        if ephemeral
            || !matches!(
                scope.target,
                Target::Chat {
                    peer: Peer::User(_),
                    business_connection: Some(_),
                    thread: None,
                    direct_topic: None,
                    native_topic: None,
                }
            )
        {
            return Err(invalid(
                "bot checklists require a private business conversation",
            ));
        }
        Ok(())
    }
    /// Definition acknowledgement. Completion state belongs to Telegram and may
    /// change concurrently; it is deliberately excluded from this comparison.
    /// Compare against a definition that has already passed [`Self::validate`].
    pub fn confirm(&self, received: &Received) -> Result<(), TransportError> {
        if self.tasks.len() != received.tasks.len()
            || self.others_can_add_tasks != received.others_can_add_tasks
            || self.others_can_mark_tasks_as_done != received.others_can_mark_tasks_as_done
            || received.validate().is_err()
            || !same_text(&self.title, &received.title)
            || self
                .tasks
                .iter()
                .zip(&received.tasks)
                .any(|(a, b)| a.id != b.id || !same_text(&a.text, &b.text))
        {
            return Err(unconfirmed());
        }
        Ok(())
    }
}

/// Actor and time are independent evidence. An absent actor is not the sender.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Completion {
    pub task_id: i32,
    pub completed_by: Option<Peer>,
    pub date: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    pub id: i32,
    pub text: ReceivedText,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Received {
    pub title: ReceivedText,
    pub tasks: Vec<Task>,
    /// Kept separately so native completions for absent task IDs remain evidence.
    /// None means native completion metadata was omitted, not that all tasks are open.
    pub completions: Option<Vec<Completion>>,
    pub others_can_add_tasks: bool,
    pub others_can_mark_tasks_as_done: bool,
}
impl Received {
    pub fn validate(&self) -> Result<(), ValidationError> {
        validate_tasks(&self.tasks, text_size(&self.title)?)?;
        if let Some(completions) = &self.completions {
            validate_completions(completions)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Parent {
    pub peer: Peer,
    pub message: MessageId,
    pub thread: Option<MessageId>,
    /// HTTP nested messages with date=0 are inaccessible; native supplies no flag.
    pub inaccessible: Option<bool>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChangeKind {
    Added {
        tasks: Vec<Task>,
        completions: Vec<Completion>,
    },
    /// No completion actor or timestamp is supplied by this notice.
    Completed { done: Vec<i32>, undone: Vec<i32> },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub parent: Option<Parent>,
    pub kind: ChangeKind,
}
impl Change {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.parent.as_ref().is_some_and(|p| {
            p.peer.bare_id() <= 0 || p.message.0 <= 0 || p.thread.is_some_and(|id| id.0 <= 0)
        }) {
            return Err(invalid("invalid checklist parent identity"));
        }
        match &self.kind {
            ChangeKind::Added { tasks, completions } => {
                validate_tasks(tasks, 0)?;
                validate_completions(completions)?;
            }
            ChangeKind::Completed { done, undone } => {
                if done.len().saturating_add(undone.len()) > MAX_RECEIVED_TASKS {
                    return Err(invalid("too many changed task identities"));
                }
                ids(done.iter().chain(undone).copied())?;
            }
        }
        Ok(())
    }
}
fn invalid(reason: &'static str) -> ValidationError {
    ValidationError::Checklist(reason)
}
fn unconfirmed() -> TransportError {
    TransportError::Uncertain("checklist response does not confirm the requested definition".into())
}
fn ids(values: impl Iterator<Item = i32> + Clone) -> Result<(), ValidationError> {
    if values
        .clone()
        .try_fold(0, |prev, id| (id > prev).then_some(id))
        .is_some()
    {
        return Ok(());
    }
    let mut small = [0; MAX_SEND_TASKS];
    let mut large = Vec::new();
    let mut len = 0;
    let capacity = values.size_hint().0;
    let error = || invalid("task IDs must be positive and unique");
    for id in values {
        if id <= 0 {
            return Err(error());
        }
        if len < small.len() {
            small[len] = id;
            len += 1;
        } else {
            if large.is_empty() {
                large.reserve_exact(capacity.max(len + 1));
                large.extend_from_slice(&small);
            }
            large.push(id);
        }
    }
    let ids = if large.is_empty() {
        &mut small[..len]
    } else {
        large.as_mut_slice()
    };
    ids.sort_unstable();
    if ids.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(error());
    }
    Ok(())
}
fn validate_tasks(tasks: &[Task], mut size: usize) -> Result<(), ValidationError> {
    if tasks.len() > MAX_RECEIVED_TASKS {
        return Err(invalid("too many received tasks"));
    }
    ids(tasks.iter().map(|task| task.id))?;
    for task in tasks {
        size = size.saturating_add(text_size(&task.text)?);
        if size > MAX_RECEIVED_BYTES {
            return Err(invalid("received checklist exceeds resource bound"));
        }
    }
    Ok(())
}
fn validate_completions(values: &[Completion]) -> Result<(), ValidationError> {
    if values.len() > MAX_RECEIVED_TASKS {
        return Err(invalid("too many task completions"));
    }
    ids(values.iter().map(|value| value.task_id))?;
    if values
        .iter()
        .any(|value| value.date == 0 || value.completed_by.is_some_and(|p| p.bare_id() <= 0))
    {
        return Err(invalid("invalid task completion"));
    }
    Ok(())
}
fn text_size(value: &ReceivedText) -> Result<usize, ValidationError> {
    if value.text.plain.len() > MAX_RECEIVED_TEXT_BYTES {
        return Err(invalid("received task text exceeds resource bound"));
    }
    value.validate_ranges()?;
    // Account for retained strings and raw entities without serializing or
    // cloning potentially large received payloads just to validate their bounds.
    let known = value
        .text
        .entities
        .iter()
        .fold(value.text.plain.len(), |size, entity| {
            let metadata = match &entity.kind {
                EntityKind::Pre { language } => language.len(),
                EntityKind::Link { url } => url.len(),
                EntityKind::DateTime { format, .. } => format.len(),
                _ => 0,
            };
            size.saturating_add(std::mem::size_of_val(entity))
                .saturating_add(metadata)
        });
    let size = value.unmapped_entities.iter().fold(known, |size, raw| {
        size.saturating_add(std::mem::size_of_val(raw))
            .saturating_add(raw.bytes.len())
    });
    if size > MAX_RECEIVED_BYTES {
        return Err(invalid("received task text exceeds resource bound"));
    }
    Ok(size)
}

const STYLE_COUNT: usize = 5;
const MAX_CHECKLIST_UNITS: usize = MAX_TITLE_CHARACTERS * 2;
const WORD_BITS: usize = u64::BITS as usize;
// The final boundary needs a bit too, even when a limit is word-aligned.
type CoverageMask = [u64; (MAX_CHECKLIST_UNITS + 1).div_ceil(WORD_BITS)];

fn formatting_index(kind: &EntityKind) -> Option<usize> {
    Some(match kind {
        EntityKind::Bold => 0,
        EntityKind::Italic => 1,
        EntityKind::Underline => 2,
        EntityKind::Strike => 3,
        EntityKind::Spoiler => 4,
        EntityKind::CustomEmoji { .. } => STYLE_COUNT,
        EntityKind::DateTime { .. } => STYLE_COUNT + 1,
        _ => return None,
    })
}

fn same_text(expected: &Text, received: &ReceivedText) -> bool {
    if expected.plain != received.text.plain || !received.unmapped_entities.is_empty() {
        return false;
    }
    if expected.entities == received.text.entities {
        return true;
    }
    // Check every endpoint before unioning coverage. Otherwise a wide valid
    // span could hide an invalid endpoint inside a surrogate pair.
    let mut boundaries = CoverageMask::default();
    boundaries[0] = 1;
    let mut units = 0;
    for ch in expected.plain.chars() {
        units += ch.len_utf16();
        if units > MAX_CHECKLIST_UNITS {
            return false;
        }
        boundaries[units / WORD_BITS] |= 1 << (units % WORD_BITS);
    }
    let Some(actual) = coverage(&received.text.entities, &boundaries) else {
        return false;
    };
    coverage(&expected.entities, &boundaries).is_some_and(|expected| expected == actual)
}

#[derive(Default, PartialEq, Eq)]
struct Coverage<'a> {
    styles: [CoverageMask; STYLE_COUNT],
    atomic: Vec<&'a Entity>,
}

fn coverage<'a>(entities: &'a [Entity], boundaries: &CoverageMask) -> Option<Coverage<'a>> {
    let valid_boundary = |offset: usize| {
        boundaries
            .get(offset / WORD_BITS)
            .is_some_and(|word| word & (1 << (offset % WORD_BITS)) != 0)
    };
    let mut result = Coverage::default();
    for entity in entities {
        let Some(kind) = formatting_index(&entity.kind) else {
            if entity.kind.automatic() {
                continue;
            }
            return None;
        };
        let start = entity.offset as usize;
        let end = entity.offset.checked_add(entity.length)? as usize;
        if start == end || !valid_boundary(start) || !valid_boundary(end) {
            return None;
        }
        if let Some(style) = result.styles.get_mut(kind) {
            cover(style, start, end);
        } else {
            result.atomic.push(entity);
        }
    }
    // These entries have identity and cannot be merged. A valid request has
    // no duplicate offsets within either atomic kind.
    result.atomic.sort_unstable_by_key(|entity| {
        (
            matches!(entity.kind, EntityKind::DateTime { .. }),
            entity.offset,
        )
    });
    Some(result)
}

fn cover(mask: &mut CoverageMask, start: usize, end: usize) {
    // Use the inclusive last bit so neither edge ever shifts by WORD_BITS.
    let last_bit = end - 1;
    let first = start / WORD_BITS;
    let last = last_bit / WORD_BITS;
    let head = u64::MAX << (start % WORD_BITS);
    let tail = u64::MAX >> (WORD_BITS - 1 - last_bit % WORD_BITS);
    if first == last {
        mask[first] |= head & tail;
    } else {
        mask[first] |= head;
        mask[first + 1..last].fill(u64::MAX);
        mask[last] |= tail;
    }
}
