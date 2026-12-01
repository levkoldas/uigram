//! Pure, deterministic screen reconciliation. Telegram message order is append-only:
//! inserting a message before existing ones requires rebuilding the affected suffix.

#[cfg(feature = "assets")]
use std::borrow::Cow;
use std::collections::VecDeque;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{model::*, store::PendingOperation};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EditKind {
    WidgetData,
    WidgetPublicData,
    WidgetChatData,
    Text,
    Caption,
    Keyboard,
    Media,
}

#[cfg(any(feature = "assets", feature = "bot-api", feature = "telegram"))]
impl EditKind {
    pub(crate) fn sets_media(self, content: &Content) -> bool {
        self == Self::Media || (self == Self::Text && matches!(content, Content::Rich(_)))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Action {
    Send {
        message: Message,
    },
    Edit {
        remote: RemoteMessage,
        message: Message,
        kind: EditKind,
    },
    Delete {
        remote: RemoteMessage,
        key: String,
    },
    /// Local policy changes; no network operation.
    Adopt {
        remote: RemoteMessage,
        message: Message,
    },
}

/// The executable part of an action, without an owned payload or its planning reason.
#[derive(Debug, Clone, Copy)]
pub enum ActionRef<'a> {
    Send {
        message: &'a Message,
    },
    Edit {
        remote: &'a RemoteMessage,
        message: &'a Message,
        kind: EditKind,
    },
    Delete {
        remote: &'a RemoteMessage,
        key: &'a str,
    },
    Adopt {
        remote: &'a RemoteMessage,
        message: &'a Message,
    },
}

impl Action {
    pub fn as_ref(&self) -> ActionRef<'_> {
        match self {
            Self::Send { message } => ActionRef::Send { message },
            Self::Edit {
                remote,
                message,
                kind,
            } => ActionRef::Edit {
                remote,
                message,
                kind: *kind,
            },
            Self::Delete { remote, key } => ActionRef::Delete { remote, key },
            Self::Adopt { remote, message } => ActionRef::Adopt { remote, message },
        }
    }
}

impl<'a> ActionRef<'a> {
    pub fn message(self) -> Option<&'a Message> {
        match self {
            Self::Send { message } | Self::Edit { message, .. } | Self::Adopt { message, .. } => {
                Some(message)
            }
            Self::Delete { .. } => None,
        }
    }

    #[cfg(any(feature = "assets", feature = "telegram"))]
    pub(crate) fn media_message(self) -> Option<&'a Message> {
        match self {
            Self::Send { message } => Some(message),
            Self::Edit { message, kind, .. } if kind.sets_media(&message.content) => Some(message),
            _ => None,
        }
    }

    #[cfg(feature = "assets")]
    fn with_message(mut self, replacement: &'a Message) -> Self {
        match &mut self {
            Self::Send { message } | Self::Edit { message, .. } | Self::Adopt { message, .. } => {
                *message = replacement;
            }
            Self::Delete { .. } => unreachable!("a message projection cannot replace a delete"),
        }
        self
    }
}

#[cfg(feature = "assets")]
pub(crate) type ProjectedMessage<'a> = (usize, Cow<'a, Message>);

#[derive(Clone, Copy)]
enum ActionBatchSource<'a> {
    One(ActionRef<'a>),
    Actions(&'a [Action]),
    Planned(&'a [PlannedAction]),
    Pending(&'a VecDeque<PendingOperation>, usize),
    Adoptions(&'a [ObservedMessage]),
    #[cfg(feature = "assets")]
    Projected(&'a ActionBatch<'a>, &'a [ProjectedMessage<'a>]),
}

/// An ordered, allocation-free view of executable actions for transport validation.
#[derive(Clone, Copy)]
pub struct ActionBatch<'a>(ActionBatchSource<'a>);

impl<'a> ActionBatch<'a> {
    pub fn single(action: ActionRef<'a>) -> Self {
        Self(ActionBatchSource::One(action))
    }

    pub fn from_actions(actions: &'a [Action]) -> Self {
        Self(ActionBatchSource::Actions(actions))
    }

    pub(crate) fn from_pending(actions: &'a VecDeque<PendingOperation>) -> Self {
        Self::from_pending_prefix(actions, actions.len())
    }

    pub(crate) fn from_pending_prefix(actions: &'a VecDeque<PendingOperation>, len: usize) -> Self {
        assert!(len <= actions.len());
        Self(ActionBatchSource::Pending(actions, len))
    }

    pub(crate) fn from_adoptions(messages: &'a [ObservedMessage]) -> Self {
        Self(ActionBatchSource::Adoptions(messages))
    }

    /// Replace only the messages at these strictly increasing action indices.
    #[cfg(feature = "assets")]
    pub(crate) fn project_messages<'b>(
        &'b self,
        replacements: &'b [ProjectedMessage<'b>],
    ) -> ActionBatch<'b> {
        if replacements.is_empty() {
            *self
        } else {
            ActionBatch(ActionBatchSource::Projected(self, replacements))
        }
    }

    pub fn len(self) -> usize {
        match self.0 {
            ActionBatchSource::One(_) => 1,
            ActionBatchSource::Actions(actions) => actions.len(),
            ActionBatchSource::Planned(actions) => actions.len(),
            ActionBatchSource::Pending(_, len) => len,
            ActionBatchSource::Adoptions(messages) => messages.len(),
            #[cfg(feature = "assets")]
            ActionBatchSource::Projected(batch, _) => batch.len(),
        }
    }

    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// Iterate in execution order, including across a wrapped journal deque.
    pub fn iter(self) -> impl ExactSizeIterator<Item = ActionRef<'a>> + DoubleEndedIterator {
        #[cfg(feature = "assets")]
        let (batch, replacements) = match self.0 {
            ActionBatchSource::Projected(batch, replacements) => (*batch, replacements),
            _ => (self, &[][..]),
        };
        #[cfg(not(feature = "assets"))]
        let batch = self;
        ActionIter {
            batch,
            indices: 0..batch.len(),
            #[cfg(feature = "assets")]
            replacements,
        }
    }

    pub(crate) fn action_at(self, index: usize) -> ActionRef<'a> {
        match self.0 {
            ActionBatchSource::One(action) => action,
            ActionBatchSource::Actions(actions) => actions[index].as_ref(),
            ActionBatchSource::Planned(actions) => actions[index].action.as_ref(),
            ActionBatchSource::Pending(actions, _) => actions[index].planned.action.as_ref(),
            ActionBatchSource::Adoptions(messages) => {
                let observed = &messages[index];
                ActionRef::Adopt {
                    remote: &observed.remote,
                    message: &observed.message,
                }
            }
            #[cfg(feature = "assets")]
            ActionBatchSource::Projected(batch, replacements) => {
                let action = batch.action_at(index);
                match replacements.binary_search_by_key(&index, |(index, _)| *index) {
                    Ok(position) => action.with_message(replacements[position].1.as_ref()),
                    Err(_) => action,
                }
            }
        }
    }
}

struct ActionIter<'a> {
    batch: ActionBatch<'a>,
    indices: std::ops::Range<usize>,
    #[cfg(feature = "assets")]
    replacements: &'a [ProjectedMessage<'a>],
}

impl<'a> ActionIter<'a> {
    fn at_edge<const BACK: bool>(&mut self, index: usize) -> ActionRef<'a> {
        let action = self.batch.action_at(index);
        #[cfg(feature = "assets")]
        {
            let edge = if BACK {
                self.replacements.split_last()
            } else {
                self.replacements.split_first()
            };
            if let Some(((at, message), rest)) = edge
                && *at == index
            {
                self.replacements = rest;
                return action.with_message(message.as_ref());
            }
        }
        action
    }
}

impl<'a> Iterator for ActionIter<'a> {
    type Item = ActionRef<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let index = self.indices.next()?;
        Some(self.at_edge::<false>(index))
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        let index = self.indices.nth(n)?;
        #[cfg(feature = "assets")]
        if n != 0 && self.replacements.first().is_some_and(|(at, _)| *at < index) {
            let pos = self.replacements.partition_point(|(at, _)| *at < index);
            self.replacements = &self.replacements[pos..];
        }
        Some(self.at_edge::<false>(index))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.indices.size_hint()
    }
}

impl DoubleEndedIterator for ActionIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let index = self.indices.next_back()?;
        Some(self.at_edge::<true>(index))
    }

    fn nth_back(&mut self, n: usize) -> Option<Self::Item> {
        let index = self.indices.nth_back(n)?;
        #[cfg(feature = "assets")]
        if n != 0 && self.replacements.last().is_some_and(|(at, _)| *at > index) {
            let end = self.replacements.partition_point(|(at, _)| *at <= index);
            self.replacements = &self.replacements[..end];
        }
        Some(self.at_edge::<true>(index))
    }
}

impl ExactSizeIterator for ActionIter<'_> {
    fn len(&self) -> usize {
        self.indices.len()
    }
}

// The same labels are used by Serde and Display so existing framework-generated
// record and preview strings don't change when callers switch to typed matching.
macro_rules! action_reasons {
    ($($variant:ident = $description:literal),+ $(,)?) => {
        /// Why the planner emitted an action. Match this value rather than parsing
        /// the human-readable explanation.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        pub enum ActionReason {
            $(#[serde(rename = $description)] $variant,)+
        }

        impl ActionReason {
            /// Human-readable explanation, also used in serialized plans.
            pub const fn description(self) -> &'static str {
                match self {
                    $(Self::$variant => $description,)+
                }
            }
        }
    };
}

action_reasons! {
    Explicit = "operation explicitly requested",
    NewMessage = "new message",
    Insertion = "insertion requires rebuilding the append-only suffix",
    Reordering = "reordering requires rebuilding the append-only suffix",
    DeliveryOptionsChanged = "delivery options changed and require replacement",
    KeyboardModeChanged = "keyboard mode changed and requires replacement",
    IncompatibleContent = "content cannot be edited to the requested type",
    WidgetStateChanged = "widget state changed; preserve unrelated data and presentation",
    WidgetPresentationChanged = "widget presentation changed after its state",
    EditInPlace = "existing message can be edited in place",
    LocalChange = "local representation or retention changed without changing Telegram content",
    Removed = "message removed from the desired screen",
    ConfirmedDelivery = "confirmed external delivery",
    InitializeInline = "establish inline content through a confirmed full edit",
}

impl std::fmt::Display for ActionReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.description())
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedAction {
    pub action: Action,
    pub reason: ActionReason,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    pub actions: Vec<PlannedAction>,
}

impl Plan {
    pub fn action_batch(&self) -> ActionBatch<'_> {
        ActionBatch(ActionBatchSource::Planned(&self.actions))
    }

    pub fn network_calls(&self) -> usize {
        self.actions
            .iter()
            .filter(|a| !matches!(a.action, Action::Adopt { .. }))
            .count()
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum PlanError {
    #[error(transparent)]
    Adoption(#[from] crate::adoption::Error),
    #[error(transparent)]
    Invalid(#[from] ValidationError),
    #[error("observed state contains duplicate key {0}")]
    DuplicateObservedKey(String),
    #[error("retained or imported message {0} cannot be replaced or moved")]
    RetainedWouldMove(String),
    #[error("location {key} cannot be sent: {source}")]
    UnsendableLocation {
        key: String,
        #[source]
        source: ValidationError,
    },
    #[error("message {0} is immutable")]
    Immutable(String),
}

/// The positions already resolved while building a plan. Replacement actions
/// carry both positions if the key occurs in both inputs.
pub(crate) enum PlanStep<'a> {
    Action {
        planned: &'a PlannedAction,
        observed: Option<usize>,
        desired: Option<usize>,
    },
    Unchanged(usize),
    Retained(usize),
}

#[derive(Default)]
struct PlanOutput<'a> {
    actions: Vec<PlannedAction>,
    trace: Option<&'a mut dyn FnMut(PlanStep<'_>)>,
}

impl PlanOutput<'_> {
    fn push(&mut self, planned: PlannedAction, observed: Option<usize>, desired: Option<usize>) {
        if let Some(trace) = &mut self.trace {
            trace(PlanStep::Action {
                planned: &planned,
                observed,
                desired,
            });
        }
        self.actions.push(planned);
    }
}

/// Match a proven shared prefix layout by position, merge comparably sized
/// ordered layouts, or search ordered observed keys directly. Small changed
/// layouts use stack scratch. Larger unordered layouts sort a borrowed index.
/// For O observations and D desired messages, the general case takes
/// O((O + D) log(O + D + 1)) key operations and O(O + D) auxiliary space,
/// including screen key validation but excluding content validators and the plan.
pub fn reconcile(observed: &[ObservedMessage], desired: &Screen) -> Result<Plan, PlanError> {
    desired.validate()?;
    reconcile_validated(observed, desired, None)
}

/// Reconcile a screen whose full `Screen::validate` check already succeeded.
pub(crate) fn reconcile_validated(
    observed: &[ObservedMessage],
    desired: &Screen,
    trace: Option<&mut dyn FnMut(PlanStep<'_>)>,
) -> Result<Plan, PlanError> {
    use ActionReason as Why;
    const INLINE_LAYOUT: usize = 8;
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Placement {
        Absent,
        Desired,
        Kept,
    }
    enum Lookup<'a> {
        ByPosition,
        Linear,
        Ordered,
        Merge,
        Indexed(Vec<(&'a str, usize)>),
    }

    crate::adoption::validate_observed(observed)?;
    let same_prefix = observed
        .iter()
        .zip(&desired.messages)
        .all(|(old, new)| old.message.key == new.key);
    let lookup = if same_prefix && observed.len() <= desired.messages.len() {
        // The validated desired keys already prove observation uniqueness.
        Lookup::ByPosition
    } else if observed.is_sorted_by(|a, b| a.message.key < b.message.key) {
        // A strictly increasing sequence proves uniqueness even in a removed tail.
        if same_prefix {
            Lookup::ByPosition
        } else if desired.messages.len() >= observed.len().div_ceil(2)
            && desired.messages.is_sorted_by(|a, b| a.key < b.key)
        {
            // A linear merge costs at most one extra observation scan for
            // comparable layouts. Keep binary search for sparse desired keys.
            Lookup::Merge
        } else {
            Lookup::Ordered
        }
    } else if same_prefix && observed.len() - desired.messages.len() <= 4
        || observed.len() <= INLINE_LAYOUT && desired.messages.len() <= INLINE_LAYOUT
    {
        // A shared prefix is already unique. Otherwise check the full small
        // layout in display order to report the same duplicate as the index.
        let start = if same_prefix {
            desired.messages.len()
        } else {
            0
        };
        for index in start..observed.len() {
            let key = &observed[index].message.key;
            if observed[..index].iter().any(|old| &old.message.key == key) {
                return Err(PlanError::DuplicateObservedKey(key.clone()));
            }
        }
        if same_prefix {
            Lookup::ByPosition
        } else {
            Lookup::Linear
        }
    } else {
        let mut keys: Vec<_> = observed
            .iter()
            .enumerate()
            .map(|(index, old)| (old.message.key.as_str(), index))
            .collect();
        keys.sort_unstable();
        // The secondary index order makes the earliest repeated observation
        // identifiable even when several keys are duplicated.
        if let Some(pair) = keys
            .array_windows::<2>()
            .filter(|[a, b]| a.0 == b.0)
            .min_by_key(|[_, second]| second.1)
        {
            return Err(PlanError::DuplicateObservedKey(pair[1].0.to_owned()));
        }
        // An unordered removed tail needs duplicate validation, but it does
        // not invalidate the proven positional matches in the shared prefix.
        if same_prefix {
            Lookup::ByPosition
        } else {
            Lookup::Indexed(keys)
        }
    };
    let aligned = matches!(lookup, Lookup::ByPosition);
    let desired_len = desired.messages.len();
    let mut inline_matches = [0; INLINE_LAYOUT];
    let mut heap_matches =
        (!aligned && desired_len > INLINE_LAYOUT).then(|| Vec::with_capacity(desired_len));
    let mut inline_placement = [Placement::Absent; INLINE_LAYOUT];
    let mut heap_placement;
    let placement = if aligned {
        &mut [][..]
    } else if let Some(inline) = inline_placement.get_mut(..observed.len()) {
        inline
    } else {
        heap_placement = vec![Placement::Absent; observed.len()];
        &mut heap_placement
    };
    let mut first_unmatched = 0;
    let match_count = if aligned {
        observed.len()
    } else {
        desired.messages.len()
    };
    for (position, new) in desired.messages.iter().take(match_count).enumerate() {
        let index = match &lookup {
            Lookup::ByPosition => position,
            Lookup::Linear => observed
                .iter()
                .position(|row| row.message.key == new.key)
                .unwrap_or(observed.len()),
            Lookup::Ordered => observed
                .binary_search_by(|row| row.message.key.as_str().cmp(&new.key))
                .unwrap_or(observed.len()),
            Lookup::Merge => loop {
                let Some(old) = observed.get(first_unmatched) else {
                    break observed.len();
                };
                match old.message.key.cmp(&new.key) {
                    std::cmp::Ordering::Less => first_unmatched += 1,
                    std::cmp::Ordering::Equal => {
                        first_unmatched += 1;
                        break first_unmatched - 1;
                    }
                    std::cmp::Ordering::Greater => break observed.len(),
                }
            },
            Lookup::Indexed(keys) => keys
                .binary_search_by_key(&new.key.as_str(), |&(key, _)| key)
                .map_or(observed.len(), |slot| keys[slot].1),
        };
        if let Some(matched) = &mut heap_matches {
            matched.push(index);
        } else if !aligned {
            inline_matches[position] = index;
        }
        if index < observed.len() {
            crate::location::transition(&observed[index].message.content, &new.content)?;
            if let Some(mark) = placement.get_mut(index) {
                *mark = Placement::Desired;
            }
        }
    }
    drop(lookup);
    // Changed layouts reuse the matches from location validation. Aligned
    // layouts need no match table; both paths represent misses out of bounds.
    let find = |position: usize| {
        let index = if aligned {
            position
        } else {
            heap_matches.as_deref().unwrap_or(&inline_matches)[position]
        };
        (index < observed.len()).then_some(index)
    };

    let mut previous_index = None;
    let mut prefix = 0;
    let mut output = PlanOutput {
        trace,
        ..Default::default()
    };
    let mut suffix_reason = Why::NewMessage;

    for (position, new) in desired.messages.iter().enumerate() {
        let Some(index) = find(position) else {
            suffix_reason = Why::Insertion;
            break;
        };
        if previous_index.is_some_and(|previous| index <= previous) {
            suffix_reason = Why::Reordering;
            break;
        }
        let old = &observed[index];
        let same_options = old.message.options == new.options;
        let same_keyboard = same_options && old.message.keyboard == new.keyboard;
        let editable_keyboard = same_options && old.message.keyboard.editable_to(&new.keyboard);
        let content = if same_keyboard || editable_keyboard {
            classify_content(&old.message.content, &new.content)
        } else {
            ContentDelta::Replace
        };
        let same_wire = matches!(content, ContentDelta::Unchanged | ContentDelta::LocalOnly);
        let same = same_keyboard && same_wire;
        if old.message.retention == Retention::Immutable
            && (!same || old.message.retention != new.retention)
        {
            return Err(PlanError::Immutable(new.key.clone()));
        }
        let edit = if same {
            None
        } else {
            if let Some(provenance) = &old.adopted {
                provenance.edit(&old.message, new)?;
            }
            if !same_options {
                suffix_reason = Why::DeliveryOptionsChanged;
                break;
            }
            if !editable_keyboard {
                suffix_reason = Why::KeyboardModeChanged;
                break;
            }
            Some(match content {
                ContentDelta::Replace => {
                    suffix_reason = Why::IncompatibleContent;
                    break;
                }
                ContentDelta::Edit(kind) => kind,
                ContentDelta::Unchanged | ContentDelta::LocalOnly => EditKind::Keyboard,
            })
        };
        previous_index = Some(index);
        prefix += 1;
        if let Some(mark) = placement.get_mut(index) {
            *mark = Placement::Kept;
        }
        if let Some(kind) = edit {
            if !same_wire
                && let (Content::Widget(a), Content::Widget(b)) =
                    (&old.message.content, &new.content)
            {
                let (old_public, old_chat) = a.edit_data();
                let (new_public, new_chat) = b.edit_data();
                let public = old_public != new_public;
                let chat = old_chat != new_chat;
                if public || chat {
                    let caption_changed =
                        a.caption != b.caption || a.caption_above != b.caption_above;
                    let presentation = if caption_changed {
                        Some(EditKind::Caption)
                    } else if !same_keyboard {
                        Some(EditKind::Keyboard)
                    } else {
                        None
                    };
                    let state_message = if presentation.is_some() {
                        // Only the final edit establishes the new retention policy.
                        Message {
                            content: Content::Widget(std::sync::Arc::new(
                                crate::widget::Outgoing {
                                    source: b.source.clone(),
                                    chat_data: b.chat_data.clone(),
                                    caption: a.caption.clone(),
                                    caption_above: a.caption_above,
                                },
                            )),
                            keyboard: old.message.keyboard.clone(),
                            retention: old.message.retention,
                            key: new.key.clone(),
                            options: new.options.clone(),
                        }
                    } else {
                        new.clone()
                    };
                    output.push(
                        PlannedAction {
                            action: Action::Edit {
                                remote: old.remote.clone(),
                                message: state_message,
                                kind: match (public, chat) {
                                    (true, true) => EditKind::WidgetData,
                                    (true, false) => EditKind::WidgetPublicData,
                                    _ => EditKind::WidgetChatData,
                                },
                            },
                            reason: Why::WidgetStateChanged,
                        },
                        Some(index),
                        Some(position),
                    );
                    if let Some(kind) = presentation {
                        output.push(
                            PlannedAction {
                                action: Action::Edit {
                                    remote: old.remote.clone(),
                                    message: new.clone(),
                                    kind,
                                },
                                reason: Why::WidgetPresentationChanged,
                            },
                            Some(index),
                            Some(position),
                        );
                    }
                    continue;
                }
            }
            output.push(
                PlannedAction {
                    action: Action::Edit {
                        remote: old.remote.clone(),
                        message: new.clone(),
                        kind,
                    },
                    reason: Why::EditInPlace,
                },
                Some(index),
                Some(position),
            );
        } else if old.message.retention != new.retention
            || matches!(content, ContentDelta::LocalOnly)
        {
            output.push(
                PlannedAction {
                    action: Action::Adopt {
                        remote: old.remote.clone(),
                        message: new.clone(),
                    },
                    reason: Why::LocalChange,
                },
                Some(index),
                Some(position),
            );
        } else if let Some(trace) = &mut output.trace {
            trace(PlanStep::Unchanged(position));
        }
    }

    let mut suffix_positions = None;
    for (position, new) in desired.messages.iter().enumerate().skip(prefix) {
        if let Some(index) = find(position) {
            let old = &observed[index];
            if old.adopted.is_some() || old.message.retention != Retention::Managed {
                return Err(PlanError::RetainedWouldMove(new.key.clone()));
            }
            if !aligned && output.trace.is_some() {
                let positions = suffix_positions
                    .get_or_insert_with(|| vec![desired.messages.len(); observed.len()]);
                positions[index] = position;
            }
        }
    }

    // Aligned layouts only delete or replace the observed suffix.
    let delete_start = if aligned { prefix } else { 0 };
    for (index, old) in observed.iter().enumerate().skip(delete_start) {
        let placement = if aligned {
            if index < desired.messages.len() {
                Placement::Desired
            } else {
                Placement::Absent
            }
        } else {
            placement[index]
        };
        match placement {
            Placement::Kept => {}
            Placement::Absent if old.message.retention != Retention::Managed => {
                if let Some(trace) = &mut output.trace {
                    trace(PlanStep::Retained(index));
                }
            }
            _ => {
                // Any matching, non-kept message is managed (checked above).
                let desired_index = if placement == Placement::Absent {
                    None
                } else if aligned {
                    Some(index)
                } else {
                    suffix_positions.as_ref().map(|positions| positions[index])
                };
                output.push(
                    PlannedAction {
                        action: Action::Delete {
                            remote: old.remote.clone(),
                            key: old.message.key.clone(),
                        },
                        reason: if placement == Placement::Desired {
                            suffix_reason
                        } else {
                            Why::Removed
                        },
                    },
                    Some(index),
                    desired_index,
                );
            }
        }
    }
    for (position, new) in desired.messages.iter().enumerate().skip(prefix) {
        let index = find(position);
        crate::location::validate_new_send(
            &new.content,
            index.is_some_and(|index| crate::location::is_live(&observed[index].message.content)),
        )
        .map_err(|source| PlanError::UnsendableLocation {
            key: new.key.clone(),
            source,
        })?;
        output.push(
            PlannedAction {
                action: Action::Send {
                    message: new.clone(),
                },
                reason: if index.is_some() {
                    suffix_reason
                } else {
                    Why::NewMessage
                },
            },
            index,
            Some(position),
        );
    }
    Ok(Plan {
        actions: output.actions,
    })
}

pub(crate) enum ContentDelta {
    Unchanged,
    LocalOnly,
    Edit(EditKind),
    Replace,
}

pub(crate) fn classify_content(old: &Content, new: &Content) -> ContentDelta {
    use ContentDelta::*;
    if let (
        Content::Media {
            media: a,
            caption: old_caption,
            caption_above: old_above,
        },
        Content::Media {
            media: b,
            caption: new_caption,
            caption_above: new_above,
        },
    ) = (old, new)
    {
        // The same file comparison decides wire equality, editability and kind.
        return if a == b {
            if old_above == new_above && old_caption == new_caption {
                Unchanged
            } else {
                Edit(EditKind::Caption)
            }
        } else if a.kind.supports_media_edit() && b.kind.supports_media_edit() {
            Edit(EditKind::Media)
        } else {
            Replace
        };
    }
    match old.compare_wire(new) {
        ContentEquality::Exact => Unchanged,
        ContentEquality::WireEquivalent => LocalOnly,
        ContentEquality::Different if old.editable_when_changed(new) => Edit(match new {
            Content::Widget(_) | Content::PaidMedia(_) => EditKind::Caption,
            Content::Text { .. } | Content::Rich(_) => EditKind::Text,
            _ => EditKind::Media,
        }),
        ContentEquality::Different => Replace,
    }
}
