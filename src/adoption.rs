//! Import confirmed album, forward/copy and callback-reply deliveries into retained screens.
//! No network request is made. Supplied mappings and destination snapshots are
//! assertions based on external evidence, never inferred from response order.

use crate::{
    album, forwarding,
    model::*,
    plan::{ActionBatch, ActionRef},
    receipt::Protocol,
    store::{OperationId, State},
};
use serde::{Deserialize, Serialize};
use std::{
    cell::LazyCell,
    collections::{BTreeMap, BTreeSet},
};

pub const MAX_RECEIPTS: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid delivery adoption: {0}")]
pub struct Error(pub &'static str);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    Album,
    Copy,
    Forward,
    CallbackReply,
}

/// An application assertion about the displayed position of an external delivery.
/// Ordinary and ephemeral message numbers do not establish a shared order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Placement {
    End,
    Before(String),
    After(String),
}
impl Placement {
    fn validate(&self) -> Result<(), Error> {
        if matches!(self, Self::Before(key) | Self::After(key) if key.is_empty() || key.len() > 128)
        {
            return Err(Error("invalid placement anchor"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Family {
    Visual,
    Audio,
    Document,
}
impl Family {
    fn of(content: &Content) -> Option<Self> {
        match content {
            Content::Media { media, .. } => match media.kind {
                MediaKind::Photo | MediaKind::LivePhoto | MediaKind::Video => Some(Self::Visual),
                MediaKind::Audio => Some(Self::Audio),
                MediaKind::Document => Some(Self::Document),
                _ => None,
            },
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum GroupIdentity {
    Remote(album::GroupId),
    /// An album receipt can identify its members without returning grouped_id.
    Command(OperationId),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Group {
    pub identity: GroupIdentity,
    pub family: Family,
}

/// Required observation for a copied/forwarded destination message. `Standalone`
/// asserts that it has no album membership; missing metadata is not that assertion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Grouping {
    Standalone,
    Album(album::GroupId),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Snapshot {
    pub id: MessageId,
    pub current: Message,
    pub poll: Option<crate::poll::Id>,
    pub grouping: Grouping,
}

/// Persisted edit restrictions. These survive content/retention changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Provenance {
    operation: OperationId,
    protocol: Protocol,
    kind: Kind,
    group: Option<Group>,
}
impl Provenance {
    pub fn operation(&self) -> OperationId {
        self.operation
    }
    pub fn protocol(&self) -> Protocol {
        self.protocol
    }
    pub fn kind(&self) -> Kind {
        self.kind
    }
    pub fn group(&self) -> Option<&Group> {
        self.group.as_ref()
    }

    pub(crate) fn validate(&self, old: &ObservedMessage) -> Result<(), Error> {
        if self.operation.0.is_nil() {
            return Err(Error("invalid provenance"));
        }
        if self.kind == Kind::CallbackReply {
            let RemoteMessage::Ephemeral { id, receiver } = old.remote else {
                return Err(Error("callback reply requires an ephemeral identity"));
            };
            let options = SendOptions {
                protect_content: old.message.options.protect_content,
                ephemeral: Some(EphemeralOptions {
                    receiver,
                    callback_query: None,
                    replace_callback_message: false,
                }),
                ..Default::default()
            };
            if id.0 <= 0
                || receiver.0 <= 0
                || old.message.options != options
                || self.group.is_some()
                || old.poll.is_some()
                || old.widget.is_some()
                || !old.message.keyboard.is_inline()
                || !crate::callback_reply::supported_content(&old.message.content)
                || crate::location::is_live(&old.message.content)
            {
                return Err(Error("invalid retained callback reply"));
            }
        } else if !matches!(old.remote, RemoteMessage::Chat(id) if id.0 > 0)
            || old.message.options.ephemeral.is_some()
            || self.kind == Kind::Album && self.group.is_none()
        {
            return Err(Error("invalid provenance"));
        }
        if let Some(group) = &self.group {
            match &group.identity {
                GroupIdentity::Command(id) if *id == self.operation && self.kind == Kind::Album => {
                }
                GroupIdentity::Remote(id) if valid_group(id, self.protocol) => {}
                _ => return Err(Error("invalid group identity")),
            }
            if Family::of(&old.message.content) != Some(group.family) {
                return Err(Error("album member differs from its media family"));
            }
        }
        if let Some(poll) = &old.poll {
            poll.validate()
                .map_err(|_| Error("invalid poll identity"))?;
            if !matches!(old.message.content, Content::Poll(_))
                || !matches!(
                    (self.protocol, poll),
                    (Protocol::Native, crate::poll::Id::Mtproto(_))
                        | (Protocol::BotApi, crate::poll::Id::BotApi(_))
                )
            {
                return Err(Error("poll identity differs from content or protocol"));
            }
        }
        Ok(())
    }

    pub(crate) fn edit(&self, old: &Message, new: &Message) -> Result<(), Error> {
        if self.kind == Kind::Forward {
            return Err(Error("attributed forwards cannot be edited"));
        }
        if old.options != new.options
            || !old.keyboard.editable_to(&new.keyboard)
            || !old.content.editable_to(&new.content)
        {
            return Err(Error("imported messages cannot be replaced"));
        }
        if self
            .group
            .as_ref()
            .is_some_and(|g| Family::of(&new.content) != Some(g.family))
        {
            return Err(Error("album edits must preserve the media family"));
        }
        Ok(())
    }
}

fn valid_group(id: &album::GroupId, protocol: Protocol) -> bool {
    match (id, protocol) {
        (album::GroupId::Native(id), Protocol::Native) => *id != 0,
        (album::GroupId::BotApi(id), Protocol::BotApi) => {
            !id.is_empty() && id.len() <= 128 && !id.chars().any(char::is_control)
        }
        _ => false,
    }
}

/// Validated import, bound to its original bot and destination. Clone it for
/// retries; the engine persists an immutable receipt before acknowledging it.
#[derive(Clone, Serialize)]
pub struct Batch {
    scope: Scope,
    operation: OperationId,
    protocol: Protocol,
    intent: [u8; 32],
    messages: Vec<ObservedMessage>,
    // Omission preserves fingerprints of album/copy batches adopted before v23.
    #[serde(skip_serializing_if = "Option::is_none")]
    placement: Option<Placement>,
}
impl std::fmt::Debug for Batch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdoptionBatch")
            .field("operation", &self.operation)
            .field("protocol", &self.protocol)
            .field("messages", &self.messages.len())
            .finish_non_exhaustive()
    }
}
impl Batch {
    /// Adopt the actual returned address, never the callback's source scope.
    /// The caller assigns an owning viewport and asserts the displayed placement.
    pub fn callback_reply(
        outcome: &crate::callback_reply::Outcome,
        scope: Scope,
        retention: Retention,
        placement: Placement,
    ) -> Result<Self, Error> {
        outcome
            .validate()
            .map_err(|_| Error("invalid callback reply receipt"))?;
        outcome
            .command
            .validate_durable()
            .map_err(|_| Error("freeze callback uploads before adoption"))?;
        let command = &outcome.command;
        if scope.bot != command.query.scope.bot
            || scope.target != outcome.destination
            || scope.owner != Some(command.query.actor)
        {
            return Err(Error(
                "callback import scope must match its returned route and recipient",
            ));
        }
        let mut message = command.message.clone();
        message.retention = retention;
        message.options.ephemeral = Some(EphemeralOptions {
            receiver: command.query.actor,
            callback_query: None,
            replace_callback_message: false,
        });
        let old = ObservedMessage {
            remote: outcome.remote.clone(),
            message,
            poll: None,
            widget: None,
            adopted: Some(Provenance {
                operation: command.id,
                protocol: command.query.protocol(),
                kind: Kind::CallbackReply,
                group: None,
            }),
        };
        Self::new(
            scope,
            command.id,
            command.query.protocol(),
            digest(command)?,
            vec![old],
        )?
        .placed(placement)
    }

    /// Use externally established placement instead of inferring order from IDs.
    /// Required if existing deliveries are not ordered by ordinary message ID,
    /// or if an existing or incoming delivery is ephemeral.
    pub fn placed(mut self, placement: Placement) -> Result<Self, Error> {
        placement.validate()?;
        self.placement = Some(placement);
        Ok(self)
    }

    /// `mappings` supplies only correlations established independently of result
    /// order. An explicit mapping may repeat, but never contradict, a receipt.
    pub fn album(
        outcome: &album::Outcome,
        mappings: &BTreeMap<MessageId, String>,
        retention: Retention,
    ) -> Result<Self, Error> {
        outcome
            .validate()
            .map_err(|_| Error("invalid album receipt"))?;
        if !outcome.complete() {
            return Err(Error("resolve the incomplete album receipt first"));
        }
        let command = &outcome.command;
        if mappings.len() > outcome.deliveries.len()
            || mappings
                .keys()
                .any(|id| !outcome.deliveries.iter().any(|d| d.message == *id))
        {
            return Err(Error("mapping names a message absent from the receipt"));
        }
        let group = outcome.deliveries.iter().find_map(|d| d.group.as_ref());
        let native = command.native.send_options();
        // Album validation limits the source to ten distinct keys. Use their
        // positions to track assignments without allocating a key index.
        const { assert!(album::MAX_ITEMS <= u16::BITS as usize) };
        let mut assigned = 0_u16;
        let mut messages = Vec::with_capacity(outcome.deliveries.len());
        for delivery in &outcome.deliveries {
            let supplied = mappings.get(&delivery.message);
            if delivery
                .item
                .as_ref()
                .zip(supplied)
                .is_some_and(|(a, b)| a != b)
            {
                return Err(Error("mapping contradicts the receipt"));
            }
            let key = delivery
                .item
                .as_ref()
                .or(supplied)
                .ok_or(Error("album item mapping requires external evidence"))?;
            let index = command
                .items
                .iter()
                .position(|item| item.key == *key)
                .ok_or(Error("unknown album item"))?;
            let bit = 1_u16 << index;
            if assigned & bit != 0 || outcome.not_sent.contains(key) {
                return Err(Error(
                    "album mapping duplicates or contradicts a source item",
                ));
            }
            assigned |= bit;
            let mut message = command.items[index].message(&command.options);
            message.options.native = native.clone();
            message.retention = retention;
            let family = Family::of(&message.content).ok_or(Error("invalid album media"))?;
            messages.push(ObservedMessage {
                widget: None,
                adopted: Some(Provenance {
                    operation: command.id,
                    protocol: command.protocol,
                    kind: Kind::Album,
                    group: Some(Group {
                        identity: group.map_or(GroupIdentity::Command(command.id), |id| {
                            GroupIdentity::Remote(id.clone())
                        }),
                        family,
                    }),
                }),
                poll: None,
                remote: RemoteMessage::Chat(delivery.message),
                message,
            });
        }
        Self::new(
            command.scope.clone(),
            command.id,
            command.protocol,
            digest(command)?,
            messages,
        )
    }

    /// Snapshots describe the actual destination content, options and grouping.
    /// Source messages and bulk receipt order do not establish those facts.
    pub fn forwarded(
        outcome: &forwarding::Outcome,
        scope: Scope,
        snapshots: Vec<Snapshot>,
    ) -> Result<Self, Error> {
        outcome
            .validate()
            .map_err(|_| Error("invalid forward/copy receipt"))?;
        if !outcome.complete() {
            return Err(Error("resolve the incomplete forward/copy receipt first"));
        }
        let command = &outcome.command;
        if scope.bot != command.bot || scope.target != command.destination {
            return Err(Error("import scope differs from the receipt destination"));
        }
        let delivered_ids = || outcome.deliveries.iter().map(|d| d.destination);
        let snapshot_ids = || snapshots.iter().map(|s| s.id);
        if snapshots.len() != outcome.deliveries.len() {
            return Err(Error(
                "snapshots must describe every delivered destination exactly once",
            ));
        }
        // Receipt validation proved destination uniqueness and the bound. Compare
        // in O(n) when the orders agree; otherwise sort only IDs, not snapshots.
        if !delivered_ids().eq(snapshot_ids()) {
            let mut delivered = [MessageId(0); forwarding::MAX_MESSAGES];
            let mut supplied = [MessageId(0); forwarding::MAX_MESSAGES];
            let delivered = &mut delivered[..snapshots.len()];
            let supplied = &mut supplied[..snapshots.len()];
            for ((expected, actual), (delivery, snapshot)) in delivered
                .iter_mut()
                .zip(supplied.iter_mut())
                .zip(delivered_ids().zip(snapshot_ids()))
            {
                *expected = delivery;
                *actual = snapshot;
            }
            delivered.sort_unstable();
            supplied.sort_unstable();
            if delivered != supplied {
                return Err(Error(
                    "snapshots must describe every delivered destination exactly once",
                ));
            }
        }
        let kind = match command.operation {
            forwarding::Operation::Native {
                mode: forwarding::NativeMode::Forward,
                ..
            }
            | forwarding::Operation::ForwardOne(_)
            | forwarding::Operation::ForwardMany => Kind::Forward,
            forwarding::Operation::Native {
                mode: forwarding::NativeMode::Copy { .. },
                ..
            }
            | forwarding::Operation::CopyOne(_)
            | forwarding::Operation::CopyMany { .. } => Kind::Copy,
        };
        let mut messages = Vec::with_capacity(snapshots.len());
        for snapshot in snapshots {
            let group = match snapshot.grouping {
                Grouping::Standalone => None,
                Grouping::Album(id) => Some(Group {
                    identity: GroupIdentity::Remote(id),
                    family: Family::of(&snapshot.current.content)
                        .ok_or(Error("invalid grouped snapshot content"))?,
                }),
            };
            messages.push(ObservedMessage {
                widget: None,
                adopted: Some(Provenance {
                    operation: command.id,
                    protocol: command.protocol(),
                    kind,
                    group,
                }),
                poll: snapshot.poll,
                remote: RemoteMessage::Chat(snapshot.id),
                message: snapshot.current,
            });
        }
        Self::new(
            scope,
            command.id,
            command.protocol(),
            digest(command)?,
            messages,
        )
    }

    fn new(
        scope: Scope,
        operation: OperationId,
        protocol: Protocol,
        intent: [u8; 32],
        mut messages: Vec<ObservedMessage>,
    ) -> Result<Self, Error> {
        scope
            .validate()
            .map_err(|_| Error("invalid import scope"))?;
        if messages.is_empty() {
            return Err(Error("receipt has no delivered messages to adopt"));
        }
        for old in &messages {
            if !valid_remote(&old.remote) || old.adopted.is_none() {
                return Err(Error("chat or ephemeral adoption evidence required"));
            }
            old.message
                .validate()
                .and_then(|_| old.message.validate_context(&scope))
                .map_err(|_| Error("invalid destination message"))?;
            crate::transport::reject_local_files(old.message.content.media_items())
                .map_err(|_| Error("freeze local files before adopting their delivery"))?;
        }
        // Constructors supply either ordinary deliveries or a single
        // ephemeral reply. Valid ordinary IDs are unique.
        if !messages.is_sorted_by(|a, b| a.remote <= b.remote) {
            messages.sort_unstable_by(|a, b| a.remote.cmp(&b.remote));
        }
        validate_observed(&messages)?;
        Ok(Self {
            scope,
            operation,
            protocol,
            intent,
            messages,
            placement: None,
        })
    }

    pub fn scope(&self) -> &Scope {
        &self.scope
    }
    pub fn protocol(&self) -> Protocol {
        self.protocol
    }
    pub fn messages(&self) -> &[ObservedMessage] {
        &self.messages
    }

    pub(crate) fn receipt(&self, screen_id: &str) -> Result<Receipt, Error> {
        if screen_id.is_empty() || screen_id.len() > 128 {
            return Err(Error("invalid screen identity"));
        }
        Ok(Receipt {
            operation: self.operation,
            protocol: self.protocol,
            digest: digest(&(self, screen_id))?,
            members: self
                .messages
                .iter()
                .map(|m| (m.message.key.clone(), m.remote.clone()))
                .collect(),
        })
    }

    pub(crate) fn conflicts_with<'a>(
        &self,
        mut owned: impl Iterator<Item = (&'a str, &'a RemoteMessage)>,
    ) -> bool {
        if let [one] = self.messages.as_slice() {
            owned.any(|(key, remote)| key == one.message.key || remote == &one.remote)
        } else {
            // The batch already has an ordered remote index in its messages.
            // Build only a compact borrowed key index, and only when needed.
            let keys = LazyCell::new(|| {
                let mut keys: Vec<_> = self
                    .messages
                    .iter()
                    .map(|m| m.message.key.as_str())
                    .collect();
                keys.sort_unstable();
                keys
            });
            owned.any(|(key, remote)| {
                self.messages
                    .binary_search_by(|m| m.remote.cmp(remote))
                    .is_ok()
                    || keys.binary_search(&key).is_ok()
            })
        }
    }

    pub(crate) fn merge(
        &self,
        state: &mut State,
        screen_id: String,
        receipt: Receipt,
        limit: usize,
    ) -> Result<(), Error> {
        if !state.pending.is_empty() || state.needs_reconcile {
            return Err(Error("settle pending rendering work before adoption"));
        }
        if state.adoptions.len() >= limit {
            return Err(Error(
                "adoption receipt capacity reached; evidence is never evicted",
            ));
        }
        let unsettled = || Error("existing screen is not settled");
        if let Some(desired) = &state.desired {
            desired.validate().map_err(|_| unsettled())?;
        }
        let mut wanted = state
            .desired
            .iter()
            .flat_map(|screen| &screen.messages)
            .peekable();
        // Only exact observations produce no action. Omitted retained
        // deliveries can remain between them; omitted managed ones cannot.
        if !state.observed.iter().all(|old| {
            wanted.next_if(|new| *new == &old.message).is_some()
                || old.message.retention != Retention::Managed
        }) || wanted.next().is_some()
        {
            return Err(unsettled());
        }
        let owned = state
            .observed
            .iter()
            .map(|m| (m.message.key.as_str(), &m.remote))
            .chain(
                state
                    .adoptions
                    .iter()
                    .flat_map(|r| &r.members)
                    .map(|(key, remote)| (key.as_str(), remote)),
            );
        if self.conflicts_with(owned) {
            return Err(Error(
                "message or key is already owned or reserved in this scope",
            ));
        }
        let index = self.placement_index(&state.observed)?;
        let mut messages = state.desired.take().map(|s| s.messages).unwrap_or_default();
        if let Some(index) = index {
            // The settled check proved that desired order is a subsequence
            // of observed order. Retained-only observations can be placement
            // anchors but must not become desired messages.
            let desired_index = if index == state.observed.len() {
                messages.len()
            } else {
                let mut count = 0;
                for old in &state.observed[..index] {
                    if messages
                        .get(count)
                        .is_some_and(|m| m.key == old.message.key)
                    {
                        count += 1;
                    }
                }
                count
            };
            messages.splice(
                desired_index..desired_index,
                self.messages.iter().map(|m| m.message.clone()),
            );
            insert_observations(&mut state.observed, &self.messages, Some(index));
        } else {
            insert_observations(&mut state.observed, &self.messages, None);
            let mut merged = Vec::with_capacity(messages.len() + self.messages.len());
            let mut desired = messages.into_iter().peekable();
            let mut incoming = self.messages.iter().peekable();
            // Each sequence keeps its relative order. Walk their merged
            // observation order once, moving the old desired values unchanged.
            for old in &state.observed {
                if let Some(message) = desired.next_if(|m| m.key == old.message.key) {
                    merged.push(message);
                } else if let Some(message) = incoming.next_if(|m| m.message.key == old.message.key)
                {
                    merged.push(message.message.clone());
                }
            }
            messages = merged;
        }
        state.desired = Some(Screen {
            id: screen_id,
            messages,
        });
        state.adoptions.push(receipt);
        validate_state(state)
    }

    /// A contiguous import only shifts the affected suffix. An implicit import
    /// may interleave two sorted ranges; only that case needs a reorder.
    /// For n existing and b incoming rows, placement does O(n + b) work for
    /// a contiguous import without sort scratch. Interleaving sorts observations
    /// in place in O((n + b) log(n + b)) time, then rebuilds desired order linearly.
    /// Settled-plan and receipt validation are independent of this placement work.
    pub(crate) fn placement_index(
        &self,
        observed: &[ObservedMessage],
    ) -> Result<Option<usize>, Error> {
        match &self.placement {
            Some(placement) => {
                let index = match placement {
                    Placement::End => observed.len(),
                    Placement::Before(key) | Placement::After(key) => {
                        let index = observed
                            .iter()
                            .position(|m| m.message.key == *key)
                            .ok_or(Error("placement anchor is absent from settled state"))?;
                        index + usize::from(matches!(placement, Placement::After(_)))
                    }
                };
                Ok(Some(index))
            }
            None => {
                let (RemoteMessage::Chat(first), RemoteMessage::Chat(last)) = (
                    &self.messages[0].remote,
                    &self.messages[self.messages.len() - 1].remote,
                ) else {
                    return Err(Error(
                        "mixed or ephemeral deliveries require explicit placement",
                    ));
                };
                implicit_chat_index(observed, *first, *last)
            }
        }
    }
}

/// Find a contiguous insertion slot, or `None` if the two ordered ID ranges
/// overlap. Numeric IDs cannot place rows in an explicitly ordered history.
pub(crate) fn implicit_chat_index(
    observed: &[ObservedMessage],
    first: MessageId,
    last: MessageId,
) -> Result<Option<usize>, Error> {
    let mut previous = None;
    let mut ordered = true;
    for old in observed {
        let RemoteMessage::Chat(id) = old.remote else {
            return Err(Error(
                "mixed or ephemeral deliveries require explicit placement",
            ));
        };
        ordered &= previous.is_none_or(|previous| previous <= id);
        previous = Some(id);
    }
    if !ordered {
        return Err(Error("existing delivery order requires explicit placement"));
    }
    if previous.is_none_or(|previous| previous < first) {
        return Ok(Some(observed.len()));
    }
    let index = observed.partition_point(|old| old.remote < RemoteMessage::Chat(first));
    Ok((observed[index].remote > RemoteMessage::Chat(last)).then_some(index))
}

/// A contiguous import shifts only its suffix. Without a known insertion
/// slot, both ranges are ordinary and their IDs are already proven unique.
pub(crate) fn insert_observations(
    observed: &mut Vec<ObservedMessage>,
    incoming: &[ObservedMessage],
    index: Option<usize>,
) {
    match index {
        Some(index) if index == observed.len() => observed.extend_from_slice(incoming),
        Some(index) => {
            observed.splice(index..index, incoming.iter().cloned());
        }
        None => {
            observed.extend_from_slice(incoming);
            observed.sort_unstable_by(|a, b| a.remote.cmp(&b.remote));
        }
    }
}

/// Replay evidence and permanent key/message reservations within a render scope.
/// Bounded by EngineConfig; never silently evicted on deletion or navigation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    operation: OperationId,
    protocol: Protocol,
    digest: [u8; 32],
    members: Vec<(String, RemoteMessage)>,
}
impl Receipt {
    pub fn protocol(&self) -> Protocol {
        self.protocol
    }
    pub(crate) fn reserves(&self, remote: &RemoteMessage) -> bool {
        self.members.iter().any(|(_, member)| member == remote)
    }
    pub(crate) fn replay(&self, state: &State) -> Result<bool, Error> {
        match state
            .adoptions
            .iter()
            .find(|old| old.operation == self.operation)
        {
            Some(old) if old == self => Ok(true),
            Some(_) => Err(Error(
                "operation identity was already adopted with different intent",
            )),
            None => Ok(false),
        }
    }
}

fn digest(value: &impl Serialize) -> Result<[u8; 32], Error> {
    crate::codec::json_digest(value, usize::MAX)
        .map_err(|_| Error("cannot fingerprint adoption intent"))
}

fn valid_remote(remote: &RemoteMessage) -> bool {
    !matches!(remote, RemoteMessage::Inline(_)) && remote.valid_identity()
}

/// Check observation identity without imposing display order. The common case
/// of increasing remote IDs takes one pass and no identity scratch space.
/// Otherwise sort borrowed identities in O(n log n) time and O(n) space.
pub(crate) fn validate_observed<'a>(
    observed: impl IntoIterator<Item = &'a ObservedMessage> + Clone,
) -> Result<(), Error> {
    let mut groups = BTreeMap::new();
    let mut imported_keys = BTreeSet::new();
    let mut previous = None;
    let mut ordered = true;
    let duplicate = || Error("duplicate observed remote message");
    for old in observed.clone() {
        if !old.remote.valid_identity() {
            return Err(Error("invalid observed remote message"));
        }
        if ordered && let Some(previous) = previous {
            match old.remote.cmp(previous) {
                std::cmp::Ordering::Equal => return Err(duplicate()),
                std::cmp::Ordering::Less => ordered = false,
                std::cmp::Ordering::Greater => {}
            }
        }
        previous = Some(&old.remote);
        crate::widget::validate_observed(old)
            .map_err(|_| Error("invalid observed widget identity"))?;
        if let Some(provenance) = &old.adopted {
            provenance.validate(old)?;
            if !imported_keys.insert(&old.message.key) {
                return Err(Error("duplicate imported key"));
            }
            if let Some(group) = &provenance.group
                && groups
                    .insert(&group.identity, group.family)
                    .is_some_and(|family| family != group.family)
            {
                return Err(Error(
                    "members of one album have conflicting media families",
                ));
            }
        }
    }
    if !ordered {
        let mut remotes: Vec<_> = observed.into_iter().map(|old| &old.remote).collect();
        remotes.sort_unstable();
        if remotes.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(duplicate());
        }
    }
    Ok(())
}

pub(crate) fn validate_state(state: &State) -> Result<(), Error> {
    validate_observed(&state.observed)?;
    // A durable render record owns one observation per logical key, unlike
    // the simulator's physical chat, which can contain earlier turns.
    if let Some(pair) = state
        .observed
        .windows(2)
        .find(|pair| pair[0].message.key >= pair[1].message.key)
    {
        let duplicate = Error("duplicate observed render key");
        if pair[0].message.key == pair[1].message.key {
            return Err(duplicate);
        }
        let mut inline = [""; 16];
        let mut overflow;
        let keys = if let Some(keys) = inline.get_mut(..state.observed.len()) {
            for (key, observation) in keys.iter_mut().zip(&state.observed) {
                *key = observation.message.key.as_str();
            }
            keys
        } else {
            overflow = state
                .observed
                .iter()
                .map(|old| old.message.key.as_str())
                .collect::<Vec<_>>();
            &mut overflow
        };
        keys.sort_unstable();
        if keys.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(duplicate);
        }
    }
    if state.adoptions.len() > MAX_RECEIPTS {
        return Err(Error("too many adoption receipts"));
    }
    let mut operations = BTreeSet::new();
    let mut count = 0;
    for receipt in &state.adoptions {
        if receipt.operation.0.is_nil()
            || !operations.insert(receipt.operation.0)
            || receipt.members.is_empty()
            || receipt.members.len() > forwarding::MAX_MESSAGES
        {
            return Err(Error("invalid adoption receipt identity or size"));
        }
        count += receipt.members.len();
    }
    let invalid_reservations = || Error("invalid or conflicting adoption reservations");
    let mut keys = BTreeMap::new();
    let mut remotes = Vec::with_capacity(count);
    for receipt in &state.adoptions {
        for (key, remote) in &receipt.members {
            if key.is_empty()
                || key.len() > 128
                || !valid_remote(remote)
                || keys.insert(key, (receipt, remote)).is_some()
            {
                return Err(invalid_reservations());
            }
            remotes.push(remote);
        }
    }
    // Receipt order is not a global remote index: imports can arrive out of
    // order. Only that case needs a sort, and only of borrowed identities.
    if !remotes.is_sorted_by(|a, b| a < b) {
        remotes.sort_unstable();
        if remotes.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(invalid_reservations());
        }
    }
    for old in &state.observed {
        if let Some(p) = &old.adopted {
            if keys.get(&old.message.key).is_none_or(|&(receipt, remote)| {
                receipt.operation != p.operation
                    || receipt.protocol != p.protocol
                    || *remote != old.remote
            }) {
                return Err(Error("imported message has no matching adoption receipt"));
            }
        } else if keys.contains_key(&old.message.key) || remotes.binary_search(&&old.remote).is_ok()
        {
            return Err(Error("reserved message has lost its provenance"));
        }
    }
    Ok(())
}

/// Reconciliation cannot resend a desired key whose imported delivery is gone.
pub(crate) fn desired_has_missing_import(state: &State) -> bool {
    let Some(desired) = &state.desired else {
        return false;
    };
    if state.adoptions.is_empty() || desired.messages.is_empty() {
        return false;
    }
    // Matching desired keys in display order needs no index. If the layout
    // diverges, only the unmatched suffix can contain a missing delivery.
    let mut remaining = desired.messages.as_slice();
    for old in &state.observed {
        let Some((next, rest)) = remaining.split_first() else {
            return false;
        };
        if next.key == old.message.key {
            remaining = rest;
        }
    }
    if remaining.is_empty() {
        return false;
    }
    let mut missing: BTreeSet<_> = remaining.iter().map(|m| m.key.as_str()).collect();
    for old in &state.observed {
        missing.remove(old.message.key.as_str());
        if missing.is_empty() {
            return false;
        }
    }
    state
        .adoptions
        .iter()
        .flat_map(|receipt| &receipt.members)
        .any(|(key, _)| missing.contains(key.as_str()))
}

/// New plans already match observations in the planner. Only sends need a
/// second check against the permanent reservations, including retired imports.
pub(crate) fn validate_sends(state: &State, actions: ActionBatch<'_>) -> Result<(), Error> {
    if state.adoptions.is_empty() {
        return Ok(());
    }
    let mut keys = actions.iter().filter_map(|action| match action {
        ActionRef::Send { message } => Some(message.key.as_str()),
        _ => None,
    });
    let Some(first) = keys.next() else {
        return Ok(());
    };
    let mut reserved = state.adoptions.iter().flat_map(|receipt| &receipt.members);
    let conflict = if let Some(second) = keys.next() {
        // Index the requested sends, not the entire retained receipt history.
        let mut candidates = Vec::from([first, second]);
        candidates.extend(keys);
        candidates.sort_unstable();
        reserved.any(|(key, _)| candidates.binary_search(&key.as_str()).is_ok())
    } else {
        reserved.any(|(key, _)| key == first)
    };
    if conflict {
        return Err(Error(
            "an imported key cannot be resent; adopt a new delivery under a new key",
        ));
    }
    Ok(())
}
