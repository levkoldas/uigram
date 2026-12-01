//! Bot update reception with a complete secondary sequence alongside Grammers'
//! primary/channel sequence processor and a widget pts bridge. No dependency
//! source is patched or copied.
use std::{collections::BTreeMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use grammers_client::{Client, tl};
use grammers_session::{
    storages::ErasedSession,
    types::{ChannelState, UpdateState, UpdatesState},
    updates::{MessageBox, MessageBoxes, PrematureEndReason, State, UpdateAndPeers, UpdatesLike},
};
use tokio::{sync::mpsc, time::Instant};

use super::{
    connection::{IngestionError, ingestion_session_error},
    io, map_error,
    validation::{cached_peer_auth, peer_id, session_transport_error},
};
use crate::{model::Peer, transport::TransportError};

type Result<T> = std::result::Result<T, TransportError>;
type RecoveryResult<T> = std::result::Result<T, IngestionError>;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
mod reply;
mod widgets;

fn read_error(error: grammers_client::InvocationError) -> IngestionError {
    use grammers_client::InvocationError;
    let error = match error {
        InvocationError::Session(error) => {
            return ingestion_session_error(error, "could not access native recovery session");
        }
        InvocationError::Deserialize(_) => {
            return TransportError::Uncertain("malformed native update recovery response".into())
                .into();
        }
        error => map_error(error),
    };
    match error {
        // These RPCs only read recovery state. A lost response cannot have
        // committed an application effect or advanced our durable cursor.
        TransportError::Uncertain(reason) => TransportError::Retryable(reason),
        error => error,
    }
    .into()
}

#[async_trait]
trait Source: Send + Sync {
    async fn state(&self) -> RecoveryResult<tl::types::updates::State>;
    async fn difference(
        &self,
        request: tl::functions::updates::GetDifference,
    ) -> RecoveryResult<tl::enums::updates::Difference>;
    async fn channel_difference(
        &self,
        request: tl::functions::updates::GetChannelDifference,
    ) -> RecoveryResult<tl::enums::updates::ChannelDifference>;
}

#[async_trait]
impl Source for Client {
    async fn state(&self) -> RecoveryResult<tl::types::updates::State> {
        let tl::enums::updates::State::State(state) =
            io::invoke_exact(self, &tl::functions::updates::GetState {}, None, read_error).await?;
        Ok(state)
    }
    async fn difference(
        &self,
        request: tl::functions::updates::GetDifference,
    ) -> RecoveryResult<tl::enums::updates::Difference> {
        reply::difference(self, &request).await
    }
    async fn channel_difference(
        &self,
        request: tl::functions::updates::GetChannelDifference,
    ) -> RecoveryResult<tl::enums::updates::ChannelDifference> {
        reply::channel_difference(self, &request).await
    }
}

fn recovery_timeout() -> IngestionError {
    TransportError::Retryable("update recovery request timed out".into()).into()
}

/// Every `qts` constructor in published layer 233. A bot qts event counts once,
/// including a business deletion containing multiple message IDs.
fn qts(update: &tl::enums::Update) -> Option<i32> {
    use tl::enums::Update as U;
    Some(match update {
        U::NewEncryptedMessage(u) => u.qts,
        U::MessagePollVote(u) => u.qts,
        U::ChatParticipant(u) => u.qts,
        U::ChannelParticipant(u) => u.qts,
        U::BotStopped(u) => u.qts,
        U::BotChatInviteRequester(u) => u.qts,
        U::BotChatBoost(u) => u.qts,
        U::BotMessageReaction(u) => u.qts,
        U::BotMessageReactions(u) => u.qts,
        U::BotBusinessConnect(u) => u.qts,
        U::BotNewBusinessMessage(u) => u.qts,
        U::BotEditBusinessMessage(u) => u.qts,
        U::BotDeleteBusinessMessage(u) => u.qts,
        U::BotPurchasedPaidMedia(u) => u.qts,
        U::ManagedBot(u) => u.qts,
        U::BotGuestChatQuery(u) => u.qts,
        U::BotStarsSubscription(u) => u.qts,
        _ => return None,
    })
}

struct Peers {
    users: Vec<tl::enums::User>,
    chats: Vec<tl::enums::Chat>,
}
struct Queued {
    update: tl::enums::Update,
    state: State,
    peers: Option<Arc<Peers>>,
}
impl Peers {
    fn take<'a>(
        slot: &'a mut Option<Arc<Self>>,
        users: &mut Vec<tl::enums::User>,
        chats: &mut Vec<tl::enums::Chat>,
    ) -> Option<&'a Arc<Self>> {
        if slot.is_none() && !(users.is_empty() && chats.is_empty()) {
            // MessageBoxes returns these vectors unchanged. Move them into the
            // shared bridge context instead of copying them for every packet.
            *slot = Some(Arc::new(Self {
                users: std::mem::take(users),
                chats: std::mem::take(chats),
            }));
        }
        slot.as_ref()
    }
}

struct PeerContexts {
    first: Option<Arc<Peers>>,
    additional: Vec<Arc<Peers>>,
}

impl PeerContexts {
    fn new(first: Option<Arc<Peers>>) -> Self {
        Self {
            first,
            additional: Vec::new(),
        }
    }

    fn remember(&mut self, peers: Option<Arc<Peers>>) {
        let Some(peers) = peers else {
            return;
        };
        let Some(first) = &self.first else {
            self.first = Some(peers);
            return;
        };
        if !Arc::ptr_eq(first, &peers)
            && !self
                .additional
                .iter()
                .any(|previous| Arc::ptr_eq(previous, &peers))
        {
            self.additional.push(peers);
        }
    }

    fn append(self, (_, users, chats): &mut UpdateAndPeers) {
        // Wait until both bridges release their delivered events. Only a
        // context still held for a future batch needs to be cloned.
        for peers in self.first.into_iter().chain(self.additional) {
            match Arc::try_unwrap(peers) {
                Ok(peers) => {
                    if users.is_empty() {
                        *users = peers.users;
                    } else {
                        users.extend(peers.users);
                    }
                    if chats.is_empty() {
                        *chats = peers.chats;
                    } else {
                        chats.extend(peers.chats);
                    }
                }
                Err(peers) => {
                    users.extend(peers.users.iter().cloned());
                    chats.extend(peers.chats.iter().cloned());
                }
            }
        }
    }
}

fn socket_updates(value: &mut UpdatesLike) -> Option<&mut tl::enums::Updates> {
    match value {
        UpdatesLike::Updates(value) => Some(value),
        UpdatesLike::InvitedUsers(value) => Some(&mut value.updates),
        UpdatesLike::ChatInviteJoinResult(value) => Some(&mut value.updates),
        _ => None,
    }
}

fn check_qts(updates: &[tl::enums::Update], end: Option<i32>) -> Result<()> {
    if updates
        .iter()
        .filter_map(qts)
        .any(|qts| qts < 0 || end.is_some_and(|end| qts > end))
    {
        return Err(TransportError::Uncertain(
            "inconsistent secondary update sequence".into(),
        ));
    }
    Ok(())
}

fn mark_control_sequence(updates: &mut Vec<tl::enums::Update>, applicable: bool) -> bool {
    // The SDK only commits seq/date when processing emits a row. A fresh
    // envelope can contain only duplicates (for example, PTS already applied
    // from a short update). The marker does not bypass actual PTS gaps.
    if applicable {
        updates.push(tl::enums::Update::PtsChanged);
    }
    applicable
}

fn socket_metadata(date: i32, seq: i32, previous: CommonCursor) -> (i32, i32) {
    (
        if date == 0 { previous.date } else { date },
        if seq == 0 { previous.seq } else { seq },
    )
}

fn has_independent_pts(update: &tl::enums::Update) -> bool {
    // Match the ordinary PTS constructors Grammers handles. QTS and widget
    // updates have already been staged by their own bridges.
    use tl::enums::{Peer as TlPeer, Update as U};
    let common_peer = |peer: Option<&TlPeer>| !matches!(peer, Some(TlPeer::Channel(_)));
    let (pts, count) = match update {
        U::NewMessage(value) if common_peer(message_peer(&value.message)) => {
            (value.pts, value.pts_count)
        }
        U::EditMessage(value) if common_peer(message_peer(&value.message)) => {
            (value.pts, value.pts_count)
        }
        U::DeleteMessages(value) if widgets::carrier(update).is_none() => {
            (value.pts, value.pts_count)
        }
        U::ReadHistoryInbox(value) if common_peer(Some(&value.peer)) => {
            (value.pts, value.pts_count)
        }
        U::ReadHistoryOutbox(value) if common_peer(Some(&value.peer)) => {
            (value.pts, value.pts_count)
        }
        U::ReadMessagesContents(value) => (value.pts, value.pts_count),
        U::WebPage(value) => (value.pts, value.pts_count),
        U::FolderPeers(value) => (value.pts, value.pts_count),
        U::PinnedMessages(value) if common_peer(Some(&value.peer)) => (value.pts, value.pts_count),
        _ => return widgets::channel_cursor_seed(update).is_some(),
    };
    pts > 0 && (0..=pts).contains(&count)
}

fn detach_pts_packet(
    value: &mut tl::enums::Updates,
    previous: CommonCursor,
) -> Option<((i32, i32), bool)> {
    let (updates, date, seq_start, seq) = match value {
        tl::enums::Updates::Updates(value) => (
            &mut value.updates,
            &mut value.date,
            value.seq,
            &mut value.seq,
        ),
        tl::enums::Updates::Combined(value) => (
            &mut value.updates,
            &mut value.date,
            value.seq_start,
            &mut value.seq,
        ),
        _ => return None,
    };
    if seq_start == 0 || previous.seq.checked_add(1) == Some(seq_start) {
        return None;
    }
    // The SDK checks seq before PTS and otherwise discards the whole packet.
    // Apply independent streams, leaving seq-ordered rows to common recovery.
    updates.retain(has_independent_pts);
    // An overlapping combined packet may still end beyond our seq cursor.
    // Its seq-ordered rows cannot be attributed to just the unobserved suffix.
    let recover_sequence = *seq > previous.seq;
    let metadata = socket_metadata(std::mem::take(date), std::mem::take(seq), previous);
    if let tl::enums::Updates::Combined(value) = value {
        value.seq_start = 0;
    }
    Some((metadata, recover_sequence))
}

struct Secondary {
    current: i32,
    // Only one socket batch can be outstanding: the receiver requests differences
    // before taking another socket batch while this map contains a gap.
    pending: BTreeMap<i32, Queued>,
}
impl Secondary {
    fn capture_one(
        &mut self,
        update: tl::enums::Update,
        qts: i32,
        (date, seq): (i32, i32),
        peers: impl FnOnce() -> Option<Arc<Peers>>,
    ) {
        if qts > self.current {
            // A replay never replaces the original event/peer context.
            self.pending.entry(qts).or_insert_with(|| Queued {
                update,
                state: State {
                    date,
                    seq,
                    message_box: Some(MessageBox::Secondary { qts }),
                },
                peers: peers(),
            });
        }
    }

    fn capture(
        &mut self,
        updates: &mut Vec<tl::enums::Update>,
        users: &mut Vec<tl::enums::User>,
        chats: &mut Vec<tl::enums::Chat>,
        metadata: (i32, i32),
        peers: &mut Option<Arc<Peers>>,
    ) {
        // Do not let the SDK also track these events: its incomplete matcher
        // and grouped business-deletion count can create spurious gaps.
        for update in updates.extract_if(.., |update| qts(update).is_some_and(|qts| qts > 0)) {
            let qts = qts(&update).expect("extracted qts update");
            self.capture_one(update, qts, metadata, || {
                Peers::take(peers, users, chats).cloned()
            });
        }
    }

    fn socket(
        &mut self,
        value: &mut tl::enums::Updates,
        previous: CommonCursor,
        peers: &mut Option<Arc<Peers>>,
        applicable_sequence: bool,
    ) -> bool {
        match value {
            tl::enums::Updates::Updates(value) => {
                self.capture(
                    &mut value.updates,
                    &mut value.users,
                    &mut value.chats,
                    socket_metadata(value.date, value.seq, previous),
                    peers,
                );
                mark_control_sequence(&mut value.updates, applicable_sequence)
            }
            tl::enums::Updates::Combined(value) => {
                self.capture(
                    &mut value.updates,
                    &mut value.users,
                    &mut value.chats,
                    socket_metadata(value.date, value.seq, previous),
                    peers,
                );
                mark_control_sequence(&mut value.updates, applicable_sequence)
            }
            tl::enums::Updates::UpdateShort(value) => {
                let Some(qts) = qts(&value.update).filter(|&qts| qts > 0) else {
                    return false;
                };
                let update = std::mem::replace(&mut value.update, tl::enums::Update::PtsChanged);
                self.capture_one(
                    update,
                    qts,
                    socket_metadata(value.date, 0, previous),
                    || None,
                );
                // The short wrapper contributes the event's date, not a new
                // global difference cursor.
                value.date = 0;
                true
            }
            _ => false,
        }
    }
    fn append(value: Queued, output: &mut UpdateAndPeers, seen: &mut PeerContexts) {
        seen.remember(value.peers);
        output.0.push((value.update, value.state));
    }
    fn contiguous(&mut self, output: &mut UpdateAndPeers, seen: &mut PeerContexts) {
        while let Some(next) = self.current.checked_add(1) {
            let Some(value) = self.pending.remove(&next) else {
                break;
            };
            Self::append(value, output, seen);
            self.current = next;
        }
    }
    fn recovered(
        &mut self,
        end: i32,
        has_more: bool,
        output: &mut UpdateAndPeers,
        seen: &mut PeerContexts,
    ) {
        for (_, value) in self.pending.extract_if(..=end, |_, _| true) {
            Self::append(value, output, seen);
        }
        // Difference state is authoritative; not every event must be returned.
        // Socket events already held within this interval are still delivered.
        self.current = end;
        if !has_more {
            self.contiguous(output, seen);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct CommonCursor {
    pts: i32,
    date: i32,
    seq: i32,
}

impl CommonCursor {
    fn seed_boxes(self, boxes: &mut MessageBoxes, channels: &[ChannelState]) {
        // MessageBoxes::load puts every persisted channel into recovery.
        // At startup only common recovery is needed; Telegram's signals
        // identify which channels also need their own difference.
        boxes.set_state(tl::types::updates::State {
            pts: self.pts,
            qts: 0, // The authoritative qts cursor is owned by Secondary.
            date: self.date,
            seq: self.seq,
            unread_count: 0,
        });
        for channel in channels {
            boxes.try_set_channel_state(channel.id, channel.pts);
        }
    }
}

fn channel_lookup<'a>(
    boxes: &'a MessageBoxes,
    channels: &'a mut Option<Vec<ChannelState>>,
) -> impl FnMut(i64) -> bool + 'a {
    move |id| {
        // Only a non-stale channel recovery signal needs this lookup.
        // The SDK returns channel entries in ID order.
        channels
            .get_or_insert_with(|| boxes.session_state().channels)
            .binary_search_by_key(&id, |channel| channel.id)
            .is_ok()
    }
}

fn message_peer(message: &tl::enums::Message) -> Option<&tl::enums::Peer> {
    match message {
        tl::enums::Message::Message(message) => Some(&message.peer_id),
        tl::enums::Message::Service(message) => Some(&message.peer_id),
        tl::enums::Message::Empty(message) => message.peer_id.as_ref(),
    }
}

#[derive(Clone, Copy)]
enum Checkpoint {
    None,
    Primary,
    Secondary,
    All,
}

impl Checkpoint {
    fn include(&mut self, next: Self) {
        *self = match (*self, next) {
            (Self::None, next) => next,
            (Self::Primary, Self::Primary) => Self::Primary,
            (Self::Secondary, Self::Secondary) => Self::Secondary,
            _ => Self::All,
        };
    }
}

struct Processor {
    boxes: MessageBoxes,
    // The SDK only exposes these scalars through session_state(), which scans
    // and collects all channels. Refresh once after processing the batch.
    common: CommonCursor,
    // Moved into the session write; None does not mean there are no channels.
    channels: Option<Vec<ChannelState>>,
    checkpoint: Checkpoint,
    secondary: Secondary,
    widgets: widgets::Widgets,
}
impl Processor {
    fn new(mut state: UpdatesState, catch_up: bool) -> Result<Self> {
        if state.pts < 0 || state.qts < 0 || state.date < 0 || state.seq < 0 {
            return Err(TransportError::Invalid(
                "negative persisted update state".into(),
            ));
        }
        let mut ordered = true;
        let mut previous_id = 0;
        for channel in &state.channels {
            if peer_id(Peer::Channel(channel.id)).is_none() {
                return Err(TransportError::Invalid(
                    "invalid persisted channel identity".into(),
                ));
            }
            if channel.pts < 0 {
                return Err(TransportError::Invalid(
                    "negative persisted channel pts".into(),
                ));
            }
            ordered &= previous_id < channel.id;
            previous_id = channel.id;
        }
        // PersistentSession normally supplies ordered channels. Other Session
        // implementations may not; sort only after detecting non-increasing IDs.
        if !ordered {
            state.channels.sort_unstable_by_key(|channel| channel.id);
            if state
                .channels
                .windows(2)
                .any(|pair| pair[0].id == pair[1].id)
            {
                return Err(TransportError::Invalid(
                    "duplicate persisted channel identity".into(),
                ));
            }
        }
        let common = CommonCursor {
            pts: state.pts,
            date: state.date,
            seq: state.seq,
        };
        let mut boxes = MessageBoxes::new();
        if (state.pts, state.qts, state.date, state.seq) != (0, 0, 0, 0) {
            common.seed_boxes(&mut boxes, &state.channels);
            if catch_up {
                let _ = boxes.process_updates(UpdatesLike::ConnectionClosed);
            }
        }
        Ok(Self {
            boxes,
            common,
            channels: Some(state.channels),
            checkpoint: Checkpoint::None,
            widgets: widgets::Widgets::default(),
            secondary: Secondary {
                current: state.qts,
                pending: BTreeMap::new(),
            },
        })
    }

    fn install_baseline(&mut self, state: tl::types::updates::State) -> Result<()> {
        if [state.pts, state.qts, state.date, state.seq]
            .into_iter()
            .any(|value| value < 0)
        {
            return Err(TransportError::Uncertain(
                "invalid initial update state".into(),
            ));
        }
        self.common = CommonCursor {
            pts: state.pts,
            date: state.date,
            seq: state.seq,
        };
        self.secondary.current = state.qts;
        // getState only initializes account cursors. Insert them into the
        // empty SDK boxes before adding any retained channel cursors.
        let channels = self
            .channels
            .as_deref()
            .expect("uninitialized channel snapshot");
        self.common.seed_boxes(&mut self.boxes, channels);
        self.checkpoint = Checkpoint::All;
        Ok(())
    }

    fn stage_socket_checkpoint(
        &mut self,
        updates: &[(tl::enums::Update, State)],
        seeded_channel: bool,
    ) {
        let mut pts = self.common.pts;
        if !seeded_channel {
            for (_, state) in updates {
                // Row metadata may describe a proposed seq/date that the
                // SDK did not apply if a sibling had an unresolved PTS gap.
                if (state.date, state.seq) != (self.common.date, self.common.seq) {
                    return self.stage_checkpoint();
                }
                match state.message_box {
                    None => {}
                    Some(MessageBox::Common { pts: applied }) if applied >= pts => pts = applied,
                    _ => return self.stage_checkpoint(),
                }
            }
            if pts == self.common.pts {
                return;
            }
            // In recovery the SDK can emit an event without moving its PTS.
            // Ordinary socket processing uses the applied PTS in each row.
            if self.boxes.get_difference().is_none() {
                self.common.pts = pts;
                self.checkpoint.include(Checkpoint::Primary);
                return;
            }
        }
        self.stage_checkpoint();
    }

    fn stage_checkpoint(&mut self) {
        // Only socket/difference processing changes cursors after construction.
        // Checking deadlines or starting recovery only changes gap bookkeeping.
        self.channels = None;
        let UpdatesState {
            pts,
            date,
            seq,
            channels,
            ..
        } = self.boxes.session_state();
        self.common = CommonCursor { pts, date, seq };
        self.channels = Some(channels);
        self.checkpoint = Checkpoint::All;
    }
    fn take_channels(&mut self) -> Vec<ChannelState> {
        self.channels
            .take()
            .unwrap_or_else(|| self.boxes.session_state().channels)
    }
    fn take_checkpoint(&mut self) -> Option<UpdateState> {
        let CommonCursor { pts, date, seq } = self.common;
        let qts = self.secondary.current;
        Some(match self.checkpoint {
            Checkpoint::None => return None,
            Checkpoint::Primary => UpdateState::Primary { pts, date, seq },
            Checkpoint::Secondary => UpdateState::Secondary { qts },
            Checkpoint::All => UpdateState::All(UpdatesState {
                pts,
                qts,
                date,
                seq,
                channels: self.take_channels(),
            }),
        })
    }
    fn difference_request(&mut self) -> Option<tl::functions::updates::GetDifference> {
        let mut request = self.boxes.get_difference();
        if request.is_none() && (!self.secondary.pending.is_empty() || self.widgets.is_pending()) {
            let _ = self.boxes.process_updates(UpdatesLike::ConnectionClosed);
            request = self.boxes.get_difference();
        }
        let mut request = request?;
        request.qts = self.secondary.current;
        // Bound each recovery page, not the total recoverable history.
        request.pts_limit = Some(1_000);
        request.qts_limit = Some(1_000);
        Some(request)
    }
    fn prepare_socket(
        &mut self,
        value: &mut tl::enums::Updates,
        peers: &mut Option<Arc<Peers>>,
    ) -> Result<(bool, Vec<widgets::ChannelRecovery>)> {
        let (updates, peer_rows, date, seq_start, seq) = match value {
            tl::enums::Updates::Updates(value) => (
                value.updates.as_slice(),
                value.users.len() + value.chats.len(),
                value.date,
                value.seq,
                value.seq,
            ),
            tl::enums::Updates::Combined(value) => (
                value.updates.as_slice(),
                value.users.len() + value.chats.len(),
                value.date,
                value.seq_start,
                value.seq,
            ),
            tl::enums::Updates::UpdateShort(value) => {
                (std::slice::from_ref(&value.update), 0, value.date, 0, 0)
            }
            _ => return Ok((false, Vec::new())),
        };
        // The SDK has already decoded socket packets. Limit the additional
        // work and retained rows before building any recovery state.
        if updates.len() + peer_rows > reply::MAX_BATCH_ROWS {
            return Err(TransportError::Invalid(
                "native socket update packet exceeds the row limit".into(),
            ));
        }
        let previous = self.common;
        if date < 0
            || seq_start < 0
            || seq < seq_start
            || (seq_start == 0 && seq != 0 && seq < previous.seq)
        {
            return Err(TransportError::Uncertain(
                "inconsistent socket update sequence".into(),
            ));
        }
        check_qts(updates, None)?;
        let (short_marker, recoveries) = self.widgets.socket(
            value,
            previous,
            channel_lookup(&self.boxes, &mut self.channels),
            peers,
        )?;
        let marker = short_marker
            || self.secondary.socket(
                value,
                previous,
                peers,
                previous.seq.checked_add(1) == Some(seq_start),
            );
        Ok((marker, recoveries))
    }

    fn seed_channel_recoveries(&mut self, recoveries: &[widgets::ChannelRecovery]) {
        for recovery in recoveries {
            if let widgets::ChannelSeed::Hint(pts) = recovery.seed {
                self.boxes.try_set_channel_state(recovery.id, pts);
            }
        }
    }

    fn schedule_channel_recoveries(
        &mut self,
        recoveries: Vec<widgets::ChannelRecovery>,
    ) -> Result<()> {
        if !recoveries.is_empty() {
            // Grammers forces channel events while recovery is active. Only
            // schedule after siblings have undergone normal PTS checks.
            // The local signals do not change seq/date or expose an event.
            let updates = recoveries
                .into_iter()
                .map(|recovery| {
                    tl::types::UpdateChannelTooLong {
                        channel_id: recovery.id,
                        pts: None,
                    }
                    .into()
                })
                .collect();
            self.boxes
                .process_updates(UpdatesLike::Updates(
                    tl::types::Updates {
                        updates,
                        users: Vec::new(),
                        chats: Vec::new(),
                        date: 0,
                        seq: 0,
                    }
                    .into(),
                ))
                .map_err(|_| {
                    TransportError::Uncertain("could not schedule channel recovery".into())
                })?;
        }
        Ok(())
    }
    fn socket(&mut self, mut value: UpdatesLike) -> Result<UpdateAndPeers> {
        let mut peers = None;
        let mut detached = None;
        let mut short_date = 0;
        let (marker, recoveries) = if let Some(updates) = socket_updates(&mut value) {
            let prepared = self.prepare_socket(updates, &mut peers)?;
            if let tl::enums::Updates::UpdateShort(short) = updates {
                // This wrapper's date is event evidence, not a new
                // getDifference cursor. The update itself stays untouched.
                short_date = std::mem::take(&mut short.date);
            } else {
                detached = detach_pts_packet(updates, self.common);
            }
            prepared
        } else {
            (false, Vec::new())
        };
        let new_channel_cursor = recoveries
            .iter()
            .any(|recovery| matches!(recovery.seed, widgets::ChannelSeed::Hint(_)));
        self.seed_channel_recoveries(&recoveries);
        let (mut output, mut seen, applied) = match self.boxes.process_updates(value) {
            Ok(mut output) => {
                self.schedule_channel_recoveries(recoveries)?;
                self.stage_socket_checkpoint(&output.0, new_channel_cursor);
                if marker
                    && let Some(index) = output
                        .0
                        .iter()
                        .rposition(|(update, _)| matches!(update, tl::enums::Update::PtsChanged))
                {
                    // Grammers sorts stably. The last PtsChanged is our
                    // appended (or short wrapper's sole) control marker.
                    output.0.remove(index);
                }
                (output, PeerContexts::new(peers), true)
            }
            Err(_) => (Default::default(), PeerContexts::new(peers), false),
        };
        if let Some(((date, seq), gap)) = detached {
            for (_, state) in &mut output.0 {
                state.date = date;
                state.seq = seq;
            }
            if gap {
                // Start recovery only after the detached rows underwent PTS
                // validation; the SDK forces common rows while recovering.
                let _ = self.boxes.process_updates(UpdatesLike::ConnectionClosed);
            }
        } else if short_date != 0 {
            for (_, state) in &mut output.0 {
                state.date = short_date;
            }
        }
        self.widgets.restore(&mut output, &mut seen);
        if applied && detached.is_none() && self.widgets.is_pending() {
            self.widgets.discard_applied(self.common.pts);
        }
        let previous_qts = self.secondary.current;
        self.secondary.contiguous(&mut output, &mut seen);
        if self.secondary.current != previous_qts {
            self.checkpoint.include(Checkpoint::Secondary);
        }
        seen.append(&mut output);
        Ok(output)
    }
    fn difference(
        &mut self,
        mut value: tl::enums::updates::Difference,
    ) -> std::result::Result<UpdateAndPeers, IngestionError> {
        use tl::enums::updates::Difference as D;
        let previous = self.common;
        let previous_qts = self.secondary.current;
        let has_more = matches!(&value, D::Slice(_));
        let checked_metadata = |date, seq| {
            if date < 0 || seq < previous.seq {
                return Err(TransportError::Uncertain(
                    "invalid date or regressing sequence in common difference state".into(),
                ));
            }
            Ok(())
        };
        let check_state = |state: &tl::enums::updates::State, updates: &[_]| -> Result<_> {
            let tl::enums::updates::State::State(state) = state;
            checked_metadata(state.date, state.seq)?;
            // Grammers assigns the response PTS directly. Reject a rewind
            // before capturing secondary events or staging widgets.
            if state.pts < previous.pts {
                return Err(TransportError::Uncertain(
                    "regressing common difference state".into(),
                ));
            }
            if state.qts < previous_qts {
                return Err(TransportError::Uncertain(
                    "regressing secondary difference state".into(),
                ));
            }
            check_qts(updates, Some(state.qts))?;
            if has_more
                && (state.pts, state.qts, state.date.max(1))
                    == (previous.pts, previous_qts, previous.date.max(1))
            {
                // Seq is not sent to getDifference. A slice with the same
                // requested cursor would repeat, potentially replaying updates.
                return Err(TransportError::Retryable(
                    "common difference slice did not advance its cursor".into(),
                ));
            }
            Ok(state.qts)
        };
        let (end, empty_metadata) = match &value {
            D::Difference(value) => (check_state(&value.state, &value.other_updates)?, None),
            D::Slice(value) => (
                check_state(&value.intermediate_state, &value.other_updates)?,
                None,
            ),
            D::Empty(value) => {
                checked_metadata(value.date, value.seq)?;
                (previous_qts, Some((value.date, value.seq)))
            }
            D::TooLong(_) => return Err(IngestionError::CommonHistoryTruncated),
        };
        let mut peers = None;
        let recoveries = self.widgets.difference(
            &mut value,
            previous,
            channel_lookup(&self.boxes, &mut self.channels),
            &mut peers,
        )?;
        let parts = match &mut value {
            D::Difference(value) => Some((
                &mut value.other_updates,
                &mut value.users,
                &mut value.chats,
                &value.state,
            )),
            D::Slice(value) => Some((
                &mut value.other_updates,
                &mut value.users,
                &mut value.chats,
                &value.intermediate_state,
            )),
            _ => None,
        };
        if let Some((updates, users, chats, tl::enums::updates::State::State(state))) = parts {
            self.secondary
                .capture(updates, users, chats, (state.date, state.seq), &mut peers);
        }
        let mut seen = PeerContexts::new(peers);
        // Applying a common difference can advance channel cursors even
        // without delivering an event or moving the common/secondary cursors.
        let previous_channels = (empty_metadata.is_none()
            && (!self.secondary.pending.is_empty() || self.widgets.is_pending()))
        .then(|| self.take_channels());
        self.seed_channel_recoveries(&recoveries);
        let mut output = self.boxes.apply_difference(value);
        self.schedule_channel_recoveries(recoveries)?;
        if let Some((date, seq)) = empty_metadata {
            if (date, seq) != (self.common.date, self.common.seq) {
                self.checkpoint.include(Checkpoint::Primary);
            }
            // The SDK changes only date/seq for an empty difference. Keep the
            // cached channel snapshot, if present, instead of walking all boxes.
            self.common.date = date;
            self.common.seq = seq;
        } else {
            self.stage_checkpoint();
        }
        self.widgets.restore(&mut output, &mut seen);
        if self.widgets.is_pending() {
            self.widgets.recovered(self.common, &mut output, &mut seen);
        }
        self.secondary
            .recovered(end, has_more, &mut output, &mut seen);
        if self.secondary.current != previous_qts {
            self.checkpoint.include(Checkpoint::Secondary);
        }
        // Peer metadata can repeat without delivering an event or advancing a
        // cursor. It must not bypass backoff on an unresolved gap.
        if output.0.is_empty()
            && (!self.secondary.pending.is_empty() || self.widgets.is_pending())
            && self.common == previous
            && self.secondary.current == previous_qts
            && (empty_metadata.is_some()
                || self.channels.as_deref() == previous_channels.as_deref())
        {
            return Err(TransportError::Retryable(
                "difference did not yet close the observed sequence gap".into(),
            )
            .into());
        }
        seen.append(&mut output);
        Ok(output)
    }
    fn channel_difference(
        &mut self,
        requested_channel: i64,
        requested_pts: i32,
        mut value: tl::enums::updates::ChannelDifference,
    ) -> std::result::Result<UpdateAndPeers, IngestionError> {
        use tl::enums::updates::ChannelDifference as D;
        let (end, timeout, finished) = match &value {
            D::Difference(value) => {
                check_qts(&value.other_updates, None)?;
                // Grammers assigns the request's channel cursor to every new
                // message. An explicitly different peer cannot belong to it.
                if value.new_messages.iter().any(|message| {
                    message_peer(message).is_some_and(|peer| {
                        !matches!(peer, tl::enums::Peer::Channel(peer)
                            if peer.channel_id == requested_channel)
                    })
                }) {
                    return Err(TransportError::Uncertain(
                        "channel difference contains a message for another peer".into(),
                    )
                    .into());
                }
                (value.pts, value.timeout, value.r#final)
            }
            D::Empty(value) => (value.pts, value.timeout, value.r#final),
            D::TooLong(_) => return Err(IngestionError::ChannelHistoryTruncated),
        };
        // Grammers sets the channel cursor from the response without a
        // monotonicity check. Reject before staging events or closing recovery.
        if end < requested_pts {
            return Err(
                TransportError::Uncertain("regressing channel difference state".into()).into(),
            );
        }
        // Grammers casts this to unsigned seconds before adding it to Instant.
        if timeout.is_some_and(|timeout| timeout < 0) {
            return Err(
                TransportError::Uncertain("negative channel difference timeout".into()).into(),
            );
        }
        let unchanged = end == requested_pts && matches!(value, D::Empty(_));
        if !finished && end == requested_pts {
            return Err(TransportError::Retryable(
                "channel difference page did not advance its cursor".into(),
            )
            .into());
        }
        // Channel timeouts are for clients viewing a channel, not passive
        // bots. In particular, zero must not start another immediate poll.
        let finish_after_apply = match &mut value {
            D::Difference(value) if finished => {
                value.timeout = None;
                // The SDK ends recovery and sets the endpoint before applying
                // other_updates. That skips channel events inside this page
                // as if they predated our request. Keep recovery active until
                // the SDK has had a chance to deliver them.
                value.r#final = false;
                true
            }
            D::Empty(value) if finished => {
                value.timeout = None;
                false
            }
            _ => false,
        };
        let mut peers = None;
        let recoveries = if let D::Difference(value) = &mut value
            && !value.other_updates.is_empty()
        {
            let previous = self.common;
            let mut recoveries = self.widgets.channel_difference(
                value,
                previous,
                channel_lookup(&self.boxes, &mut self.channels),
                &mut peers,
            )?;
            // This page already covers the requested channel, including a
            // final page whose recovery will be closed below.
            recoveries.retain(|recovery| recovery.id != requested_channel);
            self.secondary.capture(
                &mut value.other_updates,
                &mut value.users,
                &mut value.chats,
                (previous.date, previous.seq),
                &mut peers,
            );
            recoveries
        } else {
            Vec::new()
        };
        let mut seen = PeerContexts::new(peers);
        self.seed_channel_recoveries(&recoveries);
        let mut output = self.boxes.apply_channel_difference(value);
        if finish_after_apply {
            // Use the SDK's cursor-preserving exit, not the variant that
            // evicts the channel state.
            self.boxes
                .end_channel_difference(PrematureEndReason::TemporaryServerIssues);
        }
        self.schedule_channel_recoveries(recoveries)?;
        // An empty page at the requested cursor only changes retry bookkeeping.
        // Applying it is still needed to end channel recovery.
        if !unchanged {
            self.stage_checkpoint();
        }
        self.widgets.restore(&mut output, &mut seen);
        if self.widgets.is_pending() {
            self.widgets.discard_applied(self.common.pts);
        }
        let previous_qts = self.secondary.current;
        self.secondary.contiguous(&mut output, &mut seen);
        if self.secondary.current != previous_qts {
            self.checkpoint.include(Checkpoint::Secondary);
        }
        seen.append(&mut output);
        Ok(output)
    }
}

pub(super) struct Receiver {
    source: Arc<dyn Source>,
    session: Arc<ErasedSession>,
    socket: mpsc::Receiver<UpdatesLike>,
    processor: Processor,
    initialize: bool,
    socket_error: Option<TransportError>,
}
impl Receiver {
    pub(super) async fn new(
        client: Client,
        session: Arc<ErasedSession>,
        socket: mpsc::Receiver<UpdatesLike>,
    ) -> Result<Self> {
        Self::with_source(Arc::new(client), session, socket).await
    }
    async fn with_source(
        source: Arc<dyn Source>,
        session: Arc<ErasedSession>,
        socket: mpsc::Receiver<UpdatesLike>,
    ) -> Result<Self> {
        let state = session.updates_state().await.map_err(|error| {
            session_transport_error(error.as_ref(), "could not load native update state")
        })?;
        let processor = Processor::new(state, true)?;
        let initialize = processor.boxes.is_empty();
        Ok(Self {
            source,
            session,
            socket,
            processor,
            initialize,
            socket_error: None,
        })
    }
    async fn recovery_request<T>(
        &self,
        work: impl AsyncFnOnce(Instant) -> RecoveryResult<T>,
    ) -> RecoveryResult<T> {
        let deadline = Instant::now() + REQUEST_TIMEOUT;
        let result = match crate::time::before_deadline(deadline, work(deadline)).await {
            // Preserve a definite failure from the poll that crossed the
            // deadline. A late success cannot advance the cursor.
            Some(Err(error)) => Err(error),
            Some(Ok(value)) if Instant::now() < deadline => Ok(value),
            _ => Err(recovery_timeout()),
        };
        match result {
            Err(error)
                if self.socket.is_closed()
                    && (error.is_transient()
                        || matches!(
                            error,
                            IngestionError::Transport(TransportError::FloodWait(_))
                        )) =>
            {
                Err(IngestionError::StreamClosed)
            }
            result => result,
        }
    }
    pub(super) async fn next(&mut self) -> std::result::Result<UpdateAndPeers, IngestionError> {
        if let Some(error) = &self.socket_error {
            return Err(error.clone().into());
        }
        loop {
            if self.socket.is_closed() && self.socket.is_empty() {
                return Err(IngestionError::StreamClosed);
            }
            if self.initialize {
                let state = self
                    .recovery_request(async |_| self.source.state().await)
                    .await?;
                self.processor.install_baseline(state)?;
                self.initialize = false;
                // This initial baseline is committed only by explicit acknowledgement.
                return Ok(Default::default());
            }
            let deadline = self.processor.boxes.check_deadlines();
            if let Some(query) = self.processor.difference_request() {
                let value = self
                    .recovery_request(async |_| self.source.difference(query).await)
                    .await?;
                return self.processor.difference(value);
            }
            if let Some(mut query) = self.processor.boxes.get_channel_difference() {
                let (requested_channel, requested_pts, value) = self
                    .recovery_request(async |deadline| {
                        let tl::enums::InputChannel::Channel(channel) = &mut query.channel else {
                            return Err(TransportError::Invalid(
                                "invalid channel recovery request".into(),
                            )
                            .into());
                        };
                        let requested_channel = channel.channel_id;
                        let id = peer_id(Peer::Channel(requested_channel)).ok_or_else(|| {
                            TransportError::Invalid("invalid channel recovery identity".into())
                        })?;
                        let peer = self.session.peer(id).await.map_err(|error| {
                            ingestion_session_error(error, "could not load recovery peer")
                        })?;
                        let auth = cached_peer_auth(id, peer)?
                            .filter(|auth| auth.hash() != 0)
                            .ok_or_else(|| {
                                TransportError::Unsupported(
                                    "channel recovery requires a cached access hash".into(),
                                )
                            })?;
                        channel.access_hash = auth.hash();
                        query.limit = 100;
                        let requested_pts = query.pts;
                        if Instant::now() >= deadline {
                            return Err(recovery_timeout());
                        }
                        let value = self.source.channel_difference(query).await?;
                        Ok((requested_channel, requested_pts, value))
                    })
                    .await?;
                return self
                    .processor
                    .channel_difference(requested_channel, requested_pts, value);
            }
            match tokio::time::timeout_at(deadline.into(), self.socket.recv()).await {
                Ok(Some(value)) => {
                    let result = self.processor.socket(value);
                    if let Err(error) = &result {
                        // The socket packet is gone. A later call must not
                        // advance beyond rejected input that may not replay.
                        self.socket_error = Some(error.clone());
                    }
                    return result.map_err(IngestionError::from);
                }
                Ok(None) => return Err(IngestionError::StreamClosed),
                Err(_) => {}
            }
        }
    }
    pub(super) async fn sync_update_state(&mut self) -> std::result::Result<(), IngestionError> {
        let Some(checkpoint) = self.processor.take_checkpoint() else {
            return Ok(());
        };
        // The pending connection stage prevents another next() if this write
        // fails or is cancelled. A retry can re-collect the unchanged cursor.
        self.session
            .set_update_state(checkpoint)
            .await
            .map_err(|error| {
                ingestion_session_error(error, "could not persist native update cursor")
            })?;
        self.processor.checkpoint = Checkpoint::None;
        Ok(())
    }
}
