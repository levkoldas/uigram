//! Native forwarding/copying with stable random IDs and correlation evidence.
use super::{GrammersTransport, PeerResolver, io, mapping::matches_peer};
use crate::{
    event::RawFormat,
    forwarding::{
        Command, Delivery, MAX_MESSAGES, MAX_RESPONSE_BYTES, NativeMode, NativeSourceKind,
        Operation, Outcome, Transport, invalid, uncertain,
    },
    model::{BotId, MessageId, Peer, Target},
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

/// Resolved peers must match command identities; no unverified access hash is used.
pub struct Peers {
    pub source: tl::enums::InputPeer,
    pub destination: tl::enums::InputPeer,
    pub send_as: Option<tl::enums::InputPeer>,
    pub monoforum: Option<tl::enums::InputPeer>,
}
pub fn forward_request(
    bot: BotId,
    command: &Command,
    peers: Peers,
) -> Result<tl::functions::messages::ForwardMessages, TransportError> {
    command.validate(bot, Protocol::Native)?;
    map_request(command, peers)
}

fn map_request(
    command: &Command,
    peers: Peers,
) -> Result<tl::functions::messages::ForwardMessages, TransportError> {
    let Target::Chat {
        peer,
        thread,
        native_topic,
        ..
    } = command.destination
    else {
        unreachable!()
    };
    let Operation::Native { mode, options } = &command.operation else {
        unreachable!()
    };
    let optional = |resolved: &Option<tl::enums::InputPeer>, expected: Option<Peer>| match (
        resolved, expected,
    ) {
        (None, None) => true,
        (Some(value), Some(peer)) => matches_peer(value, peer),
        _ => false,
    };
    if !matches_peer(&peers.source, command.source)
        || !matches_peer(&peers.destination, peer)
        || !optional(&peers.send_as, options.send_as)
        || !optional(
            &peers.monoforum,
            native_topic.map(|user| Peer::User(user.0)),
        )
    {
        return Err(invalid("forward/copy resolved peer mismatch"));
    }
    Ok(tl::functions::messages::ForwardMessages {
        silent: command.silent,
        background: options.background,
        with_my_score: options.with_my_score,
        drop_author: matches!(mode, NativeMode::Copy { .. }),
        drop_media_captions: matches!(
            mode,
            NativeMode::Copy {
                remove_caption: true
            }
        ),
        noforwards: command.protect_content,
        allow_paid_floodskip: options.paid_broadcast,
        from_ephemeral: options.source_kind == NativeSourceKind::Ephemeral,
        from_peer: peers.source,
        id: command.messages.iter().map(|id| id.0).collect(),
        random_id: command.random_ids().collect(),
        to_peer: peers.destination,
        top_msg_id: thread.map(|id| id.0),
        reply_to: if native_topic.is_some() {
            super::mapping::reply_to_with_topic(
                &command.scope(),
                &Default::default(),
                None,
                peers.monoforum,
            )?
        } else {
            None
        },
        schedule_date: None, // Bots cannot use native scheduled messages.
        schedule_repeat_period: None,
        send_as: peers.send_as,
        quick_reply_shortcut: None, // User-only API.
        effect: options.effect,
        video_timestamp: options.video_timestamp,
        allow_paid_stars: options.allow_paid_stars,
        suggested_post: options
            .suggested_post
            .as_ref()
            .map(super::suggested_post::input),
    })
}
async fn resolve(
    resolver: &dyn PeerResolver,
    peer: Peer,
    cancel: &CancellationToken,
) -> Result<tl::enums::InputPeer, TransportError> {
    match peer {
        Peer::Group(chat_id) => Ok(tl::types::InputPeerChat { chat_id }.into()),
        peer => io::resolve(resolver, peer, cancel).await,
    }
}
async fn prepare(
    bot: BotId,
    command: &Command,
    resolver: &dyn PeerResolver,
    cancel: &CancellationToken,
) -> Result<tl::functions::messages::ForwardMessages, TransportError> {
    command.validate(bot, Protocol::Native)?;
    let Target::Chat { peer, .. } = command.destination else {
        unreachable!()
    };
    let Operation::Native { options, .. } = &command.operation else {
        unreachable!()
    };
    let source = resolve(resolver, command.source, cancel).await?;
    let destination = resolve(resolver, peer, cancel).await?;
    let send_as = match options.send_as {
        Some(peer) => Some(resolve(resolver, peer, cancel).await?),
        None => None,
    };
    let monoforum = match command.destination.native_topic().map(|u| Peer::User(u.0)) {
        Some(peer) => Some(resolve(resolver, peer, cancel).await?),
        None => None,
    };
    map_request(
        command,
        Peers {
            source,
            destination,
            send_as,
            monoforum,
        },
    )
}

#[derive(Clone, Copy, Default)]
struct Correlation {
    random_id: i64,
    source_index: usize,
    destination_id: i32,
    topic_confirmed: bool,
}

/// Project a bounded, complete canonical `messages.forwardMessages` reply.
///
/// The original TL bytes are retained as evidence; a decoded value cannot
/// establish the wire boundary or reveal fields discarded by the decoder.
pub fn forward_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    project_response(command, bytes, command.random_ids())
}

fn project_response(
    command: &Command,
    bytes: bytes::Bytes,
    random_ids: impl ExactSizeIterator<Item = i64>,
) -> Result<Outcome, TransportError> {
    debug_assert_eq!(random_ids.len(), command.messages.len());
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let response: tl::enums::Updates = io::decode_canonical(&bytes).map_err(|_| uncertain())?;
    let Target::Chat {
        peer: destination,
        thread,
        native_topic,
        ..
    } = command.destination
    else {
        unreachable!()
    };
    let mut correlations = [Correlation::default(); MAX_MESSAGES];
    let correlations = &mut correlations[..command.messages.len()];
    for (index, (row, random_id)) in correlations.iter_mut().zip(random_ids).enumerate() {
        row.random_id = random_id;
        row.source_index = index;
    }
    correlations.sort_unstable_by_key(|row| row.random_id);
    let updates = super::updates_ref(&response);
    for update in updates {
        if let tl::enums::Update::MessageId(update) = update
            && let Ok(index) =
                correlations.binary_search_by_key(&update.random_id, |row| row.random_id)
        {
            let row = &mut correlations[index];
            if update.id <= 0 || (row.destination_id != 0 && row.destination_id != update.id) {
                return Err(uncertain());
            }
            row.destination_id = update.id;
        }
    }

    correlations.sort_unstable_by_key(|row| row.destination_id);
    let first_mapped = correlations.partition_point(|row| row.destination_id == 0);
    let mapped = &mut correlations[first_mapped..];
    // Check the full mapping, including rows that may lack a topic witness.
    if mapped
        .array_windows::<2>()
        .any(|[a, b]| a.destination_id == b.destination_id)
    {
        return Err(uncertain());
    }
    let channel_destination = matches!(destination, Peer::Channel(_));
    let forum_thread = super::topic::specific_forum_thread(thread);
    let needs_witness = native_topic.is_some() || forum_thread.is_some();
    if !mapped.is_empty() {
        for update in updates {
            let (message, channel_update) = match update {
                tl::enums::Update::NewMessage(v) => (&v.message, false),
                tl::enums::Update::NewChannelMessage(v) => (&v.message, true),
                _ => continue,
            };
            let (id, peer) = match message {
                tl::enums::Message::Message(v) => (v.id, Some(&v.peer_id)),
                tl::enums::Message::Service(v) => (v.id, Some(&v.peer_id)),
                tl::enums::Message::Empty(v) => (v.id, v.peer_id.as_ref()),
            };
            // A peerless placeholder doesn't identify a delivery context.
            let Some(peer) = peer.map(super::updates::peer) else {
                continue;
            };
            // Channels each have their own ID sequence. The common sequence
            // is shared by private chats and basic groups in this account.
            if (channel_destination && peer != destination)
                || (!channel_destination && matches!(peer, Peer::Channel(_)))
            {
                continue;
            }
            let Ok(index) = mapped.binary_search_by_key(&id, |row| row.destination_id) else {
                continue;
            };
            if peer != destination || channel_update != channel_destination {
                return Err(uncertain());
            }
            let (out, saved_peer, reply_to, witness) = match message {
                tl::enums::Message::Message(v) => {
                    (v.out, v.saved_peer_id.as_ref(), v.reply_to.as_ref(), true)
                }
                tl::enums::Message::Service(v) => {
                    (v.out, v.saved_peer_id.as_ref(), v.reply_to.as_ref(), false)
                }
                tl::enums::Message::Empty(_) => continue,
            };
            let matches_thread = if native_topic.is_some() {
                // The RPC targets the user's topic, not a message thread
                // inside it. Monoforum threads need not set forum_topic.
                !matches!(reply_to, Some(tl::enums::MessageReplyHeader::Header(header))
                    if header.forum_topic || header.reply_to_top_id.is_some())
            } else {
                super::topic::thread(peer, reply_to, None) == Ok(forum_thread)
            };
            if !out
                || super::topic::incoming(peer, saved_peer).ok() != Some(native_topic)
                || !matches_thread
            {
                return Err(uncertain());
            }
            // A service update can contradict a mapping, but cannot witness
            // the delivery of a forwarded/copied message in a specific topic.
            mapped[index].topic_confirmed |= witness;
        }
    }

    // A bare mapping proves ordinary/General delivery, but not a specific topic.
    let delivered =
        |row: &Correlation| row.destination_id != 0 && (!needs_witness || row.topic_confirmed);
    let count = correlations.iter().filter(|row| delivered(row)).count();
    let mut deliveries = Vec::with_capacity(count);
    let mut unresolved = Vec::with_capacity(correlations.len() - count);
    for (index, &source) in command.messages.iter().enumerate() {
        // Source indices form a permutation. Each swap fixes a row at its
        // original index, so restoring source order requires at most n - 1 swaps.
        while correlations[index].source_index != index {
            let original_index = correlations[index].source_index;
            correlations.swap(index, original_index);
        }
        let row = &correlations[index];
        if delivered(row) {
            deliveries.push(Delivery {
                source: Some(source),
                destination: MessageId(row.destination_id),
            });
        } else {
            unresolved.push(source);
        }
    }
    Ok(Outcome {
        command: command.clone(),
        deliveries,
        unresolved,
        not_sent: vec![],
        skipped: None,
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    })
}
#[async_trait::async_trait]
impl Transport for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn forward(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        let request = prepare(self.bot, command, self.resolver.as_ref(), cancel).await?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| TransportError::Retryable("adapter closed".into()))
            },
            cancel,
        )
        .await?;
        io::read(self.admit(&request, None, Some(cancel)), cancel).await?;
        let response = io::mutate(
            io::invoke_wire::<MAX_RESPONSE_BYTES, _>(&self.client, &request, None),
            cancel,
        )
        .await?
        .ok_or_else(uncertain)?;
        project_response(command, response, request.random_id.iter().copied())
    }
}
