//! Native albums with upload conversion, peer preflight and random-ID receipts.

use super::{GrammersTransport, PeerResolver, io, mapping, media};
use crate::{
    album::{
        Command, Delivery, GroupId, MAX_ITEMS, MAX_RESPONSE_BYTES, Outcome, Transport, invalid,
        uncertain,
    },
    event::RawFormat,
    model::*,
    receipt::Protocol,
    text::EntityKind,
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use std::collections::BTreeMap;
use tokio_util::sync::CancellationToken;

pub struct Prepared {
    pub destination: tl::enums::InputPeer,
    pub reply_peer: Option<tl::enums::InputPeer>,
    pub send_as: Option<tl::enums::InputPeer>,
    pub monoforum: Option<tl::enums::InputPeer>,
    pub users: BTreeMap<UserId, tl::enums::InputUser>,
    pub media: Vec<tl::enums::InputMedia>,
}

// Routing must be fully validated before any album upload.
async fn prepare_routing(
    command: &Command,
    resolver: &dyn PeerResolver,
    cancel: &CancellationToken,
) -> Result<Prepared, TransportError> {
    let scope = &command.scope;
    let Target::Chat { peer, .. } = scope.target else {
        unreachable!()
    };
    let destination = io::resolve(resolver, peer, cancel).await?;
    let foreign = command
        .options
        .reply
        .as_ref()
        .and_then(|reply| reply.chat)
        .filter(|reply_peer| *reply_peer != peer);
    let reply_peer = if command
        .options
        .reply
        .as_ref()
        .is_some_and(|reply| matches!(reply.message, crate::reply::ReplyMessage::Story(_)))
    {
        Some(destination.clone())
    } else {
        match foreign {
            Some(peer) => Some(io::resolve(resolver, peer, cancel).await?),
            None => None,
        }
    };
    let monoforum = match scope.target.native_topic() {
        Some(user) => Some(io::resolve(resolver, Peer::User(user.0), cancel).await?),
        None => None,
    };
    mapping::reply_to_with_topic(
        scope,
        &command.options,
        reply_peer.clone(),
        monoforum.clone(),
    )?;
    let send_as = match command.native.send_as {
        Some(peer) => Some(io::resolve(resolver, peer, cancel).await?),
        None => None,
    };
    Ok(Prepared {
        destination,
        reply_peer,
        send_as,
        monoforum,
        users: BTreeMap::new(),
        media: vec![],
    })
}
pub fn album_request(
    bot: BotId,
    command: &Command,
    prepared: Prepared,
) -> Result<tl::functions::messages::SendMultiMedia, TransportError> {
    command.validate(bot, Protocol::Native)?;
    checked_album_request(bot, command, prepared)
}

fn checked_album_request(
    bot: BotId,
    command: &Command,
    prepared: Prepared,
) -> Result<tl::functions::messages::SendMultiMedia, TransportError> {
    let scope = &command.scope;
    let Target::Chat { peer, .. } = command.scope.target else {
        unreachable!()
    };
    let matching = |expected, resolved: &Option<tl::enums::InputPeer>| match (expected, resolved) {
        (None, None) => true,
        (Some(peer), Some(value)) => mapping::matches_peer(value, peer),
        _ => false,
    };
    if !mapping::matches_peer(&prepared.destination, peer)
        || !matching(command.native.send_as, &prepared.send_as)
        || !matching(
            scope.target.native_topic().map(|u| Peer::User(u.0)),
            &prepared.monoforum,
        )
        || prepared.media.len() != command.items.len()
    {
        return Err(invalid("album prepared peer/media mismatch"));
    }
    let mut multi_media = Vec::with_capacity(command.items.len());
    for ((item, media), random_id) in command
        .items
        .iter()
        .zip(prepared.media)
        .zip(command.random_ids())
    {
        if !media::matches_collection_item(bot, &item.media, &media) {
            return Err(invalid(
                "album media must contain matching native references and flags",
            ));
        }
        multi_media.push(
            tl::types::InputSingleMedia {
                media,
                random_id,
                message: item.caption.plain.clone(),
                entities: Some(mapping::entities(&item.caption, &prepared.users)?),
            }
            .into(),
        );
    }
    let reply_to = mapping::reply_to_with_topic(
        scope,
        &command.options,
        prepared.reply_peer,
        prepared.monoforum,
    )?;
    Ok(tl::functions::messages::SendMultiMedia {
        silent: command.options.silent,
        background: command.native.background,
        clear_draft: command.native.clear_draft,
        noforwards: command.options.protect_content,
        update_stickersets_order: command.native.update_stickersets_order,
        invert_media: command.items[0].caption_above,
        allow_paid_floodskip: command.options.paid_broadcast,
        peer: prepared.destination,
        reply_to,
        multi_media,
        schedule_date: None,
        send_as: prepared.send_as,
        quick_reply_shortcut: None,
        effect: command.options.effect,
        allow_paid_stars: command.native.allow_paid_stars,
    })
}

#[derive(Clone, Copy, Default)]
struct Member<'a> {
    destination: i32,
    group: Option<i64>,
    // None means no observation. Some(None) means absent or conflicting media.
    media: Option<Option<&'a tl::enums::MessageMedia>>,
}

/// Validate a bounded canonical `messages.sendMultiMedia` reply and retain it.
pub fn album_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.scope.bot, Protocol::Native)?;
    checked_album_response(command, bytes, command.random_ids())
}

fn checked_album_response(
    command: &Command,
    bytes: bytes::Bytes,
    random_ids: impl Iterator<Item = i64>,
) -> Result<Outcome, TransportError> {
    let scope = &command.scope;
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let response: tl::enums::Updates = io::decode_canonical(&bytes).map_err(|_| uncertain())?;
    let updates = super::updates_ref(&response);
    let mut members = [Member::default(); MAX_ITEMS];
    let members = &mut members[..command.items.len()];
    let mut index = [(0, 0); MAX_ITEMS];
    let index = &mut index[..members.len()];
    for (i, (entry, random_id)) in index.iter_mut().zip(random_ids).enumerate() {
        *entry = (random_id, i);
    }
    index.sort_unstable_by_key(|&(id, _)| id);
    for update in updates {
        if let tl::enums::Update::MessageId(v) = update
            && let Ok(i) = index.binary_search_by_key(&v.random_id, |&(id, _)| id)
        {
            let member = &mut members[index[i].1];
            if v.id <= 0 || (member.destination != 0 && member.destination != v.id) {
                return Err(uncertain());
            }
            member.destination = v.id;
        }
    }
    // Re-key the same index without moving members out of request order.
    for (i, (entry, member)) in index.iter_mut().zip(members.iter()).enumerate() {
        *entry = (i64::from(member.destination), i);
    }
    index.sort_unstable_by_key(|&(id, _)| id);
    let index = &index[index.partition_point(|&(id, _)| id == 0)..];
    if index.array_windows::<2>().any(|[a, b]| a.0 == b.0) {
        return Err(uncertain());
    }
    let Target::Chat { peer, thread, .. } = command.scope.target else {
        unreachable!()
    };
    let business = super::business::id(&command.scope).is_some();
    let native_topic = scope.target.native_topic();
    let thread = if native_topic.is_none() {
        super::topic::specific_forum_thread(thread)
    } else {
        thread
    };
    let needs_witness = business || thread.is_some() || native_topic.is_some();
    let mut uncorrelated = [(0, 0); MAX_ITEMS];
    let uncorrelated = &mut uncorrelated[..members.len()];
    let mut uncorrelated_len = 0;
    // Ordinary replies without a mapping cannot prove any album member.
    let message_updates = if business || !index.is_empty() {
        updates
    } else {
        &[]
    };
    for update in message_updates {
        let Some((message, is_new)) = super::receipts::chat_update_message(scope, update) else {
            continue;
        };
        let mut member = index
            .binary_search_by_key(&i64::from(message.id), |&(id, _)| id)
            .ok()
            .map(|i| &mut members[index[i].1]);
        let check_group = is_new && (business || member.is_some());
        if !check_group && member.is_none() {
            continue;
        }
        // Business wrappers already checked the peer. Channels have their own
        // message ID sequence; private chats and basic groups share one.
        let actual_peer = super::updates::peer(&message.peer_id);
        if !business && actual_peer != peer {
            if check_group
                && !matches!(peer, Peer::Channel(_))
                && !matches!(actual_peer, Peer::Channel(_))
            {
                return Err(uncertain());
            }
            continue;
        }
        let matching_topic =
            (business && thread.is_none()) || super::topic::matches(scope, message);
        let matching_context = matching_topic
            && (business
                || (message.via_business_bot_id.is_none() && message.guestchat_via_from.is_none()));
        if check_group {
            let group = message
                .grouped_id
                .filter(|&id| id != 0)
                .ok_or_else(uncertain)?;
            if message.id <= 0 || !message.out || !matching_context {
                return Err(uncertain());
            }
            if let Some(member) = &mut member {
                if member
                    .group
                    .replace(group)
                    .is_some_and(|previous| previous != group)
                {
                    return Err(uncertain());
                }
            } else {
                // Business replies can identify delivered messages without
                // mapping them to request items. Keep just a bounded prefix.
                match uncorrelated[..uncorrelated_len]
                    .binary_search_by_key(&message.id, |&(id, _)| id)
                {
                    Ok(i) if uncorrelated[i].1 != group => return Err(uncertain()),
                    Ok(_) => {}
                    Err(i) => {
                        if uncorrelated_len == uncorrelated.len() {
                            return Err(uncertain());
                        }
                        uncorrelated.copy_within(i..uncorrelated_len, i + 1);
                        uncorrelated[i] = (message.id, group);
                        uncorrelated_len += 1;
                    }
                }
            }
        }
        if let Some(member) = member
            && matching_context
        {
            // A full message with no media can contradict one with media.
            // Neither update order nor the edit/new distinction resolves it.
            let observed = message.media.as_ref();
            let current = member.media.get_or_insert(observed);
            if *current != observed {
                *current = None;
            }
        }
    }
    let delivered =
        |member: &Member<'_>| member.destination > 0 && (!needs_witness || member.group.is_some());
    let mapped_count = members.iter().filter(|member| delivered(member)).count();
    let total_deliveries = mapped_count + uncorrelated_len;
    if total_deliveries > members.len() {
        return Err(uncertain());
    }
    let complete = total_deliveries == members.len();
    let mut deliveries = Vec::with_capacity(total_deliveries);
    let mut unresolved = Vec::with_capacity(if complete {
        0
    } else {
        members.len() - mapped_count
    });
    for (item, member) in command.items.iter().zip(members) {
        if delivered(member) {
            let id = MessageId(member.destination);
            deliveries.push(Delivery {
                item: Some(item.key.clone()),
                message: id,
                group: member.group.map(GroupId::Native),
                media: member.media.flatten().map_or_else(Vec::new, |value| {
                    super::receipts::media_receipts(
                        scope,
                        &RemoteMessage::Chat(id),
                        &item.media,
                        value,
                    )
                }),
            });
        } else if !complete {
            unresolved.push(item.key.clone());
        }
    }
    for &(id, group) in &uncorrelated[..uncorrelated_len] {
        deliveries.push(Delivery {
            item: None,
            message: MessageId(id),
            group: Some(GroupId::Native(group)),
            media: vec![],
        });
    }
    Outcome {
        command: command.clone(),
        deliveries,
        unresolved,
        not_sent: vec![],
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    }
    .finish_native()
}

#[async_trait::async_trait]
impl Transport for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn send(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        command.validate(self.bot, Protocol::Native)?;
        command.validate_dates_at(crate::text::unix_now())?;
        for item in &command.items {
            media::validate(self.bot, &item.media)?;
        }
        self.references.validate_media(
            self.bot,
            command.items.iter().map(|item| item.media.as_ref()),
        )?;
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
        let mut progress = self.upload_batch(Some(command.id));
        let request = io::read(
            async {
                let routing = prepare_routing(command, self.resolver.as_ref(), cancel).await?;
                let mut users = BTreeMap::new();
                for item in &command.items {
                    for entity in &item.caption.entities {
                        if let EntityKind::Mention { user } = entity.kind
                            && !users.contains_key(&user)
                        {
                            let peer =
                                io::resolve(self.resolver.as_ref(), Peer::User(user.0), cancel)
                                    .await?;
                            users.insert(user, mapping::input_user(peer, user)?);
                        }
                    }
                    mapping::entities(&item.caption, &users)?;
                }
                let prepared_media = self
                    .album_media(
                        &command.scope,
                        &routing.destination,
                        &command.items,
                        &mut progress,
                    )
                    .await?;
                checked_album_request(
                    self.bot,
                    command,
                    Prepared {
                        users,
                        media: prepared_media,
                        ..routing
                    },
                )
            },
            cancel,
        )
        .await?;
        command.validate_dates_at(crate::text::unix_now())?;
        let mut random_ids = [0; MAX_ITEMS];
        let random_ids = &mut random_ids[..request.multi_media.len()];
        for (id, tl::enums::InputSingleMedia::Media(item)) in
            random_ids.iter_mut().zip(&request.multi_media)
        {
            *id = item.random_id;
        }
        let bytes = io::mutate(
            self.references.execute(
                self.bot,
                super::references::media_sources(command.media_items()),
                request,
                self.reference_source.as_ref(),
                super::references::ScopedWire::<MAX_RESPONSE_BYTES>(self, &command.scope),
            ),
            cancel,
        )
        .await?
        .ok_or_else(uncertain)?;
        let outcome = checked_album_response(command, bytes, random_ids.iter().copied())?;
        if outcome.complete() {
            progress.succeeded();
        }
        Ok(outcome)
    }
}
