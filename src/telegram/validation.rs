use super::{PeerResolver, mapping};
use crate::{
    model::*,
    plan::{ActionBatch, ActionRef, EditKind},
    store::StoreError,
    text::EntityKind,
    transport::TransportError,
};
use grammers_session::types::{PeerAuth, PeerId, PeerInfo};
use std::collections::BTreeSet;

pub(super) fn peer_info_id(peer: &PeerInfo) -> Option<PeerId> {
    peer_id(match peer {
        PeerInfo::User { id, .. } => Peer::User(*id),
        PeerInfo::Chat { id } => Peer::Group(*id),
        PeerInfo::Channel { id, .. } => Peer::Channel(*id),
    })
}

pub(super) fn peer_id(peer: Peer) -> Option<PeerId> {
    match peer {
        Peer::User(id) => PeerId::user(id),
        // Grammers 0.12 eagerly computes dialog IDs, even outside the valid range.
        Peer::Group(id) if id > 0 => PeerId::chat(id),
        Peer::Channel(id) if (1..=i64::MAX - 1_000_000_000_000).contains(&id) => {
            PeerId::channel(id)
        }
        _ => None,
    }
}

pub(super) fn cached_peer_auth(
    id: PeerId,
    peer: Option<PeerInfo>,
) -> Result<Option<PeerAuth>, StoreError> {
    let Some(peer) = peer else {
        return Ok(None);
    };
    if peer_info_id(&peer) != Some(id) {
        return Err(StoreError::Corrupt(
            "cached session peer does not match the requested identity".into(),
        ));
    }
    Ok(peer.auth())
}

pub(super) fn session_transport_error(
    error: &(dyn std::error::Error + 'static),
    message: &'static str,
) -> TransportError {
    match error.downcast_ref::<StoreError>() {
        Some(StoreError::Corrupt(_) | StoreError::Invalid(_)) => {
            TransportError::Invalid(message.into())
        }
        _ => TransportError::Retryable(message.into()),
    }
}

/// Resolve every known request peer before the engine can delete an old screen.
/// Access may still change at Telegram between preflight and execution.
pub(super) async fn peers(
    resolver: &dyn PeerResolver,
    scope: &Scope,
    actions: ActionBatch<'_>,
) -> Result<(), TransportError> {
    let mut peers = BTreeSet::new();
    let mut first = None;
    let mut add = |peer| {
        if *first.get_or_insert(peer) != peer {
            peers.insert(peer);
        }
    };
    for action in actions.iter() {
        if matches!(action, ActionRef::Adopt { .. }) {
            continue;
        }
        if let Target::Chat { peer, .. } = scope.target {
            add(peer);
        }
        if matches!(action, ActionRef::Send { .. })
            && let Some(user) = scope.target.native_topic()
        {
            add(Peer::User(user.0));
        }
        match action {
            ActionRef::Send { message } | ActionRef::Edit { message, .. } => {
                if let Some(options) = &message.options.ephemeral {
                    add(Peer::User(options.receiver.0));
                }
            }
            ActionRef::Delete {
                remote: RemoteMessage::Ephemeral { receiver, .. },
                ..
            } => {
                add(Peer::User(receiver.0));
            }
            _ => {}
        }
        let message = match action {
            ActionRef::Send { message } => {
                if let Some(peer) = message.options.native.send_as {
                    add(peer);
                }
                if let Some(peer) = message.options.reply.as_ref().and_then(|r| r.chat) {
                    add(peer);
                }
                message
            }
            ActionRef::Edit { message, kind, .. }
                if kind != EditKind::Keyboard && !crate::widget::is_state_edit(kind) =>
            {
                message
            }
            _ => continue,
        };
        let text = match &message.content {
            Content::Widget(widget) => Some(&widget.caption),
            Content::PaidMedia(paid) => Some(&paid.caption),
            Content::Poll(poll) => {
                for text in poll.texts() {
                    for entity in &text.entities {
                        if let EntityKind::Mention { user } = entity.kind {
                            add(Peer::User(user.0));
                        }
                    }
                }
                None
            }
            Content::Text { text, .. } | Content::Media { caption: text, .. } => Some(text),
            Content::Rich(rich) => {
                rich.visit_mentions(|user| add(Peer::User(user.0)))
                    .map_err(|e| TransportError::Invalid(e.to_string()))?;
                None
            }
            _ => None,
        };
        if let Some(text) = text {
            for entity in &text.entities {
                if let EntityKind::Mention { user } = entity.kind {
                    add(Peer::User(user.0));
                }
            }
        }
    }
    // The ordinary chat-only case does not allocate a tree node.
    let singleton = if peers.is_empty() {
        first
    } else {
        peers.insert(first.expect("additional peers require a first peer"));
        None
    };
    for peer in singleton.into_iter().chain(peers) {
        let resolved = resolver.resolve(peer).await?;
        if !mapping::matches_peer(&resolved, peer) {
            return Err(TransportError::Invalid(
                "preflight resolved a different peer".into(),
            ));
        }
    }
    Ok(())
}
