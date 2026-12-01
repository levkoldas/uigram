use super::{engagement::reaction, peer, tl};
use crate::{
    event::Event,
    model::{MessageId, Target, UserId},
    reaction::{Count, MAX_REACTIONS, PaidReactor, Recent, Snapshot},
};

pub(super) fn update(value: &tl::enums::Update) -> Option<(Option<Target>, Option<UserId>, Event)> {
    let tl::enums::Update::MessageReactions(value) = value else {
        return None;
    };
    let tl::enums::MessageReactions::Reactions(raw) = &value.reactions;
    if raw.results.len() > MAX_REACTIONS
        || raw
            .recent_reactions
            .as_ref()
            .is_some_and(|v| v.len() > MAX_REACTIONS)
        || raw
            .top_reactors
            .as_ref()
            .is_some_and(|v| v.len() > MAX_REACTIONS)
    {
        return None;
    }
    let counts = raw
        .results
        .iter()
        .map(|count| {
            let tl::enums::ReactionCount::Count(count) = count;
            Some(Count {
                reaction: reaction(&count.reaction),
                total: count.count.try_into().ok()?,
                chosen_order: count.chosen_order,
            })
        })
        .collect::<Option<_>>()?;
    let recent = match &raw.recent_reactions {
        None => None,
        Some(values) => Some(
            values
                .iter()
                .map(|value| {
                    let tl::enums::MessagePeerReaction::Reaction(value) = value;
                    Some(Recent {
                        peer: peer(&value.peer_id),
                        date: value.date.try_into().ok()?,
                        reaction: reaction(&value.reaction),
                        big: value.big,
                        unread: value.unread,
                        mine: value.my,
                    })
                })
                .collect::<Option<_>>()?,
        ),
    };
    let top_reactors = match &raw.top_reactors {
        None => None,
        Some(values) => Some(
            values
                .iter()
                .map(|value| {
                    let tl::enums::MessageReactor::Reactor(value) = value;
                    Some(PaidReactor {
                        peer: value.peer_id.as_ref().map(peer),
                        stars: value.count.try_into().ok()?,
                        top: value.top,
                        mine: value.my,
                        anonymous: value.anonymous,
                    })
                })
                .collect::<Option<_>>()?,
        ),
    };
    let snapshot = Snapshot {
        chat: peer(&value.peer),
        message: MessageId(value.msg_id),
        thread: value.top_msg_id.map(MessageId),
        saved_peer: value.saved_peer_id.as_ref().map(peer),
        minimal: raw.min,
        can_see_list: raw.can_see_list,
        reactions_as_tags: raw.reactions_as_tags,
        counts,
        recent,
        top_reactors,
    };
    snapshot.validate().ok()?;
    // Saved-message dialogs still use the explicit fallback. Channel saved-peer
    // identities address native monoforum topics, never HTTP topic integers.
    let native_topic =
        super::super::topic::incoming(snapshot.chat, value.saved_peer_id.as_ref()).ok()?;
    let target =
        (snapshot.saved_peer.is_none() || native_topic.is_some()).then_some(Target::Chat {
            peer: snapshot.chat,
            thread: snapshot.thread,
            business_connection: None,
            direct_topic: None,
            native_topic,
        });
    Some((
        target,
        None,
        Event::ReactionSnapshot {
            snapshot: Box::new(snapshot),
        },
    ))
}
