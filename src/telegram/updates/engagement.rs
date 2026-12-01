use super::{peer, tl};
use crate::{
    event::Event,
    model::{MessageId, Peer, Target, UserId},
    reaction::{self, Actor, CustomEmojiId, Protocol, Reaction},
};

pub(super) fn reaction(value: &tl::enums::Reaction) -> Reaction {
    match value {
        tl::enums::Reaction::Emoji(value) => Reaction::Emoji(value.emoticon.clone()),
        tl::enums::Reaction::CustomEmoji(value) => {
            Reaction::CustomEmoji(CustomEmojiId::Mtproto(value.document_id))
        }
        tl::enums::Reaction::Paid => Reaction::Paid,
        tl::enums::Reaction::Empty => Reaction::Empty,
    }
}
fn target(chat: Peer) -> Option<Target> {
    Some(Target::Chat {
        peer: chat,
        thread: None,
        business_connection: None,
        direct_topic: None,
        native_topic: None,
    })
}

pub(super) fn update(value: &tl::enums::Update) -> Option<(Option<Target>, Option<UserId>, Event)> {
    match value {
        tl::enums::Update::BotMessageReaction(value) => {
            if value.old_reactions.len() > reaction::MAX_REACTIONS
                || value.new_reactions.len() > reaction::MAX_REACTIONS
            {
                return None;
            }
            let actor = match peer(&value.actor) {
                Peer::User(id) => Actor::User(UserId(id)),
                chat => Actor::Chat(chat),
            };
            let change = reaction::Change {
                protocol: Protocol::Native,
                chat: peer(&value.peer),
                message: MessageId(value.msg_id),
                date: value.date.try_into().ok()?,
                actor: Some(actor),
                before: value.old_reactions.iter().map(reaction).collect(),
                after: value.new_reactions.iter().map(reaction).collect(),
            };
            change.validate().ok()?;
            Some((
                target(change.chat),
                actor.user(),
                Event::ReactionChanged {
                    change: Box::new(change),
                },
            ))
        }
        tl::enums::Update::BotMessageReactions(value) => {
            if value.reactions.len() > reaction::MAX_REACTIONS {
                return None;
            }
            let counts = reaction::Counts {
                protocol: Protocol::Native,
                chat: peer(&value.peer),
                message: MessageId(value.msg_id),
                date: value.date.try_into().ok()?,
                reactions: value
                    .reactions
                    .iter()
                    .map(|count| {
                        let tl::enums::ReactionCount::Count(count) = count;
                        Some(reaction::Count {
                            reaction: reaction(&count.reaction),
                            total: count.count.try_into().ok()?,
                            chosen_order: count.chosen_order,
                        })
                    })
                    .collect::<Option<_>>()?,
            };
            counts.validate().ok()?;
            Some((
                target(counts.chat),
                None,
                Event::ReactionCountsChanged {
                    counts: Box::new(counts),
                },
            ))
        }
        tl::enums::Update::BotChatBoost(value) => {
            let tl::enums::Boost::Boost(raw) = &value.boost;
            let change = crate::telegram::boost::observed(peer(&value.peer), raw)?;
            Some((
                target(change.chat),
                None,
                Event::BoostChanged {
                    change: Box::new(change),
                },
            ))
        }
        _ => None,
    }
}
