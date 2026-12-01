use super::*;
use crate::forum::{Change, ChangeKind, Created, GENERAL, IconEdit};
use crate::{lifecycle::ServiceMessage, reaction::CustomEmojiId, receipt::Protocol};

pub(super) fn update(
    update: &tl::enums::Update,
) -> Option<(Option<Target>, Option<UserId>, Event)> {
    use crate::forum::pins::{self, Kind};
    let (source, kind) = match update {
        tl::enums::Update::PinnedForumTopic(v) => (
            &v.peer,
            Kind::Topic {
                topic: MessageId(v.topic_id),
                pinned: v.pinned,
            },
        ),
        tl::enums::Update::PinnedForumTopics(v) => {
            if v.order
                .as_ref()
                .is_some_and(|order| order.len() > pins::MAX_TOPICS)
            {
                return None;
            }
            (
                &v.peer,
                Kind::Order {
                    topics: v
                        .order
                        .as_ref()
                        .map(|order| order.iter().copied().map(MessageId).collect()),
                },
            )
        }
        _ => return None,
    };
    let change = pins::Change {
        peer: peer(source),
        kind,
    };
    change.validate().ok()?;
    let target = Target::Chat {
        peer: change.peer,
        thread: None,
        business_connection: None,
        direct_topic: None,
        native_topic: None,
    };
    Some((
        Some(target),
        None,
        Event::ForumPinsChanged {
            change: Box::new(change),
        },
    ))
}

pub(super) fn service(
    m: &tl::types::MessageService,
    edited: bool,
    business_connection: Option<String>,
) -> Option<(Target, Option<UserId>, Event)> {
    if m.saved_peer_id.is_some() {
        return None;
    }
    let destination = peer(&m.peer_id);
    let mut thread = super::super::topic::thread(destination, m.reply_to.as_ref(), None).ok()?;
    let kind = match &m.action {
        tl::enums::MessageAction::TopicCreate(a) => {
            if thread.is_some_and(|id| id.0 != m.id) {
                return None;
            }
            thread = Some(MessageId(m.id));
            ChangeKind::Created(Created {
                topic: MessageId(m.id),
                name: a.title.clone(),
                color: a.icon_color.try_into().ok()?,
                icon: a.icon_emoji_id.map(CustomEmojiId::Mtproto),
                title_missing: a.title_missing,
            })
        }
        tl::enums::MessageAction::TopicEdit(a) => {
            if a.hidden.is_some() && thread.is_none() {
                thread = Some(GENERAL);
            }
            ChangeKind::Edited {
                name: a.title.clone(),
                icon: a.icon_emoji_id.map(|n| {
                    if n == 0 {
                        IconEdit::Clear
                    } else {
                        IconEdit::Set(CustomEmojiId::Mtproto(n))
                    }
                }),
                closed: a.closed,
                hidden: a.hidden,
            }
        }
        _ => return None,
    };
    let topic = thread?;
    let target = Target::Chat {
        peer: destination,
        thread: Some(topic),
        business_connection,
        direct_topic: None,
        native_topic: None,
    };
    let origin = ServiceMessage {
        protocol: Protocol::Native,
        target: target.clone(),
        id: MessageId(m.id),
        sender: m.from_id.as_ref().map(peer),
        date: m.date.try_into().ok()?,
        edited,
        outgoing: m.out,
    };
    let actor = origin.actor();
    let change = Change {
        origin,
        topic,
        kind,
    };
    Some((
        target,
        actor,
        Event::ForumTopicChanged {
            change: Box::new(change),
        },
    ))
}
