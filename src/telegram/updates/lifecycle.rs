use super::*;
use crate::lifecycle::{
    ChatMigration, Community, CommunityAction, CommunityChange, CommunityId, MigrationSide,
    Protocol, ServiceMessage,
};

pub(super) fn service(
    m: &tl::types::MessageService,
    edited: bool,
    business_connection: Option<String>,
) -> Option<(Target, Option<UserId>, Event)> {
    let destination = peer(&m.peer_id);
    let native_topic = super::super::topic::incoming(destination, m.saved_peer_id.as_ref()).ok()?;
    let thread =
        super::super::topic::thread(destination, m.reply_to.as_ref(), native_topic).ok()?;
    let target = Target::Chat {
        peer: destination,
        thread,
        business_connection,
        direct_topic: None,
        native_topic,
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
    let community = |id| Community {
        id: CommunityId::Mtproto(id),
        name: None,
    };
    use tl::enums::MessageAction as A;
    let event = match &m.action {
        A::ChatMigrateTo(action) => {
            let migration = ChatMigration {
                origin,
                from: destination,
                to: Peer::Channel(action.channel_id),
                side: MigrationSide::OldGroup,
                previous_title: None,
            };
            Event::ChatMigrated {
                migration: Box::new(migration),
            }
        }
        A::ChannelMigrateFrom(action) => {
            let migration = ChatMigration {
                origin,
                from: Peer::Group(action.chat_id),
                to: destination,
                side: MigrationSide::NewSupergroup,
                previous_title: Some(action.title.clone()),
            };
            Event::ChatMigrated {
                migration: Box::new(migration),
            }
        }
        A::ChangeCommunity(action) => {
            let change = CommunityChange {
                origin,
                action: action.community_id.map_or(CommunityAction::Unlinked, |id| {
                    CommunityAction::Linked {
                        community: community(id),
                    }
                }),
            };
            Event::CommunityChanged {
                change: Box::new(change),
            }
        }
        A::ChatJoinedViaCommunity(action) => {
            let change = CommunityChange {
                origin,
                action: CommunityAction::JoinedByUser {
                    community: community(action.community_id),
                },
            };
            Event::CommunityChanged {
                change: Box::new(change),
            }
        }
        _ => return None,
    };
    Some((target, actor, event))
}
