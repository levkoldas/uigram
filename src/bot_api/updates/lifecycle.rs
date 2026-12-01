use super::*;
use crate::lifecycle::{
    ChatMigration, Community, CommunityAction, CommunityChange, CommunityId, MigrationSide,
    Protocol, ServiceMessage,
};

pub(super) fn service(
    value: &Value,
    target: &Target,
    sender: Option<Peer>,
    edited: bool,
    outgoing: bool,
) -> Result<Option<(Option<UserId>, Event)>, UpdateError> {
    let fields = [
        "migrate_to_chat_id",
        "migrate_from_chat_id",
        "community_chat_added",
        "community_chat_removed",
        "community_chat_joined",
    ];
    let mut present = fields
        .into_iter()
        .filter(|field| value.get(field).is_some_and(|v| !v.is_null()));
    let Some(field) = present.next() else {
        return Ok(None);
    };
    if present.next().is_some() || value.get("ephemeral_message_id").is_some() {
        return Err(invalid("conflicting lifecycle service message fields"));
    }
    let origin = ServiceMessage {
        protocol: Protocol::BotApi,
        target: target.clone(),
        id: message_id(value, "message_id")?,
        sender,
        date: value
            .get("date")
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid("invalid service date"))?,
        edited,
        outgoing,
    };
    let actor = origin.actor();
    let Target::Chat { peer, .. } = target else {
        return Err(invalid("invalid service context"));
    };
    let event = if field == "migrate_to_chat_id" || field == "migrate_from_chat_id" {
        let id = value
            .get(field)
            .and_then(Value::as_i64)
            .ok_or_else(|| invalid("invalid migration ID"))?;
        let (from, to, side) = if field == "migrate_to_chat_id" {
            (
                *peer,
                peer_from_chat(id, "supergroup")
                    .map_err(|_| invalid("invalid migrated supergroup"))?,
                MigrationSide::OldGroup,
            )
        } else {
            if !(-999_999_999_999..0).contains(&id) {
                return Err(invalid("invalid migrated basic group"));
            }
            (
                peer_from_chat(id, "group").map_err(|_| invalid("invalid migrated basic group"))?,
                *peer,
                MigrationSide::NewSupergroup,
            )
        };
        let migration = ChatMigration {
            origin,
            from,
            to,
            side,
            previous_title: None,
        };
        Event::ChatMigrated {
            migration: Box::new(migration),
        }
    } else {
        let service = value
            .get(field)
            .filter(|v| v.is_object())
            .ok_or_else(|| invalid("invalid community service"))?;
        let action = if field == "community_chat_removed" {
            CommunityAction::Unlinked
        } else {
            let c = service
                .get("community")
                .ok_or_else(|| invalid("missing community"))?;
            let community = Community {
                id: CommunityId::BotApi(
                    c.get("id")
                        .and_then(Value::as_i64)
                        .ok_or_else(|| invalid("invalid community ID"))?,
                ),
                name: Some(string(c, "name")?),
            };
            if field == "community_chat_added" {
                CommunityAction::Linked { community }
            } else {
                CommunityAction::JoinedByUser { community }
            }
        };
        let change = CommunityChange { origin, action };
        Event::CommunityChanged {
            change: Box::new(change),
        }
    };
    Ok(Some((actor, event)))
}
