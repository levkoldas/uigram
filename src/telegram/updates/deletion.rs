use super::*;
use crate::deletion::{Domain, MAX_IDS, Messages};

pub(super) fn update(
    update: &tl::enums::Update,
    bot: BotId,
) -> Option<(Option<Target>, Option<UserId>, Event)> {
    let (domain, ids) = match update {
        tl::enums::Update::DeleteMessages(v) => (Domain::Common, &v.messages),
        tl::enums::Update::DeleteChannelMessages(v) => {
            (Domain::Channel { id: v.channel_id }, &v.messages)
        }
        tl::enums::Update::DeleteEphemeralMessages(v) => (
            Domain::Ephemeral {
                peer: peer(&v.peer),
            },
            &v.ids,
        ),
        _ => return None,
    };
    if ids.len() > MAX_IDS {
        return None;
    }
    let deleted = Messages {
        bot,
        domain,
        ids: ids.iter().copied().map(MessageId).collect(),
    };
    // Even channel-wide evidence can span several topics/viewports. Preserve
    // the existing fallback partition; applications resolve affected scopes.
    Some((
        None,
        None,
        Event::MessagesDeleted {
            deleted: Box::new(deleted),
        },
    ))
}
