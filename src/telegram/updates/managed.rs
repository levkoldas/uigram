use crate::{
    event::Event,
    managed::Updated,
    model::{BotId, Target, UserId},
};
use grammers_client::tl;

pub(super) fn update(
    update: &tl::enums::Update,
    manager: BotId,
) -> Option<(Option<Target>, Option<UserId>, Event)> {
    let tl::enums::Update::ManagedBot(value) = update else {
        return None;
    };
    let update = Updated {
        owner: UserId(value.user_id),
        bot: BotId(value.bot_id),
    };
    update.validate().ok()?;
    if update.bot == manager {
        return None;
    }
    Some((None, None, Event::ManagedBotUpdated { update }))
}
