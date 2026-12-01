use crate::{
    event::{Envelope, Event, Ownership, ScopeError, ScopeResolver},
    model::{BotId, Peer, RemoteMessage, Scope, Target, UserId},
};

pub(crate) fn normalized_scope(
    event: &Event,
    target: Option<Target>,
    actor: Option<UserId>,
    ownership: Ownership,
    fallback: &Scope,
    viewport: &str,
) -> Scope {
    let Some(target) = target else {
        return fallback.clone();
    };
    let owner = match (event, &target, ownership) {
        (_, _, Ownership::Shared) => None,
        (
            Event::EphemeralMessage {
                outgoing: true,
                receiver,
                ..
            }
            | Event::CardMessage {
                outgoing: true,
                message: RemoteMessage::Ephemeral { receiver, .. },
                ..
            },
            _,
            _,
        ) => Some(*receiver),
        (
            Event::Message { outgoing: true, .. }
            | Event::WidgetMessage { outgoing: true, .. }
            | Event::PollMessage { outgoing: true, .. }
            | Event::ChecklistMessage { outgoing: true, .. }
            | Event::ChecklistTasksChanged { outgoing: true, .. }
            | Event::GameMessage { outgoing: true, .. }
            | Event::StoryMessage { outgoing: true, .. }
            | Event::GameScoreChanged { outgoing: true, .. }
            | Event::LocationProximity { outgoing: true, .. }
            | Event::SuggestedPostChanged { outgoing: true, .. }
            | Event::GiftChanged { outgoing: true, .. }
            | Event::WalletTransfer { outgoing: true, .. }
            | Event::PaidMessageChanged { outgoing: true, .. }
            | Event::Payment { outgoing: true, .. }
            | Event::PaidMediaMessage { outgoing: true, .. }
            | Event::InvoiceMessage { outgoing: true, .. }
            | Event::PollOptionChanged { outgoing: true, .. }
            | Event::CardMessage { outgoing: true, .. }
            | Event::KeyboardSelection { outgoing: true, .. }
            | Event::MiniAppData { outgoing: true, .. }
            | Event::MiniAppWriteAccess { outgoing: true, .. }
            | Event::ManagedBotCreated { outgoing: true, .. },
            Target::Chat {
                peer: Peer::User(id),
                ..
            },
            _,
        ) => Some(UserId(*id)),
        (
            Event::ForumTopicChanged { change },
            Target::Chat {
                peer: Peer::User(id),
                ..
            },
            _,
        ) if change.origin.outgoing => Some(UserId(*id)),
        (
            Event::CommunityChanged { change },
            Target::Chat {
                peer: Peer::User(id),
                ..
            },
            _,
        ) if change.origin.outgoing => Some(UserId(*id)),
        (
            Event::BusinessMessagesDeleted { .. },
            Target::Chat {
                peer: Peer::User(id),
                ..
            },
            Ownership::Personal,
        ) => Some(UserId(*id)),
        _ => actor,
    };
    Scope {
        bot: fallback.bot,
        target,
        owner,
        viewport: viewport.to_owned(),
    }
}

pub(crate) enum ResolveScopeError {
    Resolver(ScopeError),
    WrongBot,
}

pub(crate) async fn resolve_scope(
    mut envelope: Envelope,
    resolver: Option<&dyn ScopeResolver>,
    bot: BotId,
) -> Result<Envelope, ResolveScopeError> {
    if let Some(resolver) = resolver
        && let Some(scope) = resolver
            .resolve(&envelope)
            .await
            .map_err(ResolveScopeError::Resolver)?
    {
        envelope.scope = scope;
    }
    if envelope.scope.bot != bot {
        return Err(ResolveScopeError::WrongBot);
    }
    Ok(envelope)
}
