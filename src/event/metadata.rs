//! Cross-cutting message observations, independent of content-specific routing.
use super::{Envelope, Event, RawFormat};
use crate::{
    model::{MessageId, Peer, RemoteMessage, Target, ValidationError},
    receipt::Protocol,
    suggested_post::{Info, PaidPost},
};
use serde::{Deserialize, Serialize};

/// Optional enriched information about the outer message. Absent metadata means
/// unavailable (including older inbox records), not absence of a proposal/reply.
/// Reply snapshots have their own context; callback parents are not outer events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageMetadata {
    pub protocol: Protocol,
    pub peer: Peer,
    pub id: MessageId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ephemeral_receiver: Option<crate::model::UserId>,
    pub date: i64,
    pub edit_date: Option<i64>,
    pub suggested_post: Option<Info>,
    pub paid_post: Option<PaidPost>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply: Option<Box<crate::reply::Received>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media: Option<Box<crate::received_media::Received>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keyboard: Option<Box<crate::keyboard::Received>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rich: Option<Box<crate::rich::received::Received>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forward: Option<Box<crate::forwarding::received::Received>>,
}
impl MessageMetadata {
    pub fn validate(&self) -> Result<(), ValidationError> {
        let invalid = || ValidationError::SuggestedPost("invalid received message metadata");
        if let Some(forward) = &self.forward {
            forward.validate()?;
            if forward.protocol != self.protocol {
                return Err(invalid());
            }
        }
        if self.peer.bare_id() <= 0
            || self.id.0 <= 0
            || self.ephemeral_receiver.is_some_and(|u| u.0 <= 0)
            || self.ephemeral_receiver.is_some()
                && (self.suggested_post.is_some() || self.paid_post.is_some())
            || self.date < 0
            || self.edit_date.is_some_and(|date| date < 0)
            || self
                .paid_post
                .as_ref()
                .is_some_and(|p| p.protocol() != self.protocol)
        {
            return Err(invalid());
        }
        if let Some(info) = &self.suggested_post {
            info.validate().map_err(|_| invalid())?;
            if info.state.protocol() != self.protocol {
                return Err(invalid());
            }
        }
        if let Some(media) = &self.media {
            media.validate()?;
            if media.protocol != self.protocol
                || media.origin.is_some_and(|origin| {
                    origin != (self.peer, self.id) || self.ephemeral_receiver.is_some()
                })
            {
                return Err(ValidationError::ReceivedMedia);
            }
        }
        if let Some(keyboard) = &self.keyboard {
            keyboard.validate()?;
            if keyboard.protocol != self.protocol {
                return Err(invalid());
            }
        }
        if let Some(rich) = &self.rich {
            rich.validate()?;
            if rich.protocol != self.protocol
                || rich.origin.is_some_and(|origin| {
                    origin != (self.peer, self.id) || self.ephemeral_receiver.is_some()
                })
            {
                return Err(invalid());
            }
        }
        if let Some(reply) = &self.reply {
            reply.validate()?;
            if reply.protocol() != self.protocol {
                return Err(invalid());
            }
            if let crate::reply::Received::BotApi(reply) = reply.as_ref()
                && reply.message.as_ref().is_some_and(|m| m.peer != self.peer)
            {
                return Err(invalid());
            }
            if let crate::reply::Received::Native(reply) = reply.as_ref()
                && reply
                    .snapshot
                    .as_ref()
                    .is_some_and(|m| m.peer != reply.peer.unwrap_or(self.peer))
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    pub(crate) fn event_id(event: &Event) -> Option<MessageId> {
        match event {
            Event::Message { id, .. }
            | Event::EphemeralMessage { id, .. }
            | Event::WidgetMessage { id, .. }
            | Event::GiftChanged { id, .. }
            | Event::WalletTransfer { id, .. }
            | Event::PaidMessageChanged { id, .. }
            | Event::StoryMessage { id, .. }
            | Event::InvoiceMessage { id, .. }
            | Event::PaidMediaMessage { id, .. }
            | Event::PollMessage { id, .. }
            | Event::GameMessage { id, .. }
            | Event::ChecklistMessage { id, .. }
            | Event::ChecklistTasksChanged { id, .. }
            | Event::LocationProximity { id, .. }
            | Event::GameScoreChanged { id, .. }
            | Event::SuggestedPostChanged { id, .. }
            | Event::PollOptionChanged { id, .. }
            | Event::MiniAppData { id, .. }
            | Event::MiniAppWriteAccess { id, .. }
            | Event::KeyboardSelection { id, .. }
            | Event::ManagedBotCreated { id, .. }
            | Event::Payment { id, .. } => Some(*id),
            Event::Guest { message_id, .. } => Some(*message_id),
            Event::ForumTopicChanged { change } => Some(change.origin.id),
            Event::ChatMigrated { migration } => Some(migration.origin.id),
            Event::CommunityChanged { change } => Some(change.origin.id),
            Event::CardMessage {
                message: RemoteMessage::Chat(id),
                ..
            } => Some(*id),
            Event::CardMessage {
                message: RemoteMessage::Ephemeral { id, .. },
                ..
            } => Some(*id),
            _ => None,
        }
    }

    pub(super) fn validate_envelope(
        &self,
        envelope: &Envelope,
        target: &Target,
    ) -> Result<(), ValidationError> {
        self.validate()?;
        if self
            .forward
            .as_ref()
            .and_then(|f| f.raw.as_ref())
            .zip(envelope.raw.as_ref())
            .is_some_and(|(origin, outer)| origin.format != outer.format)
        {
            return Err(ValidationError::Reply(
                "forward origin belongs to a different protocol layer",
            ));
        }
        if let Some(rich) = &self.rich
            && (rich.bot != envelope.scope.bot
                || envelope
                    .raw
                    .as_ref()
                    .is_some_and(|raw| raw.format != rich.raw.format)
                || rich.origin.is_some()
                    && matches!(
                        target,
                        Target::Guest { .. }
                            | Target::Chat {
                                business_connection: Some(_),
                                ..
                            }
                    ))
        {
            return Err(crate::rich::received::invalid());
        }
        if let Some(keyboard) = &self.keyboard
            && envelope
                .raw
                .as_ref()
                .is_some_and(|raw| raw.format != keyboard.raw.format)
        {
            return Err(crate::keyboard::received::invalid());
        }
        if let Some(reply) = &self.reply {
            reply.require_bot(envelope.scope.bot)?;
        }
        if let Some(media) = &self.media
            && (media.bot != envelope.scope.bot
                || envelope
                    .raw
                    .as_ref()
                    .is_some_and(|raw| raw.format != media.raw.format)
                || !matches!(
                    envelope.event,
                    Event::Message { .. } | Event::EphemeralMessage { .. } | Event::Guest { .. }
                )
                || media.origin.is_some()
                    && matches!(
                        target,
                        Target::Guest { .. }
                            | Target::Chat {
                                business_connection: Some(_),
                                ..
                            }
                    ))
        {
            return Err(ValidationError::ReceivedMedia);
        }
        let id = Self::event_id(&envelope.event);
        let snapshot = match self.reply.as_deref() {
            Some(crate::reply::Received::Native(v)) => v.snapshot.as_deref(),
            Some(crate::reply::Received::BotApi(v)) => v.message.as_deref(),
            _ => None,
        };
        if let Some(snapshot) = snapshot {
            if matches!(target, Target::Guest { .. })
                && snapshot.media.as_ref().is_some_and(|m| m.origin.is_some())
            {
                return Err(ValidationError::ReceivedMedia);
            }
            let business = match target {
                Target::Chat {
                    business_connection,
                    ..
                } => business_connection.as_ref(),
                _ => None,
            };
            if snapshot
                .business_connection
                .as_ref()
                .is_some_and(|v| Some(v) != business)
            {
                return Err(ValidationError::Reply(
                    "reply snapshot belongs to a different business context",
                ));
            }
        }
        let receiver = match &envelope.event {
            Event::EphemeralMessage { receiver, .. }
            | Event::CardMessage {
                message: RemoteMessage::Ephemeral { receiver, .. },
                ..
            } => Some(*receiver),
            _ => None,
        };
        let format_matches = envelope.raw.as_ref().is_none_or(|raw| {
            matches!(
                (self.protocol, &raw.format),
                (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                    | (Protocol::BotApi, RawFormat::BotApi)
            )
        });
        let destination = match target {
            Target::Chat { peer, .. } => Some(*peer),
            Target::Guest { peer, .. }
                if matches!(
                    envelope.event,
                    Event::Guest { .. }
                        | Event::WidgetMessage {
                            guest_query: Some(_),
                            ..
                        }
                        | Event::StoryMessage {
                            guest_query: Some(_),
                            ..
                        }
                        | Event::InvoiceMessage {
                            guest_query: Some(_),
                            ..
                        }
                        | Event::PaidMediaMessage {
                            guest_query: Some(_),
                            ..
                        }
                        | Event::CardMessage {
                            guest_query: Some(_),
                            ..
                        }
                ) =>
            {
                Some(*peer)
            }
            _ => None,
        };
        if id != Some(self.id)
            || receiver != self.ephemeral_receiver
            || destination != Some(self.peer)
            || !format_matches
        {
            return Err(ValidationError::SuggestedPost(
                "message metadata does not match its envelope",
            ));
        }
        Ok(())
    }
}
