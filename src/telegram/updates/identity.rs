//! Server identities independent of typed payload/context support.
use grammers_client::tl;
use grammers_session::updates::MessageBox;

use crate::model::{MessageId, Peer};

// The uigram-tools check-schema command checks this matcher against the
// published schema. Notifications carrying a past query ID are not incoming
// requests and retain their existing sequence/batch identity policy.
// IDs are opaque signed longs. The caller decides whether the observed ID
// can identify an occurrence; zero is not a usable request identity.
// Typed validation must not erase the original query's identity.
pub(super) fn query_id(update: &tl::enums::Update) -> Option<i64> {
    use tl::enums::Update as U;
    match update {
        U::BotInlineQuery(u) => Some(u.query_id),
        U::BotCallbackQuery(u) => Some(u.query_id),
        U::InlineBotCallbackQuery(u) => Some(u.query_id),
        U::BotWebhookJsonquery(u) => Some(u.query_id),
        U::BotShippingQuery(u) => Some(u.query_id),
        U::BotPrecheckoutQuery(u) => Some(u.query_id),
        U::BotChatInviteRequester(u) => u.query_id,
        U::BusinessBotCallbackQuery(u) => Some(u.query_id),
        U::BotGuestChatQuery(u) => Some(u.query_id),
        U::EphemeralBotCallbackQuery(u) => Some(u.query_id),
        U::BotWidgetQuery(u) => Some(u.query_id),
        U::InlineBotWidgetQuery(u) => Some(u.query_id),
        U::BotWidgetCopyQuery(u) => Some(u.query_id),
        _ => None,
    }
}

pub(super) struct OrdinaryMessage<'a> {
    pub(super) raw: &'a tl::enums::Message,
    pub(super) edited: bool,
    id: MessageId,
    destination: Peer,
}

impl<'a> OrdinaryMessage<'a> {
    /// Reject conflicting routing evidence before deriving either a typed
    /// destination or a new-message key from it.
    pub(super) fn classify(
        update: &'a tl::enums::Update,
        message_box: Option<MessageBox>,
    ) -> Result<Option<Self>, ()> {
        use tl::enums::{Message, Update};
        let (raw, channel, edited) = match update {
            Update::NewMessage(u) => (&u.message, false, false),
            Update::EditMessage(u) => (&u.message, false, true),
            Update::NewChannelMessage(u) => (&u.message, true, false),
            Update::EditChannelMessage(u) => (&u.message, true, true),
            _ => return Ok(None),
        };
        let (id, destination) = match raw {
            Message::Message(m) => (m.id, super::peer(&m.peer_id)),
            Message::Service(m) => (m.id, super::peer(&m.peer_id)),
            Message::Empty(_) => return Err(()),
        };
        if id <= 0 || destination.bare_id() <= 0 {
            return Err(());
        }
        match (destination, channel, message_box) {
            (Peer::User(_) | Peer::Group(_), false, None | Some(MessageBox::Common { .. })) => {}
            (Peer::Channel(_), true, None) => {}
            (Peer::Channel(peer), true, Some(MessageBox::Channel { channel_id, .. }))
                if peer == channel_id => {}
            _ => return Err(()),
        }
        Ok(Some(Self {
            raw,
            edited,
            id: MessageId(id),
            destination,
        }))
    }

    pub(super) fn new_event_id(&self) -> Option<String> {
        if self.edited {
            return None;
        }
        // Difference recovery can rewrite the wrapper's cursor and refresh
        // the body; common and per-channel message IDs do not change.
        let id = self.id.0;
        Some(match self.destination {
            Peer::Channel(channel) => format!("mt:m:{channel}:{id}"),
            _ => format!("mt:m:{id}"),
        })
    }
}
