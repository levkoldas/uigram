//! Classify actual outbound RPCs, after preparation and reference refresh.
use std::any::Any;

use grammers_client::tl;
use tokio_util::sync::CancellationToken;

use super::GrammersTransport;
use crate::{
    model::Peer,
    quota::{Destination, Request},
    transport::TransportError,
};

fn destination(peer: &tl::enums::InputPeer) -> Option<Destination> {
    Some(Destination::Peer(match peer {
        tl::enums::InputPeer::User(v) => Peer::User(v.user_id),
        tl::enums::InputPeer::Chat(v) => Peer::Group(v.chat_id),
        tl::enums::InputPeer::Channel(v) => Peer::Channel(v.channel_id),
        tl::enums::InputPeer::UserFromMessage(v) => Peer::User(v.user_id),
        tl::enums::InputPeer::ChannelFromMessage(v) => Peer::Channel(v.channel_id),
        _ => return None,
    }))
}

/// Inline query answers and drafts are excluded. Guest and Mini App replies
/// post messages, but their opaque query IDs do not identify a destination.
pub fn classify(request: &dyn Any, business_connection: Option<&str>) -> Option<Request> {
    use tl::functions::{ephemeral, messages};
    let (peer, messages, edit) = if let Some(v) = request.downcast_ref::<messages::SendMessage>() {
        (Some(&v.peer), 1, false)
    } else if let Some(v) = request.downcast_ref::<messages::SendMedia>() {
        (Some(&v.peer), 1, false)
    } else if let Some(v) = request.downcast_ref::<messages::SendMultiMedia>() {
        (Some(&v.peer), v.multi_media.len(), false)
    } else if let Some(v) = request.downcast_ref::<messages::ForwardMessages>() {
        (Some(&v.to_peer), v.id.len(), false)
    } else if let Some(v) = request.downcast_ref::<ephemeral::SendMessage>() {
        (v.peer.as_ref(), 1, false)
    } else if let Some(v) = request.downcast_ref::<messages::EditMessage>() {
        (Some(&v.peer), 1, true)
    } else if let Some(v) = request.downcast_ref::<ephemeral::EditMessage>() {
        (v.peer.as_ref(), 1, true)
    } else if request.is::<messages::EditInlineBotMessage>() {
        (None, 1, true)
    } else if request.is::<messages::SetBotGuestChatResult>()
        || request.is::<messages::SendWebViewResultMessage>()
    {
        (None, 1, false)
    } else {
        return None;
    };
    Some(Request {
        destination: peer.and_then(destination),
        business_connection: business_connection.map(str::to_owned),
        messages: messages.try_into().unwrap_or(u32::MAX),
        edit,
    })
}

impl GrammersTransport {
    pub(super) async fn admit<R: Any>(
        &self,
        request: &R,
        business: Option<&str>,
        cancel: Option<&CancellationToken>,
    ) -> Result<bool, TransportError> {
        if let Some(quota) = &self.outbound_quota
            && let Some(request) = classify(request, business)
        {
            let local;
            let cancel = match cancel {
                Some(token) => token,
                None => {
                    local = CancellationToken::new();
                    &local
                }
            };
            if let Some(retry_at) = quota
                .try_acquire(self.bot, &request, cancel)
                .await
                .map_err(|error| error.transport_error())?
            {
                return Err(TransportError::QuotaWait(retry_at));
            }
            return Ok(true);
        }
        Ok(false)
    }
}
