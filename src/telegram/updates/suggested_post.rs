use super::peer;
use crate::{
    event::MessageMetadata,
    model::MessageId,
    receipt::Protocol,
    suggested_post::{Amount, Change, ChangeKind, Info, PaidPost, Parent, RefundReason, State},
};
use grammers_client::tl;

fn amount(v: &tl::enums::StarsAmount) -> Option<Amount> {
    let value = match v {
        tl::enums::StarsAmount::Amount(v) => {
            Amount::Stars(crate::stars::Amount::from_parts(v.amount, v.nanos).ok()?)
        }
        tl::enums::StarsAmount::StarsTonAmount(v) => Amount::Ton {
            nanograms: v.amount,
        },
    };
    value.validate().ok()?;
    Some(value)
}

/// Metadata binds to the outer message. Reply snapshots are separate; callbacks
/// cannot promote their parent into an outer message event.
/// Invalid metadata keeps the update raw.
pub(super) fn metadata(
    update: &tl::enums::Update,
    bot: crate::model::BotId,
) -> Result<Option<MessageMetadata>, ()> {
    use tl::enums::Update as U;
    let ephemeral = match update {
        U::NewEphemeralMessage(v) => Some(&v.message),
        U::EditEphemeralMessage(v) => Some(&v.message),
        _ => None,
    };
    if let Some(tl::enums::EphemeralMessage::Message(m)) = ephemeral {
        // Peerless observations carry their own bounded metadata; a fallback
        // scope cannot supply the required outer-message peer here.
        if m.peer_id.is_none() {
            return Ok(None);
        }
        let mut media = m
            .media
            .as_ref()
            .map(|v| crate::telegram::received_media::media(bot, v, None))
            .transpose()
            .map_err(|_| ())?
            .flatten();
        if let Some(media) = &mut media {
            media.caption_above = Some(m.invert_media);
            media.protected = Some(m.noforwards);
        }
        if m.reply_to.is_none()
            && media.is_none()
            && m.reply_markup.is_none()
            && m.rich_message.is_none()
        {
            return Ok(None);
        }
        let metadata = MessageMetadata {
            forward: None,
            rich: m
                .rich_message
                .as_ref()
                .map(|r| super::rich::received(bot, r, None, Some(m.noforwards)))
                .transpose()?,
            keyboard: m
                .reply_markup
                .as_ref()
                .map(super::markup::received)
                .transpose()?,
            protocol: Protocol::Native,
            peer: peer(m.peer_id.as_ref().ok_or(())?),
            id: MessageId(m.id),
            ephemeral_receiver: Some(crate::model::UserId(m.receiver_id)),
            date: i64::from(m.date),
            edit_date: None,
            suggested_post: None,
            paid_post: None,
            reply: m
                .reply_to
                .as_ref()
                .map(|v| super::reply::received(v, bot).map(Box::new))
                .transpose()?,
            media: media.map(Box::new),
        };
        return Ok(Some(metadata));
    }
    let raw = match update {
        U::NewMessage(v) => &v.message,
        U::NewChannelMessage(v) => &v.message,
        U::EditMessage(v) => &v.message,
        U::EditChannelMessage(v) => &v.message,
        U::BotNewBusinessMessage(v) => &v.message,
        U::BotEditBusinessMessage(v) => &v.message,
        U::BotGuestChatQuery(v) => &v.message,
        _ => return Ok(None),
    };
    let message = match raw {
        tl::enums::Message::Message(message) => message,
        tl::enums::Message::Service(message) => {
            if message.reply_to.is_none()
                && !super::paid_message::matches(&message.action)
                && !matches!(message.action, tl::enums::MessageAction::GramTransfer(_))
            {
                return Ok(None);
            }
            let metadata = MessageMetadata {
                forward: None,
                rich: None,
                keyboard: None,
                ephemeral_receiver: None,
                protocol: Protocol::Native,
                peer: peer(&message.peer_id),
                id: MessageId(message.id),
                date: i64::from(message.date),
                edit_date: None,
                suggested_post: None,
                paid_post: None,
                reply: message
                    .reply_to
                    .as_ref()
                    .map(|reply| super::reply::received(reply, bot).map(Box::new))
                    .transpose()?,
                media: None,
            };
            return Ok(Some(metadata));
        }
        _ => return Ok(None),
    };
    let origin = (!matches!(
        update,
        U::BotNewBusinessMessage(_) | U::BotEditBusinessMessage(_) | U::BotGuestChatQuery(_)
    ))
    .then(|| (peer(&message.peer_id), MessageId(message.id)));
    let mut media = message
        .media
        .as_ref()
        .map(|v| crate::telegram::received_media::media(bot, v, origin))
        .transpose()
        .map_err(|_| ())?
        .flatten();
    if let Some(media) = &mut media {
        media.caption_above = Some(message.invert_media);
        media.protected = Some(message.noforwards);
        media.album = message
            .grouped_id
            .map(crate::received_media::AlbumId::Native);
    }
    if message.suggested_post.is_none()
        && !message.paid_suggested_post_stars
        && !message.paid_suggested_post_ton
        && message.reply_to.is_none()
        && message.reply_markup.is_none()
        && message.rich_message.is_none()
        && message.fwd_from.is_none()
        && media.is_none()
        && !matches!(
            message.media,
            Some(
                tl::enums::MessageMedia::Geo(_)
                    | tl::enums::MessageMedia::GeoLive(_)
                    | tl::enums::MessageMedia::Widget(_)
            )
        )
    {
        return Ok(None);
    }
    let suggested_post = message
        .suggested_post
        .as_ref()
        .map(|post| {
            let tl::enums::SuggestedPost::Post(post) = post;
            Ok::<_, ()>(Info {
                state: State::Native {
                    accepted: post.accepted,
                    rejected: post.rejected,
                },
                price: post
                    .price
                    .as_ref()
                    .map(|v| amount(v).ok_or(()))
                    .transpose()?,
                send_date: post.schedule_date.map(i64::from),
            })
        })
        .transpose()?;
    let mut metadata = MessageMetadata {
        forward: message
            .fwd_from
            .as_ref()
            .map(super::forward::received)
            .transpose()?,
        rich: message
            .rich_message
            .as_ref()
            .map(|r| super::rich::received(bot, r, origin, Some(message.noforwards)))
            .transpose()?,
        keyboard: message
            .reply_markup
            .as_ref()
            .map(super::markup::received)
            .transpose()?,
        ephemeral_receiver: None,
        protocol: Protocol::Native,
        peer: peer(&message.peer_id),
        id: MessageId(message.id),
        date: i64::from(message.date),
        edit_date: message.edit_date.map(i64::from),
        suggested_post,
        paid_post: Some(PaidPost::Native {
            stars: message.paid_suggested_post_stars,
            ton: message.paid_suggested_post_ton,
        }),
        reply: message
            .reply_to
            .as_ref()
            .map(|v| super::reply::received(v, bot))
            .transpose()?
            .map(Box::new),
        media: media.map(Box::new),
    };
    if let Some(reply) = metadata.reply.as_deref_mut() {
        let reference = match update {
            U::BotNewBusinessMessage(v) => v
                .reply_to_message
                .as_ref()
                .map(|m| (m, v.connection_id.as_str())),
            U::BotEditBusinessMessage(v) => v
                .reply_to_message
                .as_ref()
                .map(|m| (m, v.connection_id.as_str())),
            _ => None,
        };
        if let Some((message, connection)) = reference {
            super::reply::enrich(reply, message, Some(connection), bot)?;
        }
    }
    if let U::BotGuestChatQuery(query) = update
        && let Some(reply) = metadata.reply.as_deref_mut()
        && let crate::reply::Received::Native(header) = &*reply
        && let Some(id) = header.message
    {
        let destination = header.peer.unwrap_or(metadata.peer);
        let mut matches = query
            .reference_messages
            .as_deref()
            .unwrap_or_default()
            .iter()
            .filter(|m| match m {
                tl::enums::Message::Message(m) => m.id == id.0 && peer(&m.peer_id) == destination,
                tl::enums::Message::Service(m) => m.id == id.0 && peer(&m.peer_id) == destination,
                _ => false,
            });
        if let Some(message) = matches.next() {
            if matches.next().is_some() {
                return Err(());
            }
            super::reply::enrich(reply, message, None, bot)?;
        }
    }
    Ok(Some(metadata))
}
pub(super) fn service(message: &tl::types::MessageService) -> Option<Change> {
    use tl::enums::MessageAction as A;
    let kind = match &message.action {
        A::SuggestedPostApproval(v) => ChangeKind::Approval {
            rejected: v.rejected,
            balance_too_low: v.balance_too_low,
            comment: v.reject_comment.clone(),
            send_date: v.schedule_date.map(i64::from),
            price: match &v.price {
                Some(v) => Some(amount(v)?),
                None => None,
            },
        },
        A::SuggestedPostSuccess(v) => ChangeKind::Paid {
            amount: amount(&v.price)?,
        },
        A::SuggestedPostRefund(v) => ChangeKind::Refunded {
            reason: if v.payer_initiated {
                RefundReason::PayerRefund
            } else {
                RefundReason::PostRemoved
            },
        },
        _ => return None,
    };
    let parent = match &message.reply_to {
        Some(tl::enums::MessageReplyHeader::Header(reply)) => {
            if reply.reply_to_scheduled || reply.reply_to_ephemeral {
                return None;
            }
            reply.reply_to_msg_id.map(|id| Parent {
                peer: peer(reply.reply_to_peer_id.as_ref().unwrap_or(&message.peer_id)),
                message: MessageId(id),
            })
        }
        _ => None,
    };
    let change = Change {
        date: i64::from(message.date),
        parent,
        native_topic: message.saved_peer_id.as_ref().map(peer),
        kind,
    };
    change.validate().ok()?;
    Some(change)
}
