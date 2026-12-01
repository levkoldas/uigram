use super::*;
use crate::ephemeral::Observed;

pub(super) fn update(
    update: &tl::enums::Update,
    bot: BotId,
) -> Option<(Option<Target>, Option<UserId>, Event)> {
    let (raw, edited) = match update {
        tl::enums::Update::NewEphemeralMessage(v) => (&v.message, false),
        tl::enums::Update::EditEphemeralMessage(v) => (&v.message, true),
        _ => return None,
    };
    let tl::enums::EphemeralMessage::Message(m) = raw;
    if m.peer_id.is_some() {
        return None;
    }
    let (text, entities) =
        text::text(&m.message, m.entities.as_deref().unwrap_or_default())?.into_parts();
    let mut media = m
        .media
        .as_ref()
        .map(|v| super::super::received_media::media(bot, v, None))
        .transpose()
        .ok()?
        .flatten();
    if let Some(v) = &mut media {
        v.caption_above = Some(m.invert_media);
        v.protected = Some(m.noforwards);
    }
    let message = Observed {
        rich: m
            .rich_message
            .as_ref()
            .map(|r| super::rich::received(bot, r, None, Some(m.noforwards)))
            .transpose()
            .ok()?,
        bot,
        id: MessageId(m.id),
        sender: peer(&m.from_id),
        receiver: UserId(m.receiver_id),
        outgoing: m.out,
        date: m.date.try_into().ok()?,
        thread: m.top_msg_id.map(MessageId),
        chat_instance: m.chat_instance,
        anchor: m.anchor_msg_id.map(MessageId),
        welcome_template: m.welcome_template,
        protected: m.noforwards,
        caption_above: m.invert_media,
        text,
        entities,
        keyboard: m
            .reply_markup
            .as_ref()
            .map(super::markup::received)
            .transpose()
            .ok()?,
        media: media.map(Box::new),
        reply: m
            .reply_to
            .as_ref()
            .map(|v| reply::received(v, bot).map(Box::new))
            .transpose()
            .ok()?,
        raw: RawUpdate {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes: super::super::io::encoded(raw, crate::ephemeral::MAX_OBSERVATION_BYTES).ok()?,
        },
    };
    Some((
        None,
        None,
        Event::EphemeralObserved {
            message: Box::new(message),
            edited,
        },
    ))
}

pub(super) fn callback(
    u: &tl::types::UpdateEphemeralBotCallbackQuery,
) -> Option<(Target, Option<UserId>, Event)> {
    let tl::enums::EphemeralMessage::Message(m) = &u.message;
    if u.query_id == 0
        || u.user_id <= 0
        || m.receiver_id != u.user_id
        || u.msg_id != m.id
        || m.id <= 0
        || peer(&m.from_id).bare_id() <= 0
        || m.date < 0
        || m.welcome_template
        || u.data.len() > 65536
        || m.top_msg_id.is_some_and(|v| v <= 0)
        || m.anchor_msg_id.is_some_and(|v| v <= 0)
        || u.chat_instance
            .zip(m.chat_instance)
            .is_some_and(|(a, b)| a != b)
    {
        return None;
    }
    let inner = m.peer_id.as_ref().map(peer);
    let outer = u.peer.as_ref().map(peer);
    if inner.zip(outer).is_some_and(|(a, b)| a != b) {
        return None;
    }
    let target = match inner.or(outer) {
        Some(peer) if peer.bare_id() > 0 => Target::Chat {
            peer,
            thread: m.top_msg_id.map(MessageId),
            business_connection: None,
            direct_topic: None,
            native_topic: None,
        },
        Some(_) => return None,
        None => Target::peerless_callback(u.query_id),
    };
    Some((
        target,
        Some(UserId(u.user_id)),
        Event::Callback {
            query_id: u.query_id.into(),
            message: Some(RemoteMessage::Ephemeral {
                id: MessageId(m.id),
                receiver: UserId(m.receiver_id),
            }),
            data: u.data.clone().into(),
            game: None,
        },
    ))
}
