use super::peer;
use crate::{
    event::{RawFormat, RawUpdate},
    model::MessageId,
    reply::{self, *},
    telegram::topic,
};
use grammers_client::tl;

fn raw(v: &impl tl::Serializable) -> Result<RawUpdate, ()> {
    Ok(RawUpdate {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes: crate::telegram::io::encoded(v, MAX_SNAPSHOT_BYTES).map_err(|_| ())?,
    })
}
pub(super) fn received(
    header: &tl::enums::MessageReplyHeader,
    bot: crate::model::BotId,
) -> Result<reply::Received, ()> {
    let received = match header {
        tl::enums::MessageReplyHeader::MessageReplyStoryHeader(v) => {
            reply::Received::NativeStory(StoryReference {
                peer: peer(&v.peer),
                story: v.story_id,
            })
        }
        tl::enums::MessageReplyHeader::Header(v) => {
            let quote = if v.quote_text.is_some()
                || v.quote_entities.is_some()
                || v.quote_offset.is_some()
                || v.quote_rich.is_some()
            {
                if v.quote_text.is_none()
                    && v.quote_entities.as_ref().is_some_and(|v| !v.is_empty())
                {
                    return Err(());
                }
                let (text, entities) = super::text::message(
                    v.quote_text.as_deref().unwrap_or_default(),
                    v.quote_entities.as_deref().unwrap_or_default(),
                )
                .ok_or(())?;
                Some(ReceivedQuote {
                    text,
                    entities,
                    position: v
                        .quote_offset
                        .map(u32::try_from)
                        .transpose()
                        .map_err(|_| ())?,
                    manual: None,
                    rich: v.quote_rich.as_ref().map(raw).transpose()?,
                })
            } else {
                None
            };
            let origin = v.reply_from.as_ref().map(super::forward::origin);
            let widget = match &v.reply_media {
                Some(tl::enums::MessageMedia::Widget(w)) => {
                    Some(Box::new(super::widget::media(w).ok_or(())?.into()))
                }
                _ => None,
            };
            let (media, attachment) = match &v.reply_media {
                Some(value) => match crate::telegram::received_media::media(bot, value, None)
                    .map_err(|_| ())?
                {
                    Some(attachment) => (Some(attachment.raw.clone()), Some(Box::new(attachment))),
                    None => (Some(raw(value)?), None),
                },
                None => (None, None),
            };
            reply::Received::Native(Box::new(NativeReply {
                snapshot: None,
                message: v.reply_to_msg_id.map(MessageId),
                peer: v.reply_to_peer_id.as_ref().map(peer),
                scheduled: v.reply_to_scheduled,
                ephemeral: v.reply_to_ephemeral,
                forum_topic: v.forum_topic,
                thread: v.reply_to_top_id.map(MessageId),
                is_quote: v.quote,
                quote,
                origin,
                media,
                attachment,
                widget,
                checklist_task: v.todo_item_id,
                poll_option: v.poll_option.clone().map(Into::into),
            }))
        }
    };
    received.validate().map_err(|_| ())?;
    Ok(received)
}

pub(super) fn enrich(
    reply: &mut reply::Received,
    message: &tl::enums::Message,
    business: Option<&str>,
    bot: crate::model::BotId,
) -> Result<(), ()> {
    let reply::Received::Native(reply) = reply else {
        return Err(());
    };
    let m = match message {
        tl::enums::Message::Message(m) => m,
        tl::enums::Message::Service(m) => {
            let destination = peer(&m.peer_id);
            let native_topic =
                topic::incoming(destination, m.saved_peer_id.as_ref()).map_err(|_| ())?;
            let thread = topic::thread(destination, m.reply_to.as_ref(), native_topic)?;
            reply.snapshot = Some(Box::new(MessageSnapshot {
                forward: None,
                rich: None,
                keyboard: None,
                ephemeral_receiver: None,
                protocol: crate::receipt::Protocol::Native,
                peer: destination,
                id: MessageId(m.id),
                date: i64::from(m.date),
                edit_date: None,
                sender: m.from_id.as_ref().map(peer),
                thread,
                business_connection: business.map(Into::into),
                text: None,
                entities: Default::default(),
                is_caption: false,
                widget: None,
                media: None,
                raw: raw(message)?,
            }));
            return Ok(());
        }
        _ => return Ok(()),
    };
    let (text, entities) =
        super::text::message(&m.message, m.entities.as_deref().unwrap_or_default()).ok_or(())?;
    let widget = match &m.media {
        Some(tl::enums::MessageMedia::Widget(w)) => {
            Some(Box::new(super::widget::message(m, w).ok_or(())?))
        }
        _ => None,
    };
    let destination = peer(&m.peer_id);
    let native_topic = topic::incoming(destination, m.saved_peer_id.as_ref()).map_err(|_| ())?;
    let thread = topic::thread(destination, m.reply_to.as_ref(), native_topic)?;
    // Supplied business/guest references are observations, not evidence that
    // this bot can refresh them through ordinary getMessages requests.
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
        media.album = m.grouped_id.map(crate::received_media::AlbumId::Native);
        media.validate().map_err(|_| ())?;
    }
    reply.snapshot = Some(Box::new(MessageSnapshot {
        forward: m
            .fwd_from
            .as_ref()
            .map(super::forward::received)
            .transpose()?,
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
        ephemeral_receiver: None,
        protocol: crate::receipt::Protocol::Native,
        peer: destination,
        id: MessageId(m.id),
        date: i64::from(m.date),
        edit_date: m.edit_date.map(i64::from),
        sender: m.from_id.as_ref().map(peer),
        thread,
        business_connection: business.map(Into::into),
        text: Some(text),
        entities,
        is_caption: m.media.as_ref().is_some_and(|v| {
            !matches!(
                v,
                tl::enums::MessageMedia::Empty | tl::enums::MessageMedia::WebPage(_)
            )
        }),
        widget,
        media: media.map(Box::new),
        raw: raw(message)?,
    }));
    Ok(())
}
