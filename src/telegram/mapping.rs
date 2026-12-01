//! Pure request mapping, kept separate so every wire option can be tested offline.
use crate::{
    model::*,
    store::OperationId,
    text::{Entity, EntityKind, Text},
    transport::TransportError,
};
use grammers_client::tl;
use std::collections::BTreeMap;

pub fn entities(
    text: &Text,
    users: &BTreeMap<UserId, tl::enums::InputUser>,
) -> Result<Vec<tl::enums::MessageEntity>, TransportError> {
    text.validate(4096, true)
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    encode_entities(&text.entities, users)
}

// Callers must already have validated entity ranges against the source text.
pub(super) fn encode_entities(
    entities: &[Entity],
    users: &BTreeMap<UserId, tl::enums::InputUser>,
) -> Result<Vec<tl::enums::MessageEntity>, TransportError> {
    entities
        .iter()
        .map(|e| {
            let offset = i32::try_from(e.offset)
                .map_err(|_| TransportError::Invalid("entity offset overflow".into()))?;
            let length = i32::try_from(e.length)
                .map_err(|_| TransportError::Invalid("entity length overflow".into()))?;
            Ok(match &e.kind {
                EntityKind::Bold => tl::types::MessageEntityBold { offset, length }.into(),
                EntityKind::Italic => tl::types::MessageEntityItalic { offset, length }.into(),
                EntityKind::Underline => {
                    tl::types::MessageEntityUnderline { offset, length }.into()
                }
                EntityKind::Strike => tl::types::MessageEntityStrike { offset, length }.into(),
                EntityKind::Spoiler => tl::types::MessageEntitySpoiler { offset, length }.into(),
                EntityKind::Code => tl::types::MessageEntityCode { offset, length }.into(),
                EntityKind::Username => tl::types::MessageEntityMention { offset, length }.into(),
                EntityKind::Hashtag => tl::types::MessageEntityHashtag { offset, length }.into(),
                EntityKind::Cashtag => tl::types::MessageEntityCashtag { offset, length }.into(),
                EntityKind::BotCommand => {
                    tl::types::MessageEntityBotCommand { offset, length }.into()
                }
                EntityKind::Url => tl::types::MessageEntityUrl { offset, length }.into(),
                EntityKind::Email => tl::types::MessageEntityEmail { offset, length }.into(),
                EntityKind::Phone => tl::types::MessageEntityPhone { offset, length }.into(),
                EntityKind::BankCard => tl::types::MessageEntityBankCard { offset, length }.into(),
                EntityKind::TonAddress => {
                    tl::types::MessageEntityTonAddress { offset, length }.into()
                }
                EntityKind::DateTime { unix_time, format } => {
                    let [
                        relative,
                        short_time,
                        long_time,
                        short_date,
                        long_date,
                        day_of_week,
                    ] = crate::text::date_format(format)
                        .map_err(|e| TransportError::Invalid(e.to_string()))?;
                    tl::types::MessageEntityFormattedDate {
                        offset,
                        length,
                        date: *unix_time,
                        relative,
                        short_time,
                        long_time,
                        short_date,
                        long_date,
                        day_of_week,
                    }
                    .into()
                }
                EntityKind::Pre { language } => tl::types::MessageEntityPre {
                    offset,
                    length,
                    language: language.clone(),
                }
                .into(),
                EntityKind::Link { url } => tl::types::MessageEntityTextUrl {
                    offset,
                    length,
                    url: url.clone(),
                }
                .into(),
                EntityKind::Mention { user } => tl::types::InputMessageEntityMentionName {
                    offset,
                    length,
                    user_id: users
                        .get(user)
                        .filter(|input| matches_user(input, *user))
                        .cloned()
                        .ok_or_else(|| TransportError::Invalid("unresolved mention".into()))?,
                }
                .into(),
                EntityKind::CustomEmoji { document_id } => tl::types::MessageEntityCustomEmoji {
                    offset,
                    length,
                    document_id: *document_id,
                }
                .into(),
                EntityKind::BlockQuote { expandable } => tl::types::MessageEntityBlockquote {
                    offset,
                    length,
                    collapsed: *expandable,
                }
                .into(),
            })
        })
        .collect()
}

pub fn keyboard(keyboard: &Keyboard) -> Result<Option<tl::enums::ReplyMarkup>, TransportError> {
    super::keyboard::markup(keyboard)
}

pub(super) fn resolve_keyboard(
    prepared: Option<Option<tl::enums::ReplyMarkup>>,
    desired: &Keyboard,
) -> Result<Option<tl::enums::ReplyMarkup>, TransportError> {
    match prepared {
        Some(markup) => Ok(markup),
        None => keyboard(desired),
    }
}

pub fn reply_to(
    scope: &Scope,
    options: &SendOptions,
    reply_peer: Option<tl::enums::InputPeer>,
) -> Result<Option<tl::enums::InputReplyTo>, TransportError> {
    reply_to_with_topic(scope, options, reply_peer, None)
}

pub fn reply_to_with_topic(
    scope: &Scope,
    options: &SendOptions,
    reply_peer: Option<tl::enums::InputPeer>,
    topic_peer: Option<tl::enums::InputPeer>,
) -> Result<Option<tl::enums::InputReplyTo>, TransportError> {
    use crate::reply::{PollOption, ReplyMessage};
    scope
        .validate()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    if matches!(
        scope.target,
        Target::Chat {
            direct_topic: Some(_),
            ..
        }
    ) {
        return Err(TransportError::Unsupported(
            "HTTP topic IDs cannot address native monoforums".into(),
        ));
    }
    let topic_peer = super::topic::resolved(scope, topic_peer)?;
    options
        .validate_context(scope)
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    let (destination, thread) = match scope.target {
        Target::Chat { peer, thread, .. } => (Some(peer), thread),
        _ => (None, None),
    };
    let channel_forum = matches!(destination, Some(Peer::Channel(_))) && topic_peer.is_none();
    let thread = if channel_forum {
        super::topic::specific_forum_thread(thread)
    } else {
        thread
    };
    let extended = options.reply.as_ref();
    let reply_id = if let Some(reply) = extended {
        reply.validate_native_flags()?;
        match reply.message {
            ReplyMessage::Message(id) => Some(id.0),
            ReplyMessage::Story(story) => {
                let peer = reply_peer
                    .filter(|peer| matches_peer(peer, story.owner))
                    .ok_or_else(|| {
                        TransportError::Invalid(
                            "missing or mismatched story owner resolution".into(),
                        )
                    })?;
                return Ok(Some(
                    tl::types::InputReplyToStory {
                        peer,
                        story_id: story.id,
                    }
                    .into(),
                ));
            }
            ReplyMessage::Ephemeral(id) => {
                if reply.checklist_task.is_some()
                    || reply.poll_option.is_some()
                    || topic_peer.is_some()
                {
                    return Err(TransportError::Unsupported(
                        "native ephemeral reply identities cannot select checklist tasks, poll options or monoforum topics".into(),
                    ));
                }
                return Ok(Some(
                    tl::types::InputReplyToEphemeralMessage { id: id.0 }.into(),
                ));
            }
        }
    } else {
        options.reply_to.map(|id| id.0).or_else(|| {
            thread.map(|root| {
                // A private bot forum addresses the topic without replying
                // to a message. Zero is solely the TL wire sentinel.
                if matches!(destination, Some(Peer::User(_))) {
                    0
                } else {
                    root.0
                }
            })
        })
    };
    let Some(reply_id) = reply_id else {
        return Ok(topic_peer.map(|monoforum_peer_id| {
            tl::types::InputReplyToMonoForum { monoforum_peer_id }.into()
        }));
    };
    let foreign = extended
        .and_then(|r| r.chat)
        .filter(|&peer| Some(peer) != destination);
    let reply_to_peer_id = match foreign {
        Some(peer) => {
            let resolved = reply_peer
                .filter(|value| matches_peer(value, peer))
                .ok_or_else(|| {
                    TransportError::Invalid("missing or mismatched reply peer resolution".into())
                })?;
            Some(resolved)
        }
        None => None,
    };
    let quote = extended.and_then(|r| r.quote.as_ref());
    let rich_quote = extended.and_then(|r| r.rich_quote.as_ref());
    // The context check already validated the quote's text and UTF-16 spans.
    let quote_entities = quote
        .map(|q| encode_entities(&q.text.entities, &BTreeMap::new()))
        .transpose()?;
    let poll_option = match extended.and_then(|r| r.poll_option.as_ref()) {
        Some(PollOption::Native(value)) => Some(value.to_vec()),
        Some(PollOption::BotApi(_)) => unreachable!("validated native reply flags"),
        None => None,
    };
    // On channel forums, replying to the local root itself already routes
    // the message. A foreign message can have the same numeric ID.
    let top_msg_id = thread
        .filter(|root| {
            topic_peer.is_none()
                && (!channel_forum || root.0 != reply_id || reply_to_peer_id.is_some())
        })
        .map(|root| root.0);
    Ok(Some(
        tl::types::InputReplyToMessage {
            reply_to_msg_id: reply_id,
            top_msg_id,
            reply_to_peer_id,
            quote_text: quote.map(|q| q.text.plain.clone()),
            quote_entities,
            quote_offset: quote
                .and_then(|q| q.position)
                .or_else(|| rich_quote.and_then(|q| q.position))
                .map(|p| p as i32),
            quote_rich: rich_quote.map(|q| q.texts.iter().map(super::rich::text).collect()),
            monoforum_peer_id: topic_peer,
            todo_item_id: extended.and_then(|r| r.checklist_task),
            poll_option,
        }
        .into(),
    ))
}

pub(crate) fn input_user(
    value: tl::enums::InputPeer,
    user: UserId,
) -> Result<tl::enums::InputUser, TransportError> {
    if !matches_peer(&value, Peer::User(user.0)) {
        return Err(TransportError::Invalid(
            "mention resolved to another user".into(),
        ));
    }
    match value {
        tl::enums::InputPeer::User(value) => Ok(tl::types::InputUser {
            user_id: value.user_id,
            access_hash: value.access_hash,
        }
        .into()),
        tl::enums::InputPeer::UserFromMessage(value) => Ok(tl::types::InputUserFromMessage {
            user_id: value.user_id,
            peer: value.peer,
            msg_id: value.msg_id,
        }
        .into()),
        _ => Err(TransportError::Invalid(
            "mention did not resolve to a user".into(),
        )),
    }
}

/// Match a full user or a user observed in a particular message, without
/// inventing an access hash or accepting an identity-free self/empty handle.
pub(crate) fn matches_user(value: &tl::enums::InputUser, user: UserId) -> bool {
    match value {
        tl::enums::InputUser::User(value) => value.user_id == user.0,
        tl::enums::InputUser::FromMessage(value) => value.user_id == user.0 && value.msg_id > 0,
        _ => false,
    }
}

pub(crate) fn matches_peer(value: &tl::enums::InputPeer, peer: Peer) -> bool {
    match (value, peer) {
        (tl::enums::InputPeer::User(value), Peer::User(id)) => value.user_id == id,
        (tl::enums::InputPeer::Chat(value), Peer::Group(id)) => value.chat_id == id,
        (tl::enums::InputPeer::Channel(value), Peer::Channel(id)) => value.channel_id == id,
        (tl::enums::InputPeer::UserFromMessage(value), Peer::User(id)) => {
            value.user_id == id && value.msg_id > 0
        }
        (tl::enums::InputPeer::ChannelFromMessage(value), Peer::Channel(id)) => {
            value.channel_id == id && value.msg_id > 0
        }
        _ => false,
    }
}

/// Resolved native routing, built before uploading or constructing send requests.
pub struct SendContext {
    target: Target,
    bot: BotId,
    reply_id: Option<MessageId>,
    reply_spec: Option<crate::reply::Reply>,
    send_as_spec: Option<Peer>,
    send_as: Option<tl::enums::InputPeer>,
    pub(super) peer: tl::enums::InputPeer,
    pub(super) reply: Option<tl::enums::InputReplyTo>,
    pub(super) keyboard: Option<Option<tl::enums::ReplyMarkup>>,
}
impl SendContext {
    pub(super) fn validate(
        &self,
        scope: &Scope,
        options: &SendOptions,
    ) -> Result<(), TransportError> {
        if self.target != scope.target
            || self.bot != scope.bot
            || self.reply_id != options.reply_to
            || self.reply_spec != options.reply
            || self.send_as_spec != options.native.send_as
        {
            return Err(TransportError::Invalid(
                "prepared send routing belongs to different intent".into(),
            ));
        }
        if self.send_as_spec.is_some() && self.send_as.is_none() {
            return Err(TransportError::Invalid(
                "send-as identity has not been resolved".into(),
            ));
        }
        Ok(())
    }
    /// Bind resolved access information to the send-as identity captured when
    /// preparing this context. Mismatched and unsolicited identities are rejected.
    pub fn with_send_as(mut self, peer: tl::enums::InputPeer) -> Result<Self, TransportError> {
        if !self
            .send_as_spec
            .is_some_and(|expected| matches_peer(&peer, expected))
        {
            return Err(TransportError::Invalid(
                "send-as resolved to another or unrequested identity".into(),
            ));
        }
        self.send_as = Some(peer);
        Ok(self)
    }
    pub(super) fn with_keyboard(mut self, keyboard: Option<tl::enums::ReplyMarkup>) -> Self {
        self.keyboard = Some(keyboard);
        self
    }
}
pub fn send_context(
    scope: &Scope,
    options: &SendOptions,
    peer: tl::enums::InputPeer,
    reply_peer: Option<tl::enums::InputPeer>,
) -> Result<SendContext, TransportError> {
    send_context_with_topic(scope, options, peer, reply_peer, None)
}

pub fn send_context_with_topic(
    scope: &Scope,
    options: &SendOptions,
    peer: tl::enums::InputPeer,
    reply_peer: Option<tl::enums::InputPeer>,
    topic_peer: Option<tl::enums::InputPeer>,
) -> Result<SendContext, TransportError> {
    let Target::Chat { peer: expected, .. } = scope.target else {
        return Err(TransportError::Unsupported(
            "inline messages cannot be sent".into(),
        ));
    };
    if !matches_peer(&peer, expected) {
        return Err(TransportError::Invalid(
            "send resolved to another peer".into(),
        ));
    }
    let reply_peer = if options
        .reply
        .as_ref()
        .is_some_and(|reply| matches!(reply.message, crate::reply::ReplyMessage::Story(_)))
    {
        Some(peer.clone())
    } else {
        reply_peer
    };
    Ok(SendContext {
        target: scope.target.clone(),
        bot: scope.bot,
        reply_id: options.reply_to,
        reply_spec: options.reply.clone(),
        send_as_spec: options.native.send_as,
        send_as: None,
        peer,
        reply: reply_to_with_topic(scope, options, reply_peer, topic_peer)?,
        keyboard: None,
    })
}

/// Borrow the outer wire text, if present, and its preview/layout flags.
pub fn text_and_flags(content: &Content) -> (Option<&Text>, bool, bool) {
    match content {
        Content::Widget(widget) => (Some(&widget.caption), false, widget.caption_above),
        Content::PaidMedia(paid) => (Some(&paid.caption), false, paid.caption_above),
        Content::Poll(poll) => (Some(&poll.description), false, false),
        Content::Text { text, link_preview } => (
            Some(text),
            link_preview.is_disabled(),
            link_preview.above_text(),
        ),
        Content::Media {
            caption,
            caption_above,
            ..
        } => (Some(caption), false, *caption_above),
        _ => (None, false, false),
    }
}

/// Selected previews travel as webpage media in native sends and text edits.
/// Optional previews match HTTP preference semantics: a page with no preview
/// must not discard an otherwise valid, nonempty text message.
pub fn preview_media(content: &Content) -> Result<Option<tl::enums::InputMedia>, TransportError> {
    use crate::preview::{LinkPreview, PreviewSize};
    let Content::Text { link_preview, .. } = content else {
        return Ok(None);
    };
    link_preview
        .validate()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    Ok(match link_preview {
        LinkPreview::Url { url, size, .. } => Some(
            tl::types::InputMediaWebPage {
                force_large_media: *size == Some(PreviewSize::Large),
                force_small_media: *size == Some(PreviewSize::Small),
                optional: true,
                url: url.clone(),
            }
            .into(),
        ),
        _ => None,
    })
}

pub fn send_text(
    scope: &Scope,
    operation: OperationId,
    message: &Message,
    context: SendContext,
    entities: Vec<tl::enums::MessageEntity>,
) -> Result<tl::functions::messages::SendMessage, TransportError> {
    send_textual(scope, operation, message, context, entities, None)
}

/// Shared chat/inline edit fields. Constructed by the transport after resolving
/// mentions and media, and independently testable without a Telegram connection.
pub struct EditPayload {
    no_webpage: bool,
    invert_media: bool,
    message: Option<String>,
    media: Option<tl::enums::InputMedia>,
    reply_markup: Option<tl::enums::ReplyMarkup>,
    entities: Option<Vec<tl::enums::MessageEntity>>,
    rich_message: Option<tl::enums::InputRichMessage>,
}

impl EditPayload {
    pub(super) fn edits_text(&self) -> bool {
        self.message.is_some() || self.rich_message.is_some()
    }

    pub(super) fn ephemeral(
        self,
        peer: tl::enums::InputPeer,
        receiver: tl::enums::InputUser,
        id: MessageId,
    ) -> tl::functions::ephemeral::EditMessage {
        tl::functions::ephemeral::EditMessage {
            invert_media: self.invert_media,
            welcome: false,
            peer: Some(peer),
            receiver_id: receiver,
            id: id.0,
            message: self.message,
            media: self.media,
            entities: self.entities,
            reply_markup: self.reply_markup,
            rich_message: self.rich_message,
        }
    }
    pub fn chat(
        self,
        peer: tl::enums::InputPeer,
        id: MessageId,
    ) -> tl::functions::messages::EditMessage {
        tl::functions::messages::EditMessage {
            no_webpage: self.no_webpage,
            invert_media: self.invert_media,
            peer,
            id: id.0,
            message: self.message,
            media: self.media,
            reply_markup: self.reply_markup,
            entities: self.entities,
            schedule_date: None,
            schedule_repeat_period: None,
            quick_reply_shortcut_id: None,
            rich_message: self.rich_message,
        }
    }
    pub fn inline(
        self,
        id: tl::enums::InputBotInlineMessageId,
    ) -> tl::functions::messages::EditInlineBotMessage {
        tl::functions::messages::EditInlineBotMessage {
            no_webpage: self.no_webpage,
            invert_media: self.invert_media,
            id,
            message: self.message,
            media: self.media,
            reply_markup: self.reply_markup,
            entities: self.entities,
            rich_message: self.rich_message,
        }
    }
}

pub fn edit_payload(
    message: &Message,
    kind: crate::plan::EditKind,
    entities: Vec<tl::enums::MessageEntity>,
    media: Option<tl::enums::InputMedia>,
    rich: Option<tl::enums::InputRichMessage>,
) -> Result<EditPayload, TransportError> {
    edit_payload_with_keyboard(
        message,
        kind,
        entities,
        media,
        rich,
        keyboard(&message.keyboard)?,
    )
}

pub(super) fn edit_payload_with_keyboard(
    message: &Message,
    kind: crate::plan::EditKind,
    entities: Vec<tl::enums::MessageEntity>,
    media: Option<tl::enums::InputMedia>,
    rich: Option<tl::enums::InputRichMessage>,
    keyboard: Option<tl::enums::ReplyMarkup>,
) -> Result<EditPayload, TransportError> {
    use crate::plan::EditKind;
    message
        .validate()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    if !matches!(
        (kind, &message.content),
        (EditKind::Keyboard, _)
            | (EditKind::Text, Content::Text { .. } | Content::Rich(_))
            | (EditKind::Caption | EditKind::Media, Content::Media { .. })
            | (
                EditKind::Caption,
                Content::PaidMedia(_) | Content::Widget(_)
            )
            | (EditKind::Media, Content::Checklist(_) | Content::Geo(_))
    ) {
        return Err(TransportError::Invalid(
            "edit kind does not match content".into(),
        ));
    }
    if !message.keyboard.is_inline() {
        return Err(TransportError::Unsupported(
            "reply keyboards require a new message".into(),
        ));
    }
    let editing = kind != EditKind::Keyboard;
    let is_rich = matches!(message.content, Content::Rich(_));
    let textual = editing && !is_rich && !matches!(message.content, Content::Geo(_));
    if kind == EditKind::Media
        && let Content::Geo(value) = &message.content
    {
        value
            .validate_edit()
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
    }
    if rich.is_some() != (editing && is_rich) || media.is_some() != (kind == EditKind::Media) {
        return Err(TransportError::Invalid(
            "resolved edit payload does not match edit kind".into(),
        ));
    }
    let (text, no_webpage, invert_media) = text_and_flags(&message.content);
    let media = if kind == EditKind::Text {
        if message.options.ephemeral.is_some() {
            super::ephemeral::preview(&message.content)?
        } else {
            preview_media(&message.content)?
        }
    } else {
        media
    };
    Ok(EditPayload {
        no_webpage,
        invert_media,
        message: textual.then(|| text.map(|text| text.plain.clone()).unwrap_or_default()),
        media,
        reply_markup: keyboard,
        entities: textual.then_some(entities),
        rich_message: rich,
    })
}

pub fn send_rich(
    scope: &Scope,
    operation: OperationId,
    message: &Message,
    context: SendContext,
    rich: tl::enums::InputRichMessage,
) -> Result<tl::functions::messages::SendMessage, TransportError> {
    send_textual(scope, operation, message, context, Vec::new(), Some(rich))
}

fn send_textual(
    scope: &Scope,
    operation: OperationId,
    message: &Message,
    context: SendContext,
    entities: Vec<tl::enums::MessageEntity>,
    rich: Option<tl::enums::InputRichMessage>,
) -> Result<tl::functions::messages::SendMessage, TransportError> {
    context.validate(scope, &message.options)?;
    if message.options.ephemeral.is_some() {
        return Err(TransportError::Invalid(
            "ephemeral messages require ephemeral::send".into(),
        ));
    }
    message
        .validate_context(scope)
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    if let Some(terms) = &message.options.suggested_post {
        terms.validate_protocol_context(scope, crate::receipt::Protocol::Native)?;
    }
    let (plain, no_webpage, invert_media) = match (&message.content, &rich) {
        (Content::Text { text, link_preview }, None) => {
            if preview_media(&message.content)?.is_some() {
                return Err(TransportError::Invalid(
                    "selected link previews require sendMedia".into(),
                ));
            }
            (
                text.plain.clone(),
                link_preview.is_disabled(),
                link_preview.above_text(),
            )
        }
        (Content::Rich(_), Some(_)) => (String::new(), false, false),
        _ => {
            return Err(TransportError::Invalid(
                "textual content does not match request".into(),
            ));
        }
    };
    Ok(tl::functions::messages::SendMessage {
        no_webpage,
        silent: message.options.silent,
        background: message.options.native.background,
        clear_draft: message.options.native.clear_draft,
        noforwards: message.options.protect_content,
        update_stickersets_order: message.options.native.update_stickersets_order,
        invert_media,
        allow_paid_floodskip: message.options.paid_broadcast,
        peer: context.peer,
        reply_to: context.reply,
        message: plain,
        random_id: operation.random_id(),
        reply_markup: resolve_keyboard(context.keyboard, &message.keyboard)?,
        entities: rich.is_none().then_some(entities),
        schedule_date: None,
        schedule_repeat_period: None,
        send_as: context.send_as,
        quick_reply_shortcut: None,
        effect: message.options.effect,
        allow_paid_stars: message.options.native.allow_paid_stars,
        suggested_post: message
            .options
            .suggested_post
            .as_ref()
            .map(super::suggested_post::input),
        rich_message: rich,
    })
}

pub fn send_media(
    scope: &Scope,
    operation: OperationId,
    message: &Message,
    context: SendContext,
    media: tl::enums::InputMedia,
    entities: Vec<tl::enums::MessageEntity>,
) -> Result<tl::functions::messages::SendMedia, TransportError> {
    message
        .validate_send()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    context.validate(scope, &message.options)?;
    if message.options.ephemeral.is_some() {
        return Err(TransportError::Invalid(
            "ephemeral messages require ephemeral::send".into(),
        ));
    }
    message
        .validate_context(scope)
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    if let Some(terms) = &message.options.suggested_post {
        terms.validate_protocol_context(scope, crate::receipt::Protocol::Native)?;
    }
    let (text, _, invert_media) = text_and_flags(&message.content);
    Ok(tl::functions::messages::SendMedia {
        silent: message.options.silent,
        background: message.options.native.background,
        clear_draft: message.options.native.clear_draft,
        noforwards: message.options.protect_content,
        update_stickersets_order: message.options.native.update_stickersets_order,
        invert_media,
        allow_paid_floodskip: message.options.paid_broadcast,
        peer: context.peer,
        reply_to: context.reply,
        media,
        message: text.map(|text| text.plain.clone()).unwrap_or_default(),
        random_id: operation.random_id(),
        reply_markup: resolve_keyboard(context.keyboard, &message.keyboard)?,
        entities: Some(entities),
        schedule_date: None,
        schedule_repeat_period: None,
        send_as: context.send_as,
        quick_reply_shortcut: None,
        effect: message.options.effect,
        allow_paid_stars: message.options.native.allow_paid_stars,
        suggested_post: message
            .options
            .suggested_post
            .as_ref()
            .map(super::suggested_post::input),
    })
}
