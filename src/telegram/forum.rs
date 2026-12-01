//! Forum RPC mapping for the published Grammers schema.
use super::{GrammersTransport, io, mapping};
use crate::{
    event::RawFormat,
    forum::{self, Action, Command, Created, IconEdit, MAX_RESPONSE_BYTES, Outcome, ResultKind},
    model::{BotId, MessageId, Peer},
    operation::Transport,
    reaction::CustomEmojiId,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

#[derive(Debug)]
pub enum Request {
    Create(tl::functions::messages::CreateForumTopic),
    Edit(tl::functions::messages::EditForumTopic),
    Delete(tl::functions::messages::DeleteTopicHistory),
    Unpin(tl::functions::messages::UnpinAllMessages),
}
pub fn command_request(
    bot: BotId,
    command: &Command,
    peer: tl::enums::InputPeer,
    send_as: Option<tl::enums::InputPeer>,
) -> Result<Request, TransportError> {
    command.validate(bot, Protocol::Native)?;
    if !mapping::matches_peer(&peer, command.chat) {
        return Err(forum::invalid());
    }
    let expected = match command.action {
        Action::Create { send_as, .. } => send_as,
        _ => None,
    };
    match (expected, &send_as) {
        (None, None) => {}
        (Some(expected), Some(actual)) if mapping::matches_peer(actual, expected) => {}
        _ => return Err(forum::invalid()),
    }
    let mut edit = tl::functions::messages::EditForumTopic {
        peer: peer.clone(),
        topic_id: 1,
        title: None,
        icon_emoji_id: None,
        closed: None,
        hidden: None,
    };
    match &command.action {
        Action::Create {
            name,
            color,
            icon,
            title_missing,
            ..
        } => Ok(Request::Create(tl::functions::messages::CreateForumTopic {
            title_missing: *title_missing,
            peer,
            title: name.clone(),
            icon_color: color.map(|c| c.rgb() as i32),
            icon_emoji_id: match icon {
                Some(CustomEmojiId::Mtproto(n)) => Some(*n),
                _ => None,
            },
            random_id: command.id.random_id(),
            send_as,
        })),
        Action::Edit { topic, name, icon } => {
            edit.topic_id = topic.0;
            edit.title = name.clone();
            edit.icon_emoji_id = match icon {
                Some(IconEdit::Clear) => Some(0),
                Some(IconEdit::Set(CustomEmojiId::Mtproto(n))) => Some(*n),
                _ => None,
            };
            Ok(Request::Edit(edit))
        }
        Action::SetClosed { topic, closed } => {
            edit.topic_id = topic.0;
            edit.closed = Some(*closed);
            Ok(Request::Edit(edit))
        }
        Action::SetGeneralHidden { hidden } => {
            edit.hidden = Some(*hidden);
            Ok(Request::Edit(edit))
        }
        Action::Delete { topic } => Ok(Request::Delete(
            tl::functions::messages::DeleteTopicHistory {
                peer,
                top_msg_id: topic.0,
            },
        )),
        Action::UnpinAll { topic } => {
            Ok(Request::Unpin(tl::functions::messages::UnpinAllMessages {
                peer,
                top_msg_id: Some(topic.0),
                saved_peer_id: None,
            }))
        }
    }
}
fn updates_evidence<'a>(
    command: &Command,
    response: &'a tl::enums::Updates,
) -> Result<Option<(MessageId, &'a tl::types::MessageActionTopicCreate)>, TransportError> {
    match command.action {
        Action::Delete { .. } | Action::UnpinAll { .. } => Err(forum::uncertain()),
        Action::Create { send_as, .. } => {
            let updates = super::updates_ref(response);
            let random_id = command.id.random_id();
            let mut mapped = None;
            for update in updates {
                if let tl::enums::Update::MessageId(m) = update
                    && m.random_id == random_id
                {
                    if m.id <= 1 || mapped.is_some_and(|previous| previous != m.id) {
                        return Err(forum::uncertain());
                    }
                    mapped = Some(m.id);
                }
            }
            let id = mapped.ok_or_else(forum::uncertain)?;
            let channel = matches!(command.chat, Peer::Channel(_));
            // Channel authorship can be anonymous; a private reply has no
            // group-level default sender to override the executing bot.
            let expected_sender =
                send_as.or_else(|| (!channel).then_some(Peer::User(command.bot.0)));
            let mut created = None;
            for u in updates {
                let (message, channel_update) = match u {
                    tl::enums::Update::NewMessage(u) => (&u.message, false),
                    tl::enums::Update::NewChannelMessage(u) => (&u.message, true),
                    _ => continue,
                };
                use tl::enums::Message;
                let (message_id, peer) = match message {
                    Message::Service(m) => (m.id, Some(&m.peer_id)),
                    Message::Message(m) => (m.id, Some(&m.peer_id)),
                    Message::Empty(m) => (m.id, m.peer_id.as_ref()),
                };
                if message_id != id || peer.map(super::updates::peer) != Some(command.chat) {
                    continue;
                }
                let Message::Service(m) = message else {
                    return Err(forum::uncertain());
                };
                let tl::enums::MessageAction::TopicCreate(a) = &m.action else {
                    return Err(forum::uncertain());
                };
                let root = super::topic::thread(command.chat, m.reply_to.as_ref(), None)
                    .map_err(|_| forum::uncertain())?;
                let sender = m.from_id.as_ref().map(super::updates::peer);
                if created.is_some()
                    || channel_update != channel
                    || m.saved_peer_id.is_some()
                    || root.is_some_and(|root| root.0 != id)
                    || sender.is_some_and(|sender| {
                        sender.bare_id() <= 0
                            || expected_sender.is_some_and(|expected| sender != expected)
                    })
                {
                    return Err(forum::uncertain());
                }
                created = Some((MessageId(id), a));
            }
            Ok(Some(created.ok_or_else(forum::uncertain)?))
        }
        _ if matches!(
            response,
            tl::enums::Updates::Updates(_)
                | tl::enums::Updates::Combined(_)
                | tl::enums::Updates::UpdateShort(_)
                | tl::enums::Updates::TooLong
        ) =>
        {
            Ok(None)
        }
        _ => Err(forum::uncertain()),
    }
}
pub fn command_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    let response = decode_response(&bytes)?;
    let result = match updates_evidence(command, &response)? {
        Some((topic, action)) => ResultKind::Created(Created {
            topic,
            name: action.title.clone(),
            color: u32::try_from(action.icon_color).map_err(|_| forum::uncertain())?,
            icon: action.icon_emoji_id.map(CustomEmojiId::Mtproto),
            title_missing: action.title_missing,
        }),
        None => ResultKind::Acknowledged,
    };
    outcome(command, result, bytes)
}
fn history_result(
    command: &Command,
    response: &tl::enums::messages::AffectedHistory,
) -> Result<ResultKind, TransportError> {
    if !matches!(
        command.action,
        Action::Delete { .. } | Action::UnpinAll { .. }
    ) {
        return Err(forum::uncertain());
    }
    let tl::enums::messages::AffectedHistory::History(h) = response;
    Ok(ResultKind::History {
        pts: h.pts,
        pts_count: h.pts_count,
        offset: h.offset,
    })
}
pub fn history_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    let response = decode_response(&bytes)?;
    outcome(command, history_result(command, &response)?, bytes)
}

fn decode_response<T: tl::Deserializable + tl::Serializable>(
    bytes: &[u8],
) -> Result<T, TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(forum::uncertain());
    }
    io::decode_canonical(bytes).map_err(|_| forum::uncertain())
}

fn outcome(
    command: &Command,
    result: ResultKind,
    bytes: bytes::Bytes,
) -> Result<Outcome, TransportError> {
    let outcome = Outcome {
        command: command.clone(),
        result,
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    };
    outcome.validate_projection()?;
    Ok(outcome)
}
pub(crate) fn verify_result(
    command: &Command,
    bytes: &[u8],
    expected: &ResultKind,
) -> Result<(), TransportError> {
    let matches = if matches!(
        command.action,
        Action::Delete { .. } | Action::UnpinAll { .. }
    ) {
        let raw = io::decode_canonical(bytes).map_err(|_| forum::uncertain())?;
        &history_result(command, &raw)? == expected
    } else {
        let raw = io::decode_canonical(bytes).map_err(|_| forum::uncertain())?;
        match (updates_evidence(command, &raw)?, expected) {
            (Some((topic, action)), ResultKind::Created(created)) => {
                topic == created.topic
                    && action.title == created.name
                    && u32::try_from(action.icon_color) == Ok(created.color)
                    && action.icon_emoji_id.map(CustomEmojiId::Mtproto) == created.icon
                    && action.title_missing == created.title_missing
            }
            (None, ResultKind::Acknowledged) => true,
            _ => false,
        }
    };
    matches.then_some(()).ok_or_else(forum::uncertain)
}
#[async_trait::async_trait]
impl Transport<Command> for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        command.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async { self.permits.acquire().await.map_err(|_| forum::invalid()) },
            cancel,
        )
        .await?;
        let peer = io::resolve(self.resolver.as_ref(), command.chat, cancel).await?;
        let send_as = match command.action {
            Action::Create {
                send_as: Some(p), ..
            } => Some(io::resolve(self.resolver.as_ref(), p, cancel).await?),
            _ => None,
        };
        let request = command_request(self.bot, command, peer, send_as)?;
        let response = io::mutate(
            async {
                match request {
                    Request::Create(request) => {
                        io::invoke_wire::<MAX_RESPONSE_BYTES, _>(&self.client, &request, None).await
                    }
                    Request::Edit(request) => {
                        io::invoke_wire::<MAX_RESPONSE_BYTES, _>(&self.client, &request, None).await
                    }
                    Request::Delete(request) => {
                        io::invoke_wire::<MAX_RESPONSE_BYTES, _>(&self.client, &request, None).await
                    }
                    Request::Unpin(request) => {
                        io::invoke_wire::<MAX_RESPONSE_BYTES, _>(&self.client, &request, None).await
                    }
                }
            },
            cancel,
        )
        .await?
        .ok_or_else(forum::uncertain)?;
        match command.action {
            Action::Delete { .. } | Action::UnpinAll { .. } => history_response(command, response),
            _ => command_response(command, response),
        }
    }
}
