//! Native ephemeral messages have a separate recipient-scoped identity. These
//! helpers validate that identity before constructing published Grammers requests.

use super::{GrammersTransport, mapping, receipts, rich};
use crate::{model::*, receipt::SendReceipt, store::OperationId, transport::TransportError};
use grammers_client::tl;
use std::collections::BTreeMap;

fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
fn unsupported(reason: &str) -> TransportError {
    TransportError::Unsupported(reason.into())
}

fn target(scope: &Scope, receiver: UserId, sending: bool) -> Result<Peer, TransportError> {
    scope.validate().map_err(|e| invalid(&e.to_string()))?;
    if receiver.0 <= 0 || scope.owner.is_some_and(|owner| owner != receiver) {
        return Err(invalid(
            "ephemeral recipient differs from scope owner or is invalid",
        ));
    }
    EphemeralOptions::target_peer(&scope.target, sending).ok_or_else(|| {
        unsupported(
            "ephemeral sends require a group; all operations exclude business and direct-message topics",
        )
    })
}

/// Validate the native option set before cleanup, lookup, or upload.
pub fn validate(scope: &Scope, message: &Message) -> Result<(), TransportError> {
    validate_for(scope, message, true, true)
}

pub(super) fn validate_existing(
    scope: &Scope,
    message: &Message,
    edits_text: bool,
) -> Result<(), TransportError> {
    validate_for(scope, message, false, edits_text)
}

fn validate_for(
    scope: &Scope,
    message: &Message,
    sending: bool,
    sets_text: bool,
) -> Result<(), TransportError> {
    message
        .validate()
        .and_then(|_| message.validate_context(scope))
        .map_err(|e| invalid(&e.to_string()))?;
    let options = message
        .options
        .ephemeral
        .as_ref()
        .ok_or_else(|| invalid("ephemeral options are required"))?;
    target(scope, options.receiver, sending)?;
    if let Some(query) = &options.callback_query
        && query.as_mtproto().is_none()
    {
        return Err(invalid("ephemeral callback requires an MTProto query ID"));
    }
    if message.options.silent || message.options.paid_broadcast || message.options.effect.is_some()
    {
        return Err(unsupported(
            "native ephemeral requests have no silent, paid-broadcast or effect fields",
        ));
    }
    super::keyboard::validate(&message.keyboard)?;
    mapping::reply_to(scope, &message.options, None)?;
    if sets_text {
        preview(&message.content)?;
        if let Content::Rich(content) = &message.content {
            rich::validate_in_context(scope, content, rich::Context::Ephemeral, None)?;
        }
    }
    Ok(())
}

/// Native ephemeral RPCs have no `no_webpage` switch. An explicit empty media
/// removes a preview; a selected URL uses InputMediaWebPage. Automatic URL
/// selection remains an HTTP capability rather than a guessed client parser.
pub(super) fn preview(content: &Content) -> Result<Option<tl::enums::InputMedia>, TransportError> {
    match content {
        Content::Text {
            link_preview: crate::preview::LinkPreview::Disabled,
            ..
        } => Ok(Some(tl::enums::InputMedia::Empty)),
        Content::Text {
            link_preview: crate::preview::LinkPreview::Automatic { .. },
            ..
        } => Err(unsupported(
            "native ephemeral previews require a selected URL or Disabled",
        )),
        _ => mapping::preview_media(content),
    }
}

#[derive(Default)]
pub struct SendPayload {
    pub entities: Vec<tl::enums::MessageEntity>,
    pub media: Option<tl::enums::InputMedia>,
    pub rich: Option<tl::enums::InputRichMessage>,
}

pub fn send(
    scope: &Scope,
    operation: OperationId,
    message: &Message,
    context: mapping::SendContext,
    receiver: tl::enums::InputPeer,
    payload: SendPayload,
) -> Result<tl::functions::ephemeral::SendMessage, TransportError> {
    context.validate(scope, &message.options)?;
    validate(scope, message)?;
    let options = message
        .options
        .ephemeral
        .as_ref()
        .expect("validated options");
    if !mapping::matches_peer(&context.peer, target(scope, options.receiver, true)?) {
        return Err(invalid("ephemeral destination resolved to another peer"));
    }
    let receiver_id = mapping::input_user(receiver, options.receiver)?;
    let is_rich = matches!(message.content, Content::Rich(_));
    let is_text = matches!(message.content, Content::Text { .. });
    if payload.rich.is_some() != is_rich
        || payload.media.is_some() != (!is_text && !is_rich)
        || (is_rich && !payload.entities.is_empty())
    {
        return Err(invalid(
            "resolved ephemeral content does not match the message",
        ));
    }
    let (text, _, invert_media) = mapping::text_and_flags(&message.content);
    Ok(tl::functions::ephemeral::SendMessage {
        invert_media,
        welcome: false,
        anchor: options.replace_callback_message,
        noforwards: message.options.protect_content,
        peer: Some(context.peer),
        receiver_id,
        query_id: options
            .callback_query
            .as_ref()
            .and_then(|id| id.as_mtproto()),
        message: text.map(|text| text.plain.clone()).unwrap_or_default(),
        entities: (!is_rich).then_some(payload.entities),
        media: if is_text {
            preview(&message.content)?
        } else {
            payload.media
        },
        reply_markup: mapping::resolve_keyboard(context.keyboard, &message.keyboard)?,
        rich_message: payload.rich,
        random_id: operation.random_id(),
        reply_to: context.reply,
    })
}

pub fn remote(
    scope: &Scope,
    remote: &RemoteMessage,
) -> Result<(MessageId, UserId), TransportError> {
    let RemoteMessage::Ephemeral { id, receiver } = remote else {
        return Err(invalid("expected an ephemeral message identity"));
    };
    target(scope, *receiver, false)?;
    if id.0 <= 0 {
        return Err(invalid("invalid ephemeral message ID"));
    }
    Ok((*id, *receiver))
}

pub fn edit(
    scope: &Scope,
    remote_id: &RemoteMessage,
    message: &Message,
    peer: tl::enums::InputPeer,
    receiver: tl::enums::InputPeer,
    payload: mapping::EditPayload,
) -> Result<tl::functions::ephemeral::EditMessage, TransportError> {
    validate_existing(scope, message, payload.edits_text())?;
    let (id, user) = remote(scope, remote_id)?;
    if message.options.ephemeral.as_ref().map(|o| o.receiver) != Some(user)
        || !mapping::matches_peer(&peer, target(scope, user, false)?)
    {
        return Err(invalid(
            "ephemeral edit identity differs from the intended recipient or chat",
        ));
    }
    Ok(payload.ephemeral(peer, mapping::input_user(receiver, user)?, id))
}

pub fn delete(
    scope: &Scope,
    remote_id: &RemoteMessage,
    peer: tl::enums::InputPeer,
    receiver: tl::enums::InputPeer,
) -> Result<tl::functions::ephemeral::DeleteMessage, TransportError> {
    let (id, user) = remote(scope, remote_id)?;
    if !mapping::matches_peer(&peer, target(scope, user, false)?) {
        return Err(invalid("ephemeral delete resolved to another chat"));
    }
    Ok(tl::functions::ephemeral::DeleteMessage {
        peer: Some(peer),
        receiver_id: mapping::input_user(receiver, user)?,
        id: id.0,
    })
}

pub(super) fn matches(
    scope: &Scope,
    remote: &RemoteMessage,
    message: &tl::types::EphemeralMessage,
) -> bool {
    let (Target::Chat { peer, thread, .. }, RemoteMessage::Ephemeral { id, receiver }) =
        (&scope.target, remote)
    else {
        return false;
    };
    message.id == id.0
        && id.0 > 0
        && message.receiver_id == receiver.0
        && receiver.0 > 0
        && message.out
        && message.top_msg_id.map(MessageId) == *thread
        && !message.welcome_template
        && message
            .peer_id
            .as_ref()
            .is_some_and(|p| super::updates::peer(p) == *peer)
        && matches!(&message.from_id, tl::enums::Peer::User(u) if u.user_id == scope.bot.0)
}

/// A native send returns a new ephemeral update, not an ordinary short-sent ID.
/// Require one unambiguous matching message; never infer success from MessageId.
pub fn sent_id(
    scope: &Scope,
    receiver: UserId,
    result: &tl::enums::Updates,
) -> Result<RemoteMessage, TransportError> {
    target(scope, receiver, true)?;
    let mut found = None;
    for update in super::updates_ref(result) {
        if let tl::enums::Update::NewEphemeralMessage(update) = update {
            let tl::enums::EphemeralMessage::Message(message) = &update.message;
            let remote = RemoteMessage::Ephemeral {
                id: MessageId(message.id),
                receiver,
            };
            if found.is_some() || !matches(scope, &remote, message) {
                return Err(TransportError::Uncertain(
                    "ambiguous or mismatched ephemeral send response".into(),
                ));
            }
            found = Some(remote);
        }
    }
    found.ok_or_else(|| {
        TransportError::Uncertain("Telegram response omitted the new ephemeral message".into())
    })
}

impl GrammersTransport {
    pub(super) async fn send_ephemeral(
        &self,
        scope: &Scope,
        operation: OperationId,
        message: &Message,
        context: mapping::SendContext,
    ) -> Result<SendReceipt, TransportError> {
        let user = message
            .options
            .ephemeral
            .as_ref()
            .expect("validated options")
            .receiver;
        // Resolve and validate before uploading anything.
        let receiver = self.resolver.resolve(Peer::User(user.0)).await?;
        mapping::input_user(receiver.clone(), user)?;
        let mut progress = self.upload_batch(Some(operation));
        let mut uploaded = BTreeMap::new();
        let payload = match &message.content {
            Content::Text { text, .. } => SendPayload {
                entities: self.entities(text).await?,
                ..Default::default()
            },
            Content::Rich(content) => {
                let (input, references) = rich::inspect(scope, content, rich::Context::Ephemeral)?
                    .prepare(self, &mut progress)
                    .await?;
                uploaded = references;
                SendPayload {
                    rich: Some(input),
                    ..Default::default()
                }
            }
            content => {
                let entities = match mapping::text_and_flags(content).0 {
                    Some(text) => self.entities(text).await?,
                    None => Vec::new(),
                };
                SendPayload {
                    entities,
                    media: Some(
                        self.input_media(scope, content, &mut progress, Default::default())
                            .await?,
                    ),
                    rich: None,
                }
            }
        };
        let request = send(scope, operation, message, context, receiver, payload)?;
        let result = self
            .invoke_media(scope, Some(&message.content), request)
            .await?;
        let remote = sent_id(scope, user, &result)?;
        let mut media = receipts::extract(scope, &remote, message, &result);
        media.extend(receipts::rich(scope, &remote, uploaded));
        progress.succeeded();
        Ok(SendReceipt {
            widget: None,
            poll: None,
            remote,
            media,
        })
    }
}
