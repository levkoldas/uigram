//! Widget controls through published Grammers 0.12 schema requests.
use super::{GrammersTransport, io, mapping};
use crate::{
    event::RawFormat,
    model::BotId,
    operation::Transport,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
    widget::control::{self, Action, Command, Confirmation, MessageTarget, Outcome},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

const BOOL_TRUE: [u8; 4] = 0x9972_75b5u32.to_le_bytes();

pub fn input(
    bot: BotId,
    value: &crate::widget::Outgoing,
) -> Result<tl::enums::InputMedia, TransportError> {
    use crate::widget::Source;
    value
        .validate_protocol(Protocol::Native)
        .map_err(|_| control::invalid("invalid native widget"))?;
    Ok(match &value.source {
        Source::New {
            definition,
            public_data,
        } => tl::types::InputMediaWidget {
            allow_queries: definition.allow_queries,
            shared_widget: definition.shared,
            width: definition.width.unwrap_or(0),
            height: definition.height.unwrap_or(0),
            html: definition.html.as_str().into(),
            public_data: public_data.clone(),
            chat_data: value.chat_data.clone(),
        }
        .into(),
        Source::Shared {
            bot: owner,
            id: crate::widget::Id::Native(widget_id),
        } if *owner == bot => tl::types::InputMediaWidgetId {
            widget_id: *widget_id,
            chat_data: value.chat_data.clone(),
        }
        .into(),
        _ => {
            return Err(control::invalid(
                "widget identity belongs to another bot or protocol",
            ));
        }
    })
}

/// Inline creation/reuse uses the same immutable definition as chat delivery.
/// Preparing or answering an inline result does not confirm a published widget ID.
pub fn inline_message(
    bot: BotId,
    value: &crate::widget::Outgoing,
    entities: Option<Vec<tl::enums::MessageEntity>>,
    reply_markup: Option<tl::enums::ReplyMarkup>,
) -> Result<tl::enums::InputBotInlineMessage, TransportError> {
    Ok(match input(bot, value)? {
        tl::enums::InputMedia::Widget(v) => tl::types::InputBotInlineMessageWidget {
            allow_queries: v.allow_queries,
            shared_widget: v.shared_widget,
            invert_media: value.caption_above,
            width: v.width,
            height: v.height,
            html: v.html,
            public_data: v.public_data,
            chat_data: v.chat_data,
            reply_markup,
            message: value.caption.plain.clone(),
            entities,
        }
        .into(),
        tl::enums::InputMedia::WidgetId(v) => tl::types::InputBotInlineMessageWidgetId {
            invert_media: value.caption_above,
            widget_id: v.widget_id,
            chat_data: v.chat_data,
            reply_markup,
            message: value.caption.plain.clone(),
            entities,
        }
        .into(),
        _ => unreachable!("widget input constructors"),
    })
}

pub fn confirmed(
    scope: &crate::model::Scope,
    remote: &crate::model::RemoteMessage,
    expected: &crate::widget::Outgoing,
    response: &tl::enums::Updates,
) -> Result<Option<crate::widget::Id>, TransportError> {
    let Some(tl::enums::MessageMedia::Widget(value)) =
        super::receipts::response_media(scope, remote, response)
    else {
        return Err(control::uncertain());
    };
    expected
        .validate_protocol(Protocol::Native)
        .map_err(|_| control::uncertain())?;
    let id = value.widget_id.map(crate::widget::Id::Native);
    expected.confirm_id(id.as_ref(), Some(Protocol::Native))?;
    if value.is_copy
        || value.public_data.is_some() != value.public_data_hash.is_some()
        || [&value.public_data, &value.chat_data]
            .into_iter()
            .flatten()
            .any(|v| v.len() > control::MAX_DATA_BYTES || v.contains('\0'))
        || value.width < 0
        || value.height < 0
        || value.chat_data.as_deref().unwrap_or_default()
            != expected.chat_data.as_deref().unwrap_or_default()
    {
        return Err(control::uncertain());
    }
    let mut scratch = [0; crate::widget::content::MAX_HTML_BYTES + 1];
    let html = crate::widget::content::unpack(&value.payload, &mut scratch)?;
    if let crate::widget::Source::New {
        definition,
        public_data,
    } = &expected.source
        && (html != definition.html.as_str()
            || value.width != definition.width.unwrap_or(0)
            || value.height != definition.height.unwrap_or(0)
            || value.public_data.as_deref().unwrap_or_default()
                != public_data.as_deref().unwrap_or_default())
    {
        return Err(control::uncertain());
    }
    Ok(id)
}

pub enum Request {
    Answer(tl::functions::messages::SetBotWidgetQueryAnswer),
    Chat(tl::functions::messages::EditMessageWidgetData),
    Inline {
        dc: i32,
        request: tl::functions::messages::EditInlineBotMessageWidgetData,
    },
    Shared(tl::functions::messages::EditWidgetData),
}

pub fn command_request(
    bot: BotId,
    command: &Command,
    resolved: Option<tl::enums::InputPeer>,
) -> Result<Request, TransportError> {
    command.validate(bot, Protocol::Native)?;
    if !matches!(
        command.action,
        Action::EditMessage {
            message: MessageTarget::Chat { .. },
            ..
        }
    ) && resolved.is_some()
    {
        return Err(control::invalid(
            "widget operation does not accept a resolved chat",
        ));
    }
    Ok(match &command.action {
        Action::Answer { query, data, .. } => {
            Request::Answer(tl::functions::messages::SetBotWidgetQueryAnswer {
                query_id: query
                    .as_mtproto()
                    .ok_or_else(|| control::invalid("native widget query ID required"))?,
                result: data.clone(),
            })
        }
        Action::EditShared {
            widget,
            public_data,
            cache_time,
        } => {
            let crate::widget::Id::Native(widget_id) = widget else {
                return Err(control::invalid("native widget ID required"));
            };
            Request::Shared(tl::functions::messages::EditWidgetData {
                widget_id: *widget_id,
                public_data: public_data.clone(),
                cache_time: cache_time.map(|v| v as i32),
            })
        }
        Action::EditMessage {
            message,
            public_data,
            chat_data,
        } => match message {
            MessageTarget::Chat { peer, message } => {
                Request::Chat(tl::functions::messages::EditMessageWidgetData {
                    peer: resolved
                        .filter(|value| mapping::matches_peer(value, *peer))
                        .ok_or_else(|| control::invalid("widget edit resolved a different peer"))?,
                    id: message.0,
                    public_data: public_data.clone(),
                    chat_data: chat_data.clone(),
                })
            }
            MessageTarget::Inline { id } => {
                let id = super::decode_inline_id(id)?;
                let dc = super::guest::inline_dc(&id)
                    .ok_or_else(|| control::invalid("invalid native widget inline identity"))?;
                Request::Inline {
                    dc,
                    request: tl::functions::messages::EditInlineBotMessageWidgetData {
                        id,
                        public_data: public_data.clone(),
                        chat_data: chat_data.clone(),
                    },
                }
            }
        },
    })
}

pub fn bool_response(command: &Command, accepted: bool) -> Result<Outcome, TransportError> {
    if matches!(
        command.action,
        Action::EditMessage {
            message: MessageTarget::Chat { .. },
            ..
        }
    ) {
        return Err(control::uncertain());
    }
    command.validate(command.bot, Protocol::Native)?;
    if !accepted {
        return Err(control::uncertain());
    }
    Ok(acknowledged(command, bytes::Bytes::from_static(&BOOL_TRUE)))
}
pub fn chat_response(
    command: &Command,
    value: &tl::enums::Updates,
) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    validate_update_echo(command, value)?;
    let bytes =
        io::encoded(value, control::MAX_RESPONSE_BYTES).map_err(|_| control::uncertain())?;
    let outcome = acknowledged(command, bytes);
    // Caller-built TL values can contain inconsistent flags in nested fields.
    outcome.validate()?;
    Ok(outcome)
}

fn wire_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    if matches!(
        command.action,
        Action::EditMessage {
            message: MessageTarget::Chat { .. },
            ..
        }
    ) {
        validate_updates(command, &bytes)?;
    } else if bytes.as_ref() != BOOL_TRUE {
        return Err(control::uncertain());
    }
    Ok(acknowledged(command, bytes))
}

fn acknowledged(command: &Command, bytes: bytes::Bytes) -> Outcome {
    Outcome {
        command: command.clone(),
        confirmation: Confirmation::Acknowledged {
            raw: RawResponse {
                format: RawFormat::Mtproto {
                    layer: tl::LAYER as u32,
                },
                bytes,
            },
        },
    }
}

pub(crate) fn validate_updates(command: &Command, bytes: &[u8]) -> Result<(), TransportError> {
    let response = io::decode_canonical(bytes).map_err(|_| control::uncertain())?;
    validate_update_echo(command, &response)
}

fn validate_update_echo(
    command: &Command,
    response: &tl::enums::Updates,
) -> Result<(), TransportError> {
    let Action::EditMessage {
        message: MessageTarget::Chat { peer, message },
        public_data,
        chat_data,
    } = &command.action
    else {
        return Err(control::uncertain());
    };
    if !matches!(
        response,
        tl::enums::Updates::Updates(_)
            | tl::enums::Updates::Combined(_)
            | tl::enums::Updates::UpdateShort(_)
            | tl::enums::Updates::TooLong
    ) {
        return Err(control::uncertain());
    }
    let mut any = false;
    let mut matched = false;
    for update in super::updates_ref(response) {
        if let tl::enums::Update::MessageWidgetData(value) = update {
            any = true;
            let peer_id = super::updates::peer(&value.peer);
            if peer_id == *peer && value.msg_id == message.0 {
                if !crate::widget::DataChanged::valid_patch(
                    peer_id,
                    *message,
                    value.public_data.as_deref(),
                    value.public_data_hash,
                    value.chat_data.as_deref(),
                    value.pts,
                    value.pts_count,
                ) || public_data
                    .as_ref()
                    .is_some_and(|expected| value.public_data.as_ref() != Some(expected))
                    || chat_data
                        .as_ref()
                        .is_some_and(|expected| value.chat_data.as_ref() != Some(expected))
                {
                    return Err(control::uncertain());
                }
                matched = true;
            }
        }
    }
    if any && !matched {
        return Err(control::uncertain());
    }
    Ok(())
}

fn map_control_error(error: super::InvocationError) -> TransportError {
    match error {
        super::InvocationError::Rpc(error)
            if matches!(
                error.name.as_str(),
                "MESSAGE_NOT_MODIFIED" | "STORY_NOT_MODIFIED"
            ) =>
        {
            if error.code >= 500 {
                TransportError::Uncertain(error.name)
            } else if error.code == 400
                && error.name == "MESSAGE_NOT_MODIFIED"
                && error.value.is_none()
            {
                TransportError::NotModified
            } else {
                TransportError::Invalid(error.name)
            }
        }
        other => super::map_error(other),
    }
}

async fn admit<'a>(
    permits: &'a tokio::sync::Semaphore,
    quota: &crate::widget::quota::Controller,
    command: &Command,
    cancel: &CancellationToken,
) -> Result<tokio::sync::SemaphorePermit<'a>, TransportError> {
    io::read(
        async {
            loop {
                let permit = permits
                    .acquire()
                    .await
                    .map_err(|_| control::invalid("widget transport is closed"))?;
                let retry_at = if let Action::EditShared { widget, .. } = &command.action {
                    quota
                        .try_acquire(command.bot, widget, cancel)
                        .await
                        .map_err(|error| {
                            if error.is_permanent() {
                                control::invalid(
                                    "invalid widget quota coordination record or configuration",
                                )
                            } else {
                                TransportError::Retryable("widget quota coordination failed".into())
                            }
                        })?
                } else {
                    None
                };
                let Some(retry_at) = retry_at else {
                    break Ok(permit);
                };
                drop(permit);
                tokio::time::sleep(quota.remaining(retry_at).min(crate::time::MAX_SLEEP)).await;
            }
        },
        cancel,
    )
    .await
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
        control::run(
            command,
            &self.clock,
            cancel,
            |cancel, deadline| async move {
                let _permit = admit(&self.permits, &self.widget_quota, command, &cancel).await?;
                let peer = match &command.action {
                    Action::EditMessage {
                        message: MessageTarget::Chat { peer, .. },
                        ..
                    } => Some(io::resolve(self.resolver.as_ref(), *peer, &cancel).await?),
                    _ => None,
                };
                let request = command_request(self.bot, command, peer)?;
                control::before_dispatch(command, &self.clock, deadline)?;
                let result = io::mutate(
                    async {
                        match request {
                            Request::Answer(request) => {
                                io::invoke_wire_with_error::<{ BOOL_TRUE.len() }, _>(
                                    &self.client,
                                    &request,
                                    None,
                                    map_control_error,
                                )
                                .await
                            }
                            Request::Shared(request) => {
                                io::invoke_wire_with_error::<{ BOOL_TRUE.len() }, _>(
                                    &self.client,
                                    &request,
                                    None,
                                    map_control_error,
                                )
                                .await
                            }
                            Request::Inline { dc, request } => {
                                io::invoke_wire_with_error::<{ BOOL_TRUE.len() }, _>(
                                    &self.client,
                                    &request,
                                    Some(dc),
                                    map_control_error,
                                )
                                .await
                            }
                            Request::Chat(request) => {
                                io::invoke_wire_with_error::<{ control::MAX_RESPONSE_BYTES }, _>(
                                    &self.client,
                                    &request,
                                    None,
                                    map_control_error,
                                )
                                .await
                            }
                        }
                    },
                    &cancel,
                )
                .await;
                match result {
                    Ok(Some(bytes)) => wire_response(command, bytes),
                    Ok(None) => Err(control::uncertain()),
                    Err(TransportError::NotModified) => control::unchanged(command),
                    Err(error) => Err(error),
                }
            },
        )
        .await
    }
}
