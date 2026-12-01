//! Bot API widget rendering and durable controls with raw confirmation evidence.
use super::Client;
use crate::{
    event::RawFormat,
    model::BotId,
    operation::Transport,
    receipt::{HttpObject, Protocol},
    transport::{RawResponse, TransportError},
    widget::control::{self, Action, Command, Confirmation, MessageTarget, Outcome},
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

// Stock Bot API clamps both axes for direct sends and inline content.
const MAX_SIZE_ANCHOR: i32 = 10_000;

pub(super) fn validate(bot: BotId, value: &crate::widget::Outgoing) -> Result<(), TransportError> {
    value
        .validate_protocol(Protocol::BotApi)
        .map_err(|_| control::invalid("invalid HTTP widget"))?;
    match &value.source {
        crate::widget::Source::New { definition, .. } => {
            if [definition.width, definition.height]
                .into_iter()
                .flatten()
                .any(|value| value > MAX_SIZE_ANCHOR)
            {
                return Err(control::invalid(
                    "HTTP widget width and height must not exceed 10000 logical pixels",
                ));
            }
        }
        crate::widget::Source::Shared {
            bot: owner,
            id: crate::widget::Id::BotApi(_),
        } if *owner == bot => {}
        _ => {
            return Err(control::invalid(
                "widget identity belongs to another bot or protocol",
            ));
        }
    }
    Ok(())
}

pub fn fields(
    bot: BotId,
    value: &crate::widget::Outgoing,
) -> Result<(&'static str, serde_json::Map<String, Value>), TransportError> {
    validate(bot, value)?;
    let (method, mut data) = match &value.source {
        crate::widget::Source::New {
            definition,
            public_data,
        } => {
            let mut data = serde_json::Map::from_iter([
                ("html".into(), json!(definition.html.as_str())),
                ("allow_queries".into(), json!(definition.allow_queries)),
                ("is_shared".into(), json!(definition.shared)),
            ]);
            if let Some(v) = definition.width {
                data.insert("width".into(), json!(v));
            }
            if let Some(v) = definition.height {
                data.insert("height".into(), json!(v));
            }
            if let Some(v) = public_data {
                data.insert("public_data".into(), json!(v));
            }
            ("sendWidget", data)
        }
        crate::widget::Source::Shared {
            id: crate::widget::Id::BotApi(id),
            ..
        } => (
            "sendSharedWidget",
            serde_json::Map::from_iter([("widget_id".into(), json!(id))]),
        ),
        _ => unreachable!("validated HTTP widget"),
    };
    if let Some(v) = &value.chat_data {
        data.insert("chat_data".into(), json!(v));
    }
    data.insert("caption".into(), json!(value.caption.plain));
    data.insert(
        "caption_entities".into(),
        super::render::entity_values(&value.caption),
    );
    data.insert(
        "show_caption_above_media".into(),
        json!(value.caption_above),
    );
    Ok((method, data))
}

pub fn confirmed(
    expected: &crate::widget::Outgoing,
    response: &Value,
) -> Result<Option<crate::widget::Id>, TransportError> {
    #[derive(Deserialize)]
    struct Widget<'a> {
        id: Option<&'a str>,
        width: Option<i32>,
        height: Option<i32>,
        html: &'a str,
        public_data: Option<&'a str>,
        chat_data: Option<&'a str>,
        #[serde(default)]
        is_copy: bool,
    }
    let HttpObject(value) = HttpObject::<Widget<'_>>::deserialize(&response["widget"])
        .map_err(|_| control::uncertain())?;
    expected
        .validate_protocol(Protocol::BotApi)
        .map_err(|_| control::uncertain())?;
    if value.is_copy
        || value.html.is_empty()
        || value.id.is_some_and(|id| id.is_empty() || id.len() > 4096)
        || value.html.len() > crate::widget::content::MAX_HTML_BYTES
        || value.html.contains('\0')
        || [value.width, value.height]
            .into_iter()
            .flatten()
            .any(|v| v <= 0)
        || [value.public_data, value.chat_data]
            .into_iter()
            .flatten()
            .any(|v| v.len() > control::MAX_DATA_BYTES || v.contains('\0'))
        || value.chat_data.unwrap_or_default() != expected.chat_data.as_deref().unwrap_or_default()
    {
        return Err(control::uncertain());
    }
    if let crate::widget::Source::New {
        definition,
        public_data,
    } = &expected.source
        && (value.html != definition.html.as_str()
            || value.width != definition.width
            || value.height != definition.height
            || value.public_data.unwrap_or_default() != public_data.as_deref().unwrap_or_default())
    {
        return Err(control::uncertain());
    }
    let id = value.id.map(|id| crate::widget::Id::BotApi(id.to_owned()));
    expected.confirm_id(id.as_ref(), Some(Protocol::BotApi))?;
    Ok(id)
}

pub fn command_request(
    bot: BotId,
    command: &Command,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let (method, mut params) = match &command.action {
        Action::Answer { query, .. } => (
            "answerWidgetQuery",
            json!({"widget_query_id":query.as_bot_api().ok_or_else(|| control::invalid("HTTP widget query ID required"))?}),
        ),
        Action::EditMessage { message, .. } => (
            "editMessageWidgetData",
            match message {
                MessageTarget::Chat { peer, message } => {
                    json!({"chat_id":super::updates::chat_id(*peer).map_err(|_| control::invalid("invalid HTTP widget chat"))?, "message_id":message.0})
                }
                MessageTarget::Inline { id } => {
                    json!({"inline_message_id":super::updates::decode_inline_id(id).map_err(|_| control::invalid("HTTP widget inline ID required"))?})
                }
            },
        ),
        Action::EditShared {
            widget,
            public_data,
            cache_time,
        } => {
            let crate::widget::Id::BotApi(id) = widget else {
                return Err(control::invalid("HTTP widget ID required"));
            };
            let mut params = json!({"widget_id":id, "public_data":public_data});
            if let Some(value) = cache_time {
                params["cache_time"] = json!(value);
            }
            ("editSharedWidgetData", params)
        }
    };
    match &command.action {
        Action::Answer {
            data: Some(data), ..
        } => {
            params["data"] = json!(data);
        }
        Action::EditMessage {
            public_data,
            chat_data,
            ..
        } => {
            if let Some(value) = public_data {
                params["public_data"] = json!(value);
            }
            if let Some(value) = chat_data {
                params["chat_data"] = json!(value);
            }
        }
        _ => {}
    }
    Ok((method, params))
}
pub fn command_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::BotApi)?;
    let outcome = Outcome {
        command: command.clone(),
        confirmation: Confirmation::Acknowledged {
            raw: RawResponse {
                format: RawFormat::BotApi,
                bytes,
            },
        },
    };
    outcome.validate()?;
    Ok(outcome)
}

#[async_trait::async_trait]
impl Transport<Command> for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        let (method, params) = command_request(self.bot(), command)?;
        control::run(
            command,
            &self.inner.clock,
            cancel,
            |cancel, deadline| async move {
                let mut client = self.with_cancellation(cancel);
                client.widget_admission = match &command.action {
                    Action::EditShared { widget, .. } => Some(widget.clone()),
                    _ => None,
                };
                if let Some(deadline) = deadline {
                    client = client.with_deadline(deadline);
                }
                match client.request_raw(method, &params, vec![]).await {
                    Ok(bytes) => command_response(command, bytes),
                    Err(error) if error.is_message_not_modified() => control::unchanged(command),
                    Err(error) => Err(error.transport_error()),
                }
            },
        )
        .await
    }
}
