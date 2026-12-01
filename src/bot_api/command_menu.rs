//! HTTP command-menu reads and durable replace/reset requests.
use super::{ApiError, Client};
use crate::{
    command_menu::{
        self, Action, Command, Definition, Menu, Outcome, ReadTransport, Scope, Selection,
    },
    event::RawFormat,
    model::BotId,
    operation::Transport,
    receipt::{BoundedSequence, HttpObject, Protocol, http_boolean_acknowledged, http_success},
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, de::DeserializeSeed};
use serde_json::{Value, json, value::RawValue};
use tokio_util::sync::CancellationToken;

const GET_METHOD: &str = "getMyCommands";
const SET_METHOD: &str = "setMyCommands";
const DELETE_METHOD: &str = "deleteMyCommands";

pub(super) fn success_response_limit(method: &str) -> Option<usize> {
    [GET_METHOD, SET_METHOD, DELETE_METHOD]
        .iter()
        .any(|candidate| method.eq_ignore_ascii_case(candidate))
        .then_some(command_menu::MAX_RESPONSE_BYTES)
}

fn parameters(selection: &Selection) -> Result<Value, TransportError> {
    let kind = match selection.scope {
        Scope::Default => "default",
        Scope::AllPrivateChats => "all_private_chats",
        Scope::AllGroupChats => "all_group_chats",
        Scope::AllChatAdministrators => "all_chat_administrators",
        Scope::Chat { .. } => "chat",
        Scope::ChatAdministrators { .. } => "chat_administrators",
        Scope::ChatMember { .. } => "chat_member",
    };
    let mut scope = json!({"type": kind});
    if let Some(peer) = selection.scope.peer() {
        scope["chat_id"] = json!(
            super::updates::chat_id(peer)
                .map_err(|_| command_menu::invalid("invalid command-menu chat ID"))?
        );
    }
    if let Some(user) = selection.scope.user() {
        scope["user_id"] = json!(user.0);
    }
    Ok(json!({"scope":scope,"language_code":selection.language_code}))
}
pub fn command_request(
    bot: BotId,
    command: &Command,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let mut params = parameters(&command.selection)?;
    let method = match &command.action {
        Action::Reset => DELETE_METHOD,
        Action::Replace { commands } => {
            params["commands"] = Value::Array(
                commands
                    .iter()
                    .map(|c| {
                        json!({
                            "command": c.name,
                            "description": c.description,
                            "is_ephemeral": c.ephemeral,
                        })
                    })
                    .collect(),
            );
            SET_METHOD
        }
    };
    Ok((method, params))
}
pub fn command_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.selection.bot, Protocol::BotApi)?;
    if bytes.len() > command_menu::MAX_RESPONSE_BYTES || !http_boolean_acknowledged(&bytes) {
        return Err(command_menu::uncertain());
    }
    Ok(confirmed(command, bytes))
}
fn confirmed(command: &Command, bytes: bytes::Bytes) -> Outcome {
    Outcome {
        command: command.clone(),
        raw: raw(bytes),
    }
}
fn raw(bytes: bytes::Bytes) -> RawResponse {
    RawResponse {
        format: RawFormat::BotApi,
        bytes,
    }
}
pub fn query_request(
    bot: BotId,
    selection: &Selection,
) -> Result<(&'static str, Value), TransportError> {
    selection.validate(bot, Protocol::BotApi)?;
    Ok((GET_METHOD, parameters(selection)?))
}
pub fn query_response(selection: &Selection, bytes: bytes::Bytes) -> Result<Menu, TransportError> {
    selection.validate(selection.bot, Protocol::BotApi)?;
    response_with_result(selection, bytes, None)
}

fn response_with_result(
    selection: &Selection,
    bytes: bytes::Bytes,
    result: Option<core::range::Range<usize>>,
) -> Result<Menu, TransportError> {
    if bytes.is_empty() || bytes.len() > command_menu::MAX_RESPONSE_BYTES {
        return Err(command_menu::response_limit());
    }
    let invalid_json = || command_menu::invalid("invalid command-menu response JSON");
    let result = match result {
        Some(range) => &bytes[range],
        None => http_success::<&RawValue>(&bytes)
            .ok_or_else(invalid_json)?
            .get()
            .as_bytes(),
    };
    #[derive(Deserialize)]
    struct WireCommand {
        command: String,
        description: String,
        #[serde(default)]
        is_ephemeral: bool,
    }
    let mut decoder = serde_json::Deserializer::from_slice(result);
    let commands = BoundedSequence::new(
        command_menu::MAX_OBSERVED_COMMANDS,
        |HttpObject(row): HttpObject<WireCommand>| Definition {
            name: row.command,
            description: row.description,
            ephemeral: row.is_ephemeral,
        },
    )
    .deserialize(&mut decoder)
    .map_err(|_| invalid_json())?;
    decoder.end().map_err(|_| invalid_json())?;
    let menu = Menu {
        selection: selection.clone(),
        commands,
        raw: raw(bytes),
    };
    menu.validate()?;
    Ok(menu)
}
fn read_error(error: TransportError) -> TransportError {
    match error {
        TransportError::Uncertain(_) => {
            TransportError::Retryable("command-menu read interrupted".into())
        }
        other => other,
    }
}
#[async_trait::async_trait]
impl ReadTransport for Client {
    async fn command_menu(
        &self,
        selection: &Selection,
        cancel: &CancellationToken,
    ) -> Result<Menu, TransportError> {
        let (method, params) = query_request(self.bot(), selection)?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(method, &params)
            .await
            .map_err(|error| match error {
                ApiError::MethodResponseTooLarge { .. } => command_menu::response_limit(),
                error => read_error(error.transport_error()),
            })?;
        response_with_result(selection, bytes, Some(result))
    }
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
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(method, &params)
            .await
            .map_err(|error| match error {
                ApiError::MethodResponseTooLarge { .. } => command_menu::uncertain(),
                error => error.transport_error(),
            })?;
        if &bytes[result] != b"true" {
            return Err(command_menu::uncertain());
        }
        Ok(confirmed(command, bytes))
    }
}
