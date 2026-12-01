//! HTTP managed-bot credential and access controls.
use super::{Client, WireText};
use crate::{
    event::RawFormat,
    managed::{
        self, AccessSettings, Action, Command, Confirmation, Outcome, Query, ReadTransport, Token,
    },
    model::BotId,
    operation::Transport,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde_json::{Value, json};
use std::borrow::Cow;
use tokio_util::sync::CancellationToken;

pub fn query_request(manager: BotId, query: &Query) -> Result<Value, TransportError> {
    query.validate(manager, Protocol::BotApi)?;
    Ok(json!({"user_id": query.managed.0}))
}
pub fn command_request(
    manager: BotId,
    command: &Command,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(manager, Protocol::BotApi)?;
    let mut params = json!({"user_id": command.query.managed.0});
    let method = match &command.action {
        Action::RotateToken => "replaceManagedBotToken",
        Action::SetAccess(policy) => {
            params["is_access_restricted"] = json!(policy.restricted());
            // An explicit [] selects owner-only access when restricted. Telegram
            // ignores this field when access is public.
            params["added_user_ids"] = Value::Array(
                policy
                    .additional_users()
                    .iter()
                    .map(|id| Value::from(id.0))
                    .collect(),
            );
            "setManagedBotAccessSettings"
        }
    };
    Ok((method, params))
}

fn token_value(managed: BotId, bytes: &[u8]) -> Result<Cow<'_, str>, TransportError> {
    let WireText(value) = managed::http_result(bytes)?;
    // TDLib Bot API's ClientManager rejects credentials beyond these limits.
    if value.len() > 80 || managed.0 >= (1 << 54) {
        return Err(managed::uncertain());
    }
    Ok(value)
}

pub fn token_response(query: &Query, bytes: &[u8]) -> Result<Token, TransportError> {
    query.validate(query.manager, Protocol::BotApi)?;
    Token::new(
        query.managed,
        token_value(query.managed, bytes)?.into_owned(),
    )
    .map_err(|_| managed::uncertain())
}
pub fn access_response(
    query: &Query,
    bytes: bytes::Bytes,
) -> Result<AccessSettings, TransportError> {
    query.validate(query.manager, Protocol::BotApi)?;
    let (restricted, additional_users) = managed::http_access_projection(&bytes)?;
    Ok(AccessSettings {
        query: *query,
        restricted,
        additional_users,
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    })
}
pub fn command_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.query.manager, Protocol::BotApi)?;
    let confirmation = match command.action {
        Action::RotateToken => {
            let value = token_value(command.query.managed, &bytes)?;
            Confirmation::TokenRotated {
                fingerprint: Token::fingerprint_response(command.query.managed, &value)?,
            }
        }
        Action::SetAccess(_) => {
            if !managed::http_result::<bool>(&bytes)? {
                return Err(managed::uncertain());
            }
            Confirmation::AccessSet {
                raw: RawResponse {
                    format: RawFormat::BotApi,
                    bytes: bytes::Bytes::from_static(managed::HTTP_ACCESS_ACK),
                },
            }
        }
    };
    let outcome = Outcome {
        command: command.clone(),
        confirmation,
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
        let bytes = self
            .with_cancellation(cancel.clone())
            .request_raw(method, &params, vec![])
            .await
            .map_err(|e| managed::clean_error(e.transport_error(), false))?;
        command_response(command, bytes)
    }
}
#[async_trait::async_trait]
impl ReadTransport for Client {
    async fn managed_token(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Token, TransportError> {
        let params = query_request(self.bot(), query)?;
        let bytes = self
            .with_cancellation(cancel.clone())
            .request_raw("getManagedBotToken", &params, vec![])
            .await
            .map_err(|e| managed::clean_error(e.transport_error(), true))?;
        token_response(query, &bytes).map_err(|e| managed::clean_error(e, true))
    }
    async fn managed_access(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<AccessSettings, TransportError> {
        let params = query_request(self.bot(), query)?;
        let bytes = self
            .with_cancellation(cancel.clone())
            .request_raw("getManagedBotAccessSettings", &params, vec![])
            .await
            .map_err(|e| managed::clean_error(e.transport_error(), true))?;
        access_response(query, bytes).map_err(|e| managed::clean_error(e, true))
    }
}
