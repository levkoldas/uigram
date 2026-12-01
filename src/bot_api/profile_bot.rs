//! HTTP bot profile reads and localized edits.
use super::{ApiError, Client};
use crate::{
    event::RawFormat,
    model::BotId,
    operation::Transport,
    profile::bot::{
        self, Command, Field, Fields, MAX_RESPONSE_BYTES, Observation, Outcome, Query, Read,
        ReadTransport,
    },
    receipt::{HttpObject, Protocol},
    transport::{RawResponse, TransportError},
};
use frankenstein::types::{BotDescription, BotName, BotShortDescription};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::value::RawValue;
use tokio_util::sync::CancellationToken;

const GET_NAME: &str = "getMyName";
const GET_SHORT_DESCRIPTION: &str = "getMyShortDescription";
const GET_DESCRIPTION: &str = "getMyDescription";
const SET_NAME: &str = "setMyName";
const SET_SHORT_DESCRIPTION: &str = "setMyShortDescription";
const SET_DESCRIPTION: &str = "setMyDescription";

pub(super) fn success_response_limit(method: &str) -> Option<usize> {
    [
        GET_NAME,
        GET_SHORT_DESCRIPTION,
        GET_DESCRIPTION,
        SET_NAME,
        SET_SHORT_DESCRIPTION,
        SET_DESCRIPTION,
    ]
    .iter()
    .any(|candidate| method.eq_ignore_ascii_case(candidate))
    .then_some(MAX_RESPONSE_BYTES)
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
        command.validate(self.bot(), Protocol::BotApi)?;
        let code = command.locale.language_code.as_str();
        let method = if command.patch.name.is_some() {
            SET_NAME
        } else if command.patch.short_description.is_some() {
            SET_SHORT_DESCRIPTION
        } else {
            SET_DESCRIPTION
        };
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(
                method,
                &ProfileParams {
                    language_code: (!code.is_empty()).then_some(code),
                    name: command.patch.name.as_deref(),
                    short_description: command.patch.short_description.as_deref(),
                    description: command.patch.description.as_deref(),
                },
            )
            .await
            .map_err(|error| match error {
                ApiError::MethodResponseTooLarge { .. } => bot::uncertain(),
                other => other.transport_error(),
            })?;
        if &bytes[result] != b"true" {
            return Err(bot::uncertain());
        }
        Ok(Outcome {
            command: command.clone(),
            raw: raw(bytes),
        })
    }
}

#[derive(Default, Serialize)]
struct ProfileParams<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    language_code: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    short_description: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<&'a str>,
}

#[async_trait::async_trait]
impl ReadTransport for Client {
    async fn bot_profile(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Observation, TransportError> {
        query.locale.validate(self.bot())?;
        let Read::Http(field) = query.read else {
            return Err(TransportError::Invalid(
                "bot profile read protocol differs".into(),
            ));
        };
        let code = query.locale.language_code.as_str();
        let params = self
            .encode(&ProfileParams {
                language_code: (!code.is_empty()).then_some(code),
                ..Default::default()
            })
            .map_err(|error| error.transport_error())?;
        let (method, decode): (_, fn(&str, &RawValue) -> _) = match field {
            Field::Name => (GET_NAME, |_, result| {
                Ok(Fields {
                    name: Some(profile_result::<BotName>(result)?.name),
                    ..Fields::default()
                })
            }),
            Field::ShortDescription => (GET_SHORT_DESCRIPTION, |_, result| {
                Ok(Fields {
                    short_description: Some(
                        profile_result::<BotShortDescription>(result)?.short_description,
                    ),
                    ..Fields::default()
                })
            }),
            Field::Description => (GET_DESCRIPTION, |_, result| {
                Ok(Fields {
                    description: Some(profile_result::<BotDescription>(result)?.description),
                    ..Fields::default()
                })
            }),
        };
        let (body, fields) = self
            .with_cancellation(cancel.clone())
            .perform_decoded(method, params, vec![], decode)
            .await
            .map_err(|error| match error {
                ApiError::MethodResponseTooLarge { .. } => invalid_response().transport_error(),
                other => match other.transport_error() {
                    TransportError::Uncertain(_) => {
                        TransportError::Retryable("bot profile read interrupted".into())
                    }
                    other => other,
                },
            })?;
        Ok(Observation {
            query: query.clone(),
            fields,
            raw: raw(body),
        })
    }
}

fn invalid_response() -> ApiError {
    ApiError::Invalid("invalid bot profile response".into())
}

fn profile_result<T: DeserializeOwned>(result: &RawValue) -> Result<T, ApiError> {
    let HttpObject(value) = serde_json::from_str(result.get()).map_err(|_| invalid_response())?;
    Ok(value)
}

fn raw(bytes: bytes::Bytes) -> RawResponse {
    RawResponse {
        format: RawFormat::BotApi,
        bytes,
    }
}
