use crate::{
    administration::{
        HttpMember, MAX_BASIC_MEMBERS, MAX_MEMBER_RESPONSE_BYTES, RosterQuery, RosterSelection,
        RosterSnapshot, RosterState, RosterTransport,
    },
    bot_api::{
        ApiError, Client,
        updates::{
            administration::{member_status, member_user},
            chat_id, payload,
        },
    },
    event::RawFormat,
    model::BotId,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde::{
    Deserializer as _,
    de::{Error as _, SeqAccess, Visitor},
};
use serde_json::{Value, json, value::RawValue};
use std::fmt;
use tokio_util::sync::CancellationToken;

const ADMINISTRATORS_METHOD: &str = "getChatAdministrators";
const COUNT_METHOD: &str = "getChatMemberCount";

pub(in crate::bot_api) fn success_response_limit(method: &str) -> Option<usize> {
    (method.eq_ignore_ascii_case(ADMINISTRATORS_METHOD)
        || method.eq_ignore_ascii_case(COUNT_METHOD))
    .then_some(MAX_MEMBER_RESPONSE_BYTES)
}

fn invalid() -> TransportError {
    TransportError::Invalid("invalid HTTP roster response or resource bound".into())
}

pub fn roster_request(
    bot: BotId,
    query: &RosterQuery,
) -> Result<(&'static str, Value), TransportError> {
    query.validate(bot, Protocol::BotApi)?;
    let chat = chat_id(query.chat).map_err(|_| invalid())?;
    Ok(match query.selection {
        RosterSelection::HttpAdministrators { return_bots } => (
            ADMINISTRATORS_METHOD,
            json!({"chat_id":chat,"return_bots":return_bots}),
        ),
        RosterSelection::HttpCount => (COUNT_METHOD, json!({"chat_id":chat})),
        _ => unreachable!("validated HTTP roster"),
    })
}
pub fn roster_response(
    query: &RosterQuery,
    bytes: bytes::Bytes,
) -> Result<RosterSnapshot, TransportError> {
    query.validate(query.bot, Protocol::BotApi)?;
    check_size(&bytes)?;
    let result = crate::receipt::http_success::<&RawValue>(&bytes).ok_or_else(invalid)?;
    let state = project(query, result.get().as_bytes())?;
    Ok(snapshot(query, bytes, state))
}

fn check_size(bytes: &[u8]) -> Result<(), TransportError> {
    if bytes.len() > MAX_MEMBER_RESPONSE_BYTES {
        return Err(invalid());
    }
    Ok(())
}

fn project(query: &RosterQuery, result: &[u8]) -> Result<RosterState, TransportError> {
    match query.selection {
        RosterSelection::HttpAdministrators { return_bots } => {
            // Check the row bound and ambiguous fields before any Value
            // projection. Let serde_json keep its existing numeric semantics.
            let count =
                payload::check_unique_rows::<MAX_BASIC_MEMBERS>(result).map_err(|_| invalid())?;
            let mut decoder = serde_json::Deserializer::from_slice(result);
            let members = decoder
                .deserialize_seq(Administrators {
                    bot: query.bot,
                    return_bots,
                    count,
                })
                .map_err(|_| invalid())?;
            decoder.end().map_err(|_| invalid())?;
            Ok(RosterState::HttpAdministrators { members })
        }
        RosterSelection::HttpCount => {
            let count = serde_json::from_slice::<u64>(result)
                .ok()
                .filter(|n| *n <= i64::MAX as u64)
                .ok_or_else(invalid)?;
            Ok(RosterState::HttpCount { count })
        }
        _ => unreachable!("validated HTTP roster"),
    }
}

struct Administrators {
    bot: BotId,
    return_bots: bool,
    count: usize,
}

impl<'de> Visitor<'de> for Administrators {
    type Value = Vec<HttpMember>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "an array of at most {MAX_BASIC_MEMBERS} administrators")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut rows: A) -> Result<Self::Value, A::Error> {
        let mut members = Vec::with_capacity(self.count);
        while let Some(row) = rows.next_element::<Value>()? {
            let user = member_user(&row).map_err(A::Error::custom)?;
            let is_bot = row["user"]["is_bot"]
                .as_bool()
                .ok_or_else(|| A::Error::custom("invalid administrator bot flag"))?;
            if (user.0 == self.bot.0 && !is_bot)
                || (user.0 != self.bot.0 && is_bot && !self.return_bots)
            {
                return Err(A::Error::custom("inconsistent administrator bot flag"));
            }
            members.push(HttpMember {
                user,
                status: member_status(&row).map_err(A::Error::custom)?,
            });
        }
        HttpMember::validate_administrators(&members).map_err(A::Error::custom)?;
        Ok(members)
    }
}

fn snapshot(query: &RosterQuery, bytes: bytes::Bytes, state: RosterState) -> RosterSnapshot {
    RosterSnapshot {
        query: query.clone(),
        state,
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    }
}

#[async_trait::async_trait]
impl RosterTransport for Client {
    async fn get_roster(
        &self,
        query: &RosterQuery,
        cancel: &CancellationToken,
    ) -> Result<RosterSnapshot, TransportError> {
        let (method, params) = roster_request(self.bot(), query)?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(method, &params)
            .await
            .map_err(|e| match e {
                ApiError::MethodResponseTooLarge { .. } => invalid(),
                other => match other.transport_error() {
                    TransportError::Uncertain(_) => TransportError::Retryable(
                        "roster read failed without a usable response".into(),
                    ),
                    other => other,
                },
            })?;
        check_size(&bytes)?;
        let state = project(query, &bytes[result])?;
        Ok(snapshot(query, bytes, state))
    }
}
