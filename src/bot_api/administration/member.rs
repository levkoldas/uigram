use crate::{
    administration::{
        MAX_MEMBER_RESPONSE_BYTES, MemberQuery, MemberSnapshot, MemberState, MemberTransport,
    },
    bot_api::{
        Client,
        updates::{administration::member, chat_id},
    },
    event::RawFormat,
    model::{BotId, Peer},
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub fn member_request(
    bot: BotId,
    query: &MemberQuery,
) -> Result<(&'static str, Value), TransportError> {
    query.validate(bot, Protocol::BotApi)?;
    let chat = chat_id(query.chat)
        .map_err(|_| TransportError::Invalid("member lookup chat ID overflow".into()))?;
    let Peer::User(user) = query.participant else {
        unreachable!("validated HTTP participant")
    };
    Ok(("getChatMember", json!({"chat_id":chat,"user_id":user})))
}
fn invalid() -> TransportError {
    TransportError::Invalid("member response identity or metadata is invalid".into())
}
pub fn member_response(
    query: &MemberQuery,
    bytes: bytes::Bytes,
) -> Result<MemberSnapshot, TransportError> {
    query.validate(query.bot, Protocol::BotApi)?;
    if bytes.len() > MAX_MEMBER_RESPONSE_BYTES {
        return Err(TransportError::Invalid(
            "member response exceeds resource bound".into(),
        ));
    }
    let result = super::read_result(&bytes, invalid)?;
    let member = member(&result).map_err(|_| invalid())?;
    let snapshot = MemberSnapshot {
        query: query.clone(),
        state: MemberState::BotApi { member },
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    };
    snapshot.validate().map_err(|_| invalid())?;
    Ok(snapshot)
}
#[async_trait::async_trait]
impl MemberTransport for Client {
    async fn get_member(
        &self,
        query: &MemberQuery,
        cancel: &CancellationToken,
    ) -> Result<MemberSnapshot, TransportError> {
        let (method, params) = member_request(self.bot(), query)?;
        let bytes = self
            .with_cancellation(cancel.clone())
            .request_raw(method, &params, vec![])
            .await
            .map_err(|error| match error.transport_error() {
                TransportError::Uncertain(_) => TransportError::Retryable(
                    "member lookup failed without a usable response".into(),
                ),
                other => other,
            })?;
        member_response(query, bytes)
    }
}
