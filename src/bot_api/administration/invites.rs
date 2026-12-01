use crate::{
    administration::{
        HttpInvite, HttpInviteAction, HttpInviteAdmission, HttpInvitePolicy, InviteCommand,
        InviteLink, InviteOperation, InviteOutcome, InviteState, InviteTransport,
        MAX_INVITE_LINK_BYTES, MAX_INVITE_RESPONSE_BYTES, MAX_METADATA_BYTES,
    },
    bot_api::{Client, WireText, updates::chat_id},
    event::RawFormat,
    model::{BotId, UserId},
    receipt::{HttpObject, Protocol, http_some, http_success},
    transport::{RawResponse, TransportError},
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

fn policy(params: &mut Value, policy: &HttpInvitePolicy) {
    params["name"] = json!(policy.name);
    params["expire_date"] = json!(policy.expire_date.unwrap_or(0));
    match policy.admission {
        HttpInviteAdmission::Open { member_limit } => {
            params["creates_join_request"] = json!(false);
            // Omission is the HTTP server's explicit unlimited policy, not a patch.
            if let Some(limit) = member_limit {
                params["member_limit"] = json!(limit);
            }
        }
        HttpInviteAdmission::Approval => {
            params["creates_join_request"] = json!(true);
        }
    }
}
pub fn invite_request(
    bot: BotId,
    command: &InviteCommand,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let chat = chat_id(command.chat)
        .map_err(|_| TransportError::Invalid("invite chat ID overflow".into()))?;
    let mut params = json!({"chat_id":chat});
    if let Some(link) = command.target_link() {
        params["invite_link"] = json!(link.as_str());
    }
    let InviteOperation::BotApi(action) = &command.operation else {
        unreachable!()
    };
    let method = match action {
        HttpInviteAction::ReplacePrimary => "exportChatInviteLink",
        HttpInviteAction::Create(v) => {
            policy(&mut params, v);
            "createChatInviteLink"
        }
        HttpInviteAction::Edit { policy: v, .. } => {
            policy(&mut params, v);
            "editChatInviteLink"
        }
        HttpInviteAction::CreateSubscription { name, price } => {
            params["name"] = json!(name);
            params["subscription_period"] = json!(price.period);
            params["subscription_price"] = json!(price.stars);
            "createChatSubscriptionInviteLink"
        }
        HttpInviteAction::EditSubscription { name, .. } => {
            params["name"] = json!(name);
            "editChatSubscriptionInviteLink"
        }
        HttpInviteAction::Revoke { .. } => "revokeChatInviteLink",
    };
    Ok((method, params))
}
fn uncertain() -> TransportError {
    TransportError::Uncertain("invite mutation response is unusable or mismatched".into())
}

#[derive(Deserialize)]
struct WireCreator {
    id: UserId,
}

// Deserialize named fields directly: duplicates of any projected field or
// creator ID are ambiguous, while unrecognized extensions stay in the raw bytes.
#[derive(Deserialize)]
struct WireInvite<'a> {
    #[serde(borrow)]
    invite_link: WireText<'a>,
    creator: HttpObject<WireCreator>,
    creates_join_request: bool,
    is_primary: bool,
    is_revoked: bool,
    #[serde(default, borrow, deserialize_with = "http_some")]
    name: Option<WireText<'a>>,
    #[serde(default, deserialize_with = "http_some")]
    expire_date: Option<u64>,
    #[serde(default, deserialize_with = "http_some")]
    member_limit: Option<u32>,
    #[serde(default, deserialize_with = "http_some")]
    pending_join_request_count: Option<u32>,
    #[serde(default, deserialize_with = "http_some")]
    subscription_period: Option<u32>,
    #[serde(default, deserialize_with = "http_some")]
    subscription_price: Option<u64>,
}

enum Wire<'a> {
    Envelope(&'a [u8]),
    CheckedResult(&'a [u8]),
}

impl<'a> Wire<'a> {
    fn decode<T: Deserialize<'a>>(self) -> Result<T, TransportError> {
        match self {
            Self::Envelope(bytes) => http_success(bytes).ok_or_else(uncertain),
            Self::CheckedResult(bytes) => serde_json::from_slice(bytes).map_err(|_| uncertain()),
        }
    }
}
pub(crate) fn decode_invite_state(
    command: &InviteCommand,
    bytes: &[u8],
) -> Result<InviteState, TransportError> {
    project(command, Wire::Envelope(bytes))
}

fn project(command: &InviteCommand, wire: Wire<'_>) -> Result<InviteState, TransportError> {
    match command.operation {
        InviteOperation::BotApi(HttpInviteAction::ReplacePrimary) => {
            let WireText(link) = wire.decode()?;
            if link.len() > MAX_INVITE_LINK_BYTES {
                return Err(uncertain());
            }
            Ok(InviteState::BotApiPrimary {
                link: InviteLink::new(link.into_owned()).map_err(|_| uncertain())?,
            })
        }
        InviteOperation::BotApi(_) => {
            let HttpObject(v): HttpObject<WireInvite<'_>> = wire.decode()?;
            let WireText(link) = v.invite_link;
            if link.len() > MAX_INVITE_LINK_BYTES
                || v.name
                    .as_ref()
                    .is_some_and(|WireText(name)| name.len() > MAX_METADATA_BYTES)
            {
                return Err(uncertain());
            }
            Ok(InviteState::BotApi {
                invite: HttpInvite {
                    link: link.into_owned(),
                    creator: v.creator.0.id,
                    creates_join_request: v.creates_join_request,
                    is_primary: v.is_primary,
                    is_revoked: v.is_revoked,
                    name: v.name.map(|WireText(name)| name.into_owned()),
                    expire_date: v.expire_date,
                    member_limit: v.member_limit,
                    pending_join_request_count: v.pending_join_request_count,
                    subscription_period: v.subscription_period,
                    subscription_price: v.subscription_price,
                },
            })
        }
        _ => Err(uncertain()),
    }
}

pub fn invite_response(
    command: &InviteCommand,
    bytes: bytes::Bytes,
) -> Result<InviteOutcome, TransportError> {
    command.validate(command.bot, Protocol::BotApi)?;
    response(command, bytes, None)
}

fn response(
    command: &InviteCommand,
    bytes: bytes::Bytes,
    checked_result: Option<core::range::Range<usize>>,
) -> Result<InviteOutcome, TransportError> {
    if bytes.len() > MAX_INVITE_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let wire = match checked_result {
        Some(range) => Wire::CheckedResult(&bytes[range]),
        None => Wire::Envelope(&bytes),
    };
    let state = project(command, wire)?;
    command
        .confirm(
            state,
            RawResponse {
                format: RawFormat::BotApi,
                bytes,
            },
        )
        .map_err(|_| uncertain())
}
#[async_trait::async_trait]
impl InviteTransport for Client {
    async fn manage_invite(
        &self,
        command: &InviteCommand,
        cancel: &CancellationToken,
    ) -> Result<InviteOutcome, TransportError> {
        let (method, params) = invite_request(self.bot(), command)?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(method, &params)
            .await
            .map_err(|e| e.transport_error())?;
        response(command, bytes, Some(result))
    }
}
