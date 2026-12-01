//! HTTP business controls with exact account preflight and bounded acknowledgements.
use super::{ApiError, Client};
use crate::{
    business::{
        Account,
        control::{
            self, Action, Activity, ActivityKind, ActivityTransport, Command, Outcome, Right,
        },
    },
    event::RawFormat,
    model::BotId,
    operation::Transport,
    receipt::{HttpObject, Protocol, http_some, http_success},
    transport::{RawResponse, TransportError},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::borrow::Cow;
use tokio_util::sync::CancellationToken;

pub fn authorize(account: &Account, right: Right, bytes: &[u8]) -> Result<(), TransportError> {
    control::validate_account(account, Protocol::BotApi)?;
    authorize_response(account, right, bytes)
}

fn authorize_response(account: &Account, right: Right, bytes: &[u8]) -> Result<(), TransportError> {
    if bytes.len() > control::MAX_RESPONSE_BYTES {
        return Err(control::invalid("business connection response too large"));
    }
    #[derive(Deserialize)]
    struct Connection<'a> {
        #[serde(borrow)]
        id: Cow<'a, str>,
        user: HttpObject<User>,
        user_chat_id: i64,
        date: u64,
        is_enabled: bool,
        #[serde(default, deserialize_with = "http_some")]
        rights: Option<HttpObject<Rights>>,
    }
    #[derive(Deserialize)]
    struct User {
        id: i64,
        is_bot: bool,
    }
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Rights {
        can_edit_name: bool,
        can_edit_bio: bool,
        can_edit_username: bool,
        can_change_gift_settings: bool,
        can_edit_profile_photo: bool,
        can_read_messages: bool,
    }
    fn malformed() -> TransportError {
        control::invalid("invalid business connection response")
    }
    let HttpObject(connection): HttpObject<Connection<'_>> =
        http_success(bytes).ok_or_else(malformed)?;
    if connection.user.0.is_bot || connection.user_chat_id <= 0 || connection.date == 0 {
        return Err(malformed());
    }
    if connection.id != account.connection.as_str() || connection.user.0.id != account.owner.0 {
        return Err(control::invalid(
            "business connection belongs to another account",
        ));
    }
    let rights: Rights = connection
        .rights
        .map_or_else(Rights::default, |HttpObject(rights)| rights);
    let allowed = match right {
        Right::Name => rights.can_edit_name,
        Right::Bio => rights.can_edit_bio,
        Right::Username => rights.can_edit_username,
        Right::GiftSettings => rights.can_change_gift_settings,
        Right::ProfilePhoto => rights.can_edit_profile_photo,
        Right::Read => rights.can_read_messages,
        Right::Server => true,
    };
    if !connection.is_enabled || !allowed {
        return Err(TransportError::Forbidden(
            "business control access denied".into(),
        ));
    }
    Ok(())
}

pub(super) fn dispatch_error(error: ApiError) -> TransportError {
    if matches!(error, ApiError::Rejected { code: 408, .. }) {
        // Request Timeout is not a Telegram business rejection: an intermediary
        // may have stopped waiting after forwarding the request.
        return TransportError::Uncertain(
            "Bot API business request timed out after dispatch".into(),
        );
    }
    error.transport_error()
}

pub(crate) async fn check(
    client: &Client,
    account: &Account,
    right: Right,
) -> Result<(), TransportError> {
    control::validate_account(account, Protocol::BotApi)?;
    let raw = super::gift::read_business_connection(client, account.connection.as_str())
        .await
        .map_err(|error| control::read_error(dispatch_error(error)))?;
    authorize_response(account, right, &raw)
}
pub fn command_request(
    bot: BotId,
    command: &Command,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let mut params = json!({"business_connection_id":command.account.connection.as_str()});
    let method = match &command.action {
        Action::Name { first, last } => {
            params["first_name"] = json!(first);
            params["last_name"] = json!(last);
            "setBusinessAccountName"
        }
        Action::Bio { text } => {
            params["bio"] = json!(text);
            "setBusinessAccountBio"
        }
        Action::Username { username } => {
            params["username"] = json!(username);
            "setBusinessAccountUsername"
        }
        Action::GiftSettings(g) => {
            params["show_gift_button"] = json!(g.show_button);
            params["accepted_gift_types"] = json!({"unlimited_gifts":g.unlimited,"limited_gifts":g.limited,
                "unique_gifts":g.unique,"premium_subscription":g.premium_subscription,"gifts_from_channels":g.from_channels});
            "setBusinessAccountGiftSettings"
        }
        Action::Read { recipient, through } => {
            params["chat_id"] = json!(recipient.0);
            params["message_id"] = json!(through.0);
            "readBusinessMessage"
        }
        Action::SetPinned {
            recipient,
            message,
            pinned,
        } => {
            params["chat_id"] = json!(recipient.0);
            params["message_id"] = json!(message.0);
            if *pinned {
                "pinChatMessage"
            } else {
                "unpinChatMessage"
            }
        }
    };
    Ok((method, params))
}
pub fn command_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::BotApi)?;
    let outcome = Outcome {
        command: command.clone(),
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    };
    outcome.validate()?;
    Ok(outcome)
}
pub fn activity_request(bot: BotId, request: &Activity) -> Result<Value, TransportError> {
    request.validate(bot, Protocol::BotApi)?;
    let action = match request.kind {
        ActivityKind::Typing => "typing",
        ActivityKind::UploadPhoto => "upload_photo",
        ActivityKind::RecordVideo => "record_video",
        ActivityKind::UploadVideo => "upload_video",
        ActivityKind::RecordVoice => "record_voice",
        ActivityKind::UploadVoice => "upload_voice",
        ActivityKind::UploadDocument => "upload_document",
        ActivityKind::ChooseSticker => "choose_sticker",
        ActivityKind::FindLocation => "find_location",
        ActivityKind::RecordVideoNote => "record_video_note",
        ActivityKind::UploadVideoNote => "upload_video_note",
        ActivityKind::Cancel | ActivityKind::ChooseContact => {
            return Err(TransportError::Unsupported("HTTP activity".into()));
        }
    };
    Ok(
        json!({"business_connection_id":request.account.connection.as_str(),"chat_id":request.recipient.0,"action":action}),
    )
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
        let client = self.with_cancellation(cancel.clone());
        check(&client, &command.account, command.action.right()).await?;
        if cancel.is_cancelled() {
            return Err(TransportError::Retryable(
                "business control cancelled before dispatch".into(),
            ));
        }
        let bytes = client
            .request_raw(method, &params, vec![])
            .await
            .map_err(dispatch_error)?;
        command_response(command, bytes)
    }
}
#[async_trait::async_trait]
impl ActivityTransport for Client {
    async fn activity(
        &self,
        request: &Activity,
        cancel: &CancellationToken,
    ) -> Result<RawResponse, TransportError> {
        let params = activity_request(self.bot(), request)?;
        let client = self.with_cancellation(cancel.clone());
        check(&client, &request.account, Right::Server).await?;
        if cancel.is_cancelled() {
            return Err(TransportError::Retryable(
                "business activity cancelled before dispatch".into(),
            ));
        }
        let bytes = client
            .request_raw("sendChatAction", &params, vec![])
            .await
            .map_err(dispatch_error)?;
        let raw = RawResponse {
            format: RawFormat::BotApi,
            bytes,
        };
        control::validate_raw(Protocol::BotApi, &raw)?;
        Ok(raw)
    }
}
