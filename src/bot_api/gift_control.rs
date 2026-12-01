//! HTTP gift mutations with exact account preflight and durable acknowledgements.
use super::{
    Client,
    gift::{business_rights, read_business_connection},
};
use crate::{
    event::RawFormat,
    gift::{Id, control::*},
    model::{BotId, Peer},
    receipt::{Protocol, http_boolean_acknowledged},
    transport::{RawResponse, TransportError},
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub fn authorize(bot: BotId, intent: &Intent, bytes: &[u8]) -> Result<(), TransportError> {
    intent.validate(bot, Protocol::BotApi)?;
    let account = intent.account().ok_or_else(invalid)?;
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(invalid());
    }
    let (enabled, rights) =
        business_rights(bytes, account.connection.as_str(), Some(account.owner))
            .ok_or_else(invalid)?;
    let right = match intent.action {
        Action::Convert { .. } | Action::Delete { .. } => rights.can_convert_gifts_to_stars,
        Action::Upgrade { .. } | Action::Transfer { .. } => rights.can_transfer_and_upgrade_gifts,
        _ => return Err(invalid()),
    };
    if !enabled
        || right != Some(true)
        || intent.stars().is_some_and(|v| v > 0) && rights.can_transfer_stars != Some(true)
    {
        return Err(TransportError::Forbidden(
            "business gift mutation access denied".into(),
        ));
    }
    Ok(())
}
fn owned(g: &ManagedGift) -> Result<Value, TransportError> {
    let Selector::HttpOwned(id) = &g.selector else {
        return Err(invalid());
    };
    Ok(json!({"business_connection_id":g.account.connection.as_str(),"owned_gift_id":id}))
}
pub fn request(bot: BotId, command: &Command) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    Ok(match &command.intent.action {
        Action::Premium {
            recipient,
            months,
            stars,
            message,
        } => {
            let mut value = json!({"user_id":recipient.0,"month_count":months,"star_count":stars});
            if let Some(text) = message {
                value["text"] = json!(text.plain);
                value["text_entities"] = super::render::entities(text)?;
            }
            ("giftPremiumSubscription", value)
        }
        Action::Send {
            gift: Id::Http(id),
            recipient,
            include_upgrade,
            message,
            ..
        } => {
            let mut v = json!({"gift_id":id,"pay_for_upgrade":include_upgrade});
            match recipient {
                Peer::User(id) => v["user_id"] = json!(id),
                Peer::Channel(_) => {
                    v["chat_id"] =
                        json!(super::updates::chat_id(*recipient).map_err(|_| invalid())?)
                }
                _ => return Err(invalid()),
            }
            if let Some(t) = message {
                v["text"] = json!(t.plain);
                v["text_entities"] = super::render::entities(t)?;
            }
            ("sendGift", v)
        }
        Action::Convert { gift } => ("convertGiftToStars", owned(gift)?),
        Action::Delete { gift } => ("deleteBusinessAccountGift", owned(gift)?),
        Action::Upgrade {
            gift,
            keep_original_details,
            stars,
        } => {
            let mut v = owned(gift)?;
            v["keep_original_details"] = json!(keep_original_details);
            v["star_count"] = json!(stars);
            ("upgradeGift", v)
        }
        Action::Transfer {
            gift,
            recipient,
            stars,
        } => {
            let mut v = owned(gift)?;
            v["new_owner_chat_id"] =
                json!(super::updates::chat_id(*recipient).map_err(|_| invalid())?);
            v["star_count"] = json!(stars);
            ("transferGift", v)
        }
        _ => return Err(invalid()),
    })
}
pub fn response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.intent.bot, Protocol::BotApi)?;
    if bytes.len() > MAX_RESPONSE_BYTES || !http_boolean_acknowledged(&bytes) {
        return Err(uncertain());
    }
    Ok(Outcome {
        reconciliation: None,
        command: command.clone(),
        confirmation: Some(RawResponse {
            format: RawFormat::BotApi,
            bytes,
        }),
        verification: None,
    })
}
#[async_trait::async_trait]
impl Transport for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn prepare_gift(
        &self,
        intent: &Intent,
        cancel: &CancellationToken,
    ) -> Result<Command, TransportError> {
        intent.validate(self.bot(), Protocol::BotApi)?;
        intent.validate_at(crate::text::unix_now())?;
        if cancel.is_cancelled() {
            return Err(TransportError::Retryable(
                "gift preparation cancelled".into(),
            ));
        }
        Ok(Command {
            intent: intent.clone(),
            native_form: None,
        })
    }
    async fn submit_gift(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        let (method, params) = request(self.bot(), command)?;
        command.intent.validate_at(crate::text::unix_now())?;
        let client = self.with_cancellation(cancel.clone());
        if let Some(a) = command.intent.account() {
            let bytes = read_business_connection(&client, a.connection.as_str())
                .await
                .map_err(|e| crate::gift::read_error(e.transport_error()))?;
            authorize(self.bot(), &command.intent, &bytes)?;
        }
        let bytes = client
            .request_raw(method, &params, vec![])
            .await
            .map_err(|e| e.transport_error())?;
        response(command, bytes)
    }
}
