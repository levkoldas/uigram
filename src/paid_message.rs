//! Paid-message prices, refunds and fee-waiver observations, separate from purchase receipts.
use crate::{
    event::RawFormat,
    model::BotId,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};

pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    /// Native observations preserve the broadcast flag. HTTP chat-price notices
    /// do not expose it; absence must not be interpreted as false.
    Price {
        stars: u64,
        broadcast_messages_allowed: Option<bool>,
    },
    /// HTTP channel direct-message settings. An absent price has server default
    /// zero, while its absence is retained as evidence of the original response.
    DirectPrice { enabled: bool, stars: Option<u64> },
    /// Native refund notice; no invoice, charge or purchase identity is supplied.
    Refunded { messages: u32, stars: u64 },
    /// The sender used the other user's fee-waiver link. No token is exposed.
    Waived,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Change {
    pub bot: BotId,
    pub protocol: Protocol,
    pub kind: Kind,
    /// Complete native MessageAction or HTTP service object, including unknown
    /// fields. The envelope separately retains the complete update and context.
    pub raw: RawResponse,
}
impl Change {
    pub fn validate(&self, bot: BotId) -> Result<(), TransportError> {
        let valid = match &self.kind {
            Kind::Price {
                stars,
                broadcast_messages_allowed,
            } => {
                *stars <= i64::MAX as u64
                    && broadcast_messages_allowed.is_some() == (self.protocol == Protocol::Native)
            }
            Kind::DirectPrice { stars, .. } => {
                self.protocol == Protocol::BotApi && stars.is_none_or(|n| n <= i64::MAX as u64)
            }
            Kind::Refunded { messages, stars } => {
                self.protocol == Protocol::Native
                    && *messages <= i32::MAX as u32
                    && *stars <= i64::MAX as u64
            }
            Kind::Waived => true,
        };
        if bot.0 <= 0
            || self.bot != bot
            || !valid
            || self.raw.bytes.is_empty()
            || self.raw.bytes.len() > MAX_RESPONSE_BYTES
            || !matches!(
                (&self.raw.format, self.protocol),
                (RawFormat::BotApi, Protocol::BotApi)
                    | (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
            )
        {
            return Err(TransportError::Invalid(
                "invalid paid-message observation".into(),
            ));
        }
        Ok(())
    }
}
crate::stars::redacted!(Change);
