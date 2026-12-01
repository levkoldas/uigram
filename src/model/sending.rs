use serde::{Deserialize, Serialize};

use super::{Peer, Scope, Target, ValidationError};

/// Options carried by native `messages.sendMessage` and `messages.sendMedia`.
/// These describe the original send, not later edits. Changing them requires a
/// replacement message; unchanged screens do not repeat their side effects.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct NativeSendOptions {
    pub background: bool,
    pub clear_draft: bool,
    pub update_stickersets_order: bool,
    /// User/channel identity permitted by Telegram for this channel or supergroup.
    /// The native adapter resolves its access information before cleanup/upload.
    pub send_as: Option<Peer>,
    /// Maximum Stars explicitly authorized for this message. Positive when set;
    /// never increased automatically. Distinct from the paid broadcast allowance.
    pub allow_paid_stars: Option<i64>,
}

impl NativeSendOptions {
    pub fn is_empty(&self) -> bool {
        self == &Self::default()
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        if let Some(peer) = self.send_as {
            if peer.bare_id() <= 0 {
                return Err(ValidationError::InvalidId);
            }
            if matches!(peer, Peer::Group(_)) {
                return Err(ValidationError::SendOptions(
                    "send-as identities must be users or channels, including supergroups",
                ));
            }
        }
        if self.allow_paid_stars.is_some_and(|amount| amount <= 0) {
            return Err(ValidationError::SendOptions(
                "paid-message allowance must be positive when specified",
            ));
        }
        Ok(())
    }

    pub(crate) fn validate_context(&self, scope: &Scope) -> Result<(), ValidationError> {
        if !self.is_empty() && !matches!(scope.target, Target::Chat { .. }) {
            return Err(ValidationError::SendOptions(
                "native sending options require an ordinary chat destination",
            ));
        }
        if self.send_as.is_some()
            && !matches!(
                scope.target,
                Target::Chat {
                    peer: Peer::Channel(_),
                    business_connection: None,
                    ..
                }
            )
        {
            return Err(ValidationError::SendOptions(
                "send-as requires a channel or supergroup without a business connection",
            ));
        }
        Ok(())
    }
}
