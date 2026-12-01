//! Ordered, durable batches of ordinary join decisions. See the administration
//! guide for request identity limitations and explicit uncertainty resolution.
use super::{JoinDecision, JoinRequestTarget};
use crate::{
    model::{BotId, Peer},
    operation,
    receipt::Protocol,
    store::OperationId,
    transport::TransportError,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

mod journal;
pub use journal::{Config, Error, Journal, Progress};
pub type Snapshot = operation::Snapshot<Command>;
pub const MAX_DECISIONS: usize = 1024;
pub const MAX_REJECTION_BYTES: usize = 1024;

fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Decision {
    pub target: JoinRequestTarget,
    pub decision: JoinDecision,
}

/// Frozen authorization, in caller-specified order. A new ID is new authorization,
/// even when its targets overlap another batch. No cross-batch deduplication.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Batch {
    pub id: OperationId,
    pub bot: BotId,
    pub protocol: Protocol,
    pub decisions: Vec<Decision>,
}
impl Batch {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.id.0.is_nil() || bot.0 <= 0 || self.bot != bot || self.protocol != protocol {
            return Err(invalid("invalid join batch identity"));
        }
        if self.decisions.is_empty() || self.decisions.len() > MAX_DECISIONS {
            return Err(invalid("invalid join batch length"));
        }
        let mut seen = BTreeSet::new();
        for item in &self.decisions {
            item.target.validate(bot, protocol)?;
            if !seen.insert((item.target.chat, item.target.user)) {
                return Err(invalid("duplicate join batch target"));
            }
        }
        Ok(())
    }
    /// Stable child intent for inspection and resolution, never a fresh UUID.
    pub fn command(&self, index: usize) -> Option<Command> {
        if index >= MAX_DECISIONS {
            return None;
        }
        Some(Command {
            batch_id: self.id,
            index: index as u32,
            item: self.decisions.get(index)?.clone(),
        })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub batch_id: OperationId,
    pub index: u32,
    pub item: Decision,
}
impl Command {
    pub fn id(&self) -> OperationId {
        Self::id_for(self.batch_id, self.index)
    }

    fn id_for(batch: OperationId, index: u32) -> OperationId {
        let mut hash = Sha256::new();
        hash.update(b"uigram.join-batch.item\0");
        hash.update(batch.0.as_bytes());
        hash.update(index.to_be_bytes());
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&hash.finalize()[..16]);
        // RFC UUID variant, application-defined version 8.
        bytes[6] = (bytes[6] & 0x0f) | 0x80;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        OperationId(uuid::Uuid::from_bytes(bytes))
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.batch_id.0.is_nil() || self.index >= MAX_DECISIONS as u32 {
            return Err(invalid("invalid join batch item identity"));
        }
        self.item.target.validate(bot, protocol)
    }
    /// Convert a single-attempt adapter result. Only affirmative acknowledgements
    /// and definite rejections are terminal; transient/ambiguous errors stay errors.
    /// Custom transports must honor the same no-hidden-retry contract as adapters.
    pub fn outcome(&self, result: Result<(), TransportError>) -> Result<Outcome, TransportError> {
        self.validate(self.item.target.bot, self.item.target.protocol)?;
        let result = match result {
            Ok(()) => DecisionResult::Acknowledged,
            Err(error) => {
                let (kind, mut detail) = match error {
                    TransportError::Invalid(detail) => (RejectionKind::Invalid, detail),
                    TransportError::Forbidden(detail) => (RejectionKind::Forbidden, detail),
                    TransportError::Unsupported(detail) => (RejectionKind::Unsupported, detail),
                    TransportError::NotFound => (RejectionKind::NotFound, String::new()),
                    TransportError::ChatMigrated { to } => {
                        (RejectionKind::ChatMigrated { to }, String::new())
                    }
                    TransportError::NotModified | TransportError::PaymentFormExpired => {
                        return Err(TransportError::Uncertain(
                            "unexpected join decision acknowledgement".into(),
                        ));
                    }
                    error => return Err(error),
                };
                let detail_truncated = detail.len() > MAX_REJECTION_BYTES;
                if detail_truncated {
                    let mut end = MAX_REJECTION_BYTES;
                    while !detail.is_char_boundary(end) {
                        end -= 1;
                    }
                    detail.truncate(end);
                }
                DecisionResult::Rejected(Rejection {
                    kind,
                    detail,
                    detail_truncated,
                })
            }
        };
        let outcome = Outcome {
            command: self.clone(),
            result,
        };
        outcome.validate()?;
        Ok(outcome)
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "join-decision:";
    const VIEWPORT: &'static str = "join-decision";
    const RECEIPT_OVERHEAD: usize = MAX_REJECTION_BYTES * 6 + 2048;
    fn id(&self) -> OperationId {
        self.id()
    }
    fn bot(&self) -> BotId {
        self.item.target.bot
    }
    fn protocol(&self) -> Protocol {
        self.item.target.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, _: u64) -> Result<(), TransportError> {
        self.validate(self.bot(), self.protocol())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum RejectionKind {
    Invalid,
    Forbidden,
    Unsupported,
    NotFound,
    /// Retained as evidence; the batch never follows a migration automatically.
    ChatMigrated {
        to: Peer,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rejection {
    pub kind: RejectionKind,
    pub detail: String,
    pub detail_truncated: bool,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum DecisionResult {
    /// RPC acknowledgement of this decision, not a current membership snapshot.
    Acknowledged,
    /// Definite non-application, including local resolution/validation rejection.
    Rejected(Rejection),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub command: Command,
    pub result: DecisionResult,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        let invalid = || TransportError::Uncertain("invalid join decision outcome".into());
        self.command
            .validate(
                self.command.item.target.bot,
                self.command.item.target.protocol,
            )
            .map_err(|_| invalid())?;
        if let DecisionResult::Rejected(rejection) = &self.result {
            if rejection.detail.len() > MAX_REJECTION_BYTES {
                return Err(invalid());
            }
            if let RejectionKind::ChatMigrated { to } = rejection.kind
                && (self.command.item.target.protocol != Protocol::BotApi
                    || !matches!(to, Peer::Channel(_))
                    || to.bot_api_id().is_none())
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
}
impl operation::Outcome for Outcome {
    type Command = Command;
    fn command(&self) -> &Command {
        &self.command
    }
    fn validate(&self) -> Result<(), TransportError> {
        self.validate()
    }
    fn complete(&self) -> bool {
        true
    }
    fn has_deliveries(&self) -> bool {
        matches!(self.result, DecisionResult::Acknowledged)
    }
    fn preserves(&self, previous: &Self) -> bool {
        self == previous
    }
}
crate::stars::redacted!(
    Batch,
    Decision,
    Command,
    RejectionKind,
    Rejection,
    DecisionResult,
    Outcome
);
