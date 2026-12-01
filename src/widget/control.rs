//! Durable widget query answers and state edits, with exact omitted/clear intent.
//!
//! Keep the same operation ID and command across retries. Authorization belongs
//! in the application's event pipeline, before constructing the answer.
use super::Id;
use crate::{
    event::{Envelope, Event, QueryId, RawFormat},
    model::{BotId, MessageId, Peer},
    operation,
    receipt::Protocol,
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use std::time::Duration;

pub const MAX_DATA_BYTES: usize = 1024;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub const ANSWER_WINDOW_MS: u64 = 15_000;
pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;

pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("widget operation lacks a valid acknowledgement".into())
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum MessageTarget {
    Chat {
        peer: Peer,
        message: MessageId,
    },
    /// Protocol-qualified inline identifier, never interchangeable with a chat ID.
    Inline {
        id: String,
    },
}
impl std::fmt::Debug for MessageTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Chat { peer, message } => f
                .debug_struct("Chat")
                .field("peer", peer)
                .field("message", message)
                .finish(),
            Self::Inline { .. } => f.write_str("Inline(..)"),
        }
    }
}
impl MessageTarget {
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        match self {
            Self::Chat { peer, message } if peer.bare_id() > 0 && message.0 > 0 => {
                if protocol == Protocol::BotApi && peer.bot_api_id().is_none() {
                    return Err(invalid("invalid HTTP widget chat identity"));
                }
                Ok(())
            }
            Self::Inline { id } => {
                if protocol.inline_id_payload(id).is_some() {
                    Ok(())
                } else {
                    Err(invalid(
                        "widget edit requires an inline ID from the same protocol",
                    ))
                }
            }
            _ => Err(invalid("invalid widget message identity")),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Action {
    /// Only answers the requesting widget. It does not mutate public/chat data.
    Answer {
        query: QueryId,
        received_at_ms: u64,
        data: Option<String>,
    },
    /// None keeps a field; Some("") clears it. At least one field is required.
    EditMessage {
        message: MessageTarget,
        public_data: Option<String>,
        chat_data: Option<String>,
    },
    /// Changes every copy of this bot-owned shared widget. Omitted cache_time
    /// preserves the server value; an explicit value must be 5..=3600 seconds.
    EditShared {
        widget: Id,
        public_data: String,
        cache_time: Option<u32>,
    },
}
impl std::fmt::Debug for Action {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Answer { .. } => "Action::Answer(..)",
            Self::EditMessage { .. } => "Action::EditMessage(..)",
            Self::EditShared { .. } => "Action::EditShared(..)",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: OperationId,
    pub bot: BotId,
    pub protocol: Protocol,
    pub action: Action,
}
impl Command {
    /// Capture the original receipt time once; replay never starts a new window.
    /// This validates event identity and routing, not application authorization.
    pub fn answer(
        id: OperationId,
        envelope: &Envelope,
        data: Option<String>,
    ) -> Result<Self, TransportError> {
        envelope
            .validate_scope()
            .map_err(|_| invalid("invalid widget query envelope"))?;
        let Event::WidgetQuery { query } = &envelope.event else {
            return Err(invalid("widget answer requires a widget query"));
        };
        let command = Self {
            id,
            bot: envelope.scope.bot,
            protocol: query.protocol(),
            action: Action::Answer {
                query: query.id.clone(),
                received_at_ms: envelope.received_at_ms,
                data,
            },
        };
        command.validate(command.bot, command.protocol)?;
        Ok(command)
    }

    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.id.0.is_nil() || self.bot.0 <= 0 || self.bot != bot || self.protocol != protocol {
            return Err(invalid("widget command identity or protocol mismatch"));
        }
        let data = |value: &str| {
            if value.len() <= MAX_DATA_BYTES {
                Ok(())
            } else {
                Err(invalid("widget data exceeds 1024 UTF-8 bytes"))
            }
        };
        let state_data = |value: &str| {
            data(value)?;
            if value.contains('\0') {
                Err(invalid("widget state cannot contain NUL"))
            } else {
                Ok(())
            }
        };
        match &self.action {
            Action::Answer {
                query,
                received_at_ms,
                data: value,
            } => {
                match (protocol, query) {
                    (Protocol::Native, QueryId::Mtproto(id)) if *id != 0 => {}
                    (Protocol::BotApi, QueryId::BotApi(id)) if QueryId::valid_http(id) => {}
                    _ => {
                        return Err(invalid(
                            "widget answer requires a query ID from the same protocol",
                        ));
                    }
                }
                received_at_ms
                    .checked_add(ANSWER_WINDOW_MS)
                    .ok_or_else(|| invalid("widget query deadline overflow"))?;
                if let Some(value) = value {
                    data(value)?;
                }
            }
            Action::EditMessage {
                message,
                public_data,
                chat_data,
            } => {
                message.validate(protocol)?;
                if public_data.is_none() && chat_data.is_none() {
                    return Err(invalid("widget edit has no data patch"));
                }
                for value in [public_data, chat_data].into_iter().flatten() {
                    state_data(value)?;
                }
            }
            Action::EditShared {
                widget,
                public_data,
                cache_time,
            } => {
                widget
                    .validate()
                    .map_err(|_| invalid("invalid shared-widget ID"))?;
                if widget.protocol() != protocol
                    || cache_time.is_some_and(|v| !(5..=3600).contains(&v))
                {
                    return Err(invalid("invalid shared-widget protocol or cache time"));
                }
                state_data(public_data)?;
            }
        }
        Ok(())
    }

    /// Local upper bound only: the server's 15-second window may have begun
    /// before receipt. Millisecond validation also runs after transport admission.
    pub fn remaining_at_ms(&self, now: u64) -> Result<Option<Duration>, TransportError> {
        self.validate(self.bot, self.protocol)?;
        self.answer_remaining_at_ms(now)
    }

    fn answer_remaining_at_ms(&self, now: u64) -> Result<Option<Duration>, TransportError> {
        let Action::Answer { received_at_ms, .. } = self.action else {
            return Ok(None);
        };
        if now < received_at_ms {
            return Err(invalid("widget query receipt is in the future"));
        }
        let end = received_at_ms + ANSWER_WINDOW_MS;
        if now >= end {
            return Err(invalid("widget query answer deadline elapsed"));
        }
        Ok(Some(Duration::from_millis(end - now)))
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "widget-control:";
    const VIEWPORT: &'static str = "widget-control";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + 32768;
    const RECHECK_DEADLINE_AFTER_CLAIM: bool = true;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        self.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.validate(self.bot, self.protocol)?;
        if let Action::Answer { received_at_ms, .. } = self.action
            && u128::from(now) * 1000 >= u128::from(received_at_ms) + u128::from(ANSWER_WINDOW_MS)
        {
            return Err(invalid("widget query answer deadline elapsed"));
        }
        Ok(())
    }

    fn validate_at_ms(&self, now: u64) -> Result<(), TransportError> {
        self.remaining_at_ms(now).map(|_| ())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Confirmation {
    /// Successful RPC acknowledgement; not a read of currently visible state.
    Acknowledged { raw: RawResponse },
    /// Explicit MESSAGE_NOT_MODIFIED rejection for a state edit only.
    AlreadyCurrent,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub command: Command,
    pub confirmation: Confirmation,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.bot, self.command.protocol)
            .map_err(|_| uncertain())?;
        let Confirmation::Acknowledged { raw } = &self.confirmation else {
            return if matches!(self.command.action, Action::Answer { .. }) {
                Err(uncertain())
            } else {
                Ok(())
            };
        };
        if raw.bytes.is_empty() || raw.bytes.len() > MAX_RESPONSE_BYTES {
            return Err(uncertain());
        }
        match (&raw.format, self.command.protocol) {
            (RawFormat::BotApi, Protocol::BotApi) => {
                if !crate::receipt::http_boolean_acknowledged(&raw.bytes) {
                    return Err(uncertain());
                }
            }
            (RawFormat::Mtproto { layer: 233.. }, Protocol::Native) => {
                if matches!(
                    self.command.action,
                    Action::EditMessage {
                        message: MessageTarget::Chat { .. },
                        ..
                    }
                ) {
                    if crate::receipt::native_portable_updates(&raw.bytes) {
                        return Ok(());
                    }
                    #[cfg(feature = "telegram")]
                    if let RawFormat::Mtproto { layer } = raw.format
                        && layer == crate::telegram::LAYER as u32
                    {
                        return crate::telegram::widget::validate_updates(
                            &self.command,
                            &raw.bytes,
                        );
                    }
                    return Err(uncertain());
                } else if raw.bytes.as_ref() != 0x9972_75b5u32.to_le_bytes() {
                    return Err(uncertain());
                }
            }
            _ => return Err(uncertain()),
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
        true
    }
    fn preserves(&self, previous: &Self) -> bool {
        self == previous
    }
}

#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn unchanged(command: &Command) -> Result<Outcome, TransportError> {
    let outcome = Outcome {
        command: command.clone(),
        confirmation: Confirmation::AlreadyCurrent,
    };
    outcome.validate()?;
    Ok(outcome)
}

/// Runs a validated command; cancellation reaches the adapter's existing
/// pre/post-dispatch classifier. Timeout after submission never permits a retry.
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) async fn run<F, Fut>(
    command: &Command,
    clock: &crate::time::Clock,
    cancel: &tokio_util::sync::CancellationToken,
    work: F,
) -> Result<Outcome, TransportError>
where
    F: FnOnce(tokio_util::sync::CancellationToken, Option<tokio::time::Instant>) -> Fut,
    Fut: std::future::Future<Output = Result<Outcome, TransportError>>,
{
    let deadline = if matches!(command.action, Action::Answer { .. }) {
        // Anchor before sampling so processing between the clock reads and
        // creating the timer cannot extend the original eligibility window.
        let started = tokio::time::Instant::now();
        let now = clock.now().max(crate::time::Clock::new().now());
        command
            .answer_remaining_at_ms(now)?
            .map(|delay| started + delay)
    } else {
        None
    };
    let token = cancel.child_token();
    let _guard = token.drop_guard_ref();
    let future = work(token.clone(), deadline);
    tokio::pin!(future);
    let result = match deadline {
        None => future.await,
        Some(deadline) => tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => {
                token.cancel();
                future.await
            },
            result = &mut future => result,
        },
    };
    if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
        && matches!(result, Err(TransportError::Retryable(_)))
    {
        Err(invalid(
            "widget query answer deadline elapsed before dispatch",
        ))
    } else {
        result
    }
}

#[cfg(feature = "telegram")]
pub(crate) fn before_dispatch(
    command: &Command,
    clock: &crate::time::Clock,
    deadline: Option<tokio::time::Instant>,
) -> Result<(), TransportError> {
    if let Some(deadline) = deadline {
        command.answer_remaining_at_ms(clock.now().max(crate::time::Clock::new().now()))?;
        if tokio::time::Instant::now() >= deadline {
            return Err(invalid(
                "widget query answer deadline elapsed before dispatch",
            ));
        }
    }
    Ok(())
}
