//! Replies and exact, UTF-16-positioned quotes. Protocol-specific poll option IDs
//! remain distinct; neither adapter guesses an encoding for the other's IDs.
use crate::{
    model::{MessageId, Peer, Scope, Target, ValidationError},
    text::Text,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

mod received;
pub use received::*;
mod rich_quote;
pub use rich_quote::{RichQuote, RichQuoteSource};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplyMessage {
    Message(MessageId),
    Ephemeral(MessageId),
    /// Native story identity, including its original owner; never a message ID.
    Story(crate::story::Reference),
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PollOption {
    Native(Bytes),
    BotApi(String),
}
impl std::fmt::Debug for PollOption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Native(_) => "Native([redacted])",
            Self::BotApi(_) => "BotApi([redacted])",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Quote {
    pub text: Text,
    pub position: Option<u32>,
}
impl Quote {
    /// Extract an exact UTF-16 range of at most 1024 Unicode scalar values.
    /// Clip quote styles and keep date-time and custom emoji entities whole.
    pub fn from_source(source: &Text, start: u32, length: u32) -> Result<Self, ValidationError> {
        let end = start
            .checked_add(length)
            .filter(|end| *end <= i32::MAX as u32)
            .ok_or(ValidationError::EntityBounds)?;
        Ok(Self {
            text: source.quote(start..end)?,
            position: Some(start),
        })
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.position.is_some_and(|n| n > i32::MAX as u32) {
            return Err(ValidationError::EntityBounds);
        }
        self.text.validate_quote()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reply {
    pub message: ReplyMessage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat: Option<Peer>,
    /// None leaves the protocol's default intact. Explicit true/false is an HTTP
    /// option; native TL has no equivalent atomic switch and rejects it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_missing: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote: Option<Quote>,
    /// Rich fragments keep their original nesting and are exclusive with `quote`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rich_quote: Option<RichQuote>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checklist_task: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_option: Option<PollOption>,
}
impl Reply {
    pub fn message(id: MessageId) -> Self {
        Self::new(ReplyMessage::Message(id))
    }
    pub fn story(story: crate::story::Reference) -> Self {
        Self::new(ReplyMessage::Story(story))
    }
    fn new(message: ReplyMessage) -> Self {
        Self {
            message,
            chat: None,
            allow_missing: None,
            quote: None,
            rich_quote: None,
            checklist_task: None,
            poll_option: None,
        }
    }
    pub(crate) fn validate_native_flags(&self) -> Result<(), crate::transport::TransportError> {
        use crate::transport::TransportError;

        if self.allow_missing.is_some() {
            return Err(TransportError::Unsupported(
                "native replies have no atomic allow-missing switch".into(),
            ));
        }
        if matches!(self.poll_option, Some(PollOption::BotApi(_))) {
            return Err(TransportError::Unsupported(
                "HTTP poll option IDs cannot be used in native replies".into(),
            ));
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        let id = match self.message {
            ReplyMessage::Message(id) | ReplyMessage::Ephemeral(id) => id.0,
            ReplyMessage::Story(story) => {
                story.validate().map_err(|_| ValidationError::InvalidId)?;
                if self.chat.is_some()
                    || self.allow_missing.is_some()
                    || self.quote.is_some()
                    || self.rich_quote.is_some()
                    || self.checklist_task.is_some()
                    || self.poll_option.is_some()
                {
                    return Err(ValidationError::Reply(
                        "story replies cannot carry message reply options",
                    ));
                }
                story.id
            }
        };
        if id <= 0
            || self.chat.is_some_and(|p| p.bare_id() <= 0)
            || self.checklist_task.is_some_and(|n| n <= 0)
        {
            return Err(ValidationError::InvalidId);
        }
        if self.checklist_task.is_some() && self.poll_option.is_some() {
            return Err(ValidationError::Reply(
                "a reply cannot select both a checklist task and a poll option",
            ));
        }
        if let Some(option) = &self.poll_option {
            let invalid = match option {
                PollOption::Native(value) => value.is_empty() || value.len() > 4096,
                PollOption::BotApi(value) => {
                    value.is_empty() || value.len() > 4096 || value.chars().any(char::is_control)
                }
            };
            if invalid {
                return Err(ValidationError::Reply("invalid poll option identity"));
            }
        }
        if self.quote.is_some() && self.rich_quote.is_some() {
            return Err(ValidationError::Reply(
                "choose either a plain or a rich quote",
            ));
        }
        if let Some(quote) = &self.quote {
            quote.validate()?;
        }
        if let Some(quote) = &self.rich_quote {
            quote.validate()?;
        }
        Ok(())
    }
    /// Check rolling date limits at dispatch, independently of durable decoding.
    pub fn validate_dates_at(&self, now: u64) -> Result<(), ValidationError> {
        if let Some(quote) = &self.quote {
            quote.text.validate_dates_at(now)?;
        }
        if let Some(quote) = &self.rich_quote {
            quote.validate_dates_at(now)?;
        }
        Ok(())
    }
    pub fn validate_context(&self, scope: &Scope, ephemeral: bool) -> Result<(), ValidationError> {
        self.validate()?;
        self.check_context(scope, ephemeral)
    }

    /// Check destination rules after the reply has been structurally validated.
    pub(crate) fn check_context(
        &self,
        scope: &Scope,
        ephemeral: bool,
    ) -> Result<(), ValidationError> {
        let Target::Chat {
            peer,
            business_connection,
            direct_topic,
            thread,
            native_topic,
        } = &scope.target
        else {
            return Err(ValidationError::Reply(
                "inline messages cannot set a reply target",
            ));
        };
        if let ReplyMessage::Story(story) = self.message {
            if story.owner != *peer
                || business_connection.is_some()
                || thread.is_some()
                || direct_topic.is_some()
                || native_topic.is_some()
                || ephemeral
            {
                return Err(ValidationError::Reply(
                    "story replies require the story owner's chat without business, topic or ephemeral context",
                ));
            }
            return Ok(());
        }
        let foreign = self.chat.is_some_and(|chat| chat != *peer);
        if foreign && (business_connection.is_some() || direct_topic.is_some() || ephemeral) {
            return Err(ValidationError::Reply(
                "cross-chat replies are unavailable in this context",
            ));
        }
        if matches!(self.message, ReplyMessage::Ephemeral(_)) && !ephemeral {
            return Err(ValidationError::Reply(
                "a reply to an ephemeral message must be ephemeral",
            ));
        }
        if ephemeral
            && (self.quote.is_some()
                || self.rich_quote.is_some()
                || self.allow_missing == Some(true)
                || self.chat.is_some())
        {
            return Err(ValidationError::Reply(
                "ephemeral replies cannot use quotes, cross-chat targets or allow_missing",
            ));
        }
        if foreign && self.allow_missing == Some(true) {
            return Err(ValidationError::Reply(
                "cross-chat replies cannot allow a missing original",
            ));
        }
        if business_connection.is_some() && self.allow_missing == Some(false) {
            return Err(ValidationError::Reply(
                "business replies always allow a missing original",
            ));
        }
        Ok(())
    }
}
