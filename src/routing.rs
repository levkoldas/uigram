//! Resolve application commands and button input from normalized events.

use crate::{
    command_menu::MAX_NAME_BYTES,
    event::Event,
    model::MAX_BOT_ALIAS_BYTES,
    text::{EntityKind, MAX_ENTITIES, ReceivedEntities},
};
use std::collections::BTreeMap;
use thiserror::Error;

const MAX_TOKEN_BYTES: usize = MAX_NAME_BYTES + 1 + MAX_BOT_ALIAS_BYTES;

#[cfg(feature = "security")]
pub mod callbacks;
#[cfg(feature = "security")]
pub use callbacks::{CallbackMatch, CallbackRouteError, CallbackTransitionError, Callbacks};

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RouteError {
    #[error("command must have 1..=32 lowercase letters, digits or underscores")]
    Invalid,
    #[error("command already registered: {0}")]
    Conflict(String),
}

pub struct Commands<T> {
    routes: BTreeMap<String, T>,
}
impl<T> Default for Commands<T> {
    fn default() -> Self {
        Self {
            routes: BTreeMap::new(),
        }
    }
}

pub struct CommandMatch<'a, T> {
    pub target: &'a T,
    pub arguments: &'a str,
}

impl<T> Commands<T> {
    pub fn register(&mut self, command: &str, target: T) -> Result<(), RouteError> {
        if !crate::command_menu::valid_name(command) {
            return Err(RouteError::Invalid);
        }
        if self.routes.contains_key(command) {
            return Err(RouteError::Conflict(command.into()));
        }
        self.routes.insert(command.into(), target);
        Ok(())
    }
    /// Parse explicit plain input, without Telegram entity evidence. For received
    /// events prefer `resolve_event`. Ignores commands addressed to another bot;
    /// `bot_username` omits `@`. Authorization remains the caller's responsibility.
    pub fn resolve_plain<'a>(
        &'a self,
        text: &'a str,
        bot_username: &str,
    ) -> Option<CommandMatch<'a, T>> {
        let (head, rest) = split_token(text)?;
        Some(CommandMatch {
            target: self.match_route(head, bot_username)?,
            arguments: rest.trim_start(),
        })
    }

    fn match_route(&self, head: &str, bot_username: &str) -> Option<&T> {
        let name = match head.split_once('@') {
            Some((name, username))
                if !username.is_empty()
                    && username.len() <= MAX_BOT_ALIAS_BYTES
                    && username
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'_')
                    && username.eq_ignore_ascii_case(bot_username) =>
            {
                name
            }
            Some(_) => return None,
            None => head,
        };
        self.routes.get(name)
    }

    /// Resolve one complete leading Telegram bot-command entity. Quotes and code
    /// overlapping the command, or a second overlapping command, prevent a match.
    /// Formatting in arguments is preserved in the event.
    pub fn resolve_entities<'a>(
        &'a self,
        text: &'a str,
        entities: &ReceivedEntities,
        bot_username: &str,
    ) -> Option<CommandMatch<'a, T>> {
        let (head, rest) = split_token(text)?;
        let target = self.match_route(head, bot_username)?;
        if entities.known.len().saturating_add(entities.unmapped.len()) > MAX_ENTITIES {
            return None;
        }
        // A registered name and a matching username are ASCII, so this is
        // also the exact length of the slash-prefixed token in UTF-16 units.
        let command_length = head.len() as u32 + 1;
        let mut found = false;
        for entity in &entities.known {
            match entity.kind {
                EntityKind::BotCommand if entity.offset < command_length => {
                    if found || entity.offset != 0 || entity.length != command_length {
                        return None;
                    }
                    found = true;
                }
                EntityKind::Code | EntityKind::Pre { .. } | EntityKind::BlockQuote { .. }
                    if entity.offset < command_length =>
                {
                    return None;
                }
                _ => {}
            }
        }
        if !found {
            return None;
        }
        // Known commands still require all ranges to be valid.
        entities.validate(text).ok()?;
        Some(CommandMatch {
            target,
            arguments: rest.trim_start(),
        })
    }

    /// Commands from new incoming ordinary, ephemeral or guest message bodies.
    /// Edits, outgoing messages and events without entity observations do
    /// not execute commands implicitly. Use `resolve_entities` for explicit policy
    /// overrides and `resolve_plain` only for deliberately chosen plain-input fallback.
    pub fn resolve_event<'a>(
        &'a self,
        event: &'a Event,
        bot_username: &str,
    ) -> Option<CommandMatch<'a, T>> {
        let (text, entities) = incoming_body(event)?;
        self.resolve_entities(text, entities?, bot_username)
    }
}

/// Route non-command text in a new incoming message. The caller decides which
/// screen and application state accept the parsed action.
pub fn resolve_text<T>(event: &Event, parse: impl FnOnce(&str) -> Option<T>) -> Option<T> {
    let (text, _) = incoming_body(event)?;
    let text = text.trim();
    if text.is_empty() || text.starts_with('/') {
        return None;
    }
    parse(text)
}

fn split_token(text: &str) -> Option<(&str, &str)> {
    let body = text.strip_prefix('/')?;
    let end = if body.len() > MAX_TOKEN_BYTES {
        // Include a whitespace scalar that starts exactly at the last
        // possible boundary, even when it occupies more than one byte.
        let probe = body.ceil_char_boundary(MAX_TOKEN_BYTES + 1);
        body[..probe].find(char::is_whitespace)?
    } else {
        body.find(char::is_whitespace).unwrap_or(body.len())
    };
    Some(body.split_at(end))
}

fn incoming_body(event: &Event) -> Option<(&str, Option<&ReceivedEntities>)> {
    match event {
        Event::Message {
            text,
            entities,
            edited: false,
            outgoing: false,
            ..
        }
        | Event::EphemeralMessage {
            text,
            entities,
            edited: false,
            outgoing: false,
            ..
        }
        | Event::Guest { text, entities, .. } => Some((text, entities.as_deref())),
        _ => None,
    }
}
