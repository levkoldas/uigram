//! Telegram reply markup with portable validation.
//!
//! Reply keyboards are client UI state: deleting their message does not remove the
//! keyboard. Send `Keyboard::Remove` explicitly to remove it. Inline `force_reply`
//! is fixed at send time; changing it requires a new message.

use bytes::Bytes;
use serde::{Deserialize, Serialize, Serializer, de::DeserializeOwned, ser::SerializeStruct};
use std::{collections::BTreeSet, io::Write, marker::PhantomData};

use crate::model::{Peer, Scope, Target, ValidationError};

pub mod received;
pub use received::Received;

/// Framework bounds, independent of any lower Telegram/client-specific limits.
pub const MAX_ROWS: usize = 128;
pub const MAX_BUTTONS: usize = 1024;

/// Compact unsigned callback intent. Authenticate the source and scope and
/// authorize the action against current application state before acting on it.
pub struct Actions<A>(PhantomData<fn() -> A>);

impl<A> Default for Actions<A> {
    fn default() -> Self {
        Self::new()
    }
}

impl<A> Actions<A> {
    pub const fn new() -> Self {
        Self(PhantomData)
    }

    pub fn encode(&self, action: &A) -> Result<Bytes, ActionError>
    where
        A: Serialize,
    {
        let mut bytes = Vec::new();
        let mut output = crate::codec::BoundedBuffer::new(&mut bytes, MAX_CALLBACK_BYTES);
        output
            .write_all(ACTION_PREFIX)
            .map_err(|error| action_encode_error(serde_json::Error::io(error)))?;
        serde_json::to_writer(&mut output, action).map_err(action_encode_error)?;
        Ok(bytes.into())
    }

    pub fn decode(&self, payload: &[u8]) -> Result<A, ActionError>
    where
        A: DeserializeOwned,
    {
        if !(1..=MAX_CALLBACK_BYTES).contains(&payload.len()) {
            return Err(ActionError::Length);
        }
        let json = payload
            .strip_prefix(ACTION_PREFIX)
            .ok_or(ActionError::Foreign)?;
        serde_json::from_slice(json).map_err(ActionError::Decode)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ActionError {
    #[error("callback data must contain 1–64 bytes")]
    Length,
    #[error("callback data does not contain an unsigned action")]
    Foreign,
    #[error("could not encode callback action")]
    Encode(#[source] serde_json::Error),
    #[error("could not decode callback action")]
    Decode(#[source] serde_json::Error),
    #[error("invalid action keyboard")]
    InvalidKeyboard(#[source] ValidationError),
}

const ACTION_PREFIX: &[u8] = b"a:";
const MAX_CALLBACK_BYTES: usize = 64;

fn action_encode_error(error: serde_json::Error) -> ActionError {
    if error.io_error_kind() == Some(std::io::ErrorKind::FileTooLarge) {
        ActionError::Length
    } else {
        ActionError::Encode(error)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ButtonStyle {
    Primary,
    Success,
    Danger,
    /// Only for callbacks embedded in rich messages.
    Link,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ButtonAction {
    Callback(Bytes),
    Url(String),
    WebApp(String),
    SwitchInline {
        query: String,
        current_chat: bool,
    },
    ChooseInline {
        query: String,
        users: bool,
        bots: bool,
        groups: bool,
        channels: bool,
    },
    Login(LoginUrl),
    CopyText(String),
    Pay,
    Game,
    Disabled,
}

impl ButtonAction {
    /// Borrow callback data only when it is valid UTF-8. Native callbacks may
    /// instead carry arbitrary bytes.
    pub fn callback_text(&self) -> Result<Option<&str>, std::str::Utf8Error> {
        match self {
            Self::Callback(bytes) => std::str::from_utf8(bytes).map(Some),
            _ => Ok(None),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoginUrl {
    pub url: String,
    pub forward_text: Option<String>,
    /// Omit to authorize with the current bot. The native transport resolves an
    /// explicit username to a validated bot before uploads or render cleanup.
    pub bot_username: Option<String>,
    pub request_write_access: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Button {
    pub label: String,
    pub action: ButtonAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub style: Option<ButtonStyle>,
    /// Opaque nonzero custom emoji document ID. Eligibility is checked by Telegram.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<i64>,
}

impl Button {
    pub fn new(label: impl Into<String>, action: ButtonAction) -> Self {
        Self {
            label: label.into(),
            action,
            style: None,
            icon: None,
        }
    }
    pub fn callback(label: impl Into<String>, data: impl Into<Bytes>) -> Self {
        Self::new(label, ButtonAction::Callback(data.into()))
    }
    pub fn styled(mut self, style: ButtonStyle) -> Self {
        self.style = Some(style);
        self
    }
    pub fn icon(mut self, icon: i64) -> Self {
        self.icon = Some(icon);
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplyButton {
    pub label: String,
    pub action: ReplyAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub style: Option<ButtonStyle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<i64>,
}

impl ReplyButton {
    pub fn new(label: impl Into<String>, action: ReplyAction) -> Self {
        Self {
            label: label.into(),
            action,
            style: None,
            icon: None,
        }
    }
    pub fn text(label: impl Into<String>) -> Self {
        Self::new(label, ReplyAction::Text)
    }
    pub fn styled(mut self, style: ButtonStyle) -> Self {
        self.style = Some(style);
        self
    }
    pub fn icon(mut self, icon: i64) -> Self {
        self.icon = Some(icon);
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplyAction {
    Text,
    Contact,
    Location,
    /// None permits either regular polls or quizzes.
    Poll(Option<PollType>),
    WebApp(String),
    Users(RequestUsers),
    Chat(RequestChat),
    ManagedBot(RequestManagedBot),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PollType {
    Regular,
    Quiz,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestUsers {
    pub request_id: i32,
    pub user_is_bot: Option<bool>,
    pub user_is_premium: Option<bool>,
    pub max_quantity: u8,
    pub request_name: bool,
    pub request_username: bool,
    pub request_photo: bool,
}

impl RequestUsers {
    pub fn new(request_id: i32) -> Self {
        Self {
            request_id,
            user_is_bot: None,
            user_is_premium: None,
            max_quantity: 1,
            request_name: false,
            request_username: false,
            request_photo: false,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestChat {
    pub request_id: i32,
    pub chat_is_channel: bool,
    pub chat_is_forum: Option<bool>,
    pub chat_has_username: Option<bool>,
    pub chat_is_created: bool,
    pub user_administrator_rights: Option<AdministratorRights>,
    pub bot_administrator_rights: Option<AdministratorRights>,
    pub bot_is_member: bool,
    pub request_title: bool,
    pub request_username: bool,
    pub request_photo: bool,
}

/// Rights requested by a chat-selection button. Names match the HTTP Bot API.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdministratorRights {
    pub is_anonymous: bool,
    pub can_manage_chat: bool,
    pub can_delete_messages: bool,
    pub can_manage_video_chats: bool,
    pub can_restrict_members: bool,
    pub can_promote_members: bool,
    pub can_change_info: bool,
    pub can_invite_users: bool,
    pub can_post_stories: bool,
    pub can_edit_stories: bool,
    pub can_delete_stories: bool,
    pub can_post_messages: bool,
    pub can_edit_messages: bool,
    pub can_pin_messages: bool,
    pub can_manage_topics: bool,
    pub can_manage_direct_messages: bool,
    pub can_manage_tags: bool,
    pub can_send_welcome_messages: bool,
}

impl AdministratorRights {
    fn flags(&self) -> [bool; 18] {
        let mut flags = [
            self.is_anonymous,
            self.can_manage_chat,
            self.can_delete_messages,
            self.can_manage_video_chats,
            self.can_restrict_members,
            self.can_promote_members,
            self.can_change_info,
            self.can_invite_users,
            self.can_post_stories,
            self.can_edit_stories,
            self.can_delete_stories,
            self.can_post_messages,
            self.can_edit_messages,
            self.can_pin_messages,
            self.can_manage_topics,
            self.can_manage_direct_messages,
            self.can_manage_tags,
            self.can_send_welcome_messages,
        ];
        // Telegram implies manage_chat from every other administrator privilege.
        flags[1] |= flags.iter().any(|flag| *flag);
        flags
    }
    pub fn contains(&self, requested: &Self) -> bool {
        self.flags()
            .into_iter()
            .zip(requested.flags())
            .all(|(has, needs)| has || !needs)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestManagedBot {
    pub request_id: i32,
    pub suggested_name: Option<String>,
    pub suggested_username: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplyKeyboard {
    pub rows: Vec<Vec<ReplyButton>>,
    pub persistent: bool,
    pub resize: bool,
    pub one_time: bool,
    pub placeholder: Option<String>,
    pub selective: bool,
    pub force_reply: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Keyboard {
    Inline {
        rows: Vec<Vec<Button>>,
        force_reply: bool,
    },
    Reply(ReplyKeyboard),
    Remove {
        selective: bool,
    },
    ForceReply {
        selective: bool,
        placeholder: Option<String>,
    },
}

impl Default for Keyboard {
    fn default() -> Self {
        Self::inline(Vec::new())
    }
}

impl Keyboard {
    pub fn inline(rows: Vec<Vec<Button>>) -> Self {
        Self::Inline {
            rows,
            force_reply: false,
        }
    }

    /// Build rows from the actions currently offered; empty rows are omitted.
    pub fn from_actions<A, L, R, I>(
        codec: &Actions<A>,
        rows: R,
        mut include: impl FnMut(&A) -> bool,
    ) -> Result<Self, ActionError>
    where
        A: Serialize,
        L: Into<String>,
        R: IntoIterator<Item = I>,
        I: IntoIterator<Item = (L, A)>,
    {
        let mut accepted = Vec::new();
        let mut count = 0;
        for inputs in rows {
            let mut row = Vec::new();
            for (label, action) in inputs {
                if !include(&action) {
                    continue;
                }
                if count == MAX_BUTTONS || (row.is_empty() && accepted.len() == MAX_ROWS) {
                    return Err(ActionError::InvalidKeyboard(invalid(
                        "keyboard exceeds framework bounds",
                    )));
                }
                row.push(Button::callback(label, codec.encode(&action)?));
                count += 1;
            }
            if !row.is_empty() {
                accepted.push(row);
            }
        }
        let keyboard = Self::inline(accepted);
        keyboard.validate().map_err(ActionError::InvalidKeyboard)?;
        Ok(keyboard)
    }
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Inline { rows, force_reply: false } if rows.is_empty())
    }
    pub fn is_inline(&self) -> bool {
        matches!(self, Self::Inline { .. })
    }
    /// Only inline markup is editable, and force_reply is immutable on edit.
    pub fn editable_to(&self, other: &Self) -> bool {
        matches!((self, other), (Self::Inline { force_reply: a, .. },
            Self::Inline { force_reply: b, .. }) if a == b)
    }
    pub fn inline_buttons(&self) -> impl Iterator<Item = &Button> {
        let rows = match self {
            Self::Inline { rows, .. } => rows.as_slice(),
            _ => &[],
        };
        rows.iter().flatten()
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::Inline { rows, .. } => {
                rows_valid(rows, true)?;
                for (r, row) in rows.iter().enumerate() {
                    for (c, button) in row.iter().enumerate() {
                        button_decoration(&button.label, button.style, button.icon)?;
                        match &button.action {
                            ButtonAction::Callback(data)
                                if !(1..=MAX_CALLBACK_BYTES).contains(&data.len()) =>
                            {
                                return Err(ValidationError::CallbackLength(data.len()));
                            }
                            ButtonAction::Url(url) => url_valid(url, &["http", "https", "tg"])?,
                            ButtonAction::WebApp(url) => url_valid(url, &["https"])?,
                            ButtonAction::Login(login) => {
                                url_valid(&login.url, &["https"])?;
                                if let Some(text) = &login.forward_text {
                                    decoration(text, None)?;
                                }
                                if let Some(name) = &login.bot_username {
                                    login_username(name)?;
                                }
                            }
                            ButtonAction::CopyText(text) => bounded_text(text, 256)?,
                            ButtonAction::SwitchInline { query, .. }
                            | ButtonAction::ChooseInline { query, .. }
                                if query.contains('\0') =>
                            {
                                return Err(ValidationError::TextNul);
                            }
                            ButtonAction::ChooseInline {
                                users: false,
                                bots: false,
                                groups: false,
                                channels: false,
                                ..
                            } => {
                                return Err(invalid(
                                    "chosen-chat buttons must allow at least one chat type",
                                ));
                            }
                            ButtonAction::Pay | ButtonAction::Game if r != 0 || c != 0 => {
                                return Err(invalid(
                                    "pay/game must be the first button in the first row",
                                ));
                            }
                            _ => {}
                        }
                    }
                }
            }
            Self::Reply(reply) => {
                rows_valid(&reply.rows, false)?;
                placeholder(&reply.placeholder)?;
                let mut requests = BTreeSet::new();
                for button in reply.rows.iter().flatten() {
                    button_decoration(&button.label, button.style, button.icon)?;
                    let request = match &button.action {
                        ReplyAction::WebApp(url) => {
                            url_valid(url, &["https"])?;
                            None
                        }
                        ReplyAction::Users(users) => {
                            if !(1..=10).contains(&users.max_quantity) {
                                return Err(invalid("user selection quantity must be 1..10"));
                            }
                            Some(users.request_id)
                        }
                        ReplyAction::Chat(chat) => {
                            if chat.chat_is_channel && chat.chat_is_forum == Some(true) {
                                return Err(invalid("a channel selection cannot require a forum"));
                            }
                            if let (Some(user), Some(bot)) = (
                                &chat.user_administrator_rights,
                                &chat.bot_administrator_rights,
                            ) && !user.contains(bot)
                            {
                                return Err(invalid(
                                    "requested user rights must include requested bot rights",
                                ));
                            }
                            Some(chat.request_id)
                        }
                        ReplyAction::ManagedBot(bot) => {
                            if let Some(name) = &bot.suggested_name {
                                bounded_text(name, 64)?;
                            }
                            if let Some(name) = &bot.suggested_username {
                                username(name)?;
                            }
                            Some(bot.request_id)
                        }
                        _ => None,
                    };
                    if let Some(id) = request
                        && !requests.insert(id)
                    {
                        return Err(invalid(
                            "keyboard request IDs must be unique within a message",
                        ));
                    }
                }
            }
            Self::ForceReply {
                placeholder: value, ..
            } => placeholder(value)?,
            Self::Remove { .. } => {}
        }
        Ok(())
    }
    pub fn validate_context(&self, scope: &Scope, ephemeral: bool) -> Result<(), ValidationError> {
        self.validate()?;
        self.check_context(scope, ephemeral)
    }

    /// Check the destination of an already structurally validated keyboard.
    pub(crate) fn check_context(
        &self,
        scope: &Scope,
        ephemeral: bool,
    ) -> Result<(), ValidationError> {
        let (private, business, direct) = match &scope.target {
            Target::Chat {
                peer,
                business_connection,
                direct_topic,
                native_topic,
                ..
            } => (
                matches!(peer, Peer::User(_)),
                business_connection.is_some(),
                direct_topic.is_some() || native_topic.is_some(),
            ),
            Target::Inline { .. } | Target::Guest { .. } | Target::Callback { .. } => {
                (false, false, false)
            }
        };
        // Managed monoforum topics accept reply UI; their inline-switching
        // restriction below does not apply to ordinary reply keyboards.
        if !self.is_inline() && (!matches!(scope.target, Target::Chat { .. }) || business) {
            return Err(invalid(
                "reply keyboards and force-reply prompts require an ordinary chat",
            ));
        }
        for button in self.inline_buttons() {
            match &button.action {
                ButtonAction::WebApp(_) if !private || business || direct => {
                    return Err(invalid("Web App buttons require a private bot chat"));
                }
                ButtonAction::SwitchInline { .. } | ButtonAction::ChooseInline { .. }
                    if business || direct =>
                {
                    return Err(invalid(
                        "inline switching is unavailable in business and direct-message topics",
                    ));
                }
                ButtonAction::Login(_) if ephemeral => {
                    return Err(invalid(
                        "login buttons are unavailable in ephemeral messages",
                    ));
                }
                _ => {}
            }
        }
        if let Self::Reply(reply) = self
            && !private
            && reply
                .rows
                .iter()
                .flatten()
                .any(|b| b.action != ReplyAction::Text)
        {
            return Err(invalid(
                "request and Web App reply buttons require a private chat",
            ));
        }
        // Peer::Channel can represent a supergroup or broadcast channel. Channel
        // restrictions and custom-emoji/managed-bot eligibility remain server checks.
        Ok(())
    }
}

fn invalid(reason: &'static str) -> ValidationError {
    ValidationError::Keyboard(reason)
}
fn rows_valid<T>(rows: &[Vec<T>], allow_empty: bool) -> Result<(), ValidationError> {
    if (!allow_empty && rows.is_empty())
        || rows.len() > MAX_ROWS
        || rows.iter().map(Vec::len).sum::<usize>() > MAX_BUTTONS
    {
        return Err(invalid(
            "keyboard exceeds framework bounds or has no reply buttons",
        ));
    }
    if rows.iter().any(Vec::is_empty) {
        return Err(ValidationError::EmptyKeyboardRow);
    }
    Ok(())
}
fn button_decoration(
    label: &str,
    style: Option<ButtonStyle>,
    icon: Option<i64>,
) -> Result<(), ValidationError> {
    if style == Some(ButtonStyle::Link) {
        return Err(invalid("link style requires a rich callback button"));
    }
    decoration(label, icon)
}
fn decoration(label: &str, icon: Option<i64>) -> Result<(), ValidationError> {
    if label.is_empty() {
        return Err(ValidationError::EmptyButtonLabel);
    }
    if label.contains('\0') {
        return Err(ValidationError::TextNul);
    }
    if icon == Some(0) {
        return Err(ValidationError::InvalidId);
    }
    Ok(())
}
fn bounded_text(text: &str, maximum: usize) -> Result<(), ValidationError> {
    let actual = text.chars().count();
    if actual == 0 || actual > maximum {
        return Err(ValidationError::TextLength { actual, maximum });
    }
    if text.contains('\0') {
        return Err(ValidationError::TextNul);
    }
    Ok(())
}
fn placeholder(value: &Option<String>) -> Result<(), ValidationError> {
    if let Some(text) = value {
        bounded_text(text, 64)?;
    }
    Ok(())
}
fn username(value: &str) -> Result<(), ValidationError> {
    if !(5..=32).contains(&value.len())
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(invalid(
            "bot username must contain 5..32 ASCII letters, digits or underscores",
        ));
    }
    Ok(())
}
fn login_username(value: &str) -> Result<(), ValidationError> {
    if !crate::model::is_bot_alias(value) {
        return Err(invalid("invalid login bot username"));
    }
    Ok(())
}
fn url_valid(url: &str, schemes: &[&str]) -> Result<(), ValidationError> {
    crate::text::validate_url(url, schemes).map_err(|_| invalid("invalid button URL"))
}

impl Serialize for Keyboard {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Inline { rows, force_reply } => {
                let mut s = serializer.serialize_struct("Keyboard", 3)?;
                s.serialize_field("kind", "inline")?;
                s.serialize_field("rows", rows)?;
                s.serialize_field("force_reply", force_reply)?;
                s.end()
            }
            Self::Reply(keyboard) => {
                let mut s = serializer.serialize_struct("Keyboard", 2)?;
                s.serialize_field("kind", "reply")?;
                s.serialize_field("keyboard", keyboard)?;
                s.end()
            }
            Self::Remove { selective } => {
                let mut s = serializer.serialize_struct("Keyboard", 2)?;
                s.serialize_field("kind", "remove")?;
                s.serialize_field("selective", selective)?;
                s.end()
            }
            Self::ForceReply {
                selective,
                placeholder,
            } => {
                let mut s = serializer.serialize_struct("Keyboard", 3)?;
                s.serialize_field("kind", "force_reply")?;
                s.serialize_field("selective", selective)?;
                s.serialize_field("placeholder", placeholder)?;
                s.end()
            }
        }
    }
}
impl<'de> Deserialize<'de> for Keyboard {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
        enum Wire {
            Inline {
                rows: Vec<Vec<Button>>,
                force_reply: bool,
            },
            Reply {
                keyboard: ReplyKeyboard,
            },
            Remove {
                selective: bool,
            },
            ForceReply {
                selective: bool,
                placeholder: Option<String>,
            },
        }
        Ok(match crate::model::deserialize_tagged_map(deserializer)? {
            Wire::Inline { rows, force_reply } => Self::Inline { rows, force_reply },
            Wire::Reply { keyboard } => Self::Reply(keyboard),
            Wire::Remove { selective } => Self::Remove { selective },
            Wire::ForceReply {
                selective,
                placeholder,
            } => Self::ForceReply {
                selective,
                placeholder,
            },
        })
    }
}
