//! Bounded reply-markup observations, separate from outgoing keyboard intent.
use crate::{
    administration::NativeAdministratorRights,
    event::{RawFormat, RawUpdate},
    model::{UserId, ValidationError},
    receipt::Protocol,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

pub const MAX_BYTES: usize = 1024 * 1024;
pub const MAX_VALUE_BYTES: usize = 65536;
pub(crate) const MAX_INLINE_PEER_CHOICES: usize = 64;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Received {
    pub protocol: Protocol,
    pub markup: Markup,
    /// Complete source markup, including fields not projected below.
    pub raw: RawUpdate,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Markup {
    Inline {
        rows: Vec<Vec<Button>>,
        force_reply: Option<bool>,
    },
    Reply {
        rows: Vec<Vec<Button>>,
        resize: bool,
        single_use: bool,
        selective: bool,
        persistent: bool,
        force_reply: bool,
        placeholder: Option<String>,
    },
    Remove {
        selective: bool,
    },
    ForceReply {
        single_use: bool,
        selective: bool,
        placeholder: Option<String>,
    },
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Button {
    pub text: String,
    pub style: Option<Style>,
    /// Exact decimal identity; HTTP IDs are not converted through floating point.
    pub icon: Option<String>,
    pub action: Action,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Style {
    Native {
        primary: bool,
        danger: bool,
        success: bool,
    },
    BotApi(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PeerChoice {
    SameBotPrivate,
    User,
    Bot,
    Group,
    Supergroup,
    Channel,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Callback {
        data: Bytes,
        requires_password: Option<bool>,
    },
    Url(String),
    WebApp(String),
    NativeLogin {
        url: String,
        forward_text: Option<String>,
        button_id: i32,
    },
    HttpLogin {
        url: String,
        forward_text: Option<String>,
        bot_username: Option<String>,
        request_write_access: Option<bool>,
    },
    SwitchInline {
        query: String,
        current_chat: bool,
        peers: Option<Vec<PeerChoice>>,
    },
    ChooseInline {
        query: Option<String>,
        users: Option<bool>,
        bots: Option<bool>,
        groups: Option<bool>,
        channels: Option<bool>,
    },
    UserProfile(UserId),
    CopyText(String),
    Pay,
    Game,
    Disabled,
    Text,
    Contact,
    Location,
    Poll {
        quiz: Option<bool>,
    },
    RequestPeer {
        button_id: i32,
        max_quantity: i32,
        kind: Box<RequestedPeer>,
    },
    /// Includes input-only native constructors and future HTTP button types.
    Unknown(RawUpdate),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RequestedPeer {
    User {
        bot: Option<bool>,
        premium: Option<bool>,
    },
    Chat {
        creator: bool,
        bot_participant: bool,
        has_username: Option<bool>,
        forum: Option<bool>,
        user_rights: Option<NativeAdministratorRights>,
        bot_rights: Option<NativeAdministratorRights>,
    },
    Channel {
        creator: bool,
        has_username: Option<bool>,
        user_rights: Option<NativeAdministratorRights>,
        bot_rights: Option<NativeAdministratorRights>,
    },
    CreateBot {
        managed: bool,
        suggested_name: Option<String>,
        suggested_username: Option<String>,
    },
}

pub(crate) fn invalid() -> ValidationError {
    ValidationError::Reply("invalid received keyboard")
}

impl Received {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if !valid_raw(&self.raw, self.protocol, MAX_BYTES) {
            return Err(invalid());
        }
        let mut bytes = 0usize;
        let mut count = 0usize;
        let (rows, inline) = match &self.markup {
            Markup::Inline { rows, .. } => (rows.as_slice(), true),
            Markup::Reply {
                rows, placeholder, ..
            } => {
                add_optional(&mut bytes, placeholder)?;
                (rows.as_slice(), false)
            }
            Markup::ForceReply { placeholder, .. } => {
                add_optional(&mut bytes, placeholder)?;
                (&[][..], false)
            }
            Markup::Remove { .. } => (&[][..], false),
        };
        if rows.len() > super::MAX_ROWS || (self.protocol == Protocol::BotApi && !inline) {
            return Err(invalid());
        }
        for row in rows {
            count = count.checked_add(row.len()).ok_or_else(invalid)?;
            if count > super::MAX_BUTTONS {
                return Err(invalid());
            }
            for button in row {
                validate_button_fields(
                    &button.text,
                    button.icon.as_deref(),
                    button.style.as_ref(),
                    self.protocol,
                    &mut bytes,
                )?;
                validate_action(
                    &button.action,
                    inline,
                    self.protocol,
                    &self.raw.format,
                    &mut bytes,
                )?;
            }
        }
        Ok(())
    }
}

pub(crate) fn validate_button_fields(
    text: &str,
    icon: Option<&str>,
    style: Option<&Style>,
    protocol: Protocol,
    bytes: &mut usize,
) -> Result<(), ValidationError> {
    add(bytes, text.as_bytes())?;
    if let Some(icon) = icon {
        if icon.len() > 64
            || icon.is_empty()
            || !icon.bytes().all(|b| b.is_ascii_digit())
            || !icon.bytes().any(|b| b != b'0')
        {
            return Err(invalid());
        }
        add(bytes, icon.as_bytes())?;
    }
    match style {
        Some(Style::Native { .. }) if protocol != Protocol::Native => return Err(invalid()),
        Some(Style::BotApi(style)) => {
            if protocol != Protocol::BotApi {
                return Err(invalid());
            }
            add(bytes, style.as_bytes())?;
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn validate_action(
    action: &Action,
    inline: bool,
    protocol: Protocol,
    format: &RawFormat,
    bytes: &mut usize,
) -> Result<(), ValidationError> {
    use Action::*;
    let native = protocol == Protocol::Native;
    let reply = matches!(
        action,
        Text | Contact | Location | Poll { .. } | RequestPeer { .. }
    );
    if !matches!(action, Unknown(_) | WebApp(_)) && inline == reply {
        return Err(invalid());
    }
    match action {
        Callback {
            data,
            requires_password,
        } => {
            if requires_password.is_some() != native {
                return Err(invalid());
            }
            add(bytes, data)?;
        }
        Url(s) | WebApp(s) | CopyText(s) => add(bytes, s.as_bytes())?,
        NativeLogin {
            url, forward_text, ..
        } => {
            if !native {
                return Err(invalid());
            }
            add(bytes, url.as_bytes())?;
            add_optional(bytes, forward_text)?;
        }
        HttpLogin {
            url,
            forward_text,
            bot_username,
            ..
        } => {
            if native {
                return Err(invalid());
            }
            add(bytes, url.as_bytes())?;
            add_optional(bytes, forward_text)?;
            add_optional(bytes, bot_username)?;
        }
        SwitchInline { query, peers, .. } => {
            if peers
                .as_ref()
                .is_some_and(|p| !native || p.len() > MAX_INLINE_PEER_CHOICES)
            {
                return Err(invalid());
            }
            add(bytes, query.as_bytes())?;
        }
        ChooseInline { query, .. } => {
            if native {
                return Err(invalid());
            }
            add_optional(bytes, query)?;
        }
        UserProfile(user) => {
            if !native || user.0 <= 0 {
                return Err(invalid());
            }
        }
        RequestPeer {
            max_quantity, kind, ..
        } => {
            if !native || *max_quantity <= 0 {
                return Err(invalid());
            }
            if let RequestedPeer::CreateBot {
                suggested_name,
                suggested_username,
                ..
            } = kind.as_ref()
            {
                add_optional(bytes, suggested_name)?;
                add_optional(bytes, suggested_username)?;
            }
        }
        Unknown(raw) => {
            if &raw.format != format || !valid_raw(raw, protocol, MAX_VALUE_BYTES) {
                return Err(invalid());
            }
            add(bytes, &raw.bytes)?;
        }
        _ => {}
    }
    Ok(())
}

fn valid_raw(raw: &RawUpdate, protocol: Protocol, limit: usize) -> bool {
    !raw.bytes.is_empty()
        && raw.bytes.len() <= limit
        && matches!(
            (protocol, &raw.format),
            (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                | (Protocol::BotApi, RawFormat::BotApi)
        )
}
fn add(total: &mut usize, value: &[u8]) -> Result<(), ValidationError> {
    add_button_bytes(total, value.len())
}

pub(crate) fn add_button_bytes(total: &mut usize, len: usize) -> Result<(), ValidationError> {
    *total = total.checked_add(len).ok_or_else(invalid)?;
    if len > MAX_VALUE_BYTES || *total > MAX_BYTES {
        return Err(invalid());
    }
    Ok(())
}
fn add_optional(total: &mut usize, value: &Option<String>) -> Result<(), ValidationError> {
    if let Some(value) = value {
        add(total, value.as_bytes())?;
    }
    Ok(())
}
macro_rules! redacted {
    ($($kind:ty),+ $(,)?) => {$ (impl std::fmt::Debug for $kind {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(concat!(stringify!($kind), "([redacted])")) }
    })+};
}
redacted!(Received, Button, Action);
