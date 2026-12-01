//! Received boost lifecycle. Beneficiaries are not inferred to be event actors.
use crate::model::{Peer, UserId};
use serde::{Deserialize, Serialize};

mod query;
pub use query::{
    MAX_BOOST_RESPONSE_BYTES, MAX_USER_BOOSTS, NativePage, UserQuery, UserSnapshot, UserTransport,
};

pub(crate) const MAX_NATIVE_OFFSET_BYTES: usize = 4096;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Id {
    Mtproto(String),
    BotApi(String),
}
impl Id {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Mtproto(id) | Self::BotApi(id) => id,
        }
    }
}
impl std::fmt::Debug for Id {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Mtproto(_) => "Mtproto([redacted])",
            Self::BotApi(_) => "BotApi([redacted])",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub chat: Peer,
    pub id: Id,
    pub state: State,
    pub details: Details,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum State {
    Updated { added_at: u64, expires_at: u64 },
    Removed { removed_at: u64 },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Details {
    /// Nonpositive native expiry is the removal signal, not wall-clock expiry.
    Mtproto {
        source: NativeSource,
        raw_expiration: i32,
    },
    BotApi {
        source: HttpSource,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeSource {
    pub gift: bool,
    pub giveaway: bool,
    pub unclaimed: bool,
    pub user: Option<UserId>,
    /// Zero means the giveaway message has not been sent yet.
    pub giveaway_message: Option<i32>,
    pub used_gift_slug: Option<String>,
    pub multiplier: Option<i32>,
    pub stars: Option<i64>,
}
impl std::fmt::Debug for NativeSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeBoostSource")
            .field("gift", &self.gift)
            .field("giveaway", &self.giveaway)
            .field("unclaimed", &self.unclaimed)
            .field("user", &self.user)
            .field("multiplier", &self.multiplier)
            .field("stars", &self.stars)
            .finish_non_exhaustive()
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HttpSource {
    Premium {
        user: UserId,
    },
    GiftCode {
        user: UserId,
    },
    Giveaway {
        message: i32,
        user: Option<UserId>,
        prize_stars: Option<u64>,
        unclaimed: Option<bool>,
    },
    /// Future source metadata stays in the original raw envelope.
    Unknown {
        name: String,
    },
}
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("invalid boost identity, protocol or metadata")]
pub struct Error;
fn bounded(value: &str) -> Result<(), Error> {
    if value.is_empty() || value.len() > 4096 || value.chars().any(char::is_control) {
        Err(Error)
    } else {
        Ok(())
    }
}
impl Change {
    pub fn validate(&self) -> Result<(), Error> {
        if !matches!(self.chat,Peer::Group(id)|Peer::Channel(id) if id>0) {
            return Err(Error);
        }
        bounded(self.id.as_str())?;
        match (&self.id, &self.details) {
            (
                Id::Mtproto(_),
                Details::Mtproto {
                    source,
                    raw_expiration,
                },
            ) => {
                if source.user.is_some_and(|u| u.0 <= 0)
                    || source.giveaway_message.is_some_and(|id| id < 0)
                    || source.giveaway != source.giveaway_message.is_some()
                {
                    return Err(Error);
                }
                if let Some(slug) = &source.used_gift_slug {
                    bounded(slug)?;
                }
                match self.state {
                    State::Updated {
                        added_at,
                        expires_at,
                    } if *raw_expiration > 0
                        && expires_at == *raw_expiration as u64
                        && added_at <= i32::MAX as u64 => {}
                    State::Removed { removed_at }
                        if *raw_expiration <= 0 && removed_at <= i32::MAX as u64 => {}
                    _ => return Err(Error),
                }
            }
            (Id::BotApi(_), Details::BotApi { source }) => match source {
                HttpSource::Premium { user } | HttpSource::GiftCode { user } if user.0 <= 0 => {
                    return Err(Error);
                }
                HttpSource::Giveaway { message, user, .. }
                    if *message < 0 || user.is_some_and(|u| u.0 <= 0) =>
                {
                    return Err(Error);
                }
                HttpSource::Unknown { name } => bounded(name)?,
                _ => {}
            },
            _ => return Err(Error),
        }
        Ok(())
    }
}
