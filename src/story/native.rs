//! Controls available to native business-story bots, separate from HTTP options.
use super::{Action, invalid};
use crate::{
    model::{BotId, MediaKind, MediaReference, UserId},
    receipt::Protocol,
    transport::TransportError,
};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// Story visibility for the controlled account. Contact and close-friend lists
/// belong to that account; this API does not change those lists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Privacy {
    Everyone {
        except: Vec<UserId>,
    },
    Contacts {
        except: Vec<UserId>,
    },
    CloseFriends,
    /// An empty selection permits no other users.
    SelectedUsers {
        users: Vec<UserId>,
    },
}
impl Privacy {
    pub fn users(&self) -> &[UserId] {
        match self {
            Self::Everyone { except } | Self::Contacts { except } => except,
            Self::SelectedUsers { users } => users,
            Self::CloseFriends => &[],
        }
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        let users = self.users();
        let mut seen = HashSet::new();
        // Local resource bound, not a claim about the server's account limits.
        if users.len() > 1000 || users.iter().any(|id| id.0 <= 0 || !seen.insert(id)) {
            return Err(invalid(
                "invalid, duplicate or excessive story privacy users",
            ));
        }
        Ok(())
    }
}

/// An existing native audio document accessible to this bot. Telegram verifies
/// the actual audio; the declared duration must be at most sixty seconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Music {
    pub reference: MediaReference,
    pub duration_seconds: u32,
}
impl Music {
    pub fn validate(&self, bot: BotId) -> Result<(), TransportError> {
        let r = &self.reference;
        if bot.0 <= 0
            || r.bot != bot
            || r.kind != MediaKind::Audio
            || r.id == 0
            || r.dc_id <= 0
            || r.photo_size.is_some()
            || r.file_reference.len() > 64 * 1024
            || r.origin
                .is_some_and(|(peer, message)| peer.bare_id() <= 0 || message.0 <= 0)
            || !(1..=60).contains(&self.duration_seconds)
        {
            return Err(invalid("invalid story music reference or duration"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeOptions {
    /// None publishes to everyone or preserves existing privacy on edit.
    pub privacy: Option<Privacy>,
    /// Existing album IDs in the controlled account. Publication only.
    pub albums: Vec<i32>,
    /// Publication only. Editing music is a separate user-account API.
    pub music: Option<Music>,
}
impl NativeOptions {
    pub fn validate(
        &self,
        bot: BotId,
        protocol: Protocol,
        action: &Action,
    ) -> Result<(), TransportError> {
        if protocol != Protocol::Native {
            return Err(TransportError::Unsupported(
                "HTTP stories do not expose native privacy, albums or music".into(),
            ));
        }
        match action {
            Action::Post { .. } => {}
            Action::Edit { .. } if self.albums.is_empty() && self.music.is_none() => {}
            _ => return Err(invalid("native story options do not apply to this action")),
        }
        if let Some(privacy) = &self.privacy {
            privacy.validate()?;
        }
        let mut seen = HashSet::new();
        if self.albums.len() > 100 || self.albums.iter().any(|id| *id <= 0 || !seen.insert(id)) {
            return Err(invalid("invalid, duplicate or excessive story albums"));
        }
        if let Some(music) = &self.music {
            music.validate(bot)?;
        }
        Ok(())
    }
}
