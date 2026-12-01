//! Read-only, query-bound observations; querying never emits lifecycle events.
use super::{Change, Id, MAX_NATIVE_OFFSET_BYTES, State};
use crate::{
    event::RawFormat,
    model::{BotId, Peer, UserId},
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub const MAX_USER_BOOSTS: usize = 4096;
pub const MAX_BOOST_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserQuery {
    pub bot: BotId,
    /// Both supergroups and broadcast channels use this native peer family.
    pub chat: Peer,
    pub user: UserId,
}
impl UserQuery {
    pub fn validate(&self, bot: BotId) -> Result<(), TransportError> {
        if self.bot.0 <= 0
            || self.bot != bot
            || self.user.0 <= 0
            || !matches!(self.chat, Peer::Channel(id) if id > 0)
        {
            return Err(TransportError::Invalid(
                "boost lookup requires the expected bot, user and channel/supergroup".into(),
            ));
        }
        Ok(())
    }
}

/// Native response metadata is preserved without equating weighted totals with
/// vector length. The bot lookup has no pagination argument; an offset is not
/// authorization to invoke the user-only channel-wide listing method.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativePage {
    pub count: u32,
    pub next_offset: Option<String>,
}
impl std::fmt::Debug for NativePage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeBoostPage")
            .field("count", &self.count)
            .field("has_next_offset", &self.next_offset.is_some())
            .finish()
    }
}

/// A response to one lookup. Telegram does not echo the queried chat/user, so
/// `query` records request provenance, not independent response identity proof.
/// Sources retain beneficiaries and gift metadata without inferring an actor.
/// Rows retain the reported dates, not evidence of a boost removal or a claim
/// that the boost is still active at the time this value is inspected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserSnapshot {
    pub query: UserQuery,
    /// Wire order and duplicate entries are retained. Do not sum blindly: native
    /// multipliers, totals and source semantics are distinct pieces of evidence.
    pub boosts: Vec<Change>,
    pub native_page: Option<NativePage>,
    /// Includes native users and future HTTP fields omitted from the typed view.
    pub raw: RawResponse,
}
impl UserSnapshot {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.query.validate(self.query.bot)?;
        let invalid = || TransportError::Invalid("invalid boost lookup response".into());
        if self.boosts.len() > MAX_USER_BOOSTS
            || self.raw.bytes.is_empty()
            || self.raw.bytes.len() > MAX_BOOST_RESPONSE_BYTES
        {
            return Err(invalid());
        }
        match (&self.raw.format, &self.native_page) {
            (RawFormat::Mtproto { layer }, Some(page))
                if *layer > 0
                    && page.count <= i32::MAX as u32
                    && page
                        .next_offset
                        .as_ref()
                        .is_none_or(|s| s.len() <= MAX_NATIVE_OFFSET_BYTES) => {}
            (RawFormat::BotApi, None) => {}
            _ => return Err(invalid()),
        }
        for boost in &self.boosts {
            // A read carries boost dates, not evidence of a removal event.
            if boost.chat != self.query.chat
                || !matches!(boost.state, State::Updated { .. })
                || !matches!(
                    (&self.raw.format, &boost.id),
                    (RawFormat::Mtproto { .. }, Id::Mtproto(_))
                        | (RawFormat::BotApi, Id::BotApi(_))
                )
            {
                return Err(invalid());
            }
            // Also checks the pairing of the protocol ID and its source details.
            boost.validate().map_err(|_| invalid())?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
pub trait UserTransport: Send + Sync {
    /// One bounded read attempt. Cancellation/lost reads are retryable; permission
    /// denial is not an empty list. Telegram determines administrator eligibility.
    async fn user_boosts(
        &self,
        query: &UserQuery,
        cancel: &CancellationToken,
    ) -> Result<UserSnapshot, TransportError>;
}
