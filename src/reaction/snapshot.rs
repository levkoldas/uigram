//! Native reaction snapshots retain partial visibility and optional lists.
use super::{Count, Error, MAX_REACTIONS, Protocol, Reaction, identity};
use crate::model::{MessageId, Peer};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recent {
    pub peer: Peer,
    pub date: u64,
    pub reaction: Reaction,
    pub big: bool,
    pub unread: bool,
    /// May be true even when `peer` is a channel rather than the receiving bot.
    pub mine: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaidReactor {
    pub peer: Option<Peer>,
    pub stars: u64,
    pub top: bool,
    pub mine: bool,
    /// An anonymous current-account entry may still include its peer identity.
    pub anonymous: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub chat: Peer,
    pub message: MessageId,
    pub thread: Option<MessageId>,
    /// Native monoforum topic peer. This is not an HTTP direct-message topic ID.
    pub saved_peer: Option<Peer>,
    /// Missing receiver selections must not clear previously known selections.
    pub minimal: bool,
    pub can_see_list: bool,
    pub reactions_as_tags: bool,
    pub counts: Vec<Count>,
    /// None and Some(empty) retain their different wire meanings.
    pub recent: Option<Vec<Recent>>,
    pub top_reactors: Option<Vec<PaidReactor>>,
}
impl Snapshot {
    pub fn validate(&self) -> Result<(), Error> {
        identity(self.chat, self.message)?;
        if self.thread.is_some_and(|id| id.0 <= 0)
            || self.saved_peer.is_some_and(|p| p.bare_id() <= 0)
            || self.counts.len() > MAX_REACTIONS
            || self
                .recent
                .as_ref()
                .is_some_and(|v| v.len() > MAX_REACTIONS)
            || self
                .top_reactors
                .as_ref()
                .is_some_and(|v| v.len() > MAX_REACTIONS)
        {
            return Err(Error);
        }
        for count in &self.counts {
            count.reaction.validate(Protocol::Native)?;
            if count.total > i32::MAX as u64 {
                return Err(Error);
            }
        }
        for recent in self.recent.iter().flatten() {
            if recent.peer.bare_id() <= 0 || recent.date > i32::MAX as u64 {
                return Err(Error);
            }
            recent.reaction.validate(Protocol::Native)?;
        }
        for reactor in self.top_reactors.iter().flatten() {
            if reactor.peer.is_some_and(|p| p.bare_id() <= 0) || reactor.stars > i32::MAX as u64 {
                return Err(Error);
            }
        }
        Ok(())
    }
}
