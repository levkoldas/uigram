use super::{MAX_RESPONSE_BYTES, Reference};
use crate::{
    event::{RawFormat, RawUpdate},
    model::{Peer, ValidationError},
};
use serde::{Deserialize, Serialize};

const MAX_PROJECTED_BYTES: usize = MAX_RESPONSE_BYTES * 4 + 32768;

/// A story shared in a message. HTTP supplies only its owner and ID; absence of
/// native metadata is preserved, including whether this was a mention.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shared {
    pub reference: Reference,
    pub via_mention: Option<bool>,
    pub state: Option<State>,
    /// The containing message's text, distinct from the story's own caption.
    pub text: crate::text::Received,
}

/// An account-wide native notification, not a message in the owner's private chat.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Update {
    pub reference: Reference,
    pub state: State,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum State {
    Deleted,
    Skipped {
        posted_at: i32,
        expires_at: i32,
        close_friends: bool,
        live: bool,
    },
    Available(Box<Details>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MediaKind {
    Photo {
        id: i64,
    },
    Video {
        id: i64,
    },
    /// Includes empty or future media. Decode `Details::raw` for the exact value.
    Other {
        constructor: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Forward {
    pub modified: bool,
    pub from: Option<Peer>,
    pub from_name: Option<String>,
    pub story_id: Option<i32>,
}

/// Received fields are observations. A minimal snapshot must not overwrite a
/// previously complete one as though missing metadata meant cleared metadata.
/// Exact media, privacy, areas, views, reactions, albums and music remain in raw.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Details {
    pub posted_at: i32,
    pub expires_at: i32,
    pub minimal: bool,
    pub pinned: bool,
    pub public: bool,
    pub close_friends: bool,
    pub protected: bool,
    pub edited: bool,
    pub contacts: bool,
    pub selected_contacts: bool,
    pub outgoing: bool,
    pub from: Option<Peer>,
    pub forwarded: Option<Forward>,
    pub caption: Option<crate::text::Received>,
    pub media: MediaKind,
    /// Complete TL StoryItem enum, including its constructor, at the recorded layer.
    pub raw: RawUpdate,
}

fn invalid() -> ValidationError {
    ValidationError::Story("invalid received story identity or resource bounds")
}
impl State {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.validate_fields()?;
        if matches!(self, Self::Available(_)) {
            crate::codec::check_size(self, MAX_PROJECTED_BYTES).map_err(|_| invalid())?;
        }
        Ok(())
    }

    fn validate_fields(&self) -> Result<(), ValidationError> {
        let dates = match self {
            Self::Deleted => None,
            Self::Skipped {
                posted_at,
                expires_at,
                ..
            } => Some((*posted_at, *expires_at)),
            Self::Available(v) => {
                if v.from.is_some_and(|p| p.bare_id() <= 0)
                    || v.forwarded.as_ref().is_some_and(|f| {
                        f.from.is_some_and(|p| p.bare_id() <= 0)
                            || f.story_id.is_some_and(|id| id <= 0)
                    })
                    || !matches!(v.raw.format, RawFormat::Mtproto { layer } if layer > 0)
                    || v.raw.bytes.len() < 4
                    || v.raw.bytes.len() > MAX_RESPONSE_BYTES
                    || matches!(
                        v.media,
                        MediaKind::Photo { id: 0 } | MediaKind::Video { id: 0 }
                    )
                {
                    return Err(invalid());
                }
                if let Some(caption) = &v.caption {
                    caption.validate_ranges()?;
                }
                Some((v.posted_at, v.expires_at))
            }
        };
        if dates.is_some_and(|(start, end)| start < 0 || end < start) {
            return Err(invalid());
        }
        Ok(())
    }
}
impl Update {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.reference.validate().map_err(|_| invalid())?;
        self.state.validate()
    }
}
impl Shared {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.reference.validate().map_err(|_| invalid())?;
        if let Some(state) = &self.state {
            // The size check below already covers the nested state.
            state.validate_fields()?;
        }
        self.text.validate_ranges()?;
        crate::codec::check_size(self, MAX_PROJECTED_BYTES).map_err(|_| invalid())
    }
}
