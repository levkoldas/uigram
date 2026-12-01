//! Bounded roster observations with explicit protocol and visibility semantics.
use super::{
    BasicMember, BasicRole, BasicVisibility, ChannelMember, ChannelRole, Error, HttpMember,
    HttpStatus, MAX_BASIC_MEMBERS, MAX_MEMBER_RESPONSE_BYTES,
};
use crate::{
    event::RawFormat,
    model::{BotId, MessageId, Peer, UserId},
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use tokio_util::sync::CancellationToken;

/// Local per-request bound; not a promise of access to a complete roster.
pub const MAX_PARTICIPANT_PAGE: u32 = 200;
pub const MAX_PARTICIPANT_QUERY_BYTES: usize = 1024;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ParticipantFilter {
    Recent,
    Administrators,
    /// Native channelParticipantsKicked: banned/removed participants.
    Kicked {
        query: String,
    },
    Bots,
    /// Native channelParticipantsBanned: restricted participants.
    Banned {
        query: String,
    },
    Search {
        query: String,
    },
    Contacts {
        query: String,
    },
    Mentions {
        query: Option<String>,
        thread: Option<MessageId>,
    },
}
impl std::fmt::Debug for ParticipantFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Recent => "Recent",
            Self::Administrators => "Administrators",
            Self::Kicked { .. } => "Kicked",
            Self::Bots => "Bots",
            Self::Banned { .. } => "Banned",
            Self::Search { .. } => "Search",
            Self::Contacts { .. } => "Contacts",
            Self::Mentions { .. } => "Mentions",
        };
        f.debug_struct(name).finish_non_exhaustive()
    }
}
impl ParticipantFilter {
    fn validate(&self) -> bool {
        let query = match self {
            Self::Kicked { query }
            | Self::Banned { query }
            | Self::Search { query }
            | Self::Contacts { query } => Some(query),
            Self::Mentions { query, thread } => {
                if thread.is_some_and(|id| id.0 <= 0) {
                    return false;
                }
                query.as_ref()
            }
            _ => None,
        };
        query.is_none_or(|q| {
            q.len() <= MAX_PARTICIPANT_QUERY_BYTES && !q.chars().any(char::is_control)
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RosterSelection {
    NativeBasic,
    NativeChannel {
        filter: ParticipantFilter,
        offset: u32,
        limit: u32,
        hash: i64,
    },
    /// False omits other administrator bots, but can include the receiving bot.
    HttpAdministrators {
        return_bots: bool,
    },
    HttpCount,
}
impl RosterSelection {
    pub fn protocol(&self) -> Protocol {
        match self {
            Self::NativeBasic | Self::NativeChannel { .. } => Protocol::Native,
            _ => Protocol::BotApi,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterQuery {
    pub bot: BotId,
    pub chat: Peer,
    pub selection: RosterSelection,
}
impl RosterQuery {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.bot.0 <= 0
            || self.bot != bot
            || self.chat.bare_id() <= 0
            || (protocol == Protocol::BotApi && self.chat.bot_api_id().is_none())
        {
            return Err(TransportError::Invalid("invalid roster identity".into()));
        }
        if self.selection.protocol() != protocol {
            return Err(TransportError::Unsupported(
                "roster selection belongs to another protocol".into(),
            ));
        }
        let valid = match &self.selection {
            RosterSelection::NativeBasic => matches!(self.chat, Peer::Group(_)),
            RosterSelection::NativeChannel {
                filter,
                offset,
                limit,
                ..
            } => {
                matches!(self.chat, Peer::Channel(_))
                    && *offset <= i32::MAX as u32
                    && (1..=MAX_PARTICIPANT_PAGE).contains(limit)
                    && filter.validate()
            }
            RosterSelection::HttpAdministrators { .. } => {
                matches!(self.chat, Peer::Group(_) | Peer::Channel(_))
            }
            RosterSelection::HttpCount => true,
        };
        if valid {
            Ok(())
        } else {
            Err(TransportError::Invalid(
                "invalid roster selection, scope or bounds".into(),
            ))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RosterState {
    NativeBasic {
        members: Vec<BasicMember>,
        visibility: BasicVisibility,
    },
    /// Total for the requested filter, not the current page length. An offset
    /// beyond the current count can yield an empty page.
    NativeChannel {
        count: u32,
        members: Vec<ChannelMember>,
    },
    /// A conditional read matched the caller's hash; never an empty roster.
    NativeNotModified,
    HttpAdministrators {
        members: Vec<HttpMember>,
    },
    HttpCount {
        count: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterSnapshot {
    /// Request provenance. Channel/HTTP responses do not independently echo it.
    pub query: RosterQuery,
    pub state: RosterState,
    pub raw: RawResponse,
}
impl RosterSnapshot {
    pub fn validate(&self) -> Result<(), Error> {
        let protocol = self.query.selection.protocol();
        self.query
            .validate(self.query.bot, protocol)
            .map_err(|_| Error)?;
        if self.raw.bytes.is_empty()
            || self.raw.bytes.len() > MAX_MEMBER_RESPONSE_BYTES
            || !matches!(
                (&self.raw.format, protocol),
                (RawFormat::BotApi, Protocol::BotApi)
                    | (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
            )
        {
            return Err(Error);
        }
        Self::validate_state(&self.query, &self.state)
    }

    pub(crate) fn validate_state(query: &RosterQuery, state: &RosterState) -> Result<(), Error> {
        match (&query.selection, state) {
            (
                RosterSelection::NativeBasic,
                RosterState::NativeBasic {
                    members,
                    visibility,
                },
            ) => {
                if members.len() > MAX_BASIC_MEMBERS {
                    return Err(Error);
                }
                match visibility {
                    BasicVisibility::Complete { version } if *version < 0 => return Err(Error),
                    BasicVisibility::SelfOnly
                        if members.len() > 1
                            || members
                                .first()
                                .is_some_and(|m| m.user != UserId(query.bot.0)) =>
                    {
                        return Err(Error);
                    }
                    _ => {}
                }
                validate_roster_members(
                    members,
                    |member| member.user,
                    |member| {
                        member.validate(member.user)?;
                        Ok(matches!(member.role, BasicRole::Creator))
                    },
                )?;
            }
            (
                RosterSelection::NativeChannel {
                    filter,
                    offset,
                    limit,
                    ..
                },
                RosterState::NativeChannel { count, members },
            ) => {
                if *count > i32::MAX as u32
                    || members.len() > (*limit).min(count.saturating_sub(*offset)) as usize
                {
                    return Err(Error);
                }
                validate_roster_members(
                    members,
                    |member| member.peer,
                    |member| {
                        member.validate_lookup(member.peer, query.bot)?;
                        let owner = matches!(member.role, ChannelRole::Creator { .. });
                        if matches!(filter, ParticipantFilter::Administrators)
                            && !owner
                            && !matches!(member.role, ChannelRole::Administrator { .. })
                        {
                            return Err(Error);
                        }
                        Ok(owner)
                    },
                )?;
            }
            (RosterSelection::NativeChannel { hash, .. }, RosterState::NativeNotModified)
                if *hash != 0 => {}
            (
                RosterSelection::HttpAdministrators { .. },
                RosterState::HttpAdministrators { members },
            ) => {
                HttpMember::validate_administrators(members)?;
            }
            (RosterSelection::HttpCount, RosterState::HttpCount { count })
                if *count <= i64::MAX as u64 => {}
            _ => return Err(Error),
        }
        Ok(())
    }
}

/// Validate row roles and allow at most one owner. Strictly monotone identities
/// prove uniqueness directly; otherwise sort the identities only.
pub(crate) fn validate_roster_members<T, K: Ord>(
    members: &[T],
    identity: impl Fn(&T) -> K,
    mut validate_and_is_owner: impl FnMut(&T) -> Result<bool, Error>,
) -> Result<(), Error> {
    let mut has_owner = false;
    let mut previous: Option<K> = None;
    let mut direction = Ordering::Equal;
    let mut monotone = true;
    for member in members {
        if validate_and_is_owner(member)? && std::mem::replace(&mut has_owner, true) {
            return Err(Error);
        }
        if monotone {
            let id = identity(member);
            if let Some(previous) = previous.as_ref() {
                let step = previous.cmp(&id);
                if step == Ordering::Equal {
                    return Err(Error);
                }
                monotone = direction == Ordering::Equal || direction == step;
                direction = step;
            }
            previous = Some(id);
        }
    }
    if !monotone {
        let mut ids: Vec<_> = members.iter().map(identity).collect();
        ids.sort_unstable();
        if ids.array_windows::<2>().any(|[a, b]| a == b) {
            return Err(Error);
        }
    }
    Ok(())
}

impl HttpMember {
    pub(crate) fn validate_administrators(members: &[Self]) -> Result<(), Error> {
        if members.len() > MAX_BASIC_MEMBERS {
            return Err(Error);
        }
        validate_roster_members(
            members,
            |member| member.user,
            |member| {
                member.validate(member.user)?;
                match member.status {
                    HttpStatus::Owner { .. } => Ok(true),
                    HttpStatus::Administrator { .. } | HttpStatus::Unknown { .. } => Ok(false),
                    _ => Err(Error),
                }
            },
        )
    }
}

/// One read without caching, automatic pagination, reconciliation or event emission.
#[async_trait::async_trait]
pub trait RosterTransport: Send + Sync {
    async fn get_roster(
        &self,
        query: &RosterQuery,
        cancel: &CancellationToken,
    ) -> Result<RosterSnapshot, TransportError>;
}
