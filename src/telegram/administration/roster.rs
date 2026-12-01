use super::{decode_membership, io, member::basic_roster, membership_limit, read_membership};
use crate::{
    administration::{
        MAX_BASIC_MEMBERS, ParticipantFilter, RosterQuery, RosterSelection, RosterSnapshot,
        RosterState, RosterTransport,
    },
    event::RawFormat,
    model::BotId,
    receipt::{Protocol, TL_VECTOR},
    telegram::{
        GrammersTransport, PeerResolver, mapping::matches_peer, updates::administration::channel,
    },
    transport::{RawResponse, TransportError},
};
use grammers_client::tl::{self, Deserializable, Identifiable};
use tokio_util::sync::CancellationToken;

pub enum RosterRequest {
    Basic(tl::functions::messages::GetFullChat),
    Channel(tl::functions::channels::GetParticipants),
}
fn invalid() -> TransportError {
    TransportError::Invalid("invalid native roster response or identity".into())
}

pub fn roster_request(
    bot: BotId,
    query: &RosterQuery,
    chat: Option<tl::enums::InputPeer>,
) -> Result<RosterRequest, TransportError> {
    query.validate(bot, Protocol::Native)?;
    request(query, chat)
}

fn request(
    query: &RosterQuery,
    chat: Option<tl::enums::InputPeer>,
) -> Result<RosterRequest, TransportError> {
    Ok(match &query.selection {
        RosterSelection::NativeBasic => {
            if chat.is_some() {
                return Err(invalid());
            }
            RosterRequest::Basic(tl::functions::messages::GetFullChat {
                chat_id: query.chat.bare_id(),
            })
        }
        RosterSelection::NativeChannel {
            filter,
            offset,
            limit,
            hash,
        } => {
            let peer = chat
                .filter(|p| matches_peer(p, query.chat))
                .ok_or_else(invalid)?;
            let channel = match peer {
                tl::enums::InputPeer::Channel(v) => tl::types::InputChannel {
                    channel_id: v.channel_id,
                    access_hash: v.access_hash,
                }
                .into(),
                tl::enums::InputPeer::ChannelFromMessage(v) => tl::types::InputChannelFromMessage {
                    peer: v.peer,
                    msg_id: v.msg_id,
                    channel_id: v.channel_id,
                }
                .into(),
                _ => return Err(invalid()),
            };
            let filter = match filter {
                ParticipantFilter::Recent => {
                    tl::enums::ChannelParticipantsFilter::ChannelParticipantsRecent
                }
                ParticipantFilter::Administrators => {
                    tl::enums::ChannelParticipantsFilter::ChannelParticipantsAdmins
                }
                ParticipantFilter::Bots => {
                    tl::enums::ChannelParticipantsFilter::ChannelParticipantsBots
                }
                ParticipantFilter::Kicked { query } => {
                    tl::types::ChannelParticipantsKicked { q: query.clone() }.into()
                }
                ParticipantFilter::Banned { query } => {
                    tl::types::ChannelParticipantsBanned { q: query.clone() }.into()
                }
                ParticipantFilter::Search { query } => {
                    tl::types::ChannelParticipantsSearch { q: query.clone() }.into()
                }
                ParticipantFilter::Contacts { query } => {
                    tl::types::ChannelParticipantsContacts { q: query.clone() }.into()
                }
                ParticipantFilter::Mentions { query, thread } => {
                    tl::types::ChannelParticipantsMentions {
                        q: query.clone(),
                        top_msg_id: thread.map(|id| id.0),
                    }
                    .into()
                }
            };
            RosterRequest::Channel(tl::functions::channels::GetParticipants {
                channel,
                filter,
                offset: *offset as i32,
                limit: *limit as i32,
                hash: *hash,
            })
        }
        _ => unreachable!("validated native roster"),
    })
}

async fn prepare(
    query: &RosterQuery,
    resolver: &dyn PeerResolver,
    cancel: &CancellationToken,
) -> Result<RosterRequest, TransportError> {
    if cancel.is_cancelled() {
        return Err(TransportError::Retryable("roster read cancelled".into()));
    }
    let chat = if matches!(query.selection, RosterSelection::NativeBasic) {
        None
    } else {
        Some(io::resolve(resolver, query.chat, cancel).await?)
    };
    request(query, chat)
}

/// Project and retain a complete `getFullChat` or `getParticipants` reply.
pub fn roster_response(
    query: &RosterQuery,
    bytes: bytes::Bytes,
) -> Result<RosterSnapshot, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    project(query, bytes)
}

fn project(query: &RosterQuery, bytes: bytes::Bytes) -> Result<RosterSnapshot, TransportError> {
    let state = match &query.selection {
        RosterSelection::NativeBasic => {
            let raw = decode_membership(&bytes, invalid)?;
            let (members, visibility) = basic_roster(query.chat.bare_id(), &raw)?;
            RosterState::NativeBasic {
                members,
                visibility,
            }
        }
        RosterSelection::NativeChannel { offset, limit, .. } => {
            channel_page(&bytes, *offset, *limit)?
        }
        _ => return Err(invalid()),
    };
    RosterSnapshot::validate_state(query, &state).map_err(|_| invalid())?;
    Ok(RosterSnapshot {
        query: query.clone(),
        state,
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    })
}

fn channel_page(bytes: &[u8], offset: u32, limit: u32) -> Result<RosterState, TransportError> {
    if bytes.len() > crate::administration::MAX_MEMBER_RESPONSE_BYTES {
        return Err(membership_limit());
    }
    let mut cursor = tl::Cursor::from_slice(bytes);
    let state = match u32::deserialize(&mut cursor).map_err(|_| invalid())? {
        tl::types::channels::ChannelParticipantsNotModified::CONSTRUCTOR_ID => {
            RosterState::NativeNotModified
        }
        tl::types::channels::ChannelParticipants::CONSTRUCTOR_ID => {
            let count = i32::deserialize(&mut cursor)
                .ok()
                .and_then(|count| u32::try_from(count).ok())
                .ok_or_else(invalid)?;
            let max_rows = limit.min(count.saturating_sub(offset)) as usize;
            let len = vector_len(&mut cursor, max_rows)?;
            // Every boxed participant needs at least a constructor word.
            if len > (bytes.len() - cursor.pos()) / 4 {
                return Err(invalid());
            }
            let mut members = Vec::with_capacity(len);
            for _ in 0..len {
                let row = io::decode_canonical_row(bytes, &mut cursor).map_err(|_| invalid())?;
                members.push(channel(&row).map_err(|_| invalid())?);
            }
            // Side tables are evidence in the retained reply, not projected
            // members. Check each entry and release it before reading the next.
            for _ in 0..vector_len(&mut cursor, MAX_BASIC_MEMBERS)? {
                io::decode_canonical_row::<tl::enums::Chat>(bytes, &mut cursor)
                    .map_err(|_| invalid())?;
            }
            for _ in 0..vector_len(&mut cursor, MAX_BASIC_MEMBERS)? {
                io::decode_canonical_row::<tl::enums::User>(bytes, &mut cursor)
                    .map_err(|_| invalid())?;
            }
            RosterState::NativeChannel { count, members }
        }
        _ => return Err(invalid()),
    };
    if cursor.pos() != bytes.len() {
        return Err(invalid());
    }
    Ok(state)
}

fn vector_len(cursor: &mut tl::Cursor<'_>, max: usize) -> Result<usize, TransportError> {
    let tag = u32::deserialize(cursor).map_err(|_| invalid())?;
    let len = u32::deserialize(cursor).map_err(|_| invalid())? as usize;
    if tag != TL_VECTOR || len > max {
        return Err(invalid());
    }
    Ok(len)
}

#[async_trait::async_trait]
impl RosterTransport for GrammersTransport {
    async fn get_roster(
        &self,
        query: &RosterQuery,
        cancel: &CancellationToken,
    ) -> Result<RosterSnapshot, TransportError> {
        query.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| TransportError::Retryable("adapter closed".into()))
            },
            cancel,
        )
        .await?;
        let request = prepare(query, self.resolver.as_ref(), cancel).await?;
        let bytes = match request {
            RosterRequest::Basic(request) => {
                read_membership(&self.client, &request, cancel).await?
            }
            RosterRequest::Channel(request) => {
                read_membership(&self.client, &request, cancel).await?
            }
        };
        project(query, bytes)
    }
}
