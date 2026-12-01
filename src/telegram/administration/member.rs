use super::{decode_membership, io, read_membership};
use crate::{
    administration::{
        BasicRole, BasicVisibility, MAX_BASIC_MEMBERS, MemberQuery, MemberSnapshot, MemberState,
        MemberTransport, validate_roster_members,
    },
    event::RawFormat,
    model::{BotId, Peer, UserId},
    receipt::Protocol,
    telegram::{
        GrammersTransport, PeerResolver,
        mapping::matches_peer,
        updates::administration::{basic, channel},
    },
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

pub enum MemberRequest {
    Basic(tl::functions::messages::GetFullChat),
    Channel(tl::functions::channels::GetParticipant),
}
fn invalid() -> TransportError {
    TransportError::Invalid("member response identity, visibility or metadata is invalid".into())
}

/// Basic groups require no access hashes; channel queries require both peers.
pub fn member_request(
    bot: BotId,
    query: &MemberQuery,
    chat: Option<tl::enums::InputPeer>,
    participant: Option<tl::enums::InputPeer>,
) -> Result<MemberRequest, TransportError> {
    query.validate(bot, Protocol::Native)?;
    Ok(match query.chat {
        Peer::Group(chat_id) => {
            if chat.is_some() || participant.is_some() {
                return Err(TransportError::Invalid(
                    "basic member lookup takes no resolved peers".into(),
                ));
            }
            MemberRequest::Basic(tl::functions::messages::GetFullChat { chat_id })
        }
        Peer::Channel(_) => {
            let chat = chat
                .filter(|p| matches_peer(p, query.chat))
                .ok_or_else(invalid)?;
            let participant = participant
                .filter(|p| matches_peer(p, query.participant))
                .ok_or_else(invalid)?;
            let channel = match chat {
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
            MemberRequest::Channel(tl::functions::channels::GetParticipant {
                channel,
                participant,
            })
        }
        _ => unreachable!("validated native lookup"),
    })
}
pub(super) async fn prepare(
    bot: BotId,
    query: &MemberQuery,
    resolver: &dyn PeerResolver,
    cancel: &CancellationToken,
) -> Result<MemberRequest, TransportError> {
    query.validate(bot, Protocol::Native)?;
    if cancel.is_cancelled() {
        return Err(TransportError::Retryable("member lookup cancelled".into()));
    }
    if matches!(query.chat, Peer::Group(_)) {
        return member_request(bot, query, None, None);
    }
    let chat = io::resolve(resolver, query.chat, cancel).await?;
    let participant = io::resolve(resolver, query.participant, cancel).await?;
    member_request(bot, query, Some(chat), Some(participant))
}

fn basic_rows(
    expected: i64,
    raw: &tl::enums::messages::ChatFull,
) -> Result<(&[tl::enums::ChatParticipant], BasicVisibility), TransportError> {
    let tl::enums::messages::ChatFull::Full(full) = raw;
    let tl::enums::ChatFull::Full(full_chat) = &full.full_chat else {
        return Err(invalid());
    };
    if full_chat.id != expected
        || full.chats.len() > MAX_BASIC_MEMBERS
        || full.users.len() > MAX_BASIC_MEMBERS
    {
        return Err(invalid());
    }
    match &full_chat.participants {
        tl::enums::ChatParticipants::Participants(list) => {
            if list.chat_id != expected
                || list.version < 0
                || list.participants.len() > MAX_BASIC_MEMBERS
            {
                return Err(invalid());
            }
            Ok((
                &list.participants,
                BasicVisibility::Complete {
                    version: list.version,
                },
            ))
        }
        tl::enums::ChatParticipants::Forbidden(list) => {
            if list.chat_id != expected {
                return Err(invalid());
            }
            Ok((list.self_participant.as_slice(), BasicVisibility::SelfOnly))
        }
    }
}

pub(super) fn basic_roster(
    expected: i64,
    raw: &tl::enums::messages::ChatFull,
) -> Result<(Vec<crate::administration::BasicMember>, BasicVisibility), TransportError> {
    let (rows, visibility) = basic_rows(expected, raw)?;
    let mut members = Vec::with_capacity(rows.len());
    for row in rows {
        members.push(basic(row).map_err(|_| invalid())?);
    }
    Ok((members, visibility))
}

/// Project and retain a complete `getFullChat` or `getParticipant` reply.
pub fn member_response(
    query: &MemberQuery,
    bytes: bytes::Bytes,
) -> Result<MemberSnapshot, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    let state = match query.chat {
        Peer::Group(expected) => {
            let raw = decode_membership(&bytes, invalid)?;
            let (rows, visibility) = basic_rows(expected, &raw)?;
            let Peer::User(user) = query.participant else {
                return Err(invalid());
            };
            // A lookup from the full basic-group reply must trust the same
            // roster invariants as a roster read, even for other members.
            let mut member = None;
            validate_roster_members(rows, tl::enums::ChatParticipant::user_id, |row| {
                let candidate = basic(row)?;
                let expected = match visibility {
                    BasicVisibility::Complete { .. } => candidate.user,
                    BasicVisibility::SelfOnly => UserId(query.bot.0),
                };
                candidate.validate(expected)?;
                let owner = matches!(candidate.role, BasicRole::Creator);
                if candidate.user == UserId(user) {
                    member = Some(candidate);
                }
                Ok(owner)
            })
            .map_err(|_| invalid())?;
            MemberState::MtprotoBasic { member, visibility }
        }
        Peer::Channel(_) => {
            let tl::enums::channels::ChannelParticipant::Participant(full) =
                decode_membership(&bytes, invalid)?;
            if full.chats.len() > MAX_BASIC_MEMBERS || full.users.len() > MAX_BASIC_MEMBERS {
                return Err(invalid());
            }
            let member = channel(&full.participant).map_err(|_| invalid())?;
            MemberState::MtprotoChannel { member }
        }
        _ => return Err(invalid()),
    };
    let snapshot = MemberSnapshot {
        query: query.clone(),
        state,
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    };
    snapshot.validate().map_err(|_| invalid())?;
    Ok(snapshot)
}
#[async_trait::async_trait]
impl MemberTransport for GrammersTransport {
    async fn get_member(
        &self,
        query: &MemberQuery,
        cancel: &CancellationToken,
    ) -> Result<MemberSnapshot, TransportError> {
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
        let request = prepare(self.bot, query, self.resolver.as_ref(), cancel).await?;
        let bytes = match request {
            MemberRequest::Basic(request) => {
                read_membership(&self.client, &request, cancel).await?
            }
            MemberRequest::Channel(request) => {
                read_membership(&self.client, &request, cancel).await?
            }
        };
        member_response(query, bytes)
    }
}
