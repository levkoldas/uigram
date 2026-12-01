//! Bot-eligible per-user boost lookup using the published schema.
use super::{
    GrammersTransport, PeerResolver, io,
    mapping::{input_user, matches_peer},
};
use crate::{
    boost::{
        self, MAX_BOOST_RESPONSE_BYTES, MAX_USER_BOOSTS, NativePage, UserQuery, UserSnapshot,
        UserTransport,
    },
    event::RawFormat,
    model::{BotId, Peer, UserId},
    receipt::{TL_VECTOR, split_tl_bytes},
    transport::{RawResponse, TransportError},
};
use bytes::Bytes;
use grammers_client::tl::{self, Deserializable, Identifiable};
use std::borrow::Cow;
use tokio_util::sync::CancellationToken;

fn invalid() -> TransportError {
    TransportError::Invalid("invalid native boost lookup response or identity".into())
}

pub fn request(
    bot: BotId,
    query: &UserQuery,
    chat: tl::enums::InputPeer,
    user: tl::enums::InputPeer,
) -> Result<tl::functions::premium::GetUserBoosts, TransportError> {
    query.validate(bot)?;
    if !matches_peer(&chat, query.chat) {
        return Err(invalid());
    }
    Ok(tl::functions::premium::GetUserBoosts {
        peer: chat,
        user_id: input_user(user, query.user)?,
    })
}

async fn prepare(
    bot: BotId,
    query: &UserQuery,
    resolver: &dyn PeerResolver,
    cancel: &CancellationToken,
) -> Result<tl::functions::premium::GetUserBoosts, TransportError> {
    query.validate(bot)?;
    let chat = io::resolve(resolver, query.chat, cancel).await?;
    let user = io::resolve(resolver, Peer::User(query.user.0), cancel).await?;
    request(bot, query, chat, user)
}

/// Nonpositive expiry in a lifecycle update is a removal signal, not wall-clock expiry.
pub(crate) fn observed(chat: Peer, raw: &tl::types::Boost) -> Option<boost::Change> {
    let change = project(chat, Cow::Borrowed(raw))?;
    change.validate().ok()?;
    Some(change)
}

fn project(chat: Peer, raw: Cow<'_, tl::types::Boost>) -> Option<boost::Change> {
    let date = raw.date.try_into().ok()?;
    let raw = raw.into_owned();
    Some(boost::Change {
        chat,
        id: boost::Id::Mtproto(raw.id),
        state: if raw.expires <= 0 {
            boost::State::Removed { removed_at: date }
        } else {
            boost::State::Updated {
                added_at: date,
                expires_at: raw.expires as u64,
            }
        },
        details: boost::Details::Mtproto {
            raw_expiration: raw.expires,
            source: boost::NativeSource {
                gift: raw.gift,
                giveaway: raw.giveaway,
                unclaimed: raw.unclaimed,
                user: raw.user_id.map(UserId),
                giveaway_message: raw.giveaway_msg_id,
                used_gift_slug: raw.used_gift_slug,
                multiplier: raw.multiplier,
                stars: raw.stars,
            },
        },
    })
}

fn response_limit() -> TransportError {
    TransportError::Invalid("native boost lookup response exceeds resource bound".into())
}

fn bounded_vector(cursor: &mut tl::Cursor<'_>) -> Result<usize, TransportError> {
    if u32::deserialize(cursor).map_err(|_| invalid())? != TL_VECTOR {
        return Err(invalid());
    }
    let len = u32::deserialize(cursor).map_err(|_| invalid())? as usize;
    if len > MAX_USER_BOOSTS {
        return Err(response_limit());
    }
    Ok(len)
}

fn read_row<T: Deserializable + tl::Serializable, U>(
    bytes: &[u8],
    cursor: &mut tl::Cursor<'_>,
    project: impl FnOnce(T) -> Option<U>,
) -> Result<U, TransportError> {
    let row = io::decode_canonical_row(bytes, cursor).map_err(|_| invalid())?;
    project(row).ok_or_else(invalid)
}

/// Project and retain the complete boxed native boost reply.
pub fn response(query: &UserQuery, bytes: Bytes) -> Result<UserSnapshot, TransportError> {
    query.validate(query.bot)?;
    if bytes.len() > MAX_BOOST_RESPONSE_BYTES {
        return Err(response_limit());
    }
    let mut cursor = tl::Cursor::from_slice(&bytes);
    if u32::deserialize(&mut cursor).map_err(|_| invalid())?
        != tl::types::premium::BoostsList::CONSTRUCTOR_ID
    {
        return Err(invalid());
    }
    let flags = u32::deserialize(&mut cursor).map_err(|_| invalid())?;
    if flags & !1 != 0 {
        return Err(invalid());
    }
    let count = i32::deserialize(&mut cursor)
        .map_err(|_| invalid())?
        .try_into()
        .map_err(|_| invalid())?;
    let len = bounded_vector(&mut cursor)?;
    // Boxed constructor, flags, at least one word of string, date and expiry.
    if len > (bytes.len() - cursor.pos()) / 20 {
        return Err(invalid());
    }
    let mut boosts = Vec::with_capacity(len);
    for _ in 0..len {
        boosts.push(read_row(
            &bytes,
            &mut cursor,
            |tl::enums::Boost::Boost(row)| project(query.chat, Cow::Owned(row)),
        )?);
    }

    let mut tail = &bytes[cursor.pos()..];
    let next_offset = if flags & 1 == 0 {
        None
    } else {
        let (offset, users) = split_tl_bytes(tail).ok_or_else(invalid)?;
        if offset.len() > boost::MAX_NATIVE_OFFSET_BYTES {
            return Err(response_limit());
        }
        tail = users;
        Some(std::str::from_utf8(offset).map_err(|_| invalid())?)
    };
    let mut users = tl::Cursor::from_slice(tail);
    for _ in 0..bounded_vector(&mut users)? {
        // Users are not part of the projection. Check each, then release it.
        read_row(tail, &mut users, |_: tl::enums::User| Some(()))?;
    }
    if users.pos() != tail.len() {
        return Err(invalid());
    }
    let snapshot = UserSnapshot {
        query: query.clone(),
        boosts,
        native_page: Some(NativePage {
            count,
            next_offset: next_offset.map(str::to_owned),
        }),
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    };
    snapshot.validate()?;
    Ok(snapshot)
}

#[async_trait::async_trait]
impl UserTransport for GrammersTransport {
    async fn user_boosts(
        &self,
        query: &UserQuery,
        cancel: &CancellationToken,
    ) -> Result<UserSnapshot, TransportError> {
        query.validate(self.bot)?;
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
        let bytes = io::read(
            io::invoke_wire::<MAX_BOOST_RESPONSE_BYTES, _>(&self.client, &request, None),
            cancel,
        )
        .await?
        .ok_or_else(response_limit)?;
        response(query, bytes)
    }
}
