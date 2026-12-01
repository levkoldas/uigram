//! Native link-sharing themes through the published layer-233 schema.
use super::{GrammersTransport, io, mapping};
use crate::{
    event::RawFormat,
    model::{BotId, Peer, UserId},
    profile::theme::{self, *},
    reaction::CustomEmojiId,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use grammers_client::{
    Client,
    tl::{self, Identifiable},
};
use tokio_util::sync::CancellationToken;

pub enum NativeRequest {
    Backdrops(tl::functions::messages::GetShareThemeBackdrops),
    User(tl::functions::users::GetFullUser),
    Group(tl::functions::messages::GetFullChat),
    Channel(tl::functions::channels::GetFullChannel),
}

pub fn request(
    bot: BotId,
    query: &Query,
    resolved: Option<tl::enums::InputPeer>,
) -> Result<NativeRequest, TransportError> {
    query.validate(bot, Protocol::Native)?;
    Ok(match query.request {
        Request::Backdrops { hash } if resolved.is_none() => {
            NativeRequest::Backdrops(tl::functions::messages::GetShareThemeBackdrops {
                hash: hash.unwrap_or(0),
            })
        }
        Request::Profile {
            peer: Peer::Group(chat_id),
        } if resolved.is_none() => {
            NativeRequest::Group(tl::functions::messages::GetFullChat { chat_id })
        }
        Request::Profile { peer } => {
            let resolved = resolved
                .filter(|v| mapping::matches_peer(v, peer))
                .ok_or_else(invalid)?;
            match peer {
                Peer::User(id) => NativeRequest::User(tl::functions::users::GetFullUser {
                    id: mapping::input_user(resolved, UserId(id))?,
                }),
                Peer::Channel(_) => {
                    let channel = match resolved {
                        tl::enums::InputPeer::Channel(v) => tl::types::InputChannel {
                            channel_id: v.channel_id,
                            access_hash: v.access_hash,
                        }
                        .into(),
                        tl::enums::InputPeer::ChannelFromMessage(v) => {
                            tl::types::InputChannelFromMessage {
                                peer: v.peer,
                                msg_id: v.msg_id,
                                channel_id: v.channel_id,
                            }
                            .into()
                        }
                        _ => return Err(invalid()),
                    };
                    NativeRequest::Channel(tl::functions::channels::GetFullChannel { channel })
                }
                _ => return Err(invalid()),
            }
        }
        _ => return Err(invalid()),
    })
}

/// Decode a received theme. Input-only gift selectors are not full observations.
pub fn theme(bot: BotId, value: &tl::enums::ShareTheme) -> Result<Theme, TransportError> {
    let theme = project_theme(bot, value)?;
    theme.validate(bot, Protocol::Native)?;
    Ok(theme)
}

fn project_theme(bot: BotId, value: &tl::enums::ShareTheme) -> Result<Theme, TransportError> {
    Ok(match value {
        tl::enums::ShareTheme::Default => Theme::Default,
        tl::enums::ShareTheme::EmojiBackdrop(v) => Theme::Emoji {
            backdrop_id: v.backdrop_id,
            emojis: v
                .emojis
                .as_ref()
                .map(|emojis| {
                    if emojis.len() > MAX_EMOJIS {
                        return Err(invalid());
                    }
                    emojis
                        .iter()
                        .map(|e| match e {
                            tl::enums::Reaction::Emoji(v) => Ok(Emoji::Regular(v.emoticon.clone())),
                            tl::enums::Reaction::CustomEmoji(v) => {
                                Ok(Emoji::Custom(CustomEmojiId::Mtproto(v.document_id)))
                            }
                            _ => Err(invalid()),
                        })
                        .collect::<Result<_, TransportError>>()
                })
                .transpose()?,
        },
        tl::enums::ShareTheme::Gift(v) => {
            let crate::gift::Gift::Unique(gift) = super::gift::gift(bot, &v.stargift)? else {
                return Err(invalid());
            };
            Theme::UniqueGift(gift)
        }
        _ => return Err(invalid()),
    })
}

fn peer_error(error: io::FullPeerError) -> TransportError {
    match error {
        io::FullPeerError::Framing => io::unusable_read(),
        io::FullPeerError::Count => invalid(),
    }
}

/// Project a complete canonical reply and retain its exact wire bytes.
pub fn response(query: &Query, bytes: bytes::Bytes) -> Result<Snapshot, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(invalid());
    }
    let data = match &query.request {
        Request::Backdrops { .. } => {
            let value = io::decode_canonical(&bytes).map_err(|_| io::unusable_read())?;
            match value {
                tl::enums::ShareThemeBackdrops::NotModified => Data::NotModified,
                tl::enums::ShareThemeBackdrops::Backdrops(v) => {
                    if v.backdrops.len() > MAX_BACKDROPS {
                        return Err(invalid());
                    }
                    let color = |v: i32| u32::try_from(v).map_err(|_| invalid());
                    let backdrops = v
                        .backdrops
                        .into_iter()
                        .map(|v| {
                            let tl::enums::ShareThemeBackdropOption::Option(v) = v;
                            Ok(Backdrop {
                                id: v.backdrop_id,
                                name: v.name,
                                colors: Colors {
                                    center: color(v.center_color)?,
                                    edge: color(v.edge_color)?,
                                    pattern: color(v.pattern_color)?,
                                    text: color(v.text_color)?,
                                },
                            })
                        })
                        .collect::<Result<_, TransportError>>()?;
                    Data::Backdrops {
                        hash: Some(v.hash),
                        backdrops,
                    }
                }
            }
        }
        Request::Profile {
            peer: Peer::User(id),
        } => {
            let (tl::enums::UserFull::Full(user), peers) =
                io::FullPeerRows::decode(&bytes, tl::types::users::UserFull::CONSTRUCTOR_ID)
                    .map_err(peer_error)?;
            if user.id != *id {
                return Err(invalid());
            }
            peers.validate().map_err(peer_error)?;
            Data::Profile {
                theme: user
                    .share_theme
                    .as_ref()
                    .map(|v| project_theme(query.bot, v))
                    .transpose()?,
            }
        }
        Request::Profile { peer } => {
            let (full, peers) =
                io::FullPeerRows::decode(&bytes, tl::types::messages::ChatFull::CONSTRUCTOR_ID)
                    .map_err(peer_error)?;
            let observed = match (&full, peer) {
                (tl::enums::ChatFull::Full(v), Peer::Group(id)) if v.id == *id => None,
                (tl::enums::ChatFull::ChannelFull(v), Peer::Channel(id)) if v.id == *id => {
                    v.share_theme.as_ref()
                }
                _ => return Err(invalid()),
            };
            peers.validate().map_err(peer_error)?;
            Data::Profile {
                theme: observed.map(|v| project_theme(query.bot, v)).transpose()?,
            }
        }
    };
    let snapshot = Snapshot {
        query: query.clone(),
        data,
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

async fn invoke(client: &Client, request: &NativeRequest) -> Result<bytes::Bytes, TransportError> {
    let bytes = match request {
        NativeRequest::Backdrops(r) => {
            io::invoke_wire::<MAX_RESPONSE_BYTES, _>(client, r, None).await
        }
        NativeRequest::User(r) => io::invoke_wire::<MAX_RESPONSE_BYTES, _>(client, r, None).await,
        NativeRequest::Group(r) => io::invoke_wire::<MAX_RESPONSE_BYTES, _>(client, r, None).await,
        NativeRequest::Channel(r) => {
            io::invoke_wire::<MAX_RESPONSE_BYTES, _>(client, r, None).await
        }
    }?;
    bytes.ok_or_else(invalid)
}

#[async_trait::async_trait]
impl Transport for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn query_share_theme(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError> {
        query.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async { self.permits.acquire().await.map_err(|_| invalid()) },
            cancel,
        )
        .await?;
        let peer = match query.request {
            Request::Profile {
                peer: peer @ (Peer::User(_) | Peer::Channel(_)),
            } => Some(io::resolve(self.resolver.as_ref(), peer, cancel).await?),
            _ => None,
        };
        let request = request(self.bot, query, peer)?;
        let value = io::read(invoke(&self.client, &request), cancel)
            .await
            .map_err(theme::read_error)?;
        response(query, value)
    }
}
