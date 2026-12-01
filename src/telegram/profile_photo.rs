//! Ordinary user profile-photo reads and origin-aware native reference renewal.
use super::{GrammersTransport, PeerResolver, io, mapping, references};
use crate::{
    event::RawFormat,
    model::{BotId, MediaKind, MediaReference, Peer, UserId},
    profile::photo::{
        self, NativePhoto, Page, Photo, Query, ReadTransport, Selection, Size, StickerSet, Video,
        invalid,
    },
    receipt::Protocol,
    sticker::SetIdRef,
    transport::{RawResponse, TransportError},
};
use grammers_client::{
    Client,
    tl::{self, Deserializable, Identifiable},
};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;

const MAX_ANCILLARY_USERS: usize = 1024;

pub fn request(
    bot: BotId,
    query: &Query,
    owner: tl::enums::InputPeer,
) -> Result<tl::functions::photos::GetUserPhotos, TransportError> {
    query.validate(bot, Protocol::Native)?;
    let user_id = mapping::input_user(owner, query.user)?;
    let (offset, limit, max_id) = match query.selection {
        Selection::Page {
            offset,
            limit,
            before,
        } => (offset as i32, i32::from(limit), before.unwrap_or(0)),
        Selection::Exact { photo_id } => (-1, 1, photo_id),
    };
    Ok(tl::functions::photos::GetUserPhotos {
        user_id,
        offset,
        limit,
        max_id,
    })
}
pub(super) fn raw(
    value: &impl tl::Serializable,
    limit: usize,
) -> Result<RawResponse, TransportError> {
    Ok(RawResponse {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes: io::encoded(value, limit)?,
    })
}
fn number(n: i32) -> Result<u32, TransportError> {
    n.try_into()
        .map_err(|_| invalid("negative profile-photo size or count"))
}
fn bytes(data: &[u8]) -> Result<bytes::Bytes, TransportError> {
    if data.len() > photo::MAX_INLINE_BYTES {
        return Err(invalid("oversized inline profile-photo data"));
    }
    Ok(bytes::Bytes::copy_from_slice(data))
}
fn kind(value: &str) -> Result<String, TransportError> {
    if !photo::label(value) {
        return Err(invalid("invalid profile artwork type"));
    }
    Ok(value.to_owned())
}

/// Bound nested artwork before writing the raw response, including the
/// generated serializer's vector traversal after its sink fills.
pub(super) fn check_representations(
    sizes: &[tl::enums::PhotoSize],
    videos: &[tl::enums::VideoSize],
) -> Result<(), TransportError> {
    if sizes.len() > photo::MAX_REPRESENTATIONS || videos.len() > photo::MAX_REPRESENTATIONS {
        return Err(invalid("too many profile artwork representations"));
    }
    for size in sizes {
        let inline_len = match size {
            tl::enums::PhotoSize::Progressive(v) if v.sizes.len() > photo::MAX_REPRESENTATIONS => {
                return Err(invalid("too many progressive photo sizes"));
            }
            tl::enums::PhotoSize::PhotoCachedSize(v) => v.bytes.len(),
            tl::enums::PhotoSize::PhotoStrippedSize(v) => v.bytes.len(),
            tl::enums::PhotoSize::PhotoPathSize(v) => v.bytes.len(),
            _ => continue,
        };
        if inline_len > photo::MAX_INLINE_BYTES {
            return Err(invalid("oversized inline profile-photo data"));
        }
    }
    for video in videos {
        let color_count = match video {
            tl::enums::VideoSize::Size(_) => continue,
            tl::enums::VideoSize::EmojiMarkup(v) => v.background_colors.len(),
            tl::enums::VideoSize::StickerMarkup(v) => v.background_colors.len(),
        };
        if color_count > 4 {
            return Err(invalid("too many profile artwork colors"));
        }
    }
    Ok(())
}

pub(crate) fn size(value: &tl::enums::PhotoSize) -> Result<Size, TransportError> {
    Ok(match value {
        tl::enums::PhotoSize::Empty(v) => Size::Empty {
            kind: kind(&v.r#type)?,
        },
        tl::enums::PhotoSize::Size(v) => Size::File {
            kind: kind(&v.r#type)?,
            width: number(v.w)?,
            height: number(v.h)?,
            bytes: number(v.size)?,
        },
        tl::enums::PhotoSize::PhotoCachedSize(v) => Size::Cached {
            kind: kind(&v.r#type)?,
            width: number(v.w)?,
            height: number(v.h)?,
            data: bytes(&v.bytes)?,
        },
        tl::enums::PhotoSize::PhotoStrippedSize(v) => Size::Stripped {
            kind: kind(&v.r#type)?,
            data: bytes(&v.bytes)?,
        },
        tl::enums::PhotoSize::Progressive(v) => {
            if v.sizes.len() > photo::MAX_REPRESENTATIONS {
                return Err(invalid("too many progressive photo sizes"));
            }
            Size::Progressive {
                kind: kind(&v.r#type)?,
                width: number(v.w)?,
                height: number(v.h)?,
                bytes: v
                    .sizes
                    .iter()
                    .map(|n| number(*n))
                    .collect::<Result<_, _>>()?,
            }
        }
        tl::enums::PhotoSize::PhotoPathSize(v) => Size::Path {
            kind: kind(&v.r#type)?,
            data: bytes(&v.bytes)?,
        },
    })
}
fn set(value: &tl::enums::InputStickerSet) -> Result<StickerSet, TransportError> {
    let id = match value {
        tl::enums::InputStickerSet::Id(v) => Some(SetIdRef::Native {
            id: v.id,
            access_hash: v.access_hash,
        }),
        tl::enums::InputStickerSet::ShortName(v) => Some(SetIdRef::Name(&v.short_name)),
        _ => None,
    };
    match id {
        Some(id) if id.validate(Protocol::Native).is_ok() => Ok(StickerSet::Known(id.into_owned())),
        _ => raw(value, photo::MAX_INLINE_BYTES).map(StickerSet::Other),
    }
}
pub(crate) fn video(value: &tl::enums::VideoSize) -> Result<Video, TransportError> {
    let colors = |v: &[i32]| -> Result<Vec<u32>, TransportError> {
        if v.len() > 4 {
            return Err(invalid("too many profile artwork colors"));
        }
        v.iter().map(|n| number(*n)).collect()
    };
    Ok(match value {
        tl::enums::VideoSize::Size(v) => Video::File {
            kind: kind(&v.r#type)?,
            width: number(v.w)?,
            height: number(v.h)?,
            bytes: number(v.size)?,
            main_frame_timestamp: v.video_start_ts,
        },
        tl::enums::VideoSize::EmojiMarkup(v) => Video::EmojiMarkup {
            emoji_id: v.emoji_id,
            background_colors: colors(&v.background_colors)?,
        },
        tl::enums::VideoSize::StickerMarkup(v) => Video::StickerMarkup {
            background_colors: colors(&v.background_colors)?,
            set: set(&v.stickerset)?,
            document_id: v.sticker_id,
        },
    })
}
pub(crate) fn photo(bot: BotId, value: &tl::enums::Photo) -> Result<Photo, TransportError> {
    Ok(match value {
        tl::enums::Photo::Empty(v) => Photo::Unavailable { id: v.id },
        tl::enums::Photo::Photo(v) => {
            if v.sizes.len() > photo::MAX_REPRESENTATIONS
                || v.video_sizes
                    .as_ref()
                    .is_some_and(|s| s.len() > photo::MAX_REPRESENTATIONS)
            {
                return Err(invalid("too many profile-photo representations"));
            }
            Photo::Native(NativePhoto {
                reference: MediaReference {
                    bot,
                    kind: MediaKind::Photo,
                    id: v.id,
                    access_hash: v.access_hash,
                    file_reference: bytes(&v.file_reference)?,
                    dc_id: v.dc_id,
                    photo_size: None,
                    origin: None,
                },
                date: u64::from(number(v.date)?),
                has_stickers: v.has_stickers,
                sizes: v.sizes.iter().map(size).collect::<Result<_, _>>()?,
                videos: v
                    .video_sizes
                    .as_ref()
                    .map(|v| v.iter().map(video).collect::<Result<_, _>>())
                    .transpose()?,
            })
        }
    })
}

fn checked_rows<'a>(
    query: &Query,
    value: &'a tl::enums::photos::Photos,
) -> Result<(Option<u32>, &'a [tl::enums::Photo]), TransportError> {
    let (total, photos, users) = match value {
        tl::enums::photos::Photos::Photos(v) => (None, &v.photos, &v.users),
        tl::enums::photos::Photos::Slice(v) => (Some(number(v.count)?), &v.photos, &v.users),
    };
    if !query.accepts_rows(total, photos.len()) || users.len() > MAX_ANCILLARY_USERS {
        return Err(invalid("profile-photo response exceeds requested bounds"));
    }
    if users.iter().any(|user| match user {
        tl::enums::User::User(user) => user.id <= 0,
        tl::enums::User::Empty(user) => user.id <= 0,
    }) {
        return Err(invalid("invalid ancillary user identity"));
    }
    Ok((total, photos))
}

fn response_limit() -> TransportError {
    invalid("profile-photo response exceeds resource bound")
}

/// Project and retain the complete boxed native photo page.
pub fn response(query: &Query, bytes: bytes::Bytes) -> Result<Page, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    if bytes.len() > photo::MAX_RESPONSE_BYTES {
        return Err(response_limit());
    }
    let malformed = || invalid("malformed or noncanonical native profile-photo response");
    let mut cursor = tl::Cursor::from_slice(&bytes);
    let total = match u32::deserialize(&mut cursor).map_err(|_| malformed())? {
        tl::types::photos::Photos::CONSTRUCTOR_ID => None,
        tl::types::photos::PhotosSlice::CONSTRUCTOR_ID => Some(number(
            i32::deserialize(&mut cursor).map_err(|_| malformed())?,
        )?),
        _ => return Err(malformed()),
    };
    let count = io::boxed_vector_count(&mut cursor).ok_or_else(malformed)?;
    if !query.accepts_rows(total, count) {
        return Err(invalid("profile-photo response exceeds requested bounds"));
    }
    // Even photoEmpty needs its constructor and a signed long ID.
    if count > (bytes.len() - cursor.pos()) / 12 {
        return Err(malformed());
    }
    let mut photos = Vec::with_capacity(count);
    for _ in 0..count {
        let row = io::decode_canonical_row(&bytes, &mut cursor).map_err(|_| malformed())?;
        photos.push(photo(query.bot, &row)?);
    }
    let users = io::boxed_vector_count(&mut cursor).ok_or_else(malformed)?;
    if users > MAX_ANCILLARY_USERS {
        return Err(invalid("profile-photo response exceeds requested bounds"));
    }
    // userEmpty is also a constructor followed by a signed long ID.
    if users > (bytes.len() - cursor.pos()) / 12 {
        return Err(malformed());
    }
    for _ in 0..users {
        let id = match io::decode_canonical_row(&bytes, &mut cursor).map_err(|_| malformed())? {
            tl::enums::User::User(user) => user.id,
            tl::enums::User::Empty(user) => user.id,
        };
        if id <= 0 {
            return Err(invalid("invalid ancillary user identity"));
        }
    }
    if cursor.pos() != bytes.len() {
        return Err(malformed());
    }
    let page = Page {
        query: query.clone(),
        total,
        photos,
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    };
    page.validate()?;
    Ok(page)
}

fn renew(
    query: &Query,
    value: &tl::enums::photos::Photos,
    old: &MediaReference,
) -> Result<MediaReference, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    if query.selection != (Selection::Exact { photo_id: old.id })
        || !photo::reference_valid(old, query.bot)
    {
        return Err(invalid(
            "profile renewal requires its exact native photo query",
        ));
    }
    let (_, photos) = checked_rows(query, value)?;
    let [row @ tl::enums::Photo::Photo(raw)] = photos else {
        return Err(invalid(
            "profile photo is unavailable under current visibility",
        ));
    };
    if raw.id != old.id {
        return Err(invalid(
            "exact profile-photo lookup returned a different photo",
        ));
    }
    let Photo::Native(mut photo) = photo(query.bot, row)? else {
        unreachable!("matched a native photo");
    };
    if !photo.validate(query.bot) {
        return Err(invalid("invalid profile-photo observation"));
    }
    photo.check_renewal(old)?;
    photo.reference.photo_size.clone_from(&old.photo_size);
    Ok(photo.reference)
}

async fn prepare(
    peers: &dyn PeerResolver,
    bot: BotId,
    query: &Query,
    cancel: &CancellationToken,
) -> Result<tl::functions::photos::GetUserPhotos, TransportError> {
    query.validate(bot, Protocol::Native)?;
    let owner = io::resolve(peers, Peer::User(query.user.0), cancel).await?;
    request(bot, query, owner)
}
#[async_trait::async_trait]
impl ReadTransport for GrammersTransport {
    async fn profile_photos(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Page, TransportError> {
        query.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| invalid("adapter closed"))
            },
            cancel,
        )
        .await?;
        let request = prepare(self.resolver.as_ref(), self.bot, query, cancel).await?;
        let bytes = io::read(
            io::invoke_wire::<{ photo::MAX_RESPONSE_BYTES }, _>(&self.client, &request, None),
            cancel,
        )
        .await?
        .ok_or_else(response_limit)?;
        response(query, bytes)
    }
}

/// Bounded explicit photo-to-owner bindings, with the transport's previous source
/// retained for all unbound references. This avoids inventing message origins.
pub struct ReferenceSource {
    bot: BotId,
    client: Client,
    peers: Arc<dyn PeerResolver>,
    owners: BTreeMap<i64, UserId>,
    fallback: Arc<dyn references::Refresher>,
    cancel: CancellationToken,
}
impl ReferenceSource {
    pub fn new(
        transport: &GrammersTransport,
        owners: BTreeMap<i64, UserId>,
    ) -> Result<Self, TransportError> {
        if transport.bot.0 <= 0
            || owners.len() > 1024
            || owners.iter().any(|(id, user)| *id <= 0 || user.0 <= 0)
        {
            return Err(invalid("invalid profile-photo reference bindings"));
        }
        Ok(Self {
            bot: transport.bot,
            client: transport.client.clone(),
            peers: transport.resolver.clone(),
            owners,
            fallback: transport.reference_source.clone(),
            cancel: CancellationToken::new(),
        })
    }
    pub fn with_cancellation(mut self, cancel: CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }
}
#[async_trait::async_trait]
impl references::Refresher for ReferenceSource {
    async fn refresh(&self, old: &MediaReference) -> Result<MediaReference, TransportError> {
        if old.bot != self.bot {
            return Err(invalid("profile reference belongs to another bot"));
        }
        let owner = self
            .owners
            .get(&old.id)
            .filter(|_| old.kind == MediaKind::Photo && old.origin.is_none());
        let Some(user) = owner else {
            return io::read(self.fallback.refresh(old), &self.cancel).await;
        };
        if !photo::reference_valid(old, self.bot) {
            return Err(invalid("invalid profile reference"));
        }
        let query = Query {
            bot: self.bot,
            protocol: Protocol::Native,
            user: *user,
            selection: Selection::Exact { photo_id: old.id },
        };
        // The reference cache owns refresh admission. Reacquiring transport permits
        // here could deadlock when every admitted send needs reference renewal.
        let request = prepare(self.peers.as_ref(), self.bot, &query, &self.cancel).await?;
        let value = io::read(
            io::invoke_canonical::<{ photo::MAX_RESPONSE_BYTES }, _>(&self.client, &request),
            &self.cancel,
        )
        .await?;
        renew(&query, &value, old)
    }
}
