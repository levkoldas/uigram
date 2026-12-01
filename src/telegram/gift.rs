//! Gift reads through the published Grammers schema, with exact business routing.
use super::{BorrowedCall, GrammersTransport, ScopedCall, io, mapping};
use crate::{
    business::Account,
    event::RawFormat,
    gift::{self, *},
    model::{BotId, MessageId},
    receipt::{Protocol, split_tl_bytes},
    transport::{RawResponse, TransportError},
};
use bytes::Bytes;
use grammers_client::{
    Client,
    tl::{self, Deserializable, Identifiable, Serializable},
};
use std::borrow::Cow;
use tokio_util::sync::CancellationToken;

pub fn can_send_request(
    bot: BotId,
    query: &Query,
) -> Result<tl::functions::payments::CheckCanSendGift, TransportError> {
    query.validate(bot, Protocol::Native)?;
    let Request::CanSend {
        gift: Id::Native(gift_id),
    } = query.request
    else {
        return Err(invalid());
    };
    Ok(tl::functions::payments::CheckCanSendGift { gift_id })
}

pub fn can_send_response(query: &Query, bytes: Bytes) -> Result<Snapshot, TransportError> {
    can_send_request(query.bot, query)?;
    check_response_size(&bytes)?;
    let value = io::decode_canonical(&bytes).map_err(|_| io::unusable_read())?;
    let data = Data::CanSend(match value {
        tl::enums::payments::CheckCanSendGiftResult::Ok => SendEligibility::Allowed,
        tl::enums::payments::CheckCanSendGiftResult::Fail(v) => SendEligibility::Denied {
            reason: project_message(Cow::Owned(v.reason))?,
        },
    });
    snapshot(query, data, bytes)
}

pub fn unique_request(
    bot: BotId,
    query: &Query,
) -> Result<tl::functions::payments::GetUniqueStarGift, TransportError> {
    query.validate(bot, Protocol::Native)?;
    let Request::Unique { name } = &query.request else {
        return Err(invalid());
    };
    Ok(tl::functions::payments::GetUniqueStarGift { slug: name.clone() })
}

pub fn catalog_request(
    bot: BotId,
    query: &Query,
) -> Result<tl::functions::payments::GetStarGifts, TransportError> {
    query.validate(bot, Protocol::Native)?;
    let Request::Catalog { hash } = query.request else {
        return Err(invalid());
    };
    Ok(tl::functions::payments::GetStarGifts {
        hash: hash.unwrap_or(0),
    })
}
pub fn inventory_request(
    bot: BotId,
    query: &Query,
    resolved: tl::enums::InputPeer,
) -> Result<tl::functions::payments::GetSavedStarGifts, TransportError> {
    query.validate(bot, Protocol::Native)?;
    let Request::Inventory {
        owner,
        filters: Filters::Native(f),
        offset,
        limit,
    } = &query.request
    else {
        return Err(invalid());
    };
    if !mapping::matches_peer(&resolved, owner.peer()) {
        return Err(invalid());
    }
    Ok(tl::functions::payments::GetSavedStarGifts {
        exclude_unsaved: f.exclude_unsaved,
        exclude_saved: f.exclude_saved,
        exclude_unlimited: f.exclude_unlimited,
        exclude_unique: f.exclude_unique,
        sort_by_value: f.sort_by_value,
        exclude_upgradable: f.exclude_upgradable,
        exclude_unupgradable: f.exclude_unupgradable,
        peer_color_available: f.peer_color_available,
        exclude_hosted: f.exclude_hosted,
        peer: resolved,
        collection_id: f.collection_id,
        offset: offset.clone(),
        limit: i32::from(*limit),
    })
}
pub fn authorize(
    account: &Account,
    connection: &tl::types::BotBusinessConnection,
) -> Result<(), TransportError> {
    account.validate(Protocol::Native)?;
    super::business::validate(connection)?;
    if connection.connection_id != account.connection.as_str()
        || connection.user_id != account.owner.0
    {
        return Err(invalid());
    }
    if connection.disabled
        || !connection.rights.as_ref().is_some_and(|r| {
            let tl::enums::BusinessBotRights::Rights(r) = r;
            r.view_gifts
        })
    {
        return Err(TransportError::Forbidden(
            "business gift inventory access denied".into(),
        ));
    }
    Ok(())
}
fn check_response_size(bytes: &[u8]) -> Result<(), TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(response_limit());
    }
    Ok(())
}

fn snapshot(query: &Query, data: Data, bytes: Bytes) -> Result<Snapshot, TransportError> {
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

fn response_limit() -> TransportError {
    TransportError::Invalid("native response exceeds resource bound".into())
}

fn encode_component(value: &impl Serializable) -> Result<RawResponse, TransportError> {
    Ok(RawResponse {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes: io::encoded(value, MAX_RESPONSE_BYTES)?,
    })
}
fn number<T: TryFrom<i64>>(v: impl Into<i64>) -> Result<T, TransportError> {
    v.into().try_into().map_err(|_| invalid())
}
fn pair<A, B>(a: Option<A>, b: Option<B>) -> Result<Option<(A, B)>, TransportError> {
    match (a, b) {
        (None, None) => Ok(None),
        (Some(a), Some(b)) => Ok(Some((a, b))),
        _ => Err(invalid()),
    }
}
fn availability(
    a: Option<i32>,
    b: Option<i32>,
    flag: bool,
) -> Result<Option<Availability>, TransportError> {
    let value = pair(a, b)?
        .map(|(total, remaining)| {
            Ok(Availability {
                total: number(total)?,
                remaining: number(remaining)?,
            })
        })
        .transpose()?;
    if value.is_some() != flag {
        return Err(invalid());
    }
    Ok(value)
}
fn visual(bot: BotId, document: &tl::enums::Document) -> Result<Visual, TransportError> {
    match document {
        tl::enums::Document::Empty(v) => Ok(Visual::Unavailable { id: v.id }),
        _ => super::sticker::sticker(bot, document)
            .map(|s| Visual::Sticker(Box::new(s)))
            .map_err(|_| invalid()),
    }
}
pub(super) fn message(v: &tl::enums::TextWithEntities) -> Result<GiftText, TransportError> {
    project_message(Cow::Borrowed(v))
}

fn project_message(v: Cow<'_, tl::enums::TextWithEntities>) -> Result<GiftText, TransportError> {
    let tl::enums::TextWithEntities::Entities(t) = v.as_ref();
    if t.entities.len() > 1024 || !text(&t.text, true) {
        return Err(invalid());
    }
    let entities = Some(encode_component(v.as_ref())?);
    let text = match v {
        Cow::Borrowed(tl::enums::TextWithEntities::Entities(t)) => t.text.clone(),
        Cow::Owned(tl::enums::TextWithEntities::Entities(t)) => t.text,
    };
    Ok(GiftText { text, entities })
}
fn rarity(v: &tl::enums::StarGiftAttributeRarity) -> Result<Rarity, TransportError> {
    use tl::enums::StarGiftAttributeRarity as R;
    let (per_mille, kind) = match v {
        R::Rarity(v) => (Some(number(v.permille)?), None),
        R::Uncommon => (None, Some("uncommon")),
        R::Rare => (None, Some("rare")),
        R::Epic => (None, Some("epic")),
        R::Legendary => (None, Some("legendary")),
    };
    Ok(Rarity {
        per_mille,
        kind: kind.map(str::to_owned),
    })
}
fn attribute(bot: BotId, v: &tl::enums::StarGiftAttribute) -> Result<Attribute, TransportError> {
    use tl::enums::StarGiftAttribute as A;
    Ok(match v {
        A::Model(v) => Attribute::Model {
            name: v.name.clone(),
            sticker: visual(bot, &v.document)?,
            rarity: rarity(&v.rarity)?,
            crafted: Some(v.crafted),
        },
        A::Pattern(v) => Attribute::Pattern {
            name: v.name.clone(),
            sticker: visual(bot, &v.document)?,
            rarity: rarity(&v.rarity)?,
        },
        A::Backdrop(v) => Attribute::Backdrop {
            name: v.name.clone(),
            id: Some(v.backdrop_id),
            colors: Background {
                center: number(v.center_color)?,
                edge: number(v.edge_color)?,
                text: number(v.text_color)?,
            },
            pattern_color: number(v.pattern_color)?,
            rarity: rarity(&v.rarity)?,
        },
        A::OriginalDetails(v) => Attribute::OriginalDetails {
            sender: v.sender_id.as_ref().map(super::updates::peer),
            recipient: super::updates::peer(&v.recipient_id),
            date: number(v.date)?,
            message: v.message.as_ref().map(message).transpose()?,
        },
    })
}
pub(super) fn price(v: &tl::enums::StarsAmount) -> Result<Price, TransportError> {
    Ok(match v {
        tl::enums::StarsAmount::Amount(v) => {
            Price::Stars(crate::stars::Amount::from_parts(v.amount, v.nanos)?)
        }
        tl::enums::StarsAmount::StarsTonAmount(v) => Price::Ton(number(v.amount)?),
    })
}
pub fn gift(bot: BotId, value: &tl::enums::StarGift) -> Result<Gift, TransportError> {
    let result = project_gift(bot, Cow::Borrowed(value))?;
    result.validate(bot, Protocol::Native)?;
    Ok(result)
}

fn project_gift(bot: BotId, value: Cow<'_, tl::enums::StarGift>) -> Result<Gift, TransportError> {
    use tl::enums::StarGift as G;
    match value {
        Cow::Borrowed(G::Gift(v)) => regular(bot, Cow::Borrowed(v)),
        Cow::Owned(G::Gift(v)) => regular(bot, Cow::Owned(v)),
        Cow::Borrowed(G::Unique(v)) => unique(bot, Cow::Borrowed(v)).map(Gift::Unique),
        Cow::Owned(G::Unique(v)) => unique(bot, Cow::Owned(v)).map(Gift::Unique),
    }
}

fn regular(bot: BotId, mut v: Cow<'_, tl::types::StarGift>) -> Result<Gift, TransportError> {
    let sale_dates = pair(v.first_sale_date, v.last_sale_date)?
        .map(|(a, b)| Ok((number(a)?, number(b)?)))
        .transpose()?;
    if sale_dates.is_some() != v.sold_out {
        return Err(invalid());
    }
    let (title, auction_slug) = match &mut v {
        Cow::Borrowed(v) => (v.title.clone(), v.auction_slug.clone()),
        Cow::Owned(v) => (v.title.take(), v.auction_slug.take()),
    };
    let auction = match (auction_slug, v.gifts_per_round, v.auction_start_date) {
        (None, None, None) if !v.auction => None,
        (Some(slug), Some(count), Some(date)) if v.auction => Some(Auction {
            slug,
            gifts_per_round: number(count)?,
            start_date: number(date)?,
        }),
        _ => return Err(invalid()),
    };
    Ok(Gift::Regular(Box::new(Regular {
        id: Id::Native(v.id),
        sticker: visual(bot, &v.sticker)?,
        star_count: number(v.stars)?,
        upgrade_star_count: v.upgrade_stars.map(number).transpose()?,
        is_premium: v.require_premium,
        background: v
            .background
            .as_ref()
            .map(|v| {
                let tl::enums::StarGiftBackground::Background(v) = v;
                Ok(Background {
                    center: number(v.center_color)?,
                    edge: number(v.edge_color)?,
                    text: number(v.text_color)?,
                })
            })
            .transpose()?,
        publisher: v.released_by.as_ref().map(super::updates::peer),
        details: RegularDetails::Native(NativeRegular {
            title,
            birthday: v.birthday,
            peer_color_available: v.peer_color_available,
            availability: availability(v.availability_total, v.availability_remains, v.limited)?,
            personal_availability: availability(
                v.per_user_total,
                v.per_user_remains,
                v.limited_per_user,
            )?,
            sale_dates,
            resale: pair(v.availability_resale, v.resell_min_stars)?
                .map(|(a, b)| Ok((number(a)?, number(b)?)))
                .transpose()?,
            convert_stars: number(v.convert_stars)?,
            locked_until_date: v.locked_until_date.map(number).transpose()?,
            auction,
            upgrade_variants: v.upgrade_variants.map(number).transpose()?,
        }),
    })))
}

fn unique(
    bot: BotId,
    mut v: Cow<'_, tl::types::StarGiftUnique>,
) -> Result<Box<Unique>, TransportError> {
    if v.attributes.len() > MAX_ATTRIBUTES || v.resell_amount.as_ref().is_some_and(|v| v.len() > 16)
    {
        return Err(invalid());
    }
    let (title, name, owner_name, owner_address, gift_address, currency) = match &mut v {
        Cow::Borrowed(v) => (
            v.title.clone(),
            v.slug.clone(),
            v.owner_name.clone(),
            v.owner_address.clone(),
            v.gift_address.clone(),
            v.value_currency.clone(),
        ),
        Cow::Owned(v) => (
            std::mem::take(&mut v.title),
            std::mem::take(&mut v.slug),
            v.owner_name.take(),
            v.owner_address.take(),
            v.gift_address.take(),
            v.value_currency.take(),
        ),
    };
    let value = match (v.value_amount, currency, v.value_usd_amount) {
        (None, None, None) => None,
        (Some(amount), Some(currency), Some(usd)) => Some(ValueEstimate {
            amount: number(amount)?,
            currency,
            usd_amount: number(usd)?,
        }),
        _ => return Err(invalid()),
    };
    Ok(Box::new(Unique {
        base_id: Id::Native(v.gift_id),
        title,
        name,
        number: number(v.num)?,
        attributes: v
            .attributes
            .iter()
            .map(|v| attribute(bot, v))
            .collect::<Result<_, _>>()?,
        is_premium: v.require_premium,
        publisher: v.released_by.as_ref().map(super::updates::peer),
        details: UniqueDetails::Native(Box::new(NativeUnique {
            id: v.id,
            owner: v.owner_id.as_ref().map(super::updates::peer),
            owner_name,
            owner_address,
            gift_address,
            availability_issued: number(v.availability_issued)?,
            availability_total: number(v.availability_total)?,
            resale_ton_only: v.resale_ton_only,
            theme_available: v.theme_available,
            burned: v.burned,
            crafted: v.crafted,
            resale_prices: v
                .resell_amount
                .as_ref()
                .map(|v| v.iter().map(price).collect::<Result<_, _>>())
                .transpose()?,
            value,
            theme_peer: v.theme_peer.as_ref().map(super::updates::peer),
            peer_color: v.peer_color.as_ref().map(encode_component).transpose()?,
            host: v.host_id.as_ref().map(super::updates::peer),
            offer_min_stars: v.offer_min_stars.map(number).transpose()?,
            craft_chance_per_mille: v.craft_chance_permille.map(number).transpose()?,
        })),
    }))
}

fn owned(bot: BotId, v: tl::enums::SavedStarGift) -> Result<OwnedGift, TransportError> {
    let tl::enums::SavedStarGift::Gift(v) = v;
    if v.collection_id.as_ref().is_some_and(|v| v.len() > 1024) {
        return Err(invalid());
    }
    Ok(OwnedGift::Native(Box::new(NativeOwned {
        gift: project_gift(bot, Cow::Owned(v.gift))?,
        name_hidden: v.name_hidden,
        unsaved: v.unsaved,
        refunded: v.refunded,
        can_upgrade: v.can_upgrade,
        pinned_to_top: v.pinned_to_top,
        upgrade_separate: v.upgrade_separate,
        sender: v.from_id.as_ref().map(super::updates::peer),
        date: number(v.date)?,
        message: v
            .message
            .map(|v| project_message(Cow::Owned(v)))
            .transpose()?,
        message_id: v.msg_id.map(MessageId),
        saved_id: v.saved_id,
        convert_stars: v.convert_stars.map(number).transpose()?,
        upgrade_stars: v.upgrade_stars.map(number).transpose()?,
        can_export_at: v.can_export_at.map(number).transpose()?,
        transfer_stars: v.transfer_stars.map(number).transpose()?,
        can_transfer_at: v.can_transfer_at.map(number).transpose()?,
        can_resell_at: v.can_resell_at.map(number).transpose()?,
        collection_ids: v.collection_id,
        prepaid_upgrade_hash: v.prepaid_upgrade_hash,
        drop_original_details_stars: v.drop_original_details_stars.map(number).transpose()?,
        gift_number: v.gift_num.map(number).transpose()?,
        can_craft_at: v.can_craft_at.map(number).transpose()?,
    })))
}

const MAX_PEERS_PER_KIND: usize = 1024;

fn field<T: Deserializable>(cursor: &mut tl::Cursor<'_>) -> Result<T, TransportError> {
    T::deserialize(cursor).map_err(|_| io::unusable_read())
}

fn vector_len(
    bytes: &[u8],
    cursor: &mut tl::Cursor<'_>,
    max: usize,
) -> Result<usize, TransportError> {
    let len = io::boxed_vector_count(cursor).ok_or_else(io::unusable_read)?;
    if len > max {
        return Err(invalid());
    }
    // All vectors handled here contain boxed rows, each starting with a tag.
    if len > (bytes.len() - cursor.pos()) / 4 {
        return Err(io::unusable_read());
    }
    Ok(len)
}

fn row<T: Deserializable + Serializable>(
    bytes: &[u8],
    cursor: &mut tl::Cursor<'_>,
) -> Result<T, TransportError> {
    io::decode_canonical_row(bytes, cursor).map_err(|_| io::unusable_read())
}

fn project_rows<T: Deserializable + Serializable, U>(
    bytes: &[u8],
    cursor: &mut tl::Cursor<'_>,
    max: usize,
    project: impl Fn(T) -> Result<U, TransportError>,
) -> Result<Result<Vec<U>, TransportError>, TransportError> {
    let len = vector_len(bytes, cursor, max)?;
    let mut rows = Ok(Vec::with_capacity(len));
    for _ in 0..len {
        let value = row(bytes, cursor)?;
        // A malformed reply remains retryable even if an earlier row was
        // semantically invalid. Finish checking framing before returning it.
        if let Ok(out) = &mut rows {
            match project(value) {
                Ok(value) => out.push(value),
                Err(err) => rows = Err(err),
            }
        }
    }
    Ok(rows)
}

fn finish_peers(bytes: &[u8], cursor: &mut tl::Cursor<'_>) -> Result<(), TransportError> {
    // All three layer-233 replies put Chat then User at the end. Keep their
    // exact bytes in the raw response, not their decoded allocations.
    for _ in 0..vector_len(bytes, cursor, MAX_PEERS_PER_KIND)? {
        row::<tl::enums::Chat>(bytes, cursor)?;
    }
    for _ in 0..vector_len(bytes, cursor, MAX_PEERS_PER_KIND)? {
        row::<tl::enums::User>(bytes, cursor)?;
    }
    finish(bytes, cursor)
}

fn finish(bytes: &[u8], cursor: &tl::Cursor<'_>) -> Result<(), TransportError> {
    if cursor.pos() != bytes.len() {
        return Err(io::unusable_read());
    }
    Ok(())
}

pub fn unique_response(query: &Query, bytes: Bytes) -> Result<Snapshot, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    if !matches!(query.request, Request::Unique { .. }) {
        return Err(invalid());
    }
    check_response_size(&bytes)?;
    let mut cursor = tl::Cursor::from_slice(&bytes);
    if field::<u32>(&mut cursor)? != tl::types::payments::UniqueStarGift::CONSTRUCTOR_ID {
        return Err(io::unusable_read());
    }
    let gift: tl::enums::StarGift = row(&bytes, &mut cursor)?;
    finish_peers(&bytes, &mut cursor)?;
    let tl::enums::StarGift::Unique(gift) = gift else {
        return Err(invalid());
    };
    let gift = unique(query.bot, Cow::Owned(gift))?;
    snapshot(query, Data::Unique(gift), bytes)
}

pub fn catalog_response(query: &Query, bytes: Bytes) -> Result<Snapshot, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    if !matches!(query.request, Request::Catalog { .. }) {
        return Err(invalid());
    }
    check_response_size(&bytes)?;
    let mut cursor = tl::Cursor::from_slice(&bytes);
    let data = match field::<u32>(&mut cursor)? {
        tl::types::payments::StarGiftsNotModified::CONSTRUCTOR_ID => {
            finish(&bytes, &cursor)?;
            Data::NotModified
        }
        tl::types::payments::StarGifts::CONSTRUCTOR_ID => {
            let hash = field(&mut cursor)?;
            let gifts = project_rows(&bytes, &mut cursor, MAX_CATALOG, |v| {
                project_gift(query.bot, Cow::Owned(v))
            })?;
            finish_peers(&bytes, &mut cursor)?;
            Data::Catalog {
                hash: Some(hash),
                gifts: gifts?,
            }
        }
        _ => return Err(io::unusable_read()),
    };
    snapshot(query, data, bytes)
}
pub fn inventory_response(query: &Query, bytes: Bytes) -> Result<Snapshot, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    let Request::Inventory { limit, .. } = query.request else {
        return Err(invalid());
    };
    check_response_size(&bytes)?;
    let mut cursor = tl::Cursor::from_slice(&bytes);
    if field::<u32>(&mut cursor)? != tl::types::payments::SavedStarGifts::CONSTRUCTOR_ID {
        return Err(io::unusable_read());
    }
    const NEXT_OFFSET: u32 = 1;
    const NOTIFICATIONS: u32 = 2;
    let flags = field::<u32>(&mut cursor)?;
    if flags & !(NEXT_OFFSET | NOTIFICATIONS) != 0 {
        return Err(io::unusable_read());
    }
    let count = field::<i32>(&mut cursor)?;
    let chat_notifications_enabled = (flags & NOTIFICATIONS != 0)
        .then(|| field(&mut cursor))
        .transpose()?;
    let gifts = project_rows(&bytes, &mut cursor, usize::from(limit), |v| {
        owned(query.bot, v)
    })?;
    let tail = &bytes[cursor.pos()..];
    let (offset, peers) = if flags & NEXT_OFFSET != 0 {
        let (offset, peers) = split_tl_bytes(tail).ok_or_else(io::unusable_read)?;
        let offset = std::str::from_utf8(offset).map_err(|_| io::unusable_read())?;
        (Some(offset), peers)
    } else {
        (None, tail)
    };
    finish_peers(peers, &mut tl::Cursor::from_slice(peers))?;
    let total_count = number(count)?;
    let gifts = gifts?;
    if offset.is_some_and(|v| v.len() > MAX_OFFSET_BYTES) {
        return Err(invalid());
    }
    snapshot(
        query,
        Data::Inventory {
            total_count,
            gifts,
            next_offset: offset.filter(|v| !v.is_empty()).map(str::to_owned),
            chat_notifications_enabled,
        },
        bytes,
    )
}

pub(super) async fn invoke_wire<const LIMIT: usize, R: tl::RemoteCall>(
    client: &Client,
    request: &R,
    connection: Option<&tl::types::BotBusinessConnection>,
    map_error: impl FnOnce(super::InvocationError) -> TransportError,
) -> Result<Option<Bytes>, TransportError> {
    let (dc, request) = if let Some(c) = connection {
        (
            Some(c.dc_id),
            ScopedCall::Business(tl::functions::InvokeWithBusinessConnection {
                connection_id: c.connection_id.clone(),
                query: BorrowedCall(request),
            }),
        )
    } else {
        (None, ScopedCall::Ordinary(request))
    };
    io::invoke_wire_with_error::<LIMIT, _>(client, &request, dc, map_error).await
}

async fn read_wire<R: tl::RemoteCall>(
    client: &Client,
    request: &R,
    connection: Option<&tl::types::BotBusinessConnection>,
    cancel: &CancellationToken,
) -> Result<Bytes, TransportError> {
    io::read(
        invoke_wire::<MAX_RESPONSE_BYTES, _>(client, request, connection, super::map_error),
        cancel,
    )
    .await
    .map_err(read_error)?
    .ok_or_else(response_limit)
}

async fn execute(
    transport: &GrammersTransport,
    bot: BotId,
    query: &Query,
    cancel: &CancellationToken,
) -> Result<Snapshot, TransportError> {
    query.validate(bot, Protocol::Native)?;
    match &query.request {
        Request::CanSend { .. } => {
            let request = can_send_request(bot, query)?;
            let bytes = read_wire(&transport.client, &request, None, cancel).await?;
            can_send_response(query, bytes)
        }
        Request::Unique { .. } => {
            let request = unique_request(bot, query)?;
            let bytes = read_wire(&transport.client, &request, None, cancel).await?;
            unique_response(query, bytes)
        }
        Request::Catalog { .. } => {
            let request = catalog_request(bot, query)?;
            let bytes = read_wire(&transport.client, &request, None, cancel).await?;
            catalog_response(query, bytes)
        }
        Request::Inventory { owner, .. } => {
            if let Owner::Business(account) = owner {
                let c = io::read(transport.business.get(account.connection.as_str()), cancel)
                    .await
                    .map_err(read_error)?;
                authorize(account, &c)?;
            }
            let resolved = io::read(
                async { transport.resolver.resolve(owner.peer()).await },
                cancel,
            )
            .await
            .map_err(read_error)?;
            let request = inventory_request(bot, query, resolved)?;
            let connection = if let Owner::Business(account) = owner {
                // Peer resolution can yield while permission or DC updates arrive.
                let current = io::read(transport.business.get(account.connection.as_str()), cancel)
                    .await
                    .map_err(read_error)?;
                authorize(account, &current)?;
                Some(current)
            } else {
                None
            };
            let bytes =
                read_wire(&transport.client, &request, connection.as_deref(), cancel).await?;
            inventory_response(query, bytes)
        }
    }
}
#[async_trait::async_trait]
impl gift::Transport for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn query_gifts(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError> {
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
        execute(self, self.bot, query, cancel).await
    }
}
