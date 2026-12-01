//! Bot and connected-business Stars reads through the published Grammers schema.
use super::{GrammersTransport, io};
use crate::{
    event::RawFormat,
    model::{BotId, MessageId},
    receipt::{Protocol, TL_VECTOR},
    stars::{self, invalid, *},
    transport::{RawResponse, TransportError},
};
use bytes::Bytes;
use grammers_client::tl::{self, Deserializable, Identifiable, Serializable};
use tokio_util::sync::CancellationToken;

const MAX_AUXILIARY_ROWS: usize = 1024;

pub fn stars_request(
    bot: BotId,
    query: &Query,
) -> Result<tl::functions::payments::GetStarsTransactions, TransportError> {
    query.validate(bot, Protocol::Native)?;
    let (offset, limit, direction, subscription_id) = match &query.request {
        Request::Balance => (String::new(), 0, None, None),
        Request::History {
            offset: Offset::Native(offset),
            limit,
            direction,
            subscription_id,
        } => (
            offset.clone(),
            i32::from(*limit),
            *direction,
            subscription_id.clone(),
        ),
        _ => return Err(invalid()),
    };
    Ok(tl::functions::payments::GetStarsTransactions {
        inbound: direction == Some(Direction::Incoming),
        outbound: direction == Some(Direction::Outgoing),
        ascending: true,
        ton: false,
        subscription_id,
        peer: tl::enums::InputPeer::PeerSelf,
        offset,
        limit,
    })
}
pub type BusinessBalanceRequest =
    tl::functions::InvokeWithBusinessConnection<tl::functions::payments::GetStarsStatus>;

/// Validate a native business balance query and retain its required DC route.
/// Connection metadata must come from this bot's connection cache or Telegram.
pub fn business_stars_request(
    bot: BotId,
    query: &Query,
    connection: &tl::types::BotBusinessConnection,
) -> Result<(i32, BusinessBalanceRequest), TransportError> {
    query.validate(bot, Protocol::Native)?;
    let Request::BusinessBalance {
        connection: crate::business::Id::Mtproto(id),
    } = &query.request
    else {
        return Err(invalid());
    };
    super::business::validate(connection)?;
    if connection.connection_id != *id {
        return Err(invalid());
    }
    let can_view = connection.rights.as_ref().is_some_and(|rights| {
        let tl::enums::BusinessBotRights::Rights(rights) = rights;
        rights.view_gifts
    });
    if connection.disabled || !can_view {
        return Err(TransportError::Forbidden(
            "business Stars balance access denied".into(),
        ));
    }
    Ok((
        connection.dc_id,
        tl::functions::InvokeWithBusinessConnection {
            connection_id: id.clone(),
            query: tl::functions::payments::GetStarsStatus {
                ton: false,
                peer: tl::enums::InputPeer::PeerSelf,
            },
        },
    ))
}
fn raw(value: &impl Serializable) -> Result<RawResponse, TransportError> {
    Ok(RawResponse {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes: io::encoded(value, MAX_RESPONSE_BYTES)?,
    })
}
fn amount(value: &tl::enums::StarsAmount) -> Result<Amount, TransportError> {
    let tl::enums::StarsAmount::Amount(value) = value else {
        return Err(invalid());
    };
    Amount::from_parts(value.amount, value.nanos)
}
fn number(value: Option<i32>) -> Result<Option<u32>, TransportError> {
    value
        .map(|v| u32::try_from(v).map_err(|_| invalid()))
        .transpose()
}
fn pair<A, B, C>(
    a: Option<A>,
    b: Option<B>,
    f: impl FnOnce(A, B) -> C,
) -> Result<Option<C>, TransportError> {
    match (a, b) {
        (None, None) => Ok(None),
        (Some(a), Some(b)) => Ok(Some(f(a, b))),
        _ => Err(invalid()),
    }
}
fn transaction(
    value: tl::enums::StarsTransaction,
    wire: &[u8],
) -> Result<Transaction, TransportError> {
    let tl::enums::StarsTransaction::Transaction(v) = value;
    if v.extended_media.as_ref().is_some_and(|v| v.len() > 100) {
        return Err(invalid());
    }
    let peer = match &v.peer {
        tl::enums::StarsTransactionPeer::Unsupported => NativePeer::Unsupported,
        tl::enums::StarsTransactionPeer::AppStore => NativePeer::AppStore,
        tl::enums::StarsTransactionPeer::PlayMarket => NativePeer::PlayMarket,
        tl::enums::StarsTransactionPeer::PremiumBot => NativePeer::PremiumBot,
        tl::enums::StarsTransactionPeer::Fragment => NativePeer::Fragment,
        tl::enums::StarsTransactionPeer::Peer(v) => NativePeer::Peer(super::updates::peer(&v.peer)),
        tl::enums::StarsTransactionPeer::Ads => NativePeer::Ads,
        tl::enums::StarsTransactionPeer::Api => NativePeer::Api,
    };
    let affiliate = pair(
        v.starref_peer.as_ref(),
        v.starref_amount.as_ref(),
        |p, a| (p, a),
    )?
    .map(|(p, a)| {
        Ok::<_, TransportError>(NativeAffiliate {
            peer: super::updates::peer(p),
            amount: amount(a)?,
        })
    })
    .transpose()?;
    let native = NativeTransaction {
        amount: amount(&v.amount)?,
        peer,
        flags: NativeFlags {
            refund: v.refund,
            pending: v.pending,
            failed: v.failed,
            gift: v.gift,
            reaction: v.reaction,
            stargift_upgrade: v.stargift_upgrade,
            business_transfer: v.business_transfer,
            stargift_resale: v.stargift_resale,
            posts_search: v.posts_search,
            stargift_prepaid_upgrade: v.stargift_prepaid_upgrade,
            stargift_drop_original_details: v.stargift_drop_original_details,
            phonegroup_message: v.phonegroup_message,
            stargift_auction_bid: v.stargift_auction_bid,
            offer: v.offer,
        },
        title: v.title,
        description: v.description,
        photo: v.photo.as_ref().map(raw).transpose()?,
        withdrawal: pair(v.transaction_date, v.transaction_url, |date, url| {
            WithdrawalReceipt {
                date: i64::from(date),
                url,
            }
        })?,
        bot_payload: v.bot_payload.map(Bytes::from),
        message: v.msg_id.map(MessageId),
        media: v
            .extended_media
            .as_ref()
            .map(|media| media.iter().map(raw).collect::<Result<_, _>>())
            .transpose()?,
        subscription_period: number(v.subscription_period)?,
        giveaway_post: v.giveaway_post_id.map(MessageId),
        gift: v.stargift.as_ref().map(raw).transpose()?,
        gift_identity: v.stargift.as_ref().map(|gift| match gift {
            tl::enums::StarGift::Gift(gift) => GiftIdentity::Regular { id: gift.id },
            tl::enums::StarGift::Unique(gift) => GiftIdentity::Unique {
                id: gift.id,
                gift_id: gift.gift_id,
            },
        }),
        floodskip_number: number(v.floodskip_number)?,
        commission_per_mille: number(v.starref_commission_permille)?,
        affiliate,
        paid_messages: number(v.paid_messages)?,
        premium_gift_months: number(v.premium_gift_months)?,
        ads_proceeds: pair(v.ads_proceeds_from_date, v.ads_proceeds_to_date, |a, b| {
            (i64::from(a), i64::from(b))
        })?,
    };
    Ok(Transaction {
        id: v.id,
        date: i64::from(v.date),
        details: Details::Native(Box::new(native)),
        // Per-charge evidence can outlive its page. Copy just this canonical
        // row without serializing it again or pinning the complete reply.
        raw: Some(RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes: Bytes::copy_from_slice(wire),
        }),
    })
}

fn malformed_status() -> TransportError {
    TransportError::Invalid("malformed or noncanonical native Stars response".into())
}

fn read_value<T: Deserializable + Serializable>(
    bytes: &[u8],
    cursor: &mut tl::Cursor<'_>,
) -> Result<T, TransportError> {
    io::decode_canonical_row(bytes, cursor).map_err(|_| malformed_status())
}

fn vector_len(cursor: &mut tl::Cursor<'_>, max: usize) -> Result<usize, TransportError> {
    if u32::deserialize(cursor).map_err(|_| malformed_status())? != TL_VECTOR {
        return Err(malformed_status());
    }
    let len = u32::deserialize(cursor).map_err(|_| malformed_status())? as usize;
    if len > max {
        return Err(invalid());
    }
    Ok(len)
}

fn discard_rows<T: Deserializable + Serializable>(
    bytes: &[u8],
    cursor: &mut tl::Cursor<'_>,
) -> Result<(), TransportError> {
    for _ in 0..vector_len(cursor, MAX_AUXILIARY_ROWS)? {
        read_value::<T>(bytes, cursor)?;
    }
    Ok(())
}

fn status_data(query: &Query, bytes: &[u8]) -> Result<Data, TransportError> {
    // payments.starsStatus flags, in bit order rather than wire field order.
    const NEXT_OFFSET: u32 = 1 << 0;
    const SUBSCRIPTIONS: u32 = 1 << 1;
    const SUBSCRIPTIONS_NEXT_OFFSET: u32 = 1 << 2;
    const HISTORY: u32 = 1 << 3;
    const SUBSCRIPTIONS_MISSING_BALANCE: u32 = 1 << 4;
    const KNOWN: u32 = NEXT_OFFSET
        | SUBSCRIPTIONS
        | SUBSCRIPTIONS_NEXT_OFFSET
        | HISTORY
        | SUBSCRIPTIONS_MISSING_BALANCE;

    let mut cursor = tl::Cursor::from_slice(bytes);
    if u32::deserialize(&mut cursor).map_err(|_| malformed_status())?
        != tl::types::payments::StarsStatus::CONSTRUCTOR_ID
    {
        return Err(malformed_status());
    }
    let flags = u32::deserialize(&mut cursor).map_err(|_| malformed_status())?;
    if flags & !KNOWN != 0 {
        return Err(malformed_status());
    }
    let balance = amount(&read_value(bytes, &mut cursor)?)?;
    // Preserve the outer reply's evidence without retaining decoded side tables.
    if flags & SUBSCRIPTIONS != 0 {
        discard_rows::<tl::enums::StarsSubscription>(bytes, &mut cursor)?;
    }
    if flags & SUBSCRIPTIONS_NEXT_OFFSET != 0 {
        read_value::<String>(bytes, &mut cursor)?;
    }
    if flags & SUBSCRIPTIONS_MISSING_BALANCE != 0 {
        i64::deserialize(&mut cursor).map_err(|_| malformed_status())?;
    }
    let history_limit = match query.request {
        Request::History { limit, .. } => Some(usize::from(limit)),
        _ => None,
    };
    let transactions = if flags & HISTORY != 0 {
        let len = vector_len(&mut cursor, history_limit.unwrap_or(MAX_PAGE))?;
        if history_limit.is_some() {
            let mut rows = Vec::with_capacity(len);
            for _ in 0..len {
                let start = cursor.pos();
                let row = read_value(bytes, &mut cursor)?;
                rows.push(transaction(row, &bytes[start..cursor.pos()])?);
            }
            Some(rows)
        } else {
            for _ in 0..len {
                read_value::<tl::enums::StarsTransaction>(bytes, &mut cursor)?;
            }
            None
        }
    } else {
        None
    };
    let next = if flags & NEXT_OFFSET != 0 {
        let value = read_value::<String>(bytes, &mut cursor)?;
        (!value.is_empty()).then_some(Offset::Native(value))
    } else {
        None
    };
    discard_rows::<tl::enums::Chat>(bytes, &mut cursor)?;
    discard_rows::<tl::enums::User>(bytes, &mut cursor)?;
    if cursor.pos() != bytes.len() {
        return Err(malformed_status());
    }
    Ok(if history_limit.is_some() {
        Data::History {
            balance: Some(balance),
            transactions,
            next,
        }
    } else {
        Data::Balance(balance)
    })
}

/// Project a bounded canonical reply and retain its original wire image.
pub fn stars_response(query: &Query, bytes: Bytes) -> Result<Snapshot, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(invalid());
    }
    let data = status_data(query, &bytes)?;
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

#[async_trait::async_trait]
impl stars::Transport for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn query_stars(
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
        let bytes = io::read(
            async {
                if let Request::BusinessBalance { connection } = &query.request {
                    let connection = self.business.get(connection.as_str()).await?;
                    let (dc, request) = business_stars_request(self.bot, query, &connection)?;
                    io::invoke_wire::<MAX_RESPONSE_BYTES, _>(&self.client, &request, Some(dc)).await
                } else {
                    let request = stars_request(self.bot, query)?;
                    io::invoke_wire::<MAX_RESPONSE_BYTES, _>(&self.client, &request, None).await
                }
            },
            cancel,
        )
        .await?
        .ok_or_else(invalid)?;
        stars_response(query, bytes)
    }
}
