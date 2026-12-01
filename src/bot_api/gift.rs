//! HTTP gift reads, preserving protocol-specific identities and future gift kinds.
use super::Client;
use crate::{
    business::Account,
    event::RawFormat,
    gift::{self, *},
    model::{BotId, Peer, UserId},
    receipt::{BoundedSequence, HttpObject, Protocol, http_some, http_success},
    transport::{RawResponse, TransportError},
};
use bytes::Bytes;
use serde::{Deserialize, de::DeserializeSeed};
use serde_json::{Value, json, value::RawValue};
use std::borrow::Cow;
use tokio_util::sync::CancellationToken;

const CATALOG_METHOD: &str = "getAvailableGifts";
const UNIQUE_METHOD: &str = "getUniqueGift";
const BUSINESS_INVENTORY_METHOD: &str = "getBusinessAccountGifts";
const USER_INVENTORY_METHOD: &str = "getUserGifts";
const CHAT_INVENTORY_METHOD: &str = "getChatGifts";

pub(super) fn success_response_limit(method: &str) -> Option<usize> {
    [
        CATALOG_METHOD,
        UNIQUE_METHOD,
        BUSINESS_INVENTORY_METHOD,
        USER_INVENTORY_METHOD,
        CHAT_INVENTORY_METHOD,
    ]
    .iter()
    .any(|known| method.eq_ignore_ascii_case(known))
    .then_some(MAX_RESPONSE_BYTES)
}

pub fn request(bot: BotId, query: &Query) -> Result<(&'static str, Value), TransportError> {
    query.validate(bot, Protocol::BotApi)?;
    Ok(match &query.request {
        Request::Catalog { .. } => (CATALOG_METHOD, json!({})),
        Request::Unique { name } => (UNIQUE_METHOD, json!({"name":name})),
        Request::Inventory {
            owner,
            filters: Filters::Http(f),
            offset,
            limit,
        } => {
            let mut params = json!({"offset":offset,"limit":limit,
                "exclude_unlimited":f.exclude_unlimited,
                "exclude_limited_upgradable":f.exclude_limited_upgradable,
                "exclude_limited_non_upgradable":f.exclude_limited_non_upgradable,
                "exclude_unique":f.exclude_unique,
                "exclude_from_blockchain":f.exclude_from_blockchain,
                "sort_by_price":f.sort_by_price});
            if let Some(value) = f.exclude_unsaved {
                params["exclude_unsaved"] = json!(value);
            }
            if let Some(value) = f.exclude_saved {
                params["exclude_saved"] = json!(value);
            }
            let method = match owner {
                Owner::Business(account) => {
                    params["business_connection_id"] = json!(account.connection.as_str());
                    BUSINESS_INVENTORY_METHOD
                }
                Owner::Peer(Peer::User(id)) => {
                    params["user_id"] = json!(id);
                    USER_INVENTORY_METHOD
                }
                Owner::Peer(peer @ Peer::Channel(_)) => {
                    params["chat_id"] =
                        json!(super::updates::chat_id(*peer).map_err(|_| invalid())?);
                    CHAT_INVENTORY_METHOD
                }
                _ => return Err(invalid()),
            };
            (method, params)
        }
        _ => return Err(invalid()),
    })
}
#[derive(Default, Deserialize)]
pub(super) struct BusinessRights {
    pub(super) can_view_gifts_and_stars: Option<bool>,
    pub(super) can_convert_gifts_to_stars: Option<bool>,
    pub(super) can_transfer_and_upgrade_gifts: Option<bool>,
    pub(super) can_transfer_stars: Option<bool>,
}

pub(super) fn business_rights(
    bytes: &[u8],
    connection: &str,
    owner: Option<UserId>,
) -> Option<(bool, BusinessRights)> {
    #[derive(Deserialize)]
    struct User {
        id: i64,
    }
    #[derive(Deserialize)]
    struct Connection<'a> {
        #[serde(borrow)]
        id: Cow<'a, str>,
        user: HttpObject<User>,
        is_enabled: bool,
        rights: Option<HttpObject<BusinessRights>>,
    }
    let HttpObject(value): HttpObject<Connection<'_>> = http_success(bytes)?;
    let user = value.user.0.id;
    if value.id != connection || user <= 0 || owner.is_some_and(|owner| owner.0 != user) {
        return None;
    }
    Some((
        value.is_enabled,
        value
            .rights
            .map_or_else(BusinessRights::default, |rights| rights.0),
    ))
}

pub(super) async fn read_business_connection(
    client: &Client,
    connection: &str,
) -> Result<bytes::Bytes, super::ApiError> {
    client
        .request_raw(
            "getBusinessConnection",
            &json!({"business_connection_id":connection}),
            vec![],
        )
        .await
}

pub fn authorize(account: &Account, bytes: &[u8]) -> Result<(), TransportError> {
    account.validate(Protocol::BotApi)?;
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(invalid());
    }
    let (enabled, rights) =
        business_rights(bytes, account.connection.as_str(), Some(account.owner))
            .ok_or_else(invalid)?;
    if !enabled || rights.can_view_gifts_and_stars != Some(true) {
        return Err(TransportError::Forbidden(
            "business gift inventory access denied".into(),
        ));
    }
    Ok(())
}
fn optional<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    v.get(key).filter(|v| !v.is_null())
}
fn string(v: &Value) -> Result<String, TransportError> {
    v.as_str()
        .filter(|v| text(v, true))
        .map(str::to_owned)
        .ok_or_else(invalid)
}
fn num<T: TryFrom<u64>>(v: &Value) -> Result<T, TransportError> {
    v.as_u64()
        .and_then(|v| v.try_into().ok())
        .ok_or_else(invalid)
}
fn opt<T>(
    v: &Value,
    key: &str,
    parse: impl FnOnce(&Value) -> Result<T, TransportError>,
) -> Result<Option<T>, TransportError> {
    optional(v, key).map(parse).transpose()
}
fn flag(v: &Value, key: &str) -> Result<Option<bool>, TransportError> {
    opt(v, key, |v| v.as_bool().ok_or_else(invalid))
}
fn raw(v: &Value) -> Result<RawResponse, TransportError> {
    Ok(RawResponse {
        format: RawFormat::BotApi,
        bytes: serde_json::to_vec(v).map_err(|_| invalid())?.into(),
    })
}
fn publisher(v: &Value) -> Result<Peer, TransportError> {
    let id = v["id"].as_i64().ok_or_else(invalid)?;
    super::updates::peer_from_chat(id, v["type"].as_str().ok_or_else(invalid)?)
        .map_err(|_| invalid())
}
fn background(v: &Value) -> Result<Background, TransportError> {
    Ok(Background {
        center: num(&v["center_color"])?,
        edge: num(&v["edge_color"])?,
        text: num(&v["text_color"])?,
    })
}
fn visual(bot: BotId, v: &Value) -> Result<Visual, TransportError> {
    super::sticker::sticker(bot, v)
        .map(|s| Visual::Sticker(Box::new(s)))
        .map_err(|_| invalid())
}
pub fn regular(bot: BotId, v: &Value) -> Result<Regular, TransportError> {
    let result = Regular {
        id: Id::Http(string(&v["id"])?),
        sticker: visual(bot, &v["sticker"])?,
        star_count: num(&v["star_count"])?,
        upgrade_star_count: opt(v, "upgrade_star_count", num)?,
        is_premium: flag(v, "is_premium")?.unwrap_or(false),
        background: opt(v, "background", background)?,
        publisher: opt(v, "publisher_chat", publisher)?,
        details: RegularDetails::Http(HttpRegular {
            has_colors: flag(v, "has_colors")?,
            total_count: opt(v, "total_count", num)?,
            remaining_count: opt(v, "remaining_count", num)?,
            personal_total_count: opt(v, "personal_total_count", num)?,
            personal_remaining_count: opt(v, "personal_remaining_count", num)?,
            unique_gift_variant_count: opt(v, "unique_gift_variant_count", num)?,
        }),
    };
    result.validate(bot, Protocol::BotApi)?;
    Ok(result)
}
fn rarity(v: &Value, model: bool) -> Result<Rarity, TransportError> {
    Ok(Rarity {
        per_mille: Some(num(&v["rarity_per_mille"])?),
        kind: if model {
            opt(v, "rarity", string)?
        } else {
            None
        },
    })
}
fn colors(v: &Value) -> Result<Colors, TransportError> {
    let list = |v: &Value| -> Result<Vec<u32>, TransportError> {
        let v = v
            .as_array()
            .filter(|v| (1..=3).contains(&v.len()))
            .ok_or_else(invalid)?;
        v.iter().map(num).collect()
    };
    Ok(Colors {
        model_custom_emoji_id: string(&v["model_custom_emoji_id"])?,
        symbol_custom_emoji_id: string(&v["symbol_custom_emoji_id"])?,
        light_theme_main_color: num(&v["light_theme_main_color"])?,
        light_theme_other_colors: list(&v["light_theme_other_colors"])?,
        dark_theme_main_color: num(&v["dark_theme_main_color"])?,
        dark_theme_other_colors: list(&v["dark_theme_other_colors"])?,
    })
}
pub fn unique(bot: BotId, v: &Value) -> Result<Unique, TransportError> {
    let model = &v["model"];
    let symbol = &v["symbol"];
    let backdrop = &v["backdrop"];
    let result = Unique {
        base_id: Id::Http(string(&v["gift_id"])?),
        title: string(&v["base_name"])?,
        name: string(&v["name"])?,
        number: num(&v["number"])?,
        attributes: vec![
            Attribute::Model {
                name: string(&model["name"])?,
                sticker: visual(bot, &model["sticker"])?,
                rarity: rarity(model, true)?,
                crafted: None,
            },
            Attribute::Pattern {
                name: string(&symbol["name"])?,
                sticker: visual(bot, &symbol["sticker"])?,
                rarity: rarity(symbol, false)?,
            },
            Attribute::Backdrop {
                name: string(&backdrop["name"])?,
                id: None,
                colors: background(&backdrop["colors"])?,
                pattern_color: num(&backdrop["colors"]["symbol_color"])?,
                rarity: rarity(backdrop, false)?,
            },
        ],
        is_premium: flag(v, "is_premium")?.unwrap_or(false),
        publisher: opt(v, "publisher_chat", publisher)?,
        details: UniqueDetails::Http(HttpUnique {
            is_burned: flag(v, "is_burned")?,
            is_from_blockchain: flag(v, "is_from_blockchain")?,
            colors: opt(v, "colors", colors)?,
        }),
    };
    result.validate(bot, Protocol::BotApi)?;
    Ok(result)
}
pub(super) fn message(v: &Value) -> Result<Option<GiftText>, TransportError> {
    let text = opt(v, "text", string)?;
    let entities = opt(v, "entities", |v| {
        if v.as_array().is_none_or(|v| v.len() > 1024) {
            return Err(invalid());
        }
        raw(v)
    })?;
    match (text, entities) {
        (None, None) => Ok(None),
        (Some(text), entities) => Ok(Some(GiftText { text, entities })),
        _ => Err(invalid()),
    }
}
fn ownership(v: &Value) -> Result<HttpOwnership, TransportError> {
    Ok(HttpOwnership {
        owned_gift_id: opt(v, "owned_gift_id", string)?,
        sender: opt(v, "sender_user", |v| {
            Ok(UserId(v["id"].as_i64().ok_or_else(invalid)?))
        })?,
        send_date: num(&v["send_date"])?,
        is_saved: flag(v, "is_saved")?,
    })
}
fn owned(bot: BotId, original: &RawValue) -> Result<OwnedGift, TransportError> {
    let value = decode_gift(original.get())?;
    let v = &value;
    let kind = v["type"]
        .as_str()
        .filter(|kind| text(kind, false))
        .ok_or_else(invalid)?;
    Ok(match kind {
        "regular" => OwnedGift::HttpRegular(Box::new(HttpOwnedRegular {
            gift: regular(bot, &v["gift"])?,
            ownership: ownership(v)?,
            message: message(v)?,
            is_private: flag(v, "is_private")?,
            can_be_upgraded: flag(v, "can_be_upgraded")?,
            was_refunded: flag(v, "was_refunded")?,
            convert_star_count: opt(v, "convert_star_count", num)?,
            prepaid_upgrade_star_count: opt(v, "prepaid_upgrade_star_count", num)?,
            is_upgrade_separate: flag(v, "is_upgrade_separate")?,
            unique_gift_number: opt(v, "unique_gift_number", num)?,
        })),
        "unique" => OwnedGift::HttpUnique(Box::new(HttpOwnedUnique {
            gift: unique(bot, &v["gift"])?,
            ownership: ownership(v)?,
            can_be_transferred: flag(v, "can_be_transferred")?,
            transfer_star_count: opt(v, "transfer_star_count", num)?,
            next_transfer_date: opt(v, "next_transfer_date", num)?,
        })),
        _ => OwnedGift::UnknownHttp {
            kind: kind.to_owned(),
            raw: RawResponse {
                format: RawFormat::BotApi,
                // An extracted future row should not keep the page allocation alive.
                bytes: Bytes::copy_from_slice(original.get().as_bytes()),
            },
        },
    })
}

fn decode_gift(json: &str) -> Result<Value, TransportError> {
    super::updates::payload::check_unique_fields(json).map_err(|_| invalid())?;
    serde_json::from_str(json).map_err(|_| invalid())
}

fn rows<'a, T>(
    value: &'a RawValue,
    limit: usize,
    project: impl FnMut(&'a RawValue) -> Result<T, TransportError>,
) -> Result<Vec<T>, TransportError> {
    let mut decoder = serde_json::Deserializer::from_str(value.get());
    let rows = BoundedSequence::try_new(limit, project)
        .deserialize(&mut decoder)
        .map_err(|_| invalid())?;
    decoder.end().map_err(|_| invalid())?;
    Ok(rows)
}

#[derive(Deserialize)]
struct WireCatalog<'a> {
    #[serde(borrow)]
    gifts: &'a RawValue,
}

#[derive(Deserialize)]
struct WireInventory<'a> {
    total_count: u32,
    #[serde(borrow)]
    gifts: &'a RawValue,
    #[serde(default, deserialize_with = "http_some")]
    next_offset: Option<String>,
}

pub fn response(query: &Query, bytes: Bytes) -> Result<Snapshot, TransportError> {
    query.validate(query.bot, Protocol::BotApi)?;
    response_with_result(query, bytes, None)
}

fn response_with_result(
    query: &Query,
    bytes: Bytes,
    checked: Option<core::range::Range<usize>>,
) -> Result<Snapshot, TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(invalid());
    }
    let result = match checked {
        Some(range) => &bytes[range],
        None => http_success::<&RawValue>(&bytes)
            .ok_or_else(invalid)?
            .get()
            .as_bytes(),
    };
    let data = match &query.request {
        Request::Unique { .. } => {
            let value = std::str::from_utf8(result).map_err(|_| invalid())?;
            Data::Unique(Box::new(unique(query.bot, &decode_gift(value)?)?))
        }
        Request::CanSend { .. } => return Err(invalid()),
        Request::Catalog { .. } => {
            let HttpObject(catalog): HttpObject<WireCatalog<'_>> =
                serde_json::from_slice(result).map_err(|_| invalid())?;
            Data::Catalog {
                hash: None,
                gifts: rows(catalog.gifts, MAX_CATALOG, |row| {
                    regular(query.bot, &decode_gift(row.get())?)
                        .map(|gift| Gift::Regular(Box::new(gift)))
                })?,
            }
        }
        Request::Inventory { limit, .. } => {
            let HttpObject(page): HttpObject<WireInventory<'_>> =
                serde_json::from_slice(result).map_err(|_| invalid())?;
            Data::Inventory {
                total_count: page.total_count,
                gifts: rows(page.gifts, usize::from(*limit), |row| owned(query.bot, row))?,
                next_offset: page.next_offset.filter(|v| !v.is_empty()),
                chat_notifications_enabled: None,
            }
        }
    };
    let snapshot = Snapshot {
        query: query.clone(),
        data,
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    };
    snapshot.validate()?;
    Ok(snapshot)
}
#[async_trait::async_trait]
impl gift::Transport for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn query_gifts(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError> {
        let (method, params) = request(self.bot(), query)?;
        let client = self.with_cancellation(cancel.clone());
        if let Request::Inventory {
            owner: Owner::Business(account),
            ..
        } = &query.request
        {
            let bytes = read_business_connection(&client, account.connection.as_str())
                .await
                .map_err(|e| read_error(e.transport_error()))?;
            authorize(account, &bytes)?;
        }
        let (bytes, result) =
            client
                .request_raw_result(method, &params)
                .await
                .map_err(|e| match e {
                    super::ApiError::MethodResponseTooLarge { .. } => invalid(),
                    other => read_error(other.transport_error()),
                })?;
        response_with_result(query, bytes, Some(result))
    }
}
