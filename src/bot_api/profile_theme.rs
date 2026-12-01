//! HTTP link-sharing themes and backdrop catalogs.
use super::{ApiError, Client};
use crate::{
    event::RawFormat,
    model::BotId,
    profile::theme::{self, *},
    reaction::CustomEmojiId,
    receipt::{BoundedSequence, BoundedVec, HttpObject, Protocol, http_some, http_success},
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, de::DeserializeSeed};
use serde_json::{Value, json, value::RawValue};
use std::borrow::Cow;
use tokio_util::sync::CancellationToken;

const BACKDROPS_METHOD: &str = "getChatShareThemeBackdrops";

pub(super) fn success_response_limit(method: &str) -> Option<usize> {
    method
        .eq_ignore_ascii_case(BACKDROPS_METHOD)
        .then_some(MAX_RESPONSE_BYTES)
}

pub fn request(bot: BotId, query: &Query) -> Result<(&'static str, Value), TransportError> {
    query.validate(bot, Protocol::BotApi)?;
    Ok(match query.request {
        Request::Backdrops { .. } => (BACKDROPS_METHOD, json!({})),
        Request::Profile { peer } => (
            "getChat",
            json!({"chat_id":super::updates::chat_id(peer).map_err(|_| invalid())?}),
        ),
    })
}
fn string<'a>(v: &'a Value, name: &str) -> Result<&'a str, TransportError> {
    v.get(name).and_then(Value::as_str).ok_or_else(invalid)
}
fn integer(v: &Value, name: &str) -> Result<i32, TransportError> {
    v.get(name)
        .and_then(Value::as_i64)
        .and_then(|v| v.try_into().ok())
        .ok_or_else(invalid)
}
fn unknown(v: &Value, kind: &str) -> Result<Unknown, TransportError> {
    let bytes = crate::codec::encode_bounded(v, MAX_TEXT_BYTES).map_err(|_| invalid())?;
    Ok(Unknown {
        kind: kind.into(),
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes: bytes.into(),
        },
    })
}
fn emoji(v: &Value) -> Result<Emoji, TransportError> {
    Ok(match string(v, "type")? {
        "emoji" => Emoji::Regular(string(v, "emoji")?.into()),
        "custom_emoji" => {
            Emoji::Custom(CustomEmojiId::BotApi(string(v, "custom_emoji_id")?.into()))
        }
        kind => Emoji::Unknown(unknown(v, kind)?),
    })
}
/// Decode one observed theme; the enclosing snapshot retains all future fields.
pub fn theme(bot: BotId, v: &Value) -> Result<Theme, TransportError> {
    let theme = match string(v, "type")? {
        "emoji" => {
            let emojis = v
                .get("emojis")
                .and_then(Value::as_array)
                .ok_or_else(invalid)?;
            if emojis.len() > MAX_EMOJIS {
                return Err(invalid());
            }
            Theme::Emoji {
                emojis: Some(emojis.iter().map(emoji).collect::<Result<_, _>>()?),
                backdrop_id: v
                    .get("background_backdrop_id")
                    .map(|_| integer(v, "background_backdrop_id"))
                    .transpose()?,
            }
        }
        "unique_gift" => Theme::UniqueGift(Box::new(super::gift::unique(
            bot,
            v.get("gift").ok_or_else(invalid)?,
        )?)),
        kind => Theme::Unknown(unknown(v, kind)?),
    };
    theme.validate(bot, Protocol::BotApi)?;
    Ok(theme)
}

#[derive(Deserialize)]
struct WireType<'a> {
    #[serde(rename = "type", borrow)]
    kind: Cow<'a, str>,
}

fn decode<'a, T: Deserialize<'a>>(raw: &'a RawValue) -> Result<T, TransportError> {
    let HttpObject(value) = serde_json::from_str(raw.get()).map_err(|_| invalid())?;
    Ok(value)
}

fn raw_unknown(raw: &RawValue, kind: String) -> Result<Unknown, TransportError> {
    let bytes = raw.get().as_bytes();
    if bytes.len() > MAX_TEXT_BYTES {
        return Err(invalid());
    }
    Ok(Unknown {
        kind,
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes: bytes::Bytes::copy_from_slice(bytes),
        },
    })
}

fn raw_emoji(raw: &RawValue) -> Result<Emoji, TransportError> {
    #[derive(Deserialize)]
    struct Regular {
        emoji: String,
    }
    #[derive(Deserialize)]
    struct Custom {
        custom_emoji_id: String,
    }

    let WireType { kind } = decode(raw)?;
    Ok(match kind.as_ref() {
        "emoji" => Emoji::Regular(decode::<Regular>(raw)?.emoji),
        "custom_emoji" => Emoji::Custom(CustomEmojiId::BotApi(
            decode::<Custom>(raw)?.custom_emoji_id,
        )),
        _ => Emoji::Unknown(raw_unknown(raw, kind.into_owned())?),
    })
}

pub(super) fn project_raw_theme(bot: BotId, raw: &RawValue) -> Result<Theme, TransportError> {
    #[derive(Deserialize)]
    struct EmojiTheme<'a> {
        #[serde(borrow)]
        emojis: &'a RawValue,
        #[serde(default, deserialize_with = "http_some")]
        background_backdrop_id: Option<i32>,
    }
    #[derive(Deserialize)]
    struct GiftTheme<'a> {
        #[serde(borrow)]
        gift: &'a RawValue,
    }

    super::updates::payload::check_unique_fields(raw.get()).map_err(|_| invalid())?;
    let WireType { kind } = decode(raw)?;
    Ok(match kind.as_ref() {
        "emoji" => {
            let value: EmojiTheme<'_> = decode(raw)?;
            let mut decoder = serde_json::Deserializer::from_str(value.emojis.get());
            let emojis = BoundedSequence::try_new(MAX_EMOJIS, raw_emoji)
                .deserialize(&mut decoder)
                .map_err(|_| invalid())?;
            Theme::Emoji {
                emojis: Some(emojis),
                backdrop_id: value.background_backdrop_id,
            }
        }
        "unique_gift" => {
            let value: GiftTheme<'_> = decode(raw)?;
            let gift = serde_json::from_str(value.gift.get()).map_err(|_| invalid())?;
            Theme::UniqueGift(Box::new(super::gift::unique(bot, &gift)?))
        }
        _ => Theme::Unknown(raw_unknown(raw, kind.into_owned())?),
    })
}

#[derive(Deserialize)]
struct WireProfile<'a> {
    id: i64,
    #[serde(rename = "type", borrow)]
    kind: Cow<'a, str>,
    // Omission, unlike a present non-object value, is valid.
    #[serde(default, borrow, deserialize_with = "http_some")]
    share_theme: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WireBackdrops {
    backdrops: BoundedVec<HttpObject<WireBackdrop>, MAX_BACKDROPS>,
}

#[derive(Deserialize)]
struct WireBackdrop {
    id: i32,
    name: String,
    colors: HttpObject<WireColors>,
}

#[derive(Deserialize)]
struct WireColors {
    center_color: u32,
    edge_color: u32,
    symbol_color: u32,
    text_color: u32,
}

pub fn response(query: &Query, bytes: bytes::Bytes) -> Result<Snapshot, TransportError> {
    query.validate(query.bot, Protocol::BotApi)?;
    response_with_result(query, bytes, None)
}

fn response_with_result(
    query: &Query,
    bytes: bytes::Bytes,
    result: Option<core::range::Range<usize>>,
) -> Result<Snapshot, TransportError> {
    if bytes.is_empty() || bytes.len() > MAX_RESPONSE_BYTES {
        return Err(invalid());
    }
    let data = match query.request {
        Request::Backdrops { .. } => {
            let HttpObject(WireBackdrops {
                backdrops: BoundedVec(items),
            }) = decode_result(&bytes, result)?;
            let backdrops = items
                .into_iter()
                .map(|HttpObject(v)| Backdrop {
                    id: v.id,
                    name: v.name,
                    colors: Colors {
                        center: v.colors.0.center_color,
                        edge: v.colors.0.edge_color,
                        pattern: v.colors.0.symbol_color,
                        text: v.colors.0.text_color,
                    },
                })
                .collect();
            Data::Backdrops {
                hash: None,
                backdrops,
            }
        }
        Request::Profile { peer } => {
            let HttpObject(v): HttpObject<WireProfile<'_>> = decode_result(&bytes, result)?;
            if super::updates::peer_from_chat(v.id, &v.kind).map_err(|_| invalid())? != peer {
                return Err(invalid());
            }
            Data::Profile {
                theme: v
                    .share_theme
                    .map(|raw| project_raw_theme(query.bot, raw))
                    .transpose()?,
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

fn decode_result<'a, T: Deserialize<'a>>(
    bytes: &'a [u8],
    result: Option<core::range::Range<usize>>,
) -> Result<HttpObject<T>, TransportError> {
    match result {
        Some(range) => serde_json::from_slice(&bytes[range]).map_err(|_| invalid()),
        None => http_success(bytes).ok_or_else(invalid),
    }
}

#[async_trait::async_trait]
impl Transport for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn query_share_theme(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError> {
        let (method, params) = request(self.bot(), query)?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(method, &params)
            .await
            .map_err(|error| match error {
                ApiError::MethodResponseTooLarge { .. } => invalid(),
                other => theme::read_error(other.transport_error()),
            })?;
        response_with_result(query, bytes, Some(result))
    }
}
