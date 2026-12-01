//! Per-user boost observations with the complete HTTP response retained.
use super::{Client, updates::chat_id};
use crate::{
    boost::{
        self, MAX_BOOST_RESPONSE_BYTES, MAX_USER_BOOSTS, UserQuery, UserSnapshot, UserTransport,
    },
    event::RawFormat,
    model::{BotId, Peer, UserId},
    receipt::{BoundedSequence, HttpObject, http_some, http_success},
    transport::{RawResponse, TransportError},
};
use serde::{
    Deserialize, Deserializer,
    de::{Error as _, IgnoredAny, MapAccess, Visitor},
};
use serde_json::{Value, json, value::RawValue};
use std::borrow::Cow;
use tokio_util::sync::CancellationToken;

fn invalid() -> TransportError {
    TransportError::Invalid("invalid HTTP boost response metadata".into())
}

struct WireSource(boost::HttpSource);

impl<'de> Deserialize<'de> for WireSource {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Fields<'a> {
            #[serde(borrow)]
            source: Cow<'a, str>,
            // A future source can give these names different meanings. Defer
            // their interpretation until the tag is known, regardless of order.
            #[serde(borrow, default, deserialize_with = "http_some")]
            user: Option<&'a RawValue>,
            #[serde(borrow, default, deserialize_with = "http_some")]
            giveaway_message_id: Option<&'a RawValue>,
            #[serde(borrow, default, deserialize_with = "http_some")]
            prize_star_count: Option<&'a RawValue>,
            #[serde(borrow, default, deserialize_with = "http_some")]
            is_unclaimed: Option<&'a RawValue>,
        }

        #[derive(Deserialize)]
        struct WireUser {
            id: UserId,
        }

        fn field<'a, T: Deserialize<'a>, E: serde::de::Error>(raw: &'a RawValue) -> Result<T, E> {
            serde_json::from_str(raw.get()).map_err(E::custom)
        }

        fn user<E: serde::de::Error>(raw: &RawValue) -> Result<UserId, E> {
            field::<HttpObject<WireUser>, E>(raw).map(|HttpObject(user)| user.id)
        }

        let HttpObject(fields) = HttpObject::<Fields<'_>>::deserialize(de)?;
        Ok(Self(match fields.source.as_ref() {
            "premium" | "gift_code" => {
                let raw = fields.user.ok_or_else(|| D::Error::missing_field("user"))?;
                let user = user::<D::Error>(raw)?;
                if fields.source == "premium" {
                    boost::HttpSource::Premium { user }
                } else {
                    boost::HttpSource::GiftCode { user }
                }
            }
            "giveaway" => boost::HttpSource::Giveaway {
                message: field::<_, D::Error>(
                    fields
                        .giveaway_message_id
                        .ok_or_else(|| D::Error::missing_field("giveaway_message_id"))?,
                )?,
                user: fields.user.map(user::<D::Error>).transpose()?,
                prize_stars: fields
                    .prize_star_count
                    .map(field::<_, D::Error>)
                    .transpose()?,
                unclaimed: fields.is_unclaimed.map(field::<_, D::Error>).transpose()?,
            },
            _ => boost::HttpSource::Unknown {
                name: fields.source.into_owned(),
            },
        }))
    }
}

#[derive(Deserialize)]
struct Added {
    boost_id: String,
    source: WireSource,
    add_date: u64,
    expiration_date: u64,
}

impl Added {
    fn project(self, chat: Peer) -> boost::Change {
        change(
            chat,
            self.boost_id,
            self.source,
            boost::State::Updated {
                added_at: self.add_date,
                expires_at: self.expiration_date,
            },
        )
    }
}

fn change(
    chat: Peer,
    id: String,
    WireSource(source): WireSource,
    state: boost::State,
) -> boost::Change {
    boost::Change {
        chat,
        id: boost::Id::BotApi(id),
        state,
        details: boost::Details::BotApi { source },
    }
}

pub(super) fn observed(
    chat: Peer,
    raw: &RawValue,
    removed: bool,
) -> Result<boost::Change, TransportError> {
    #[derive(Deserialize)]
    struct Removed {
        boost_id: String,
        source: WireSource,
        remove_date: u64,
    }

    #[derive(Deserialize)]
    struct Update {
        boost: HttpObject<Added>,
    }

    let change = if removed {
        let HttpObject(row): HttpObject<Removed> =
            serde_json::from_str(raw.get()).map_err(|_| invalid())?;
        change(
            chat,
            row.boost_id,
            row.source,
            boost::State::Removed {
                removed_at: row.remove_date,
            },
        )
    } else {
        let HttpObject(update): HttpObject<Update> =
            serde_json::from_str(raw.get()).map_err(|_| invalid())?;
        update.boost.0.project(chat)
    };
    change.validate().map_err(|_| invalid())?;
    Ok(change)
}

struct Rows(Peer);

impl<'de> Visitor<'de> for Rows {
    type Value = Vec<boost::Change>;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a user chat boosts object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        #[derive(Deserialize)]
        #[serde(field_identifier, rename_all = "snake_case")]
        enum Field {
            Boosts,
            #[serde(other)]
            Other,
        }

        let mut boosts = None;
        while let Some(field) = map.next_key()? {
            match field {
                Field::Boosts if boosts.is_some() => {
                    return Err(A::Error::duplicate_field("boosts"));
                }
                Field::Boosts => {
                    boosts = Some(map.next_value_seed(BoundedSequence::new(
                        MAX_USER_BOOSTS,
                        |HttpObject(row): HttpObject<Added>| row.project(self.0),
                    ))?);
                }
                Field::Other => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        boosts.ok_or_else(|| A::Error::missing_field("boosts"))
    }
}

pub fn request(bot: BotId, query: &UserQuery) -> Result<(&'static str, Value), TransportError> {
    query.validate(bot)?;
    let chat = chat_id(query.chat)
        .map_err(|_| TransportError::Invalid("boost chat ID overflow".into()))?;
    Ok((
        "getUserChatBoosts",
        json!({"chat_id":chat,"user_id":query.user.0}),
    ))
}

pub fn response(query: &UserQuery, bytes: bytes::Bytes) -> Result<UserSnapshot, TransportError> {
    response_with_result(query, bytes, None)
}

fn response_with_result(
    query: &UserQuery,
    bytes: bytes::Bytes,
    result: Option<core::range::Range<usize>>,
) -> Result<UserSnapshot, TransportError> {
    query.validate(query.bot)?;
    if bytes.is_empty() || bytes.len() > MAX_BOOST_RESPONSE_BYTES {
        return Err(invalid());
    }
    let result = match result {
        Some(range) => &bytes[range],
        None => http_success::<&RawValue>(&bytes)
            .ok_or_else(invalid)?
            .get()
            .as_bytes(),
    };
    let mut decoder = serde_json::Deserializer::from_slice(result);
    let boosts = decoder
        .deserialize_map(Rows(query.chat))
        .map_err(|_| invalid())?;
    decoder.end().map_err(|_| invalid())?;
    let snapshot = UserSnapshot {
        query: query.clone(),
        boosts,
        native_page: None,
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    };
    snapshot.validate()?;
    Ok(snapshot)
}
#[async_trait::async_trait]
impl UserTransport for Client {
    async fn user_boosts(
        &self,
        query: &UserQuery,
        cancel: &CancellationToken,
    ) -> Result<UserSnapshot, TransportError> {
        let (method, params) = request(self.bot(), query)?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(method, &params)
            .await
            .map_err(|error| match error.transport_error() {
                TransportError::Uncertain(_) => TransportError::Retryable(
                    "boost lookup failed without a usable response".into(),
                ),
                other => other,
            })?;
        response_with_result(query, bytes, Some(result))
    }
}
