//! HTTP Stars reads with bounded transport IO and full response retention.
use super::{ApiError, Client, FieldNames, WireText};
use crate::{
    event::RawFormat,
    model::{BotId, Peer, UserId},
    receipt::{BoundedSequence, Protocol},
    stars::{self, invalid, *},
    transport::{RawResponse, TransportError},
};
use serde::{
    Deserializer,
    de::{Error as _, IgnoredAny, MapAccess, Visitor},
};
use serde_json::{Value, json, value::RawValue};
use std::fmt;
use tokio_util::sync::CancellationToken;

const BALANCE_METHOD: &str = "getMyStarBalance";
const BUSINESS_BALANCE_METHOD: &str = "getBusinessAccountStarBalance";
const HISTORY_METHOD: &str = "getStarTransactions";

pub(super) fn success_response_limit(method: &str) -> Option<usize> {
    [BALANCE_METHOD, BUSINESS_BALANCE_METHOD, HISTORY_METHOD]
        .iter()
        .any(|name| method.eq_ignore_ascii_case(name))
        .then_some(MAX_RESPONSE_BYTES)
}

pub fn stars_request(bot: BotId, query: &Query) -> Result<(&'static str, Value), TransportError> {
    query.validate(bot, Protocol::BotApi)?;
    Ok(match &query.request {
        Request::Balance => (BALANCE_METHOD, json!({})),
        Request::BusinessBalance { connection } => (
            BUSINESS_BALANCE_METHOD,
            json!({"business_connection_id": connection.as_str()}),
        ),
        Request::History {
            offset: Offset::BotApi(offset),
            limit,
            ..
        } => (HISTORY_METHOD, json!({"offset": offset, "limit": limit})),
        _ => return Err(invalid()),
    })
}
fn take_optional(v: &mut Value, field: &str) -> Option<Value> {
    // A known optional field may be absent; explicit null must still be
    // checked by the caller, just like any other present value.
    v.get_mut(field).map(Value::take)
}
fn string<'a>(v: &'a Value, field: &str) -> Result<&'a str, TransportError> {
    v.get(field)
        .and_then(Value::as_str)
        .filter(|v| stars::text(v, false))
        .ok_or_else(invalid)
}
fn integer(v: &Value, field: &str) -> Result<i64, TransportError> {
    v.get(field).and_then(Value::as_i64).ok_or_else(invalid)
}
fn unsigned(v: &Value, field: &str) -> Result<u32, TransportError> {
    u32::try_from(integer(v, field)?).map_err(|_| invalid())
}
fn bytes(v: &mut Value, field: &str) -> Result<Option<bytes::Bytes>, TransportError> {
    take_optional(v, field)
        .map(|v| match v {
            Value::String(v) if v.len() <= 65536 => Ok(bytes::Bytes::from(v)),
            _ => Err(invalid()),
        })
        .transpose()
}
fn user(v: &Value) -> Result<UserId, TransportError> {
    let id = integer(v, "id")?;
    if id <= 0 {
        return Err(invalid());
    }
    Ok(UserId(id))
}
fn chat(v: &Value) -> Result<Peer, TransportError> {
    super::updates::peer_from_chat(integer(v, "id")?, string(v, "type")?).map_err(|_| invalid())
}
fn owner(v: &Value, user_field: &str, chat_field: &str) -> Result<Option<Peer>, TransportError> {
    match (v.get(user_field), v.get(chat_field)) {
        (None, None) => Ok(None),
        (Some(v), None) => Ok(Some(Peer::User(user(v)?.0))),
        (None, Some(v)) => Ok(Some(chat(v)?)),
        _ => Err(invalid()),
    }
}
fn amount(v: &Value) -> Result<Amount, TransportError> {
    let units = integer(v, "amount")?;
    let nanos = v
        .get("nanostar_amount")
        .map(|v| {
            v.as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .ok_or_else(invalid)
        })
        .transpose()?
        .unwrap_or(0);
    let amount = Amount { units, nanos };
    amount.validate()?;
    Ok(amount)
}
fn withdrawal(v: &Value) -> Result<Withdrawal, TransportError> {
    Ok(match string(v, "type")? {
        "pending" => Withdrawal::Pending,
        "failed" => Withdrawal::Failed,
        "succeeded" => Withdrawal::Succeeded(WithdrawalReceipt {
            date: integer(v, "date")?,
            url: string(v, "url")?.into(),
        }),
        other => Withdrawal::Unknown(other.into()),
    })
}
fn partner(v: &mut Value) -> Result<Partner, TransportError> {
    Ok(match string(v, "type")? {
        "user" => {
            let transaction = match string(v, "transaction_type")? {
                "invoice_payment" => UserTransaction::InvoicePayment,
                "paid_media_payment" => UserTransaction::PaidMediaPayment,
                "gift_purchase" => UserTransaction::GiftPurchase,
                "premium_purchase" => UserTransaction::PremiumPurchase,
                "business_account_transfer" => UserTransaction::BusinessAccountTransfer,
                other => UserTransaction::Unknown(other.into()),
            };
            let affiliate = v
                .get("affiliate")
                .map(|a| {
                    Ok::<_, TransportError>(Affiliate {
                        peer: owner(a, "affiliate_user", "affiliate_chat")?,
                        commission_per_mille: unsigned(a, "commission_per_mille")?,
                        amount: amount(a)?,
                    })
                })
                .transpose()?;
            let paid_media = take_optional(v, "paid_media")
                .map(|v| match v {
                    Value::Array(media) if media.len() <= 100 => Ok(media),
                    _ => Err(invalid()),
                })
                .transpose()?;
            Partner::User(Box::new(UserPartner {
                user: user(&v["user"])?,
                transaction,
                affiliate,
                invoice_payload: bytes(v, "invoice_payload")?,
                subscription_period: v
                    .get("subscription_period")
                    .map(|_| unsigned(v, "subscription_period"))
                    .transpose()?,
                paid_media,
                paid_media_payload: bytes(v, "paid_media_payload")?,
                gift: take_optional(v, "gift"),
                premium_subscription_duration: v
                    .get("premium_subscription_duration")
                    .map(|_| unsigned(v, "premium_subscription_duration"))
                    .transpose()?,
            }))
        }
        "chat" => Partner::Chat {
            chat: chat(&v["chat"])?,
            gift: take_optional(v, "gift"),
        },
        "affiliate_program" => Partner::AffiliateProgram {
            sponsor: owner(v, "sponsor_user", "sponsor_chat")?,
            commission_per_mille: unsigned(v, "commission_per_mille")?,
        },
        "fragment" => Partner::Fragment {
            withdrawal: v.get("withdrawal_state").map(withdrawal).transpose()?,
        },
        "telegram_ads" => Partner::TelegramAds,
        "telegram_api" => Partner::TelegramApi {
            request_count: unsigned(v, "request_count")?,
        },
        "other" => Partner::Other,
        other => Partner::Unknown(other.into()),
    })
}
fn transaction(raw: &RawValue) -> Result<Transaction, TransportError> {
    super::updates::payload::check_unique_fields(raw.get()).map_err(|_| invalid())?;
    let mut v: Value = serde_json::from_str(raw.get()).map_err(|_| invalid())?;
    let id = match take_optional(&mut v, "id") {
        Some(Value::String(id)) if stars::text(&id, false) => id,
        _ => return Err(invalid()),
    };
    Ok(Transaction {
        id,
        date: integer(&v, "date")?,
        details: Details::BotApi(Box::new(HttpTransaction {
            amount: amount(&v)?,
            source: v.get_mut("source").map(partner).transpose()?,
            receiver: v.get_mut("receiver").map(partner).transpose()?,
        })),
        raw: Some(RawResponse {
            format: RawFormat::BotApi,
            // A retained charge must not keep an entire page allocation alive.
            bytes: bytes::Bytes::copy_from_slice(raw.get().as_bytes()),
        }),
    })
}

struct History {
    limit: usize,
}

impl<'de> Visitor<'de> for History {
    type Value = Vec<Transaction>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Stars history with at most {} transactions", self.limit)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut names = FieldNames::default();
        let mut rows = None;
        while let Some(WireText(name)) = map.next_key()? {
            let transactions = name == "transactions";
            if !names.insert(name) {
                return Err(A::Error::custom("duplicate Stars history field"));
            }
            if transactions {
                rows =
                    Some(map.next_value_seed(BoundedSequence::try_new(self.limit, transaction))?);
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        rows.ok_or_else(|| A::Error::missing_field("transactions"))
    }
}

pub fn stars_response(query: &Query, bytes: bytes::Bytes) -> Result<Snapshot, TransportError> {
    query.validate(query.bot, Protocol::BotApi)?;
    response_with_result(query, bytes, None)
}

fn response_with_result(
    query: &Query,
    bytes: bytes::Bytes,
    result: Option<core::range::Range<usize>>,
) -> Result<Snapshot, TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(invalid());
    }
    let result = match result {
        Some(range) => &bytes[range],
        None => crate::receipt::http_success::<&RawValue>(&bytes)
            .ok_or_else(invalid)?
            .get()
            .as_bytes(),
    };
    if result.first() != Some(&b'{') {
        return Err(invalid());
    }
    let data = match &query.request {
        Request::Balance | Request::BusinessBalance { .. } => {
            let result = std::str::from_utf8(result).map_err(|_| invalid())?;
            super::updates::payload::check_unique_fields(result).map_err(|_| invalid())?;
            let value = serde_json::from_str(result).map_err(|_| invalid())?;
            Data::Balance(amount(&value)?)
        }
        Request::History {
            offset: Offset::BotApi(offset),
            limit,
            ..
        } => {
            // Project directly into the final vector at the requested limit.
            let mut de = serde_json::Deserializer::from_slice(result);
            let transactions = de
                .deserialize_map(History {
                    limit: usize::from(*limit),
                })
                .map_err(|_| invalid())?;
            de.end().map_err(|_| invalid())?;
            let next = (!transactions.is_empty())
                .then(|| Offset::BotApi(*offset + transactions.len() as u32));
            Data::History {
                balance: None,
                transactions: Some(transactions),
                next,
            }
        }
        _ => return Err(invalid()),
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
impl stars::Transport for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn query_stars(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError> {
        let (method, params) = stars_request(self.bot(), query)?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(method, &params)
            .await
            .map_err(|e| match e {
                ApiError::MethodResponseTooLarge { .. } => invalid(),
                e => stars::read_error(e.transport_error()),
            })?;
        response_with_result(query, bytes, Some(result))
    }
}
