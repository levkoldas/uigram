//! Stars history evidence for explicit purchase reconciliation. This does not
//! synthesize Telegram service messages or automatically approve fulfillment.
use super::{ChargeIdentity, Error, Expected, Key, Product};
use crate::{
    event::RawFormat,
    model::{Peer, UserId},
    receipt::Protocol,
    stars::{self, Details, NativePeer, Partner, UserTransaction},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    Payment,
    Refund,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReviewReason {
    /// A known transaction category outside supported purchase evidence.
    UnsupportedKind,
    UnknownKind,
    Direction,
    /// Recognized product outside the pass's explicit selection.
    NotSelected,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Assessment {
    Invoice {
        kind: Kind,
        settled: bool,
        /// Nonzero affiliate amounts are not guessed to be included/excluded
        /// from the reported transaction amount.
        unadjusted_amount: bool,
        payload_present: bool,
    },
    PaidMedia {
        kind: Kind,
        settled: bool,
        unadjusted_amount: bool,
        payload_present: bool,
    },
    /// Native refund without enough product context to distinguish an invoice
    /// from paid media. It cannot prove a purchase or authorize a grant.
    Refund {
        settled: bool,
    },
    Review(ReviewReason),
}

/// Created from a trusted adapter snapshot. The query and first admission time
/// remain separate from the transaction date and raw transaction object.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Evidence {
    query: stars::Query,
    transaction: stars::Transaction,
    admitted_at_ms: u64,
}
super::redacted!(Evidence);

pub(super) struct Facts<'a> {
    pub(super) product: Option<Product>,
    kind: Kind,
    settled: bool,
    unadjusted_amount: bool,
    pub(super) payer: UserId,
    amount_nanos: i128,
    pub(super) payload: Option<&'a Bytes>,
}

impl Facts<'_> {
    pub(super) fn exact_payment_amount(&self) -> Option<i128> {
        (self.kind == Kind::Payment && self.settled && self.unadjusted_amount)
            .then_some(self.amount_nanos)
    }
}

impl Evidence {
    pub fn from_snapshot(
        snapshot: &stars::Snapshot,
        index: usize,
        admitted_at_ms: u64,
    ) -> Result<Self, Error> {
        snapshot.validate().map_err(|_| Error::Invalid)?;
        let stars::Data::History {
            transactions: Some(rows),
            ..
        } = &snapshot.data
        else {
            return Err(Error::Invalid);
        };
        let transaction = rows.get(index).ok_or(Error::Invalid)?;
        if transaction.raw.is_none() {
            return Err(Error::Invalid);
        }
        Ok(Self::from_row(&snapshot.query, transaction, admitted_at_ms))
    }
    /// Copy a row already checked as evidence or as part of a captured snapshot.
    pub(super) fn from_row(
        query: &stars::Query,
        transaction: &stars::Transaction,
        admitted_at_ms: u64,
    ) -> Self {
        Self {
            query: query.clone(),
            transaction: transaction.clone(),
            admitted_at_ms,
        }
    }
    pub fn query(&self) -> &stars::Query {
        &self.query
    }
    pub fn transaction(&self) -> &stars::Transaction {
        &self.transaction
    }
    pub fn admitted_at_ms(&self) -> u64 {
        self.admitted_at_ms
    }
    pub fn key(&self) -> Key {
        self.identity().into_owned()
    }
    pub(super) fn identity(&self) -> ChargeIdentity<'_> {
        Self::row_identity(&self.query, &self.transaction)
    }
    pub(super) fn row_identity<'a>(
        query: &stars::Query,
        transaction: &'a stars::Transaction,
    ) -> ChargeIdentity<'a> {
        ChargeIdentity {
            bot: query.bot,
            business: None,
            charge: &transaction.id,
        }
    }
    pub fn validate(&self) -> Result<(), Error> {
        let protocol = match self.transaction.raw.as_ref().map(|v| &v.format) {
            Some(RawFormat::Mtproto { layer }) if *layer > 0 => Protocol::Native,
            Some(RawFormat::BotApi) => Protocol::BotApi,
            _ => return Err(Error::Invalid),
        };
        let stars::Request::History { direction, .. } = &self.query.request else {
            return Err(Error::Invalid);
        };
        self.query
            .validate(self.query.bot, protocol)
            .map_err(|_| Error::Invalid)?;
        self.transaction
            .validate(protocol)
            .map_err(|_| Error::Invalid)?;
        if let Some(wanted) = direction
            && self
                .transaction
                .direction()
                .is_some_and(|actual| actual != *wanted)
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }
    pub(super) fn facts(&self) -> Result<Facts<'_>, ReviewReason> {
        Self::facts_for(&self.transaction)
    }
    pub(super) fn facts_for(transaction: &stars::Transaction) -> Result<Facts<'_>, ReviewReason> {
        match &transaction.details {
            Details::Native(v) => {
                let NativePeer::Peer(Peer::User(payer)) = v.peer else {
                    return Err(ReviewReason::UnsupportedKind);
                };
                let f = v.flags;
                if f.gift
                    || f.reaction
                    || f.stargift_upgrade
                    || f.business_transfer
                    || f.stargift_resale
                    || f.posts_search
                    || f.stargift_prepaid_upgrade
                    || f.stargift_drop_original_details
                    || f.phonegroup_message
                    || f.stargift_auction_bid
                    || f.offer
                    || v.gift.is_some()
                    || v.giveaway_post.is_some()
                    || v.floodskip_number.is_some()
                    || v.paid_messages.is_some()
                    || v.premium_gift_months.is_some()
                    || v.ads_proceeds.is_some()
                    || v.withdrawal.is_some()
                    || v.commission_per_mille.is_some() && v.affiliate.is_none()
                {
                    return Err(ReviewReason::UnsupportedKind);
                }
                let media =
                    v.message.is_some() || v.media.as_ref().is_some_and(|media| !media.is_empty());
                let invoice = v.title.as_ref().is_some_and(|s| !s.is_empty())
                    || v.description.as_ref().is_some_and(|s| !s.is_empty())
                    || v.photo.is_some()
                    || v.subscription_period.is_some_and(|period| period > 0);
                let product = match (media, invoice) {
                    (true, false) if v.subscription_period.is_none() => Some(Product::PaidMedia),
                    (false, true) => Some(Product::Invoice),
                    // Refunds may omit the original product details. Their
                    // explicit refund bit proves no new purchase of either kind.
                    (false, false) if f.refund => None,
                    _ => return Err(ReviewReason::UnknownKind),
                };
                let delta = v.amount.total_nanos();
                if f.refund && delta > 0 || !f.refund && delta < 0 {
                    return Err(ReviewReason::Direction);
                }
                Ok(Facts {
                    product,
                    kind: if f.refund {
                        Kind::Refund
                    } else {
                        Kind::Payment
                    },
                    settled: !f.pending && !f.failed,
                    unadjusted_amount: v
                        .affiliate
                        .as_ref()
                        .is_none_or(|a| a.amount.total_nanos() == 0),
                    payer: UserId(payer),
                    amount_nanos: delta.abs(),
                    payload: v.bot_payload.as_ref(),
                })
            }
            Details::BotApi(v) => {
                let (partner, kind) = match (&v.source, &v.receiver) {
                    (Some(p), None) => (p, Kind::Payment),
                    (None, Some(p)) => (p, Kind::Refund),
                    _ => return Err(ReviewReason::Direction),
                };
                let user = match partner {
                    Partner::User(user) => user,
                    Partner::Unknown(_) => return Err(ReviewReason::UnknownKind),
                    _ => return Err(ReviewReason::UnsupportedKind),
                };
                let (product, payload) = match user.transaction {
                    UserTransaction::InvoicePayment => {
                        if user.paid_media.is_some() || user.paid_media_payload.is_some() {
                            return Err(ReviewReason::UnknownKind);
                        }
                        (Product::Invoice, user.invoice_payload.as_ref())
                    }
                    UserTransaction::PaidMediaPayment => {
                        if user.invoice_payload.is_some() || user.subscription_period.is_some() {
                            return Err(ReviewReason::UnknownKind);
                        }
                        (Product::PaidMedia, user.paid_media_payload.as_ref())
                    }
                    UserTransaction::Unknown(_) => return Err(ReviewReason::UnknownKind),
                    _ => return Err(ReviewReason::UnsupportedKind),
                };
                if user.gift.is_some() || user.premium_subscription_duration.is_some() {
                    return Err(ReviewReason::UnknownKind);
                }
                Ok(Facts {
                    product: Some(product),
                    kind,
                    settled: true,
                    unadjusted_amount: user
                        .affiliate
                        .as_ref()
                        .is_none_or(|a| a.amount.total_nanos() == 0),
                    payer: user.user,
                    amount_nanos: v.amount.total_nanos(),
                    payload,
                })
            }
        }
    }
    pub fn assessment(&self) -> Assessment {
        let f = match self.facts() {
            Ok(facts) => facts,
            Err(reason) => return Assessment::Review(reason),
        };
        match f.product {
            Some(Product::Invoice) => Assessment::Invoice {
                kind: f.kind,
                settled: f.settled,
                unadjusted_amount: f.unadjusted_amount,
                payload_present: f.payload.is_some(),
            },
            Some(Product::PaidMedia) => Assessment::PaidMedia {
                kind: f.kind,
                settled: f.settled,
                unadjusted_amount: f.unadjusted_amount,
                payload_present: f.payload.is_some(),
            },
            None => Assessment::Refund { settled: f.settled },
        }
    }

    pub(in crate::payment) fn classify_product(
        transaction: &stars::Transaction,
    ) -> Result<Option<Product>, ReviewReason> {
        Self::facts_for(transaction).map(|facts| facts.product)
    }
    /// Candidate correlation only: a buyer may buy several items with the same
    /// payload. A notice supplies neither a transaction ID nor an amount and
    /// cannot authorize fulfillment. This can also match pending/failed rows;
    /// approval independently requires settled evidence and a trusted order.
    pub fn matches_paid_media_notice(&self, notice: &crate::paid_media::Purchase) -> bool {
        notice.validate().is_ok()
            && self.facts().is_ok_and(|f| {
                f.product == Some(Product::PaidMedia)
                    && f.kind == Kind::Payment
                    && f.payer == notice.buyer
                    && f.payload
                        .is_some_and(|p| p.as_ref() == notice.payload.as_bytes())
            })
    }
    pub(super) fn matches(&self, expected: &Expected) -> bool {
        self.facts().is_ok_and(|f| {
            f.product == Some(expected.product)
                && expected.currency == "XTR"
                && expected.payer == f.payer
                && f.exact_payment_amount()
                    == Some(i128::from(expected.total_amount) * 1_000_000_000)
                && f.payload == Some(&expected.payload)
        })
    }
    pub(super) fn refunded(&self) -> bool {
        self.facts()
            .is_ok_and(|f| f.kind == Kind::Refund && f.settled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        codec::MAX_JSON_DEPTH,
        model::BotId,
        payment::ledger::{Ledger, review},
        store::{MemoryStore, Store, StoreError, write_state},
        transport::RawResponse,
    };
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    fn invoice(date: i64, raw: &'static [u8]) -> Evidence {
        Evidence {
            query: stars::Query::history(BotId(1), Protocol::BotApi),
            transaction: stars::Transaction {
                id: "invoice".into(),
                date,
                details: Details::BotApi(Box::new(stars::HttpTransaction {
                    amount: stars::Amount { units: 1, nanos: 0 },
                    source: Some(Partner::User(Box::new(stars::UserPartner {
                        user: UserId(42),
                        transaction: UserTransaction::InvoicePayment,
                        affiliate: None,
                        invoice_payload: Some(Bytes::from_static(b"order")),
                        subscription_period: None,
                        paid_media: None,
                        paid_media_payload: None,
                        gift: None,
                        premium_subscription_duration: None,
                    }))),
                    receiver: None,
                })),
                raw: Some(RawResponse {
                    format: RawFormat::BotApi,
                    bytes: Bytes::from_static(raw),
                }),
            },
            admitted_at_ms: date as u64,
        }
    }

    #[tokio::test]
    async fn history_replay_preserves_provenance_even_after_review_excludes_the_row() {
        let ledger = Ledger::new(Arc::new(MemoryStore::default()), Default::default()).unwrap();
        let cancel = CancellationToken::new();
        let first = invoice(1, br#"{"id":"invoice","date":1}"#);
        let second = invoice(2, br#"{"id":"invoice","date":2}"#);
        ledger.observe_stars(&first, &cancel).await.unwrap();
        let mut replay = first.clone();
        replay.admitted_at_ms = 99;
        replay.query = first.query.history_at(&stars::Offset::BotApi(8)).unwrap();
        let unchanged = ledger.observe_stars(&replay, &cancel).await.unwrap();
        assert_eq!(unchanged.revision, 0);
        assert_eq!(unchanged.history, [first.clone()]);

        let additional = ledger.observe_stars(&second, &cancel).await.unwrap();
        assert!(!additional.held);
        assert_eq!(additional.history, [first, second.clone()]);
        let mut conflict = second;
        conflict.transaction.date += 1;
        let disputed = ledger.observe_stars(&conflict, &cancel).await.unwrap();
        assert!(disputed.held);
        assert_eq!(disputed.history.last(), Some(&conflict));
        let mut review = review::Command::for_snapshot(
            &disputed,
            "operator".into(),
            "wire object already accounted for".into(),
            review::Outcome::Release,
        )
        .unwrap();
        review.history[2] = review::Decision::Exclude;
        let reviewed = ledger.adjudicate(&review, &cancel).await.unwrap();
        assert!(!reviewed.held);
        assert_eq!(
            ledger.observe_stars(&conflict, &cancel).await.unwrap(),
            reviewed
        );
    }

    #[tokio::test]
    async fn persisted_revision_must_match_its_transition_history() {
        let store = Arc::new(MemoryStore::default());
        let ledger = Ledger::new(store.clone(), Default::default()).unwrap();
        let cancel = CancellationToken::new();
        ledger
            .observe_stars(&invoice(1, br#"{"id":"invoice","date":1}"#), &cancel)
            .await
            .unwrap();
        let second = invoice(2, br#"{"id":"invoice","date":2}"#);
        let observed = ledger.observe_stars(&second, &cancel).await.unwrap();
        assert_eq!(observed.revision, 1);
        let key = second.key();
        let scope = key.partition().unwrap();
        for revision in [0, 2, u64::MAX] {
            let mut state = store.load_state(&scope).await.unwrap().unwrap();
            let expected = state.control;
            state.control.version += 1;
            state.state.payment_ledger.as_mut().unwrap().revision = revision;
            assert!(
                write_state(store.as_ref(), &scope, Some(expected), &mut state, None)
                    .await
                    .unwrap()
            );

            assert!(matches!(
                ledger.inspect(&key, &cancel).await,
                Err(Error::Store(StoreError::Corrupt(_)))
            ));
            assert!(matches!(
                ledger.observe_stars(&second, &cancel).await,
                Err(Error::Store(StoreError::Corrupt(_)))
            ));
        }
    }

    #[tokio::test]
    async fn compact_ledger_budget_still_rejects_history_too_deep_for_archives() {
        let store = Arc::new(MemoryStore::default());
        let ledger = Ledger::new(store.clone(), Default::default()).unwrap();
        let query = stars::Query::history(BotId(1), Protocol::BotApi);
        let cancel = CancellationToken::new();
        // Ten enclosing objects/arrays precede the partner's gift value.
        let limit = MAX_JSON_DEPTH - 10;
        for depth in [limit, limit + 1] {
            let gift = (0..depth).fold(serde_json::Value::Null, |child, _| {
                serde_json::Value::Object(serde_json::Map::from_iter([("child".into(), child)]))
            });
            let row = stars::Transaction {
                id: format!("gift-{depth}"),
                date: 1,
                details: Details::BotApi(Box::new(stars::HttpTransaction {
                    amount: stars::Amount { units: 1, nanos: 0 },
                    source: Some(Partner::Chat {
                        chat: Peer::Group(1),
                        gift: Some(gift),
                    }),
                    receiver: None,
                })),
                raw: Some(RawResponse {
                    format: RawFormat::BotApi,
                    bytes: Bytes::from_static(b"{\"id\":\"history-evidence\"}"),
                }),
            };
            let evidence = Evidence::from_row(&query, &row, 1);
            let result = ledger.observe_stars(&evidence, &cancel).await;
            if depth == limit {
                assert_eq!(result.unwrap().history, [evidence]);
            } else {
                assert!(matches!(result, Err(Error::Invalid)));
                assert!(
                    ledger
                        .inspect(&evidence.key(), &cancel)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
        }
        #[cfg(feature = "archive")]
        {
            use crate::store::archive;
            let mut bytes = Vec::new();
            let config = archive::Config::default();
            let manifest = archive::export(store.as_ref(), &mut bytes, &config, &cancel)
                .await
                .unwrap();
            assert_eq!(manifest.records, 1);
            assert_eq!(
                archive::verify(bytes.as_slice(), &config, &cancel)
                    .await
                    .unwrap(),
                manifest
            );
        }
    }
}
