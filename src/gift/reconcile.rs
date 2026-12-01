//! Reconcile recorded gift operations with platform evidence.

use super::{Id, control};
use crate::{
    event::RawFormat,
    model::{BotId, Peer, Scope, Target},
    receipt::Protocol,
    stars::{self, Details, GiftIdentity, NativeFlags, NativePeer, Partner, UserTransaction},
    store::{
        OperationId, PayloadSizeError, StateRow, StorageBudget, Store, StoreError,
        state_payload_size, write_state,
    },
    time::Clock,
    transport::TransportError,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{future::Future, sync::Arc};
use tokio_util::sync::CancellationToken;

const PREFIX: &str = "gift-reconciliation:";
pub const MAX_RECEIPT_BYTES: usize = 512 * 1024;
pub const MAX_EVIDENCE_BYTES: usize = 384 * 1024;

fn invalid() -> TransportError {
    TransportError::Invalid("invalid or incompatible gift-expense evidence".into())
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Product {
    Gift(Id),
    Premium { months: u32 },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Expense {
    pub recipient: Peer,
    pub product: Product,
    /// Actual settled debit, not a catalog price or authorization for a new send.
    pub stars: u64,
}

/// Trusted adapter observations. Validation is not authentication of arbitrary
/// application-created or modified Telegram data.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Evidence {
    query: stars::Query,
    transaction: stars::Transaction,
}
impl Evidence {
    pub fn from_snapshot(snapshot: &stars::Snapshot, index: usize) -> Result<Self, TransportError> {
        snapshot.validate()?;
        let stars::Data::History {
            transactions: Some(rows),
            ..
        } = &snapshot.data
        else {
            return Err(invalid());
        };
        let row = rows.get(index).ok_or_else(invalid)?;
        if row.raw.as_ref().map(|r| &r.format) != Some(&snapshot.raw.format) {
            return Err(invalid());
        }
        let value = Self {
            query: snapshot.query.clone(),
            transaction: row.clone(),
        };
        value.validate()?;
        Ok(value)
    }
    pub fn query(&self) -> &stars::Query {
        &self.query
    }
    pub fn transaction(&self) -> &stars::Transaction {
        &self.transaction
    }
    pub fn protocol(&self) -> Result<Protocol, TransportError> {
        match self.transaction.raw.as_ref().map(|r| &r.format) {
            Some(RawFormat::Mtproto { layer: 1.. }) => Ok(Protocol::Native),
            Some(RawFormat::BotApi) => Ok(Protocol::BotApi),
            _ => Err(invalid()),
        }
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        self.expense().map(drop)
    }
    fn checked_expense(&self, protocol: Protocol) -> Result<Expense, TransportError> {
        self.query.validate(self.query.bot, protocol)?;
        if !matches!(
            self.query.request,
            stars::Request::History {
                direction: None | Some(stars::Direction::Outgoing),
                ..
            }
        ) {
            return Err(invalid());
        }
        state_payload_size(self, MAX_EVIDENCE_BYTES, 0).map_err(|_| invalid())?;
        self.transaction.validate(protocol)?;
        self.facts()
    }
    /// Recognizes settled bot-funded regular gifts and Premium gifts only.
    /// Business-account operations, resale, upgrades and refunds are distinct.
    pub fn expense(&self) -> Result<Expense, TransportError> {
        self.checked_expense(self.protocol()?)
    }
    fn facts(&self) -> Result<Expense, TransportError> {
        let delta = self.transaction.delta_nanostars().ok_or_else(invalid)?;
        if delta >= 0 || delta % 1_000_000_000 != 0 {
            return Err(invalid());
        }
        let stars = u64::try_from(-delta / 1_000_000_000).map_err(|_| invalid())?;
        let (recipient, product) = match &self.transaction.details {
            Details::Native(v) => {
                if v.flags != NativeFlags::default()
                    || v.bot_payload.is_some()
                    || v.message.is_some()
                    || v.media.is_some()
                    || v.subscription_period.is_some()
                    || v.giveaway_post.is_some()
                    || v.floodskip_number.is_some()
                    || v.commission_per_mille.is_some()
                    || v.affiliate.is_some()
                    || v.paid_messages.is_some()
                    || v.ads_proceeds.is_some()
                    || v.withdrawal.is_some()
                {
                    return Err(invalid());
                }
                let NativePeer::Peer(recipient) = v.peer else {
                    return Err(invalid());
                };
                let product = match (&v.gift_identity, &v.gift, v.premium_gift_months) {
                    (Some(GiftIdentity::Regular { id }), Some(raw), None)
                        if Some(&raw.format)
                            == self.transaction.raw.as_ref().map(|r| &r.format) =>
                    {
                        Product::Gift(Id::Native(*id))
                    }
                    (None, None, Some(months))
                        if months > 0 && matches!(recipient, Peer::User(_)) =>
                    {
                        Product::Premium { months }
                    }
                    _ => return Err(invalid()),
                };
                (recipient, product)
            }
            Details::BotApi(v) => {
                if v.source.is_some() {
                    return Err(invalid());
                }
                match v.receiver.as_ref() {
                    Some(Partner::User(user)) => {
                        if user.affiliate.is_some()
                            || user.invoice_payload.is_some()
                            || user.subscription_period.is_some()
                            || user.paid_media.is_some()
                            || user.paid_media_payload.is_some()
                        {
                            return Err(invalid());
                        }
                        let product = match (
                            &user.transaction,
                            &user.gift,
                            user.premium_subscription_duration,
                        ) {
                            (UserTransaction::GiftPurchase, Some(gift), None) => {
                                http_product(gift)?
                            }
                            (UserTransaction::PremiumPurchase, None, Some(months))
                                if months > 0 =>
                            {
                                Product::Premium { months }
                            }
                            _ => return Err(invalid()),
                        };
                        (Peer::User(user.user.0), product)
                    }
                    Some(Partner::Chat {
                        chat,
                        gift: Some(gift),
                    }) => (*chat, http_product(gift)?),
                    _ => return Err(invalid()),
                }
            }
        };
        if !super::peer(recipient) {
            return Err(invalid());
        }
        Ok(Expense {
            recipient,
            product,
            stars,
        })
    }
    /// A term match is only a candidate. Telegram provides no local operation
    /// ID and does not echo all gift options in a transaction row.
    pub fn candidate_for(
        &self,
        intent: &control::Intent,
    ) -> Result<Option<Expense>, TransportError> {
        intent.validate(intent.bot, intent.protocol)?;
        self.candidate_for_valid_intent(intent)
    }
    fn candidate_for_valid_intent(
        &self,
        intent: &control::Intent,
    ) -> Result<Option<Expense>, TransportError> {
        let protocol = self.protocol()?;
        let expense = self.checked_expense(protocol)?;
        if self.query.bot != intent.bot || protocol != intent.protocol {
            return Ok(None);
        }
        let matched = match &intent.action {
            control::Action::Send {
                gift,
                recipient,
                payment,
                ..
            } => {
                expense.recipient == *recipient
                    && matches!(&expense.product, Product::Gift(id) if id == gift)
                    && match payment {
                        control::PurchasePayment::ExactStars(amount) => expense.stars == *amount,
                        control::PurchasePayment::HttpServerPrice => true,
                    }
            }
            control::Action::Premium {
                recipient,
                months,
                stars,
                ..
            } => {
                expense.recipient == Peer::User(recipient.0)
                    && expense.product == Product::Premium { months: *months }
                    && expense.stars == *stars
            }
            _ => false,
        };
        Ok(matched.then_some(expense))
    }
}
fn http_product(value: &serde_json::Value) -> Result<Product, TransportError> {
    let id = Id::Http(
        value
            .get("id")
            .and_then(|v| v.as_str())
            .ok_or_else(invalid)?
            .into(),
    );
    id.validate(crate::receipt::Protocol::BotApi)?;
    Ok(Product::Gift(id))
}

/// Application-authorized binding after quiescing the original attempt. The
/// reviewer must establish which operation produced the selected transaction.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Review {
    pub id: OperationId,
    pub operation: OperationId,
    pub attempt: OperationId,
    pub reviewer: String,
    pub reason: String,
    pub evidence: Evidence,
}
impl Review {
    pub fn for_snapshot(
        snapshot: &control::Snapshot,
        evidence: Evidence,
        reviewer: String,
        reason: String,
    ) -> Result<Self, TransportError> {
        let review = Self {
            id: OperationId::default(),
            operation: snapshot.command.intent.id,
            attempt: snapshot.attempt,
            reviewer,
            reason,
            evidence,
        };
        review.validate_for(&snapshot.command)?;
        crate::codec::check_size(&review, MAX_RECEIPT_BYTES).map_err(|_| invalid())?;
        Ok(review)
    }
    fn validate_for(&self, command: &control::Command) -> Result<(), TransportError> {
        command.validate(command.intent.bot, command.intent.protocol)?;
        if self.id.0.is_nil()
            || self.operation != command.intent.id
            || self.attempt.0.is_nil()
            || self.reviewer.trim().is_empty()
            || self.reviewer.len() > 256
            || self.reviewer.chars().any(char::is_control)
            || self.reason.trim().is_empty()
            || self.reason.len() > 4096
            || self
                .evidence
                .candidate_for_valid_intent(&command.intent)?
                .is_none()
        {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub review: Review,
    /// Assigned when the transaction is first reserved; replay preserves it.
    pub recorded_at_ms: u64,
}
impl Receipt {
    pub fn validate_for(&self, command: &control::Command) -> Result<(), TransportError> {
        self.review.validate_for(command)?;
        crate::codec::check_size(self, MAX_RECEIPT_BYTES).map_err(|_| invalid())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claim {
    pub command: control::Command,
    pub receipt: Receipt,
}
// Keep the claim byte bound independent of the record codec.
#[derive(Serialize)]
struct ClaimSize<'a> {
    claim: &'a Claim,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Invalid(#[from] TransportError),
    #[error(transparent)]
    Journal(#[from] control::Error),
    #[error("gift reconciliation has conflicting transaction, review or attempt identity")]
    Conflict,
    #[error("gift reconciliation requires an existing journaled attempt")]
    Missing,
    #[error("gift reconciliation storage access cancelled")]
    Cancelled,
}

pub struct Reconciler {
    store: Arc<dyn Store>,
    journal: control::Journal,
    config: control::Config,
    clock: Clock,
}
impl Reconciler {
    pub fn new(store: Arc<dyn Store>, config: control::Config) -> Result<Self, Error> {
        let journal = control::Journal::new(store.clone(), config.clone())?;
        Ok(Self {
            store,
            journal,
            config,
            clock: Clock::new(),
        })
    }
    pub fn journal(&self) -> &control::Journal {
        &self.journal
    }
    /// A claim reserves a transaction; inspect its command in the journal to
    /// determine whether resolution also completed.
    pub async fn inspect(
        &self,
        bot: BotId,
        transaction: &str,
        cancel: &CancellationToken,
    ) -> Result<Option<Claim>, Error> {
        let partition = partition(bot, transaction)?;
        self.io(cancel, |_| async {
            self.store
                .load_state(&partition)
                .await?
                .map(|mut record| {
                    self.take_claim(&mut record, bot, transaction)
                        .map(|claim| *claim)
                })
                .transpose()
                .map_err(Error::Store)
        })
        .await
    }
    pub async fn confirm(
        &self,
        command: &control::Command,
        review: &Review,
        cancel: &CancellationToken,
    ) -> Result<control::Snapshot, Error> {
        review.validate_for(command)?;
        let snapshot = self
            .journal
            .inspect(command, cancel)
            .await?
            .ok_or(Error::Missing)?;
        if snapshot.attempt != review.attempt {
            return Err(Error::Conflict);
        }
        if let control::Status::Confirmed { outcome } = &snapshot.status {
            let receipt = outcome
                .reconciliation
                .as_deref()
                .filter(|receipt| receipt.review == *review)
                .ok_or(Error::Conflict)?;
            let claim = self
                .inspect(command.intent.bot, &review.evidence.transaction.id, cancel)
                .await?;
            if !claim.is_some_and(|claim| claim.command == *command && claim.receipt == *receipt) {
                return Err(StoreError::Corrupt(
                    "confirmed gift settlement lacks its matching transaction claim".into(),
                )
                .into());
            }
            return Ok(snapshot);
        }
        let verification = match snapshot.status {
            control::Status::InFlight => None,
            control::Status::Uncertain { partial } => partial.and_then(|p| p.verification),
            _ => return Err(Error::Conflict),
        };
        let claim = self.reserve(command, review, cancel).await?;
        let outcome = control::Outcome {
            command: claim.command,
            confirmation: None,
            verification,
            reconciliation: Some(Box::new(claim.receipt)),
        };
        Ok(self
            .journal
            .resolve(
                command,
                review.attempt,
                control::Resolution::Confirmed(Box::new(outcome)),
                cancel,
            )
            .await?)
    }
    fn take_claim(
        &self,
        record: &mut StateRow,
        bot: BotId,
        transaction: &str,
    ) -> Result<Box<Claim>, StoreError> {
        let corrupt = || StoreError::Corrupt("invalid gift reconciliation claim".into());
        let claim = record
            .state
            .gift_reconciliation
            .take()
            .ok_or_else(corrupt)?;
        state_payload_size(&ClaimSize { claim: &claim }, self.config.max_bytes, 3)
            .map_err(|_| corrupt())?;
        if claim.command.intent.bot != bot
            || claim.receipt.review.evidence.transaction.id != transaction
            || claim.receipt.validate_for(&claim.command).is_err()
        {
            return Err(corrupt());
        }
        Ok(claim)
    }
    async fn may_replace(&self, claim: &Claim, cancel: &CancellationToken) -> Result<bool, Error> {
        let Some(snapshot) = self
            .journal
            .inspect_id(claim.command.intent.bot, claim.command.intent.id, cancel)
            .await?
        else {
            // An absent journal cannot disprove the original binding.
            return Ok(false);
        };
        if snapshot.command.intent != claim.command.intent {
            return Ok(false);
        }
        Ok(match snapshot.status {
            // A bare RPC acknowledgement does not identify the transaction.
            control::Status::Confirmed { outcome } => outcome.reconciliation.is_some_and(|r| {
                r.review.evidence.transaction.id != claim.receipt.review.evidence.transaction.id
            }),
            control::Status::InFlight | control::Status::Uncertain { .. } => {
                // Every retry claims a new fence, and never retries from a
                // confirmed or uncertain attempt without a NotSent resolution.
                snapshot.attempt != claim.receipt.review.attempt
            }
            control::Status::Ready { .. }
            | control::Status::Throttled { .. }
            | control::Status::PreparationExpired
            | control::Status::Forbidden { .. } => true,
        })
    }

    async fn reserve(
        &self,
        command: &control::Command,
        review: &Review,
        cancel: &CancellationToken,
    ) -> Result<Claim, Error> {
        let transaction = &review.evidence.transaction.id;
        let scope = partition(command.intent.bot, transaction)?;
        let check_cancel = || {
            if cancel.is_cancelled() {
                Err(Error::Cancelled)
            } else {
                Ok(())
            }
        };
        self.io(cancel, |budget| async move {
            let mut proposed = None;
            for _ in 0..64 {
                let mut loaded = self.store.load_state(&scope).await?;
                budget.check()?;
                check_cancel()?;
                let expected = if let Some(record) = &mut loaded {
                    let claim = self.take_claim(record, command.intent.bot, transaction)?;
                    if claim.command == *command && claim.receipt.review == *review {
                        return Ok(*claim);
                    }
                    budget.check()?;
                    check_cancel()?;
                    if !self.may_replace(&claim, cancel).await? {
                        return Err(Error::Conflict);
                    }
                    Some(record.control)
                } else {
                    None
                };
                let mut record = loaded.unwrap_or_default();
                if record.control.frozen {
                    return Err(StoreError::ScopeHandoff.into());
                }
                record.control.version = expected
                    .map(|control| control.version.checked_add(1).ok_or(StoreError::Capacity))
                    .transpose()?
                    .unwrap_or(0);
                let claim = match proposed.take() {
                    Some(proposed) => proposed,
                    None => {
                        let claim = Box::new(Claim {
                            command: command.clone(),
                            receipt: Receipt {
                                review: review.clone(),
                                recorded_at_ms: self.clock.now(),
                            },
                        });
                        // Bound the already validated review with its new timestamp.
                        crate::codec::check_size(&claim.receipt, MAX_RECEIPT_BYTES)
                            .map_err(|_| invalid())?;
                        state_payload_size(&ClaimSize { claim: &claim }, self.config.max_bytes, 3)
                            .map_err(|error| match error {
                                PayloadSizeError::TooLarge => StoreError::Capacity,
                                PayloadSizeError::TooDeep | PayloadSizeError::Encoding => {
                                    StoreError::Invalid(
                                        "gift reconciliation claim cannot be encoded".into(),
                                    )
                                }
                            })?;
                        claim
                    }
                };
                record.state.gift_reconciliation = Some(claim);
                budget.check()?;
                check_cancel()?;
                let written =
                    write_state(self.store.as_ref(), &scope, expected, &mut record, None).await?;
                let claim = record
                    .state
                    .gift_reconciliation
                    .expect("proposal owns its claim");
                if written {
                    return Ok(*claim);
                }
                proposed = Some(claim);
                tokio::task::yield_now().await;
            }
            Err(StoreError::Conflict.into())
        })
        .await
    }
    async fn io<T, F>(
        &self,
        cancel: &CancellationToken,
        work: impl FnOnce(StorageBudget) -> F,
    ) -> Result<T, Error>
    where
        F: Future<Output = Result<T, Error>>,
    {
        let value = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            result = StorageBudget::run(
                self.config.io_timeout,
                "gift reconciliation storage access timed out",
                work,
            ) => result?,
        };
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        Ok(value)
    }
}
fn partition(bot: BotId, transaction: &str) -> Result<Scope, TransportError> {
    if bot.0 <= 0 || transaction.is_empty() || transaction.len() > 65536 {
        return Err(invalid());
    }
    let mut hash = Sha256::new();
    hash.update(b"uigram:gift-reconciliation:transaction\0");
    hash.update(transaction.as_bytes());
    Ok(Scope {
        bot,
        target: Target::Inline {
            id: crate::codec::prefixed_hex(PREFIX, &hash.finalize()),
        },
        owner: None,
        viewport: "gift-reconciliation".into(),
    })
}
crate::stars::redacted!(Product, Expense, Evidence, Review, Receipt, Claim);
