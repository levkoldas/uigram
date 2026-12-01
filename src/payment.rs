//! Checkout, shipping, and refund operations with typed payment evidence.

use crate::{
    event::{Envelope, Event, QueryId, RawFormat, ShippingAddress},
    model::{BotId, Peer, Scope, UserId},
    operation,
    receipt::Protocol,
    store::{self, BatchSize, OperationId, StateRow, Store, StoreError},
    transport::{RawResponse, TransportError},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
#[cfg(any(feature = "telegram", feature = "bot-api"))]
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Durable charge evidence, application fulfillment and refund compensation.
pub mod ledger;
/// Durable Stars-history collection and charge evidence admission.
pub mod reconcile;

// Scan keys first, then fetch only the state of matching partitions. The
// two reads need not share a snapshot; keep paging even if a key disappears.
async fn scan_states<T, E: From<StoreError>>(
    store: &dyn Store,
    after: Option<&str>,
    limit: usize,
    mut check: impl FnMut() -> Result<(), E>,
    include: impl FnMut(&Scope) -> bool,
    mut project: impl FnMut(&Scope, StateRow) -> Result<T, E>,
) -> Result<(Vec<T>, Option<String>), E> {
    store::validate_page(limit)?;
    let page = store.scan(after, limit).await?;
    page.validate_request(after, limit)?;
    let (mut scopes, next) = page.into_parts();
    scopes.retain(include);
    let mut entries = Vec::with_capacity(scopes.len());
    let mut remaining = scopes.as_slice();
    let mut batch_size = BatchSize::default();
    while !remaining.is_empty() {
        check()?;
        let (count, records) = batch_size
            .load(remaining, |batch| store.load_states(batch), &mut check)
            .await;
        let (batch, rest) = remaining.split_at(count);
        remaining = rest;
        let records = records?;
        if records.len() != batch.len() {
            return Err(
                StoreError::Corrupt("store returned a mismatched state batch".into()).into(),
            );
        }
        for (scope, record) in batch.iter().zip(records) {
            tokio::task::consume_budget().await;
            // The backend or the previous projection may have spent the rest
            // of the window without yielding to the outer deadline.
            check()?;
            if let Some(record) = record {
                entries.push(project(scope, record)?);
            }
        }
    }
    Ok((entries, next))
}

// `parents` counts containers between the journal entry and the transaction.
fn validate_history_archive_data(
    transaction: &crate::stars::Transaction,
    parents: u8,
) -> Result<(), StoreError> {
    use crate::stars::{Details, Partner};
    use store::validate_nested_state_data_value as check;

    let Details::BotApi(details) = &transaction.details else {
        return Ok(());
    };
    // The store helper already counts Record, State, and the journal entry.
    // Add the transaction and the enum/payload pairs for details and partner.
    let depth = parents + 5;
    for partner in [&details.source, &details.receiver].into_iter().flatten() {
        match partner {
            Partner::User(user) => {
                if let Some(gift) = &user.gift {
                    check(gift, depth)?;
                }
                for item in user.paid_media.iter().flatten() {
                    check(item, depth + 1)?;
                }
            }
            Partner::Chat {
                gift: Some(gift), ..
            } => check(gift, depth)?,
            _ => {}
        }
    }
    Ok(())
}

pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub const CHECKOUT_WINDOW_MS: u64 = 10_000;
pub type Journal = operation::Journal<Command>;
pub type Error = operation::Error<Outcome>;
pub type Status = operation::Status<Outcome>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Resolution = operation::Resolution<Outcome>;
pub use operation::Config;

pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("payment operation has no valid acknowledgement".into())
}
fn text(value: &str, empty: bool) -> bool {
    (empty || !value.is_empty()) && value.len() <= 4096
}
pub(crate) fn money(currency: &str, amount: i64) -> Result<(), TransportError> {
    if currency.len() != 3 || !currency.bytes().all(|b| b.is_ascii_uppercase()) || amount < 0 {
        return Err(invalid("invalid payment currency or amount"));
    }
    Ok(())
}
pub(crate) fn payload(value: &[u8]) -> Result<(), TransportError> {
    if value.len() > 65536 {
        return Err(invalid("payment payload exceeds resource bound"));
    }
    Ok(())
}
pub(crate) fn address(value: &ShippingAddress) -> Result<(), TransportError> {
    if value.country_code.len() != 2
        || !value.country_code.bytes().all(|b| b.is_ascii_uppercase())
        || [
            &value.state,
            &value.city,
            &value.street_line1,
            &value.street_line2,
            &value.post_code,
        ]
        .iter()
        .any(|s| !text(s, true))
    {
        return Err(invalid("invalid shipping address"));
    }
    Ok(())
}
macro_rules! redacted {
    ($($ty:ty),+ $(,)?) => {$ (
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($ty), "([redacted])"))
            }
        }
    )+};
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderInfo {
    pub name: Option<String>,
    pub phone_number: Option<String>,
    pub email: Option<String>,
    pub shipping_address: Option<ShippingAddress>,
}
impl OrderInfo {
    pub fn validate(&self) -> Result<(), TransportError> {
        if [&self.name, &self.phone_number, &self.email]
            .into_iter()
            .flatten()
            .any(|v| !text(v, true))
        {
            return Err(invalid("order information exceeds resource bound"));
        }
        if let Some(value) = &self.shipping_address {
            address(value)?;
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Charge {
    /// Telegram's charge identifier; native `PaymentCharge.id` and HTTP
    /// `telegram_payment_charge_id` name the same kind of identifier.
    pub telegram: String,
    /// None means absent, rather than an empty identifier supplied by Telegram.
    pub provider: Option<String>,
}
impl Charge {
    pub fn validate(&self) -> Result<(), TransportError> {
        if !text(&self.telegram, false) || self.provider.as_ref().is_some_and(|v| !text(v, true)) {
            return Err(invalid("invalid payment charge identifier"));
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Received {
    pub currency: String,
    pub total_amount: i64,
    pub payload: Bytes,
    pub charge: Charge,
    pub shipping_option_id: Option<String>,
    pub order_info: Option<Box<OrderInfo>>,
    pub recurring: bool,
    pub first_recurring: bool,
    pub subscription_until: Option<i64>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refunded {
    pub currency: String,
    pub total_amount: i64,
    pub payload: Option<Bytes>,
    pub charge: Charge,
    /// Native peer that returned the funds, separate from the service-message
    /// sender and not necessarily the original payer. Absent in the HTTP event.
    pub peer: Option<Peer>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Payment {
    Received(Received),
    Refunded(Refunded),
}
impl Payment {
    pub fn validate(&self) -> Result<(), TransportError> {
        match self {
            Self::Received(v) => {
                money(&v.currency, v.total_amount)?;
                payload(&v.payload)?;
                v.charge.validate()?;
                if v.shipping_option_id
                    .as_ref()
                    .is_some_and(|v| !text(v, true))
                    || v.subscription_until.is_some_and(|v| v < 0)
                    || v.first_recurring && !v.recurring
                {
                    return Err(invalid("invalid recurring payment or shipping metadata"));
                }
                if let Some(info) = &v.order_info {
                    info.validate()?;
                }
            }
            Self::Refunded(v) => {
                money(&v.currency, v.total_amount)?;
                v.charge.validate()?;
                if let Some(value) = &v.payload {
                    payload(value)?;
                }
                if v.peer.is_some_and(|p| p.bare_id() <= 0) {
                    return Err(invalid("invalid refund peer"));
                }
            }
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionChange {
    pub user: UserId,
    pub payload: Bytes,
    pub canceled: bool,
    pub payment_failed: bool,
    pub restored: bool,
    /// An unrecognized Bot API state. All three known flags are false in this
    /// case; absence of a known flag is not evidence of an active subscription.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unknown_state: Option<String>,
}
impl SubscriptionChange {
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.user.0 <= 0 {
            return Err(invalid("invalid subscription user"));
        }
        if self.unknown_state.as_ref().is_some_and(|state| {
            !text(state, false)
                || matches!(state.as_str(), "canceled" | "active" | "failed")
                || self.canceled
                || self.payment_failed
                || self.restored
        }) {
            return Err(invalid("invalid unknown subscription state"));
        }
        payload(&self.payload)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryKind {
    Shipping,
    Checkout,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Query {
    pub bot: BotId,
    pub id: QueryId,
    pub user: UserId,
    pub kind: QueryKind,
    /// Local first admission time; Telegram's ten-second checkout clock starts
    /// earlier, when it sends the query. This is only an upper bound on validity.
    pub received_at_ms: u64,
}
impl Query {
    pub fn from_envelope(envelope: &Envelope) -> Result<Self, TransportError> {
        envelope
            .validate_scope()
            .map_err(|e| invalid(&e.to_string()))?;
        let (id, kind) = match &envelope.event {
            Event::Shipping {
                query_id,
                payload: value,
                address: a,
            } => {
                payload(value)?;
                address(a)?;
                (query_id, QueryKind::Shipping)
            }
            Event::Checkout {
                query_id,
                payload: value,
                currency,
                total_amount,
                shipping_option_id,
                order_info,
            } => {
                payload(value)?;
                money(currency, *total_amount)?;
                if shipping_option_id.as_ref().is_some_and(|v| !text(v, true)) {
                    return Err(invalid("invalid shipping option"));
                }
                if let Some(info) = order_info {
                    info.validate()?;
                }
                (query_id, QueryKind::Checkout)
            }
            _ => return Err(invalid("event is not a payment query")),
        };
        let value = Self {
            bot: envelope.scope.bot,
            id: id.clone(),
            user: envelope
                .actor
                .ok_or_else(|| invalid("payment query has no actor"))?,
            kind,
            received_at_ms: envelope.received_at_ms,
        };
        value.validate()?;
        if envelope.raw.as_ref().is_some_and(|r| {
            !matches!(
                (&r.format, &value.id),
                (RawFormat::Mtproto { .. }, QueryId::Mtproto(_))
                    | (RawFormat::BotApi, QueryId::BotApi(_))
            )
        }) {
            return Err(invalid("payment query protocol mismatch"));
        }
        Ok(value)
    }
    pub fn protocol(&self) -> Protocol {
        match self.id {
            QueryId::Mtproto(_) => Protocol::Native,
            QueryId::BotApi(_) => Protocol::BotApi,
        }
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.bot.0 <= 0
            || self.user.0 <= 0
            || !self.id.is_valid()
            || self
                .received_at_ms
                .checked_add(CHECKOUT_WINDOW_MS)
                .is_none()
        {
            return Err(invalid("invalid payment query context"));
        }
        Ok(())
    }
    /// Frozen domain-separated identity: another response to this query conflicts
    /// with the original journaled response instead of opening another claim.
    pub fn operation_id(&self) -> OperationId {
        let mut hash = Sha256::new();
        hash.update(b"uigram.payment.query.v1\0");
        hash.update(self.bot.0.to_le_bytes());
        hash.update([match self.kind {
            QueryKind::Shipping => 0,
            QueryKind::Checkout => 1,
        }]);
        match &self.id {
            QueryId::Mtproto(id) => {
                hash.update([0]);
                hash.update(id.to_le_bytes());
            }
            QueryId::BotApi(id) => {
                hash.update([1]);
                hash.update(id.as_bytes());
            }
        }
        let mut bytes: [u8; 16] = hash.finalize()[..16].try_into().expect("digest length");
        if bytes == [0; 16] {
            bytes[15] = 1;
        }
        OperationId(uuid::Uuid::from_bytes(bytes))
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Price {
    pub label: String,
    pub amount: i64,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShippingOption {
    pub id: String,
    pub title: String,
    pub prices: Vec<Price>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShippingResponse {
    Options(Vec<ShippingOption>),
    Reject { message: String },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CheckoutResponse {
    Approve,
    Reject { message: String },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Shipping {
        query: Query,
        response: ShippingResponse,
    },
    Checkout {
        query: Query,
        response: CheckoutResponse,
    },
    RefundStars {
        user: UserId,
        /// Telegram charge ID, not the payment provider's charge ID.
        charge_id: String,
    },
    SetSubscription {
        user: UserId,
        /// Telegram charge ID of the first payment for this subscription.
        charge_id: String,
        /// False permits user reactivation; it does not itself collect payment.
        canceled: bool,
    },
}
impl Action {
    pub fn query(&self) -> Option<&Query> {
        match self {
            Self::Shipping { query, .. } | Self::Checkout { query, .. } => Some(query),
            _ => None,
        }
    }
    pub fn user(&self) -> UserId {
        match self {
            Self::Shipping { query, .. } | Self::Checkout { query, .. } => query.user,
            Self::RefundStars { user, .. } | Self::SetSubscription { user, .. } => *user,
        }
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub id: OperationId,
    pub bot: BotId,
    pub protocol: Protocol,
    pub action: Action,
}
impl Command {
    pub fn shipping(query: Query, response: ShippingResponse) -> Self {
        Self {
            id: query.operation_id(),
            bot: query.bot,
            protocol: query.protocol(),
            action: Action::Shipping { query, response },
        }
    }
    pub fn checkout(query: Query, response: CheckoutResponse) -> Self {
        Self {
            id: query.operation_id(),
            bot: query.bot,
            protocol: query.protocol(),
            action: Action::Checkout { query, response },
        }
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.id.0.is_nil()
            || self.bot.0 <= 0
            || self.bot != bot
            || self.protocol != protocol
            || self.action.user().0 <= 0
        {
            return Err(invalid("payment command identity mismatch"));
        }
        if let Some(query) = self.action.query() {
            query.validate()?;
            if query.bot != bot
                || query.protocol() != protocol
                || query.operation_id() != self.id
                || matches!(self.action, Action::Shipping { .. })
                    != (query.kind == QueryKind::Shipping)
            {
                return Err(invalid("payment query identity or kind mismatch"));
            }
        }
        match &self.action {
            Action::Shipping {
                response: ShippingResponse::Options(options),
                ..
            } => {
                if options.is_empty() || options.len() > 100 {
                    return Err(invalid("shipping options exceed resource bound"));
                }
                let mut ids = BTreeSet::new();
                for option in options {
                    if !text(&option.id, false)
                        || !text(&option.title, false)
                        || !ids.insert(&option.id)
                        || option.prices.is_empty()
                        || option.prices.len() > 1000
                    {
                        return Err(invalid("invalid shipping option"));
                    }
                    let mut sum = 0i64;
                    for price in &option.prices {
                        if !text(&price.label, false) {
                            return Err(invalid("invalid price label"));
                        }
                        sum = sum
                            .checked_add(price.amount)
                            .ok_or_else(|| invalid("shipping amount overflow"))?;
                    }
                    if sum < 0 {
                        return Err(invalid("negative shipping total"));
                    }
                }
            }
            Action::Shipping {
                response: ShippingResponse::Reject { message },
                ..
            }
            | Action::Checkout {
                response: CheckoutResponse::Reject { message },
                ..
            } => {
                if !text(message, false) {
                    return Err(invalid("invalid payment rejection message"));
                }
            }
            Action::RefundStars { charge_id, .. } | Action::SetSubscription { charge_id, .. }
                if !text(charge_id, false) =>
            {
                return Err(invalid("invalid Telegram charge identifier"));
            }
            _ => {}
        }
        Ok(())
    }
    pub fn validate_at_ms(&self, now: u64) -> Result<(), TransportError> {
        self.validate(self.bot, self.protocol)?;
        if let Some(query) = self.action.query()
            && query.kind == QueryKind::Checkout
            && (query.received_at_ms > now || now >= query.received_at_ms + CHECKOUT_WINDOW_MS)
        {
            return Err(invalid(
                "checkout query is outside its local response window",
            ));
        }
        Ok(())
    }

    #[cfg(any(feature = "telegram", feature = "bot-api"))]
    pub(crate) fn checkout_deadline(&self) -> Result<Option<Instant>, TransportError> {
        let Action::Checkout { query, .. } = &self.action else {
            return Ok(None);
        };
        let clock = crate::time::Clock::new();
        self.validate_at_ms(clock.now())?;
        clock
            .instant_at_ms(query.received_at_ms + CHECKOUT_WINDOW_MS)
            .map(Some)
            .ok_or_else(|| invalid("checkout deadline out of range"))
    }
}

/// Successful RPC acknowledgement, not a replacement for the payment service
/// event or an assertion that a subscription renewed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: Command,
    pub raw: RawResponse,
}
pub(crate) fn native_updates_acknowledged(bytes: &[u8], layer: u32) -> bool {
    if layer == 0 {
        return false;
    }
    #[cfg(feature = "telegram")]
    if layer == crate::telegram::LAYER as u32 {
        return crate::telegram::payment::canonical_updates(bytes);
    }
    // A matching TL decoder is needed to confirm nested values from other layers.
    crate::receipt::native_portable_updates(bytes)
}

impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.bot, self.command.protocol)?;
        if self.raw.bytes.len() > MAX_RESPONSE_BYTES {
            return Err(uncertain());
        }
        let bytes = self.raw.bytes.as_ref();
        let acknowledged = match (&self.raw.format, self.command.protocol) {
            (RawFormat::BotApi, Protocol::BotApi) => {
                crate::receipt::http_boolean_acknowledged(bytes)
            }
            (RawFormat::Mtproto { layer }, Protocol::Native) if *layer > 0 => {
                if matches!(self.command.action, Action::RefundStars { .. }) {
                    native_updates_acknowledged(bytes, *layer)
                } else {
                    bytes == 0x9972_75b5u32.to_le_bytes() // boolTrue
                }
            }
            _ => false,
        };
        if !acknowledged {
            return Err(uncertain());
        }
        Ok(())
    }
}
redacted!(
    OrderInfo,
    Charge,
    Received,
    Refunded,
    SubscriptionChange,
    Query,
    Price,
    ShippingOption,
    Action,
    Command
);

#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    fn bot(&self) -> BotId;
    fn protocol(&self) -> Protocol;
    async fn execute_payment(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError>;
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "uigram:payment:";
    const VIEWPORT: &'static str = "__uigram_payment";
    const RECEIPT_OVERHEAD: usize = 4 * MAX_RESPONSE_BYTES + 8192;
    const RECHECK_DEADLINE_AFTER_CLAIM: bool = true;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        self.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at_ms(&self, now: u64) -> Result<(), TransportError> {
        self.validate_at_ms(now)
    }
    fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        // This seconds-based entry point cannot rule out a query admitted
        // later in the same second. Dispatch uses the millisecond validator.
        self.validate(self.bot, self.protocol)?;
        if let Some(query) = self.action.query()
            && query.kind == QueryKind::Checkout
            && (query.received_at_ms / 1000 > now
                || now.saturating_mul(1000) >= query.received_at_ms + CHECKOUT_WINDOW_MS)
        {
            return Err(invalid(
                "checkout query is outside its local response window",
            ));
        }
        Ok(())
    }
}
impl operation::Outcome for Outcome {
    type Command = Command;
    fn command(&self) -> &Command {
        &self.command
    }
    fn validate(&self) -> Result<(), TransportError> {
        self.validate()
    }
    fn complete(&self) -> bool {
        true
    }
    fn has_deliveries(&self) -> bool {
        true
    }
    fn preserves(&self, partial: &Self) -> bool {
        self == partial
    }
}
#[async_trait::async_trait]
impl<T: Transport + ?Sized> operation::Transport<Command> for T {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        self.protocol()
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        self.execute_payment(command, cancel).await
    }
}
impl operation::Journal<Command> {
    pub async fn execute_payment(
        &self,
        transport: &(impl Transport + ?Sized),
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, Error> {
        self.execute(transport, command, cancel).await
    }
}

#[cfg(feature = "telegram")]
pub(crate) async fn dispatch<T>(
    deadline: Option<Instant>,
    cancel: &CancellationToken,
    work: impl Future<Output = Result<T, TransportError>>,
) -> Result<T, TransportError> {
    let mut polled = false;
    let result = tokio::select! { biased;
        _ = cancel.cancelled() => Err(()),
        result = async {
            let start = async {
                polled = true;
                work.await
            };
            match deadline {
                Some(deadline) => crate::time::before_deadline(deadline, start).await,
                None => Some(start.await),
            }
        } => Ok(result),
    };
    match result {
        Ok(Some(result)) => result,
        Ok(None) if polled => Err(TransportError::Uncertain(
            "checkout response deadline elapsed during dispatch".into(),
        )),
        Ok(None) => Err(invalid("checkout query expired before native dispatch")),
        Err(()) if polled => Err(TransportError::Uncertain(
            "payment operation cancelled during dispatch".into(),
        )),
        Err(()) => Err(TransportError::Retryable(
            "payment operation cancelled before dispatch".into(),
        )),
    }
}
