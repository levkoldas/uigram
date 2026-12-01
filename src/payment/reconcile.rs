//! Match recorded payments against observed settlement evidence.

use super::ledger::{
    self, Product,
    history::{Evidence, ReviewReason},
};
use crate::{
    model::{BotId, Scope, Target},
    receipt::Protocol,
    stars::{self, Data, Query, Reader, Request as StarsRequest},
    store::{
        LeaseTiming, LeaseToken, PayloadSizeError, Repository, StateRow, StorageBudget, Store,
        StoreError, WriteDeadline, binary_payload_size, write_state,
    },
    time::{Clock, before_deadline},
    transport::TransportError,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{future::Future, ops::ControlFlow, pin::pin, sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const PREFIX: &str = "stars-reconciliation:";
const VIEWPORT: &str = "stars-reconciliation";
const MAX_RUN_PAGES: u64 = 1_000_000;
const STORAGE_TIMEOUT: &str = "Stars reconciliation storage timed out";

fn native_offset(next: Option<&stars::Offset>) -> Result<&str, Error> {
    match next {
        Some(stars::Offset::Native(offset)) => Ok(offset),
        _ => Err(Error::Invalid),
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Key {
    pub bot: BotId,
    /// A new identifier starts a new pass. Never reuse one for another query.
    pub id: Uuid,
}
impl Key {
    pub fn validate(&self) -> Result<(), Error> {
        if self.bot.0 <= 0 || self.id.is_nil() {
            return Err(Error::Invalid);
        }
        Ok(())
    }
    fn scope(&self, suffix: impl std::fmt::Display) -> Result<Scope, Error> {
        self.validate()?;
        Ok(Scope {
            bot: self.bot,
            target: Target::Inline {
                id: format!("{PREFIX}{}:{suffix}", self.id),
            },
            owner: None,
            viewport: VIEWPORT.into(),
        })
    }

    fn cursor_scope(&self, offset: &str) -> Result<Scope, Error> {
        // The run fixes the query filters, so the opaque offset is the only
        // varying part of the cursor identity within this key.
        self.scope(crate::codec::prefixed_hex(
            "cursor:",
            &Sha256::digest(offset.as_bytes()),
        ))
    }

    /// Private control partition, not a sendable inline message.
    pub fn partition(&self) -> Result<Scope, Error> {
        self.scope("run")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Selection {
    /// A specific purchase product, plus native refunds without product context.
    Product(Product),
    /// Invoice and paid-media history, including refunds without product context.
    Purchases,
    /// Admit every row; the ledger holds unknown and unsupported evidence for review.
    All,
}
impl Selection {
    fn retained(self, row: &stars::Transaction) -> Option<ReviewReason> {
        let wanted = match self {
            Self::All => return None,
            Self::Purchases => None,
            Self::Product(product) => Some(product),
        };
        match Evidence::classify_product(row) {
            Err(reason) => Some(reason),
            Ok(Some(product)) if wanted.is_some_and(|wanted| product != wanted) => {
                Some(ReviewReason::NotSelected)
            }
            Ok(_) => None,
        }
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub key: Key,
    pub query: Query,
    pub selection: Selection,
}
impl Request {
    fn protocol(&self) -> Result<Protocol, Error> {
        match &self.query.request {
            StarsRequest::History {
                offset: stars::Offset::Native(_),
                ..
            } => Ok(Protocol::Native),
            StarsRequest::History {
                offset: stars::Offset::BotApi(_),
                ..
            } => Ok(Protocol::BotApi),
            _ => Err(Error::Invalid),
        }
    }
    pub fn validate(&self) -> Result<(), Error> {
        self.key.validate()?;
        self.query.validate(self.key.bot, self.protocol()?)?;
        Ok(())
    }
    fn compatible(&self, query: &Query) -> bool {
        let Ok(protocol) = self.protocol() else {
            return false;
        };
        let Query { bot, request } = &self.query;
        let Query {
            bot: actual_bot,
            request: actual_request,
        } = query;
        let (
            StarsRequest::History {
                offset: _,
                limit,
                direction,
                subscription_id,
            },
            StarsRequest::History {
                offset: _,
                limit: actual_limit,
                direction: actual_direction,
                subscription_id: actual_subscription_id,
            },
        ) = (request, actual_request)
        else {
            return false;
        };
        bot == actual_bot
            && limit == actual_limit
            && direction == actual_direction
            && subscription_id == actual_subscription_id
            && query.validate(self.key.bot, protocol).is_ok()
    }
    fn validate_progress(
        &self,
        pages: u64,
        transactions: u64,
        next: Option<&stars::Offset>,
    ) -> Result<u16, Error> {
        self.validate()?;
        let StarsRequest::History { offset, limit, .. } = &self.query.request else {
            return Err(Error::Invalid);
        };
        if pages > MAX_RUN_PAGES || (pages == 0) != (next == Some(offset)) {
            return Err(Error::Invalid);
        }
        match (offset, next) {
            (_, None) => {}
            (stars::Offset::Native(_), Some(stars::Offset::Native(next)))
                if stars::text(next, pages == 0) => {}
            (stars::Offset::BotApi(start), Some(stars::Offset::BotApi(next)))
                if *next <= stars::MAX_HTTP_OFFSET
                    && next.checked_sub(*start).map(u64::from) == Some(transactions) => {}
            _ => return Err(Error::Invalid),
        }
        // Every HTTP page except the terminal empty page has at least one row.
        // Native responses can have an empty page with an opaque continuation.
        let (min_rows, max_nonempty_pages) = match offset {
            stars::Offset::Native(_) => (0, pages),
            stars::Offset::BotApi(start) => {
                if transactions > u64::from(stars::MAX_HTTP_OFFSET - start) {
                    return Err(Error::Invalid);
                }
                let nonempty = pages - u64::from(next.is_none());
                (nonempty, nonempty)
            }
        };
        if transactions < min_rows || transactions > max_nonempty_pages * u64::from(*limit) {
            return Err(Error::Invalid);
        }
        Ok(*limit)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Disposition {
    /// Acknowledged ledger revision; later evidence may change the charge again.
    Admitted {
        revision: u64,
        held: bool,
    },
    Retained {
        reason: ReviewReason,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Batch {
    pub capture_id: Uuid,
    pub snapshot: stars::Snapshot,
    pub admitted_at_ms: u64,
    /// Contiguous acknowledged prefix. An interrupted row is replayed idempotently.
    pub results: Vec<Disposition>,
}
impl Batch {
    pub fn rows(&self) -> &[stars::Transaction] {
        rows(&self.snapshot)
    }
    pub fn complete(&self) -> bool {
        self.results.len() == self.rows().len()
    }
    fn validate_results(&self, selection: Selection) -> Result<(), Error> {
        if self.results.len() > self.rows().len() {
            return Err(Error::Invalid);
        }
        for (row, result) in self.rows().iter().zip(&self.results) {
            match (selection.retained(row), result) {
                (Some(expected), Disposition::Retained { reason }) if expected == *reason => {}
                (None, Disposition::Admitted { .. }) => {}
                _ => return Err(Error::Invalid),
            }
        }
        Ok(())
    }
}

fn rows(snapshot: &stars::Snapshot) -> &[stars::Transaction] {
    match &snapshot.data {
        Data::History {
            transactions: Some(rows),
            ..
        } => rows,
        _ => &[],
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Active,
    Paused,
    AtEnd,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Run {
    pub request: Request,
    /// Independent of backend CAS versions, including after archive restore.
    pub revision: u64,
    pub paused: bool,
    pub pages: u64,
    pub transactions: u64,
    /// Next offset in `request.query`, or `None` when history is exhausted.
    pub next: Option<stars::Offset>,
    pub pending: Option<Batch>,
}
impl Run {
    pub fn status(&self) -> Status {
        if self.next.is_none() {
            Status::AtEnd
        } else if self.paused {
            Status::Paused
        } else {
            Status::Active
        }
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompletedPage {
    pub request: Request,
    pub index: u64,
    pub batch: Batch,
}
impl CompletedPage {
    fn validate(&self) -> Result<(), Error> {
        self.batch.validate_results(self.request.selection)?;
        if !self.batch.complete() {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Cursor {
    key: Key,
    offset: String,
    index: u64,
}

impl Cursor {
    fn index(entry: &StoredEntry, key: &Key, offset: &str, through: u64) -> Result<u64, Error> {
        let StoredEntry::Cursor(cursor) = entry else {
            return Err(corrupt_entry());
        };
        if cursor.key != *key || cursor.offset != offset || !(1..=through).contains(&cursor.index) {
            return Err(StoreError::Corrupt("conflicting Stars cursor identity".into()).into());
        }
        Ok(cursor.index)
    }
}

// Large immutable captures are stored once. Row checkpoints and completed-page
// receipts contain only references/results, avoiding a full-page rewrite per row.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Capture {
    id: Uuid,
    request: Request,
    index: u64,
    snapshot: stars::Snapshot,
    admitted_at_ms: u64,
}
impl Capture {
    fn validate(&self) -> Result<(), Error> {
        self.request.validate()?;
        self.snapshot.validate()?;
        if self.id.is_nil()
            || self.index >= MAX_RUN_PAGES
            || !self.request.compatible(&self.snapshot.query)
            || (self.index == 0) != (self.snapshot.query == self.request.query)
        {
            return Err(Error::Invalid);
        }
        let (
            StarsRequest::History { offset, limit, .. },
            StarsRequest::History {
                offset: current, ..
            },
        ) = (&self.request.query.request, &self.snapshot.query.request)
        else {
            return Err(Error::Invalid);
        };
        match (offset, current) {
            (stars::Offset::BotApi(start), stars::Offset::BotApi(current)) => {
                // A page at index i must follow i nonempty pages, even
                // without the rest of the run's metadata.
                let rows_before = u64::from(*current)
                    .checked_sub(u64::from(*start))
                    .ok_or(Error::Invalid)?;
                if !(self.index..=self.index * u64::from(*limit)).contains(&rows_before) {
                    return Err(Error::Invalid);
                }
            }
            (_, stars::Offset::Native(current)) if self.index != 0 && current.is_empty() => {
                return Err(Error::Invalid);
            }
            _ => {}
        }
        self.validate_admission()
    }

    fn validate_admission(&self) -> Result<(), Error> {
        self.snapshot.validate_continuation()?;
        for row in rows(&self.snapshot) {
            // The reader validates row shape and protocol; reconciliation
            // also requires the original transaction bytes for ledger admission.
            if row.raw.is_none() {
                return Err(ledger::Error::Invalid.into());
            }
            // Capture, Snapshot, the history enum and its payload, and the rows array.
            super::validate_history_archive_data(row, 5).map_err(|_| Error::Invalid)?;
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint<Results> {
    capture_id: Uuid,
    results: Results,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredRun<
    Intent = Request,
    Continuation = stars::Offset,
    Results = Vec<Disposition>,
> {
    request: Intent,
    revision: u64,
    paused: bool,
    pages: u64,
    transactions: u64,
    next: Option<Continuation>,
    pending: Option<Checkpoint<Results>>,
}
impl<'a> From<&'a Run> for StoredRun<&'a Request, &'a stars::Offset, &'a [Disposition]> {
    fn from(r: &'a Run) -> Self {
        Self {
            request: &r.request,
            revision: r.revision,
            paused: r.paused,
            pages: r.pages,
            transactions: r.transactions,
            next: r.next.as_ref(),
            pending: r.pending.as_ref().map(|b| Checkpoint {
                capture_id: b.capture_id,
                results: b.results.as_slice(),
            }),
        }
    }
}
impl StoredRun {
    fn validate(&self) -> Result<(), Error> {
        let limit =
            self.request
                .validate_progress(self.pages, self.transactions, self.next.as_ref())?;
        if self.pending.as_ref().is_some_and(|p| {
            self.next.is_none()
                || self.pages == MAX_RUN_PAGES
                || p.capture_id.is_nil()
                || p.results.len() > usize::from(limit)
                || self.request.selection == Selection::All
                    && p.results
                        .iter()
                        .any(|r| matches!(r, Disposition::Retained { .. }))
        }) {
            return Err(Error::Invalid);
        }
        // Attaching and finishing a page each writes once, with another
        // write per acknowledged row. All other writes toggle the paused bit.
        let pending_writes = self
            .pending
            .as_ref()
            .map_or(0, |p| 1 + p.results.len() as u64);
        let writes = self.pages * 2 + self.transactions + pending_writes;
        if self.revision < writes || (self.revision - writes) % 2 != u64::from(self.paused) {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    fn matches_page_progress(&self, capture: &Capture) -> Result<(), Error> {
        if capture.index == self.pages {
            return if self.next.as_ref() == capture.snapshot.query.history_offset() {
                Ok(())
            } else {
                Err(Error::Invalid)
            };
        }

        let later = self.pages - capture.index - 1;
        let StarsRequest::History { offset, limit, .. } = &self.request.query.request else {
            return Err(Error::Invalid);
        };
        let next = capture.snapshot.history_successor();
        let invalid_continuation = if later == 0 {
            next != self.next.as_ref()
        } else {
            // A terminal page or a loop to the original cursor cannot have
            // any later completed pages.
            next.is_none_or(|next| next == offset)
        };
        if invalid_continuation {
            return Err(Error::Invalid);
        }

        let count = rows(&capture.snapshot).len() as u64;
        let limit = u64::from(*limit);
        let (min, max) = match (offset, &capture.snapshot.query.request) {
            (
                stars::Offset::BotApi(start),
                StarsRequest::History {
                    offset: stars::Offset::BotApi(current),
                    ..
                },
            ) => {
                // HTTP gives the exact row count through this page. Only an
                // empty final page can contribute zero rows after it.
                let through = u64::from(current - start) + count;
                let nonempty = later - u64::from(later != 0 && self.next.is_none());
                (through + nonempty, through + nonempty * limit)
            }
            _ => (count, count + (self.pages - 1) * limit),
        };
        if !(min..=max).contains(&self.transactions) {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}

/// Run metadata without loading any pending page evidence. Use `Reconciler::inspect`
/// to validate and read the capture and acknowledged prefix together.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Summary {
    pub request: Request,
    pub revision: u64,
    pub paused: bool,
    pub pages: u64,
    pub transactions: u64,
    /// Next offset in `request.query`, or `None` when history is exhausted.
    pub next: Option<stars::Offset>,
    pub acknowledged_in_page: Option<usize>,
}
impl From<StoredRun> for Summary {
    fn from(r: StoredRun) -> Self {
        Self {
            request: r.request,
            revision: r.revision,
            paused: r.paused,
            pages: r.pages,
            transactions: r.transactions,
            next: r.next,
            acknowledged_in_page: r.pending.map(|p| p.results.len()),
        }
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredPage {
    request: Request,
    index: u64,
    capture_id: Uuid,
    results: Vec<Disposition>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoredEntry<Run = StoredRun> {
    Run(Run),
    Page(StoredPage),
    Capture(Capture),
    Cursor(Cursor),
}
impl<Run: Serialize> StoredEntry<Run> {
    fn check_size(&self, limit: usize) -> Result<(), PayloadSizeError> {
        binary_payload_size(self, limit).map(drop)
    }
}

fn corrupt_entry() -> Error {
    StoreError::Corrupt("invalid Stars reconciliation record".into()).into()
}

fn invalid_proposal(error: PayloadSizeError) -> Error {
    match error {
        PayloadSizeError::TooLarge => Error::Capacity,
        PayloadSizeError::TooDeep | PayloadSizeError::Encoding => Error::Invalid,
    }
}

stars::redacted!(
    Key,
    Request,
    Batch,
    Run,
    CompletedPage,
    Summary,
    StoredEntry
);

#[derive(Debug, Clone)]
pub struct Config {
    pub batch_size: usize,
    /// Backpressure bound per pass; raising it preserves the existing cursor.
    pub max_pages: u64,
    /// Compact encoded bytes per reconciliation entry, including its variant tag.
    pub max_bytes: usize,
    pub io_timeout: Duration,
    pub step_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            batch_size: 25,
            max_pages: 10_000,
            max_bytes: 32 * 1024 * 1024,
            io_timeout: Duration::from_secs(5),
            step_timeout: Duration::from_secs(30),
        }
    }
}
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid Stars reconciliation request or record")]
    Invalid,
    #[error("Stars reconciliation run is absent")]
    Missing,
    #[error("Stars reconciliation identity or immutable intent conflict")]
    Conflict,
    #[error("Stars reconciliation resource bound exceeded")]
    Capacity,
    #[error("Stars history repeated a cursor from an earlier page")]
    CursorLoop,
    #[error("Stars reconciliation cancelled")]
    Cancelled,
    #[error("Stars reconciliation deadline elapsed")]
    Timeout,
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Read(#[from] TransportError),
    #[error(transparent)]
    Ledger(#[from] ledger::Error),
}

#[derive(Clone, Copy)]
struct Work<'a> {
    cancel: &'a CancellationToken,
    deadline: Instant,
}

impl<'a> Work<'a> {
    fn new(cancel: &'a CancellationToken, timeout: Duration) -> Result<Self, Error> {
        Ok(Self {
            cancel,
            deadline: Instant::now().checked_add(timeout).ok_or(Error::Invalid)?,
        })
    }

    fn limit(self, timeout: Duration) -> Result<Self, Error> {
        let mut limited = Self::new(self.cancel, timeout)?;
        limited.deadline = self.deadline.min(limited.deadline);
        Ok(limited)
    }

    // Preparing evidence or encoding a proposal may consume the remaining
    // budget within one poll. Check again before handing new work to a backend.
    fn check(self) -> Result<(), Error> {
        if self.cancel.is_cancelled() {
            Err(Error::Cancelled)
        } else if Instant::now() >= self.deadline {
            Err(Error::Timeout)
        } else {
            Ok(())
        }
    }

    async fn wait<T>(self, work: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
        // The cancellation and deadline wrappers need only a pinned reference,
        // not another by-value layer around the reconciliation future.
        let work = pin!(work);
        let value = tokio::select! { biased;
            _ = self.cancel.cancelled() => return Err(Error::Cancelled),
            result = before_deadline(self.deadline, work) => result.ok_or(Error::Timeout)??,
        };
        self.check()?;
        Ok(value)
    }

    async fn write<T>(
        self,
        clock: &Clock,
        lease_expiry: Option<u64>,
        write: impl AsyncFnOnce(WriteDeadline) -> Result<T, StoreError>,
    ) -> Result<T, Error> {
        self.check()?;
        let deadline = match lease_expiry {
            Some(expires_at) => WriteDeadline::for_proposal(clock, expires_at, Some(self.deadline))
                .map_err(write_error)?,
            None => WriteDeadline::proposal(clock, self.deadline),
        };
        // Retain acknowledgements of dispatched writes, but also send the
        // cutoff to storage: dropping a timed-out future cannot recall it.
        before_deadline(self.deadline, pin!(write(deadline)))
            .await
            .ok_or(Error::Timeout)?
            .map_err(write_error)
    }

    fn storage_budget(self) -> StorageBudget {
        StorageBudget::until(self.deadline, STORAGE_TIMEOUT)
    }
}

fn write_error(error: StoreError) -> Error {
    match error {
        StoreError::ProposalExpired => Error::Timeout,
        error => error.into(),
    }
}

#[derive(Debug, Clone)]
pub struct Runs {
    pub entries: Vec<Summary>,
    pub next: Option<String>,
}

#[derive(Clone)]
pub struct Reconciler {
    store: Arc<dyn Store>,
    repository: Repository,
    reader: Arc<Reader>,
    ledger: ledger::Ledger,
    config: Config,
    clock: Clock,
    lease: Duration,
}

enum Progress {
    Attach,
    Acknowledge,
    Finish(Option<stars::Offset>),
}

#[derive(Clone, Copy)]
enum ControlChange<'a> {
    Start(&'a Request),
    Pause(bool),
}

impl Reconciler {
    pub fn new(
        store: Arc<dyn Store>,
        reader: Arc<Reader>,
        ledger: ledger::Ledger,
        config: Config,
    ) -> Result<Self, Error> {
        let lease = config
            .step_timeout
            .checked_add(config.io_timeout.checked_mul(2).ok_or(Error::Invalid)?)
            .and_then(|v| v.checked_add(Duration::from_secs(1)))
            .ok_or(Error::Invalid)?;
        if !(1..=stars::MAX_PAGE).contains(&config.batch_size)
            || !(1..=MAX_RUN_PAGES).contains(&config.max_pages)
            || !(256 * 1024..=64 * 1024 * 1024).contains(&config.max_bytes)
            || [config.io_timeout, config.step_timeout, lease]
                .iter()
                .any(|v| v.is_zero() || Instant::now().checked_add(*v).is_none())
        {
            return Err(Error::Invalid);
        }
        Ok(Self {
            repository: Repository::new(store.clone()),
            store,
            reader,
            ledger,
            config,
            clock: Clock::new(),
            lease,
        })
    }
    fn io<'a>(&self, cancel: &'a CancellationToken) -> Result<Work<'a>, Error> {
        Work::new(cancel, self.config.io_timeout)
    }
    fn take_entry(&self, record: &mut StateRow) -> Result<Box<StoredEntry>, Error> {
        let entry = record
            .state
            .payment_reconciliation
            .take()
            .ok_or_else(corrupt_entry)?;
        entry
            .check_size(self.config.max_bytes)
            .map_err(|_| corrupt_entry())?;
        Ok(entry)
    }
    async fn capture(
        &self,
        scope: &Scope,
        key: &Key,
        index: u64,
        work: Work<'_>,
    ) -> Result<Option<Capture>, Error> {
        let work = work.limit(self.config.io_timeout)?;
        work.wait(async {
            let Some(mut record) = self.store.load_state(scope).await? else {
                return Ok(None);
            };
            work.check()?;
            let StoredEntry::Capture(capture) = *self.take_entry(&mut record)? else {
                return Err(corrupt_entry());
            };
            Self::validate_capture(&capture, key, index)?;
            Ok(Some(capture))
        })
        .await
    }
    fn validate_capture(capture: &Capture, key: &Key, index: u64) -> Result<(), Error> {
        if capture.request.key != *key || capture.index != index || capture.validate().is_err() {
            return Err(StoreError::Corrupt("invalid Stars page capture".into()).into());
        }
        Ok(())
    }

    fn take_run(&self, record: &mut StateRow, key: &Key) -> Result<StoredRun, Error> {
        self.checked_run(record.state.payment_reconciliation.as_deref(), key)?;
        Self::extract_run(record)
    }

    fn extract_run(record: &mut StateRow) -> Result<StoredRun, Error> {
        let Some(entry) = record.state.payment_reconciliation.take() else {
            return Err(corrupt_entry());
        };
        let StoredEntry::Run(stored) = *entry else {
            return Err(corrupt_entry());
        };
        Ok(stored)
    }

    fn checked_run<'a>(
        &self,
        entry: Option<&'a StoredEntry>,
        key: &Key,
    ) -> Result<&'a StoredRun, Error> {
        let Some(entry @ StoredEntry::Run(stored)) = entry else {
            return Err(corrupt_entry());
        };
        entry
            .check_size(self.config.max_bytes)
            .map_err(|_| corrupt_entry())?;
        if stored.validate().is_err() || *key != stored.request.key {
            return Err(StoreError::Corrupt("invalid Stars reconciliation run".into()).into());
        }
        Ok(stored)
    }

    async fn hydrate(&self, stored: StoredRun, work: Work<'_>) -> Result<Run, Error> {
        let corrupt = || {
            Error::Store(StoreError::Corrupt(
                "invalid Stars reconciliation run".into(),
            ))
        };
        let pending = if let Some(checkpoint) = stored.pending {
            let key = &stored.request.key;
            let scope = key.scope(format_args!("capture:{}", stored.pages))?;
            let capture = self
                .capture(&scope, key, stored.pages, work)
                .await?
                .ok_or_else(corrupt)?;
            if capture.request != stored.request
                || capture.id != checkpoint.capture_id
                || capture.snapshot.query.history_offset() != stored.next.as_ref()
            {
                return Err(corrupt());
            }
            let batch = Batch {
                capture_id: capture.id,
                snapshot: capture.snapshot,
                admitted_at_ms: capture.admitted_at_ms,
                results: checkpoint.results,
            };
            batch
                .validate_results(stored.request.selection)
                .map_err(|_| corrupt())?;
            Some(batch)
        } else {
            None
        };
        let run = Run {
            request: stored.request,
            revision: stored.revision,
            paused: stored.paused,
            pages: stored.pages,
            transactions: stored.transactions,
            next: stored.next,
            pending,
        };
        Ok(run)
    }
    fn require_lease(&self, record: &StateRow, token: LeaseToken) -> Result<u64, Error> {
        record
            .control
            .lease
            .filter(|lease| lease.token == token && lease.expires_at_ms > self.clock.now())
            .map(|lease| lease.expires_at_ms)
            .ok_or_else(|| StoreError::LeaseLost.into())
    }
    async fn update_control(
        &self,
        key: &Key,
        change: ControlChange<'_>,
        work: Work<'_>,
    ) -> Result<Summary, Error> {
        let scope = key.partition()?;
        for _ in 0..64 {
            let old = work
                .wait(async { Ok(self.store.load_state(&scope).await?) })
                .await?;
            let expected = old.as_ref().map(|record| record.control);
            let mut next = old.unwrap_or_default();
            if expected.is_some() {
                self.checked_run(next.state.payment_reconciliation.as_deref(), key)?;
            } else {
                let ControlChange::Start(request) = change else {
                    return Err(Error::Missing);
                };
                next.state.payment_reconciliation = Some(Box::new(StoredEntry::Run(StoredRun {
                    request: request.clone(),
                    revision: 0,
                    paused: false,
                    pages: 0,
                    transactions: 0,
                    next: request.query.history_offset().cloned(),
                    pending: None,
                })));
            }
            let Some(StoredEntry::Run(stored)) = next.state.payment_reconciliation.as_deref_mut()
            else {
                return Err(corrupt_entry());
            };
            let changed = match change {
                ControlChange::Start(request) => {
                    if stored.request != *request {
                        return Err(Error::Conflict);
                    }
                    false
                }
                ControlChange::Pause(paused) => {
                    std::mem::replace(&mut stored.paused, paused) != paused
                }
            };
            if let Some(control) = expected {
                if !changed {
                    work.check()?;
                    return Self::extract_run(&mut next).map(Summary::from);
                }
                stored.revision = stored.revision.checked_add(1).ok_or(Error::Capacity)?;
                next.control.version = control.version.checked_add(1).ok_or(Error::Capacity)?;
            }
            next.control.require_available()?;
            StoredEntry::Run(&*stored)
                .check_size(self.config.max_bytes)
                .map_err(invalid_proposal)?;
            if work
                .write(&self.clock, None, async |deadline| {
                    write_state(
                        self.store.as_ref(),
                        &scope,
                        expected,
                        &mut next,
                        Some(deadline),
                    )
                    .await
                })
                .await?
            {
                work.check()?;
                return Self::extract_run(&mut next).map(Summary::from);
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }

    async fn write_progress(
        &self,
        scope: &Scope,
        token: LeaseToken,
        run: &mut Run,
        progress: Progress,
        mut checked: Option<StateRow>,
        work: Work<'_>,
    ) -> Result<(), Error> {
        let work = work.limit(self.config.io_timeout)?;
        for _ in 0..64 {
            let mut record = match checked.take() {
                Some(record) => record,
                None => {
                    let mut expected = StoredRun::from(&*run);
                    match progress {
                        Progress::Attach => expected.pending = None,
                        Progress::Acknowledge => {
                            let pending = expected
                                .pending
                                .as_mut()
                                .expect("a row proposal has a pending page");
                            pending.results = &pending.results[..pending.results.len() - 1];
                        }
                        Progress::Finish(_) => {}
                    }
                    let (record, revision, paused) =
                        self.load_checkpoint(scope, token, &expected, work).await?;
                    run.revision = revision;
                    run.paused = paused;
                    if paused && matches!(progress, Progress::Attach) {
                        // The capture is durable, but attachment did not
                        // commit. Keep it detached until a worker resumes.
                        run.pending = None;
                        return Ok(());
                    }
                    record
                }
            };

            // Update only the checked checkpoint. The capture and its exact
            // acknowledged prefix in the worker remain available after a CAS miss.
            let Some(StoredEntry::Run(proposal)) =
                record.state.payment_reconciliation.as_deref_mut()
            else {
                return Err(corrupt_entry());
            };
            proposal.revision = proposal.revision.checked_add(1).ok_or(Error::Capacity)?;
            match &progress {
                Progress::Attach => {
                    let pending = run.pending.as_ref().expect("a capture is pending");
                    proposal.pending = Some(Checkpoint {
                        capture_id: pending.capture_id,
                        results: Vec::new(),
                    });
                }
                Progress::Acknowledge => {
                    let result = run
                        .pending
                        .as_ref()
                        .and_then(|pending| pending.results.last())
                        .expect("a row result is pending");
                    proposal
                        .pending
                        .as_mut()
                        .expect("a row proposal has a pending page")
                        .results
                        .push(result.clone());
                }
                Progress::Finish(next) => {
                    let pending = proposal
                        .pending
                        .take()
                        .expect("a completed page is pending");
                    proposal.pages = proposal.pages.checked_add(1).ok_or(Error::Capacity)?;
                    proposal.transactions = proposal
                        .transactions
                        .checked_add(pending.results.len() as u64)
                        .ok_or(Error::Capacity)?;
                    proposal.request.validate_progress(
                        proposal.pages,
                        proposal.transactions,
                        next.as_ref(),
                    )?;
                    proposal.next.clone_from(next);
                }
            }
            StoredEntry::Run(&*proposal)
                .check_size(self.config.max_bytes)
                .map_err(invalid_proposal)?;
            let progress_values = (proposal.revision, proposal.pages, proposal.transactions);
            let expected = record.control;
            record.control.version = expected.version.checked_add(1).ok_or(Error::Capacity)?;
            let expires_at = self.require_lease(&record, token)?;
            if work
                .write(&self.clock, Some(expires_at), async |deadline| {
                    self.store
                        .compare_exchange_state(scope, expected, &record, None, Some(deadline))
                        .await
                })
                .await?
            {
                (run.revision, run.pages, run.transactions) = progress_values;
                if let Progress::Finish(next) = progress {
                    run.next = next;
                    run.pending = None;
                }
                work.check()?;
                return Ok(());
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }
    /// Idempotent creation; query, bot, protocol, filters and selection are immutable.
    /// Returns checkpoint metadata without reading page evidence.
    pub async fn start(
        &self,
        request: &Request,
        cancel: &CancellationToken,
    ) -> Result<Summary, Error> {
        request.validate()?;
        request
            .query
            .validate(self.reader.bot(), self.reader.protocol())?;
        self.update_control(
            &request.key,
            ControlChange::Start(request),
            self.io(cancel)?,
        )
        .await
    }
    pub async fn inspect(
        &self,
        key: &Key,
        cancel: &CancellationToken,
    ) -> Result<Option<Run>, Error> {
        let scope = key.partition()?;
        let work = self.io(cancel)?;
        work.wait(async {
            let Some(mut record) = self.store.load_state(&scope).await? else {
                return Ok(None);
            };
            let stored = self.take_run(&mut record, key)?;
            self.hydrate(stored, work).await.map(Some)
        })
        .await
    }
    /// Pause stops new rows. Already dispatched idempotent ledger admissions may finish.
    /// The pause bit can be changed even if pending page evidence is unavailable.
    pub async fn set_paused(
        &self,
        key: &Key,
        paused: bool,
        cancel: &CancellationToken,
    ) -> Result<Summary, Error> {
        self.update_control(key, ControlChange::Pause(paused), self.io(cancel)?)
            .await
    }
    async fn load_immutable(
        &self,
        scope: &Scope,
        work: Work<'_>,
    ) -> Result<Option<Box<StoredEntry>>, Error> {
        let work = work.limit(self.config.io_timeout)?;
        work.wait(async {
            let record = self.store.load_state(scope).await?;
            work.check()?;
            record
                .map(|mut record| self.take_entry(&mut record))
                .transpose()
        })
        .await
    }

    // Return the stored entry and whether this call installed it.
    async fn create_immutable(
        &self,
        scope: &Scope,
        value: Box<StoredEntry>,
        work: Work<'_>,
    ) -> Result<(Box<StoredEntry>, bool), Error> {
        let work = work.limit(self.config.io_timeout)?;
        work.check()?;
        value
            .check_size(self.config.max_bytes)
            .map_err(invalid_proposal)?;
        let mut record = StateRow::default();
        record.state.payment_reconciliation = Some(value);
        if work
            .write(&self.clock, None, async |deadline| {
                write_state(
                    self.store.as_ref(),
                    scope,
                    None,
                    &mut record,
                    Some(deadline),
                )
                .await
            })
            .await?
        {
            work.check()?;
            let value = record
                .state
                .payment_reconciliation
                .expect("immutable insert has an entry");
            return Ok((value, true));
        }
        // An insert-only CAS can lose only to an existing record. Drop the
        // proposal before loading the authoritative entry.
        drop(record);
        let existing = self.load_immutable(scope, work).await?.ok_or_else(|| {
            StoreError::Corrupt("missing Stars reconciliation insert winner".into())
        })?;
        Ok((existing, false))
    }

    async fn check_successor(&self, capture: &Capture, work: Work<'_>) -> Result<(), Error> {
        let Some(next @ stars::Offset::Native(offset)) = capture.snapshot.history_successor()
        else {
            return Ok(());
        };
        if capture.request.query.history_offset() == Some(next) {
            return Err(Error::CursorLoop);
        }
        let key = &capture.request.key;
        let scope = key.cursor_scope(offset)?;
        if let Some(entry) = self.load_immutable(&scope, work).await? {
            // The reader rejects a successor equal to the current offset.
            // A witness for a different offset must precede the current page.
            Cursor::index(&entry, key, offset, capture.index.saturating_sub(1))?;
            return Err(Error::CursorLoop);
        }
        Ok(())
    }

    async fn register_cursor(
        &self,
        key: &Key,
        run_scope: &Scope,
        run: &mut Run,
        token: LeaseToken,
        work: Work<'_>,
    ) -> Result<(), Error> {
        let work = work.limit(self.config.io_timeout)?;
        work.check()?;
        // The immutable request already witnesses page zero. The stored
        // checkpoint validator rejects this initial offset on any later page.
        if run.pages == 0 {
            return Ok(());
        }
        let offset = native_offset(run.next.as_ref())?;
        let scope = key.cursor_scope(offset)?;
        let old = match self.load_immutable(&scope, work).await? {
            Some(old) => old,
            None => {
                // Recheck before creating a witness. Reusing an existing
                // witness needs no write; step checks again before fetching
                // or attaching the capture.
                if self
                    .check_before_work(run_scope, run, token, work)
                    .await?
                    .is_none()
                {
                    return Ok(());
                }
                let offset = native_offset(run.next.as_ref())?;
                let value = Box::new(StoredEntry::Cursor(Cursor {
                    key: key.clone(),
                    offset: offset.to_owned(),
                    index: run.pages,
                }));
                self.create_immutable(&scope, value, work).await?.0
            }
        };
        let offset = native_offset(run.next.as_ref())?;
        if Cursor::index(&old, key, offset, run.pages)? < run.pages {
            Err(Error::CursorLoop)
        } else {
            Ok(())
        }
    }
    fn require_checkpoint(
        stored: &StoredRun,
        expected: &StoredRun<&Request, &stars::Offset, &[Disposition]>,
    ) -> Result<(), Error> {
        if stored.request != *expected.request
            || stored.pages != expected.pages
            || stored.next.as_ref() != expected.next
        {
            return Err(Error::Conflict);
        }
        let actual = stored
            .pending
            .as_ref()
            .map(|p| (p.capture_id, p.results.as_slice()));
        let prefix = expected.pending.as_ref().map(|p| (p.capture_id, p.results));
        if actual != prefix
            || stored.transactions != expected.transactions
            || stored.revision < expected.revision
        {
            return Err(
                StoreError::Corrupt("invalid Stars reconciliation checkpoint".into()).into(),
            );
        }
        Ok(())
    }

    async fn load_checkpoint(
        &self,
        scope: &Scope,
        token: LeaseToken,
        expected: &StoredRun<&Request, &stars::Offset, &[Disposition]>,
        work: Work<'_>,
    ) -> Result<(StateRow, u64, bool), Error> {
        work.wait(async {
            // An acknowledgement may arrive after a pause or lease takeover.
            let record = self
                .store
                .load_state(scope)
                .await?
                .ok_or(StoreError::LeaseLost)?;
            work.check()?;
            self.require_lease(&record, token)?;
            record.control.require_available()?;
            let stored = self.checked_run(
                record.state.payment_reconciliation.as_deref(),
                &expected.request.key,
            )?;
            Self::require_checkpoint(stored, expected)?;
            let (revision, paused) = (stored.revision, stored.paused);
            Ok((record, revision, paused))
        })
        .await
    }

    async fn check_before_work(
        &self,
        scope: &Scope,
        run: &mut Run,
        token: LeaseToken,
        work: Work<'_>,
    ) -> Result<Option<StateRow>, Error> {
        let (record, revision, paused) = self
            .load_checkpoint(
                scope,
                token,
                &StoredRun::from(&*run),
                work.limit(self.config.io_timeout)?,
            )
            .await?;
        run.revision = revision;
        run.paused = paused;
        Ok((!run.paused).then_some(record))
    }
    async fn step(
        &self,
        key: &Key,
        scope: &Scope,
        token: LeaseToken,
        mut run: Run,
        work: Work<'_>,
    ) -> Result<Run, Error> {
        let receipt_may_exist = run.pending.as_ref().is_some_and(Batch::complete);
        if run.pending.is_none() {
            if run.pages >= self.config.max_pages {
                return Err(Error::Capacity);
            }
            // Validated HTTP offsets count completed rows and cannot loop.
            if self.reader.protocol() == Protocol::Native {
                self.register_cursor(key, scope, &mut run, token, work)
                    .await?;
                if run.paused {
                    return Ok(run);
                }
            }
            let capture_scope = key.scope(format_args!("capture:{}", run.pages))?;
            let (capture, checked) =
                match self.capture(&capture_scope, key, run.pages, work).await? {
                    Some(capture) => (capture, None),
                    None => {
                        if self
                            .check_before_work(scope, &mut run, token, work)
                            .await?
                            .is_none()
                        {
                            return Ok(run);
                        }
                        let offset = run.next.as_ref().ok_or(Error::Invalid)?;
                        let query = run.request.query.history_at(offset).ok_or(Error::Invalid)?;
                        let snapshot = work
                            .wait(async { Ok(self.reader.read(&query, work.cancel).await?) })
                            .await?;
                        let capture = Capture {
                            id: Uuid::new_v4(),
                            request: run.request.clone(),
                            index: run.pages,
                            snapshot,
                            admitted_at_ms: self.clock.now(),
                        };
                        // Reject cycles before making the page immutable. The
                        // successor lookup does not reserve a future cursor.
                        let admissible = async {
                            capture.validate_admission()?;
                            self.check_successor(&capture, work).await
                        }
                        .await;
                        // Both the fetch and the witness lookup can overlap a
                        // pause or lease takeover. Recheck before publication.
                        let Some(checked) =
                            self.check_before_work(scope, &mut run, token, work).await?
                        else {
                            return Ok(run);
                        };
                        admissible?;
                        let (entry, created) = self
                            .create_immutable(
                                &capture_scope,
                                Box::new(StoredEntry::Capture(capture)),
                                work,
                            )
                            .await?;
                        let StoredEntry::Capture(capture) = *entry else {
                            return Err(corrupt_entry());
                        };
                        if created {
                            (capture, Some(checked))
                        } else {
                            Self::validate_capture(&capture, key, run.pages)?;
                            (capture, None)
                        }
                    }
                };
            if capture.request != run.request
                || capture.snapshot.query.history_offset() != run.next.as_ref()
            {
                return Err(StoreError::Corrupt("invalid Stars page capture".into()).into());
            }
            let checked = if let Some(checked) = checked {
                checked
            } else {
                let admissible = self.check_successor(&capture, work).await;
                let Some(checked) = self.check_before_work(scope, &mut run, token, work).await?
                else {
                    return Ok(run);
                };
                admissible?;
                checked
            };
            // Attach against the checked checkpoint. A CAS miss rechecks
            // the pause bit and lease without rereading the capture.
            run.pending = Some(Batch {
                capture_id: capture.id,
                snapshot: capture.snapshot,
                admitted_at_ms: capture.admitted_at_ms,
                results: vec![],
            });
            self.write_progress(
                scope,
                token,
                &mut run,
                Progress::Attach,
                Some(checked),
                work,
            )
            .await?;
        }
        for _ in 0..self.config.batch_size {
            if run.paused {
                return Ok(run);
            }
            if run.pending.as_ref().ok_or(Error::Invalid)?.complete() {
                break;
            }
            let Some(checked) = self.check_before_work(scope, &mut run, token, work).await? else {
                return Ok(run);
            };
            let batch = run.pending.as_mut().ok_or(Error::Invalid)?;
            let row = &batch.rows()[batch.results.len()];
            let result = match run.request.selection.retained(row) {
                Some(reason) => Disposition::Retained { reason },
                None => {
                    work.check()?;
                    let admitted = match self
                        .ledger
                        .observe_stars_before(
                            &batch.snapshot.query,
                            row,
                            batch.admitted_at_ms,
                            work.cancel,
                            Some(work.deadline),
                        )
                        .await
                    {
                        Err(ledger::Error::Cancelled) => return Err(Error::Cancelled),
                        Err(ledger::Error::IoTimeout) => {
                            work.check()?;
                            return Err(ledger::Error::IoTimeout.into());
                        }
                        result => result?,
                    };
                    Disposition::Admitted {
                        revision: admitted.revision,
                        held: admitted.held,
                    }
                }
            };
            batch.results.push(result);
            self.write_progress(
                scope,
                token,
                &mut run,
                Progress::Acknowledge,
                Some(checked),
                work,
            )
            .await?;
        }
        if !run.pending.as_ref().is_some_and(Batch::complete) {
            return Ok(run);
        }
        let page_scope = key.scope(format_args!("page:{}", run.pages))?;
        // A receipt can only have been published once every row was
        // acknowledged. Skip the lookup when this step completed the page.
        let receipt = if receipt_may_exist {
            self.load_immutable(&page_scope, work).await?
        } else {
            None
        };
        // The last acknowledgement or receipt lookup may have overlapped a
        // pause or takeover. Check again before publishing the receipt.
        let Some(checked) = self.check_before_work(scope, &mut run, token, work).await? else {
            return Ok(run);
        };
        let batch = run.pending.as_ref().ok_or(Error::Invalid)?;
        let next = batch.snapshot.history_successor().cloned();
        let existing = match receipt {
            Some(receipt) => Some(receipt),
            None => {
                let page = Box::new(StoredEntry::Page(StoredPage {
                    request: run.request.clone(),
                    index: run.pages,
                    capture_id: batch.capture_id,
                    results: batch.results.clone(),
                }));
                let (entry, created) = self.create_immutable(&page_scope, page, work).await?;
                (!created).then_some(entry)
            }
        };
        if let Some(entry) = existing {
            let StoredEntry::Page(existing) = *entry else {
                return Err(corrupt_entry());
            };
            if existing.request != run.request
                || existing.index != run.pages
                || existing.capture_id != batch.capture_id
                || existing.results != batch.results
            {
                return Err(StoreError::Corrupt("invalid Stars reconciliation page".into()).into());
            }
        }
        self.write_progress(
            scope,
            token,
            &mut run,
            Progress::Finish(next),
            Some(checked),
            work,
        )
        .await?;
        Ok(run)
    }
    /// Fetch at most one page and admit at most `batch_size` rows. No financial
    /// effects are dispatched. Competing workers use bounded, expiring read leases.
    pub async fn drive(&self, key: &Key, cancel: &CancellationToken) -> Result<Run, Error> {
        let scope = key.partition()?;
        let claim = self.io(cancel)?;
        let budget = claim.storage_budget();
        // Cancellation stops new claim writes, not acknowledgement of a write
        // already dispatched. Keep a known token so it can be released.
        let claimed = budget
            .acknowledge(self.repository.claim_state_when(
                &scope,
                Uuid::new_v4(),
                LeaseTiming {
                    clock: &self.clock,
                    ttl: self.lease,
                },
                (Some(budget), Some((cancel, || Error::Cancelled)), None),
                |state| {
                    let state = state.ok_or(Error::Missing)?;
                    let stored = self.checked_run(state.payment_reconciliation.as_deref(), key)?;
                    stored
                        .request
                        .query
                        .validate(self.reader.bot(), self.reader.protocol())?;
                    Ok(!stored.paused && stored.next.is_some())
                },
            ))
            .await
            .map_err(Self::storage_error)?;
        let (token, mut record) = match claimed {
            ControlFlow::Break(mut record) => {
                claim.check()?;
                return claim
                    .wait(self.hydrate(Self::extract_run(&mut record)?, claim))
                    .await;
            }
            ControlFlow::Continue(claimed) => claimed,
        };
        let child = cancel.child_token();
        let _guard = child.drop_guard_ref();
        let result = async {
            claim.check()?;
            let work = Work::new(&child, self.config.step_timeout)?;
            work.check()?;
            self.require_lease(&record, token)?;
            let stored = Self::extract_run(&mut record)?;
            let run = self.hydrate(stored, work).await?;
            work.check()?;
            let run = self.step(key, &scope, token, run, work).await?;
            work.check()?;
            Ok(run)
        }
        .await;
        child.cancel();
        // Release is independent of caller cancellation; a dropped worker's lease
        // expires. Ledger admissions and immutable page writes tolerate replay.
        let release = CancellationToken::new();
        let released = match self.io(&release) {
            Ok(work) => {
                let budget = work.storage_budget();
                self.repository
                    .release_with(&scope, token, Some(budget))
                    .await
                    .map_err(|error| Self::storage_error(error.into()))
            }
            Err(error) => Err(error),
        };
        match result {
            Ok(run) => released.map(|()| run),
            Err(error) => {
                if released.is_err() {
                    tracing::warn!("Stars reconciliation lease release failed after step error");
                }
                Err(error)
            }
        }
    }

    fn storage_error(error: Error) -> Error {
        match &error {
            Error::Store(StoreError::Unavailable(reason)) if reason == STORAGE_TIMEOUT => {
                Error::Timeout
            }
            _ => error,
        }
    }
    /// Crawl until the observed end, pause, cancellation or an explicit error.
    /// The caller owns retries; a flood wait is returned with its full duration.
    pub async fn run(&self, key: &Key, cancel: &CancellationToken) -> Result<Run, Error> {
        loop {
            let run = self.drive(key, cancel).await?;
            if run.status() != Status::Active {
                return Ok(run);
            }
            tokio::task::yield_now().await;
        }
    }
    /// Inspect a completed row receipt, including one whose cursor advance has
    /// not yet been acknowledged. The capture and run checkpoint must agree.
    pub async fn page(
        &self,
        key: &Key,
        index: u64,
        cancel: &CancellationToken,
    ) -> Result<Option<CompletedPage>, Error> {
        let scope = key.scope(format_args!("page:{index}"))?;
        let work = self.io(cancel)?;
        work.wait(async {
            let Some(mut record) = self.store.load_state(&scope).await? else {
                return Ok(None);
            };
            let StoredEntry::Page(stored) = *self.take_entry(&mut record)? else {
                return Err(corrupt_entry());
            };
            let corrupt = || {
                Error::Store(StoreError::Corrupt(
                    "invalid Stars reconciliation page".into(),
                ))
            };
            if stored.request.key != *key || stored.index != index || stored.capture_id.is_nil() {
                return Err(corrupt());
            }
            let mut run_record = self
                .store
                .load_state(&key.partition()?)
                .await?
                .ok_or_else(corrupt)?;
            let run = self.take_run(&mut run_record, key)?;
            if run.request != stored.request
                || index > run.pages
                || index == run.pages
                    && !run.pending.as_ref().is_some_and(|p| {
                        p.capture_id == stored.capture_id && p.results == stored.results
                    })
            {
                return Err(corrupt());
            }
            let capture_scope = key.scope(format_args!("capture:{index}"))?;
            let capture = self
                .capture(&capture_scope, key, index, work)
                .await?
                .ok_or_else(corrupt)?;
            if stored.request != capture.request
                || stored.capture_id != capture.id
                || run.matches_page_progress(&capture).is_err()
            {
                return Err(corrupt());
            }
            let page = CompletedPage {
                request: stored.request,
                index,
                batch: Batch {
                    capture_id: capture.id,
                    snapshot: capture.snapshot,
                    admitted_at_ms: capture.admitted_at_ms,
                    results: stored.results,
                },
            };
            if page.validate().is_err() {
                return Err(corrupt());
            }
            Ok(Some(page))
        })
        .await
    }
    /// Scan metadata-only run summaries in bounded batches. Unrelated keys
    /// consume page capacity but are not loaded, including immutable captures.
    pub async fn scan(
        &self,
        after: Option<&str>,
        limit: usize,
        cancel: &CancellationToken,
    ) -> Result<Runs, Error> {
        let work = self.io(cancel)?;
        work.wait(async {
            let (entries, next) = super::scan_states(
                &*self.store,
                after,
                limit,
                || work.check(),
                |scope| {
                    scope.owner.is_none()
                        && scope.viewport == VIEWPORT
                        && matches!(&scope.target, Target::Inline { id } if id.starts_with(PREFIX) && id.ends_with(":run"))
                },
                |scope, mut record| {
                    let StoredEntry::Run(run) = *self.take_entry(&mut record)? else {
                        return Err(corrupt_entry());
                    };
                    if run.validate().is_err() || run.request.key.partition()? != *scope {
                        return Err(Error::Store(StoreError::Corrupt(
                            "invalid Stars reconciliation summary".into(),
                        )));
                    }
                    Ok(Summary::from(run))
                },
            )
            .await?;
            Ok(Runs { entries, next })
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        event::RawFormat, model::Peer, rate::RateController, store::MemoryStore,
        transport::RawResponse,
    };
    use bytes::Bytes;
    use std::{collections::VecDeque, sync::Mutex};

    struct Feed {
        bot: BotId,
        protocol: Protocol,
        pages: Mutex<VecDeque<stars::Snapshot>>,
    }

    #[async_trait::async_trait]
    impl stars::Transport for Feed {
        fn bot(&self) -> BotId {
            self.bot
        }

        fn protocol(&self) -> Protocol {
            self.protocol
        }

        async fn query_stars(
            &self,
            query: &Query,
            _: &CancellationToken,
        ) -> Result<stars::Snapshot, TransportError> {
            let page = self
                .pages
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected Stars fetch");
            assert_eq!(query, &page.query);
            Ok(page)
        }
    }

    fn history(
        offset: u32,
        payload_bytes: usize,
        gift: Option<serde_json::Value>,
    ) -> (Request, stars::Snapshot) {
        let bot = BotId(1);
        let query = Query {
            bot,
            request: StarsRequest::History {
                offset: stars::Offset::BotApi(offset),
                limit: 1,
                direction: None,
                subscription_id: None,
            },
        };
        let raw = |field, byte: &str| RawResponse {
            format: RawFormat::BotApi,
            bytes: Bytes::from(format!(r#"{{"{field}":"{}"}}"#, byte.repeat(payload_bytes))),
        };
        let snapshot = stars::Snapshot {
            query: query.clone(),
            data: Data::History {
                balance: None,
                transactions: Some(vec![stars::Transaction {
                    id: "observed-charge".into(),
                    date: 1,
                    details: stars::Details::BotApi(Box::new(stars::HttpTransaction {
                        amount: stars::Amount { units: 1, nanos: 0 },
                        source: Some(stars::Partner::Chat {
                            chat: Peer::Group(1),
                            gift,
                        }),
                        receiver: None,
                    })),
                    raw: Some(raw("transaction", "t")),
                }]),
                next: Some(stars::Offset::BotApi(offset + 1)),
            },
            raw: raw("page", "p"),
        };
        (
            Request {
                key: Key {
                    bot,
                    id: Uuid::new_v4(),
                },
                query,
                selection: Selection::All,
            },
            snapshot,
        )
    }

    fn fixture(
        store: Arc<dyn Store>,
        snapshots: impl IntoIterator<Item = stars::Snapshot>,
    ) -> (Reconciler, ledger::Ledger) {
        let pages: VecDeque<_> = snapshots.into_iter().collect();
        let first = pages.front().unwrap();
        let reader = Reader::new(
            Arc::new(Feed {
                bot: first.query.bot,
                protocol: match first.raw.format {
                    RawFormat::BotApi => Protocol::BotApi,
                    RawFormat::Mtproto { .. } => Protocol::Native,
                },
                pages: Mutex::new(pages),
            }),
            Arc::new(RateController::default()),
            Duration::from_secs(5),
        )
        .unwrap();
        let ledger = ledger::Ledger::new(store.clone(), Default::default()).unwrap();
        let reconciler = Reconciler::new(
            store,
            Arc::new(reader),
            ledger.clone(),
            Config {
                max_bytes: 256 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        (reconciler, ledger)
    }

    #[tokio::test(start_paused = true)]
    async fn a_timed_out_write_cannot_publish_after_the_backend_cutoff() {
        let store = Arc::new(MemoryStore::default());
        let key = Key {
            bot: BotId(1),
            id: Uuid::new_v4(),
        };
        let scope = key.partition().unwrap();
        let cancel = CancellationToken::new();
        let clock = Clock::new();
        let work = Work::new(&cancel, Duration::from_secs(1)).unwrap();
        let (dispatched, backend) = tokio::sync::oneshot::channel();
        let target = store.clone();
        let target_scope = scope.clone();
        let result = work
            .write(&clock, None, async move |deadline| {
                let (reply, ack) = tokio::sync::oneshot::channel();
                let write = tokio::spawn(async move {
                    // The backend accepted the request but has not yet acquired
                    // authority to apply it. Dropping the client future won't stop it.
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    let mut row = StateRow::default();
                    let result = write_state(
                        target.as_ref(),
                        &target_scope,
                        None,
                        &mut row,
                        Some(deadline),
                    )
                    .await;
                    let _ = reply.send(result.clone());
                    result
                });
                dispatched
                    .send(write)
                    .expect("backend task receiver is live");
                ack.await.expect("backend replies before exiting")
            })
            .await;
        assert!(matches!(result, Err(Error::Timeout)));
        let write = backend.await.unwrap();
        assert!(matches!(
            write.await.unwrap(),
            Err(StoreError::ProposalExpired)
        ));
        assert!(store.load_state(&scope).await.unwrap().is_none());
    }

    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn captures_budget_compact_wire_evidence_and_reject_an_oversized_page() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(crate::store::RedbStore::open(dir.path().join("store")).unwrap());
        let cancel = CancellationToken::new();
        for size in [96 * 1024, 128 * 1024] {
            let (request, snapshot) = history(0, size, None);
            let (reconciler, _) = fixture(store.clone(), [snapshot.clone()]);
            reconciler.start(&request, &cancel).await.unwrap();
            let result = reconciler.drive(&request.key, &cancel).await;
            if size == 96 * 1024 {
                let run = result.unwrap();
                assert_eq!((run.pages, run.transactions), (1, 1));
                assert_eq!(run.next, Some(stars::Offset::BotApi(1)));
                let page = reconciler
                    .page(&request.key, 0, &cancel)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(page.batch.snapshot, snapshot);
                assert!(matches!(
                    page.batch.results.as_slice(),
                    [Disposition::Admitted { .. }]
                ));
            } else {
                assert!(matches!(result, Err(Error::Capacity)));
                assert!(
                    store
                        .load_state(&request.key.scope("capture:0").unwrap())
                        .await
                        .unwrap()
                        .is_none()
                );
                let run = reconciler
                    .inspect(&request.key, &cancel)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(run.pending.is_none());
                assert_eq!((run.pages, run.transactions), (0, 0));
            }
        }
    }

    #[tokio::test]
    async fn unsupported_http_continuation_leaves_the_run_and_ledger_untouched() {
        let store = Arc::new(MemoryStore::default());
        let (request, snapshot) = history(stars::MAX_HTTP_OFFSET, 16, None);
        let charge = ledger::Key {
            bot: request.key.bot,
            business: None,
            charge: rows(&snapshot)[0].id.clone(),
        };
        let (reconciler, ledger) = fixture(store.clone(), [snapshot]);
        let cancel = CancellationToken::new();
        reconciler.start(&request, &cancel).await.unwrap();
        let before = reconciler.inspect(&request.key, &cancel).await.unwrap();
        assert!(matches!(
            reconciler.drive(&request.key, &cancel).await,
            Err(Error::Read(TransportError::Unsupported(_)))
        ));
        assert_eq!(
            reconciler.inspect(&request.key, &cancel).await.unwrap(),
            before
        );
        assert!(
            store
                .load_state(&request.key.scope("capture:0").unwrap())
                .await
                .unwrap()
                .is_none()
        );
        assert!(ledger.inspect(&charge, &cancel).await.unwrap().is_none());
    }

    fn native_page(offset: &str, next: Option<&str>, charge: Option<&str>) -> stars::Snapshot {
        let raw = RawResponse {
            format: RawFormat::Mtproto { layer: 1 },
            bytes: Bytes::from_static(b"native evidence"),
        };
        let transactions = charge.map(|id| stars::Transaction {
            id: id.into(),
            date: 1,
            details: stars::Details::Native(Box::new(stars::NativeTransaction {
                amount: stars::Amount { units: 1, nanos: 0 },
                peer: stars::NativePeer::Peer(Peer::User(42)),
                flags: Default::default(),
                title: Some("Invoice".into()),
                description: None,
                photo: None,
                withdrawal: None,
                bot_payload: Some(Bytes::from_static(b"invoice")),
                message: None,
                media: None,
                subscription_period: None,
                giveaway_post: None,
                gift: None,
                gift_identity: None,
                floodskip_number: None,
                commission_per_mille: None,
                affiliate: None,
                paid_messages: None,
                premium_gift_months: None,
                ads_proceeds: None,
            })),
            raw: Some(raw.clone()),
        });
        stars::Snapshot {
            query: Query {
                bot: BotId(1),
                request: StarsRequest::History {
                    offset: stars::Offset::Native(offset.into()),
                    limit: 1,
                    direction: None,
                    subscription_id: None,
                },
            },
            data: Data::History {
                balance: Some(stars::Amount { units: 0, nanos: 0 }),
                transactions: Some(transactions.into_iter().collect()),
                next: next.map(|value| stars::Offset::Native(value.into())),
            },
            raw,
        }
    }

    #[tokio::test]
    async fn paused_and_completed_runs_are_read_only_even_when_leased() {
        let store = Arc::new(MemoryStore::default());
        let snapshot = native_page("", None, None);
        let request = Request {
            key: Key {
                bot: snapshot.query.bot,
                id: Uuid::new_v4(),
            },
            query: snapshot.query.clone(),
            selection: Selection::All,
        };
        let scope = request.key.partition().unwrap();
        let (reconciler, _) = fixture(store.clone(), [snapshot]);
        let cancel = CancellationToken::new();
        assert!(matches!(
            reconciler.drive(&request.key, &cancel).await,
            Err(Error::Missing)
        ));
        assert!(store.load_control(&scope).await.unwrap().is_none());

        reconciler.start(&request, &cancel).await.unwrap();
        let repository = Repository::new(store.clone());
        let paused = reconciler
            .set_paused(&request.key, true, &cancel)
            .await
            .unwrap();
        let owner = Uuid::new_v4();
        let ttl = Duration::from_secs(30);
        let token = repository.claim(&scope, owner, ttl).await.unwrap();
        let before = store.load_control(&scope).await.unwrap();
        let run = reconciler.drive(&request.key, &cancel).await.unwrap();
        assert_eq!(run.status(), Status::Paused);
        assert_eq!(run.revision, paused.revision);
        assert_eq!(store.load_control(&scope).await.unwrap(), before);
        repository.release(&scope, token).await.unwrap();

        reconciler
            .set_paused(&request.key, false, &cancel)
            .await
            .unwrap();
        let completed = reconciler.drive(&request.key, &cancel).await.unwrap();
        assert_eq!(completed.status(), Status::AtEnd);
        let token = repository.claim(&scope, owner, ttl).await.unwrap();
        let before = store.load_control(&scope).await.unwrap();
        assert_eq!(
            reconciler.drive(&request.key, &cancel).await.unwrap(),
            completed
        );
        assert_eq!(store.load_control(&scope).await.unwrap(), before);
        repository.release(&scope, token).await.unwrap();
    }

    #[tokio::test]
    async fn metadata_commands_work_without_available_capture_and_preserve_the_pending_prefix() {
        #[cfg(feature = "redb")]
        let dir = tempfile::tempdir().unwrap();
        #[cfg(feature = "redb")]
        let store = Arc::new(crate::store::RedbStore::open(dir.path().join("store")).unwrap());
        #[cfg(not(feature = "redb"))]
        let store = Arc::new(MemoryStore::default());
        let mut snapshot = native_page("", None, Some("first"));
        let StarsRequest::History { limit, .. } = &mut snapshot.query.request else {
            panic!("expected history query");
        };
        *limit = 2;
        let Data::History {
            transactions: Some(rows),
            ..
        } = &mut snapshot.data
        else {
            panic!("expected history evidence");
        };
        let mut second = rows[0].clone();
        second.id = "second".into();
        rows.push(second);
        let request = Request {
            key: Key {
                bot: snapshot.query.bot,
                id: Uuid::new_v4(),
            },
            query: snapshot.query.clone(),
            selection: Selection::All,
        };
        let (mut reconciler, _) = fixture(store.clone(), [snapshot]);
        reconciler.config.batch_size = 1;
        let cancel = CancellationToken::new();
        reconciler.start(&request, &cancel).await.unwrap();
        let run = reconciler.drive(&request.key, &cancel).await.unwrap();
        let prefix = run.pending.unwrap().results;
        assert_eq!(prefix.len(), 1);

        let scope = request.key.scope("capture:0").unwrap();
        let mut row = store.load_state(&scope).await.unwrap().unwrap();
        let capture = row.state.payment_reconciliation.take();
        let expected = row.control;
        row.control.version += 1;
        assert!(
            write_state(store.as_ref(), &scope, Some(expected), &mut row, None)
                .await
                .unwrap()
        );
        assert!(matches!(
            reconciler.inspect(&request.key, &cancel).await,
            Err(Error::Store(StoreError::Corrupt(_)))
        ));

        let paused = reconciler
            .set_paused(&request.key, true, &cancel)
            .await
            .unwrap();
        assert!(paused.paused);
        assert_eq!(paused.revision, run.revision + 1);
        assert_eq!(paused.acknowledged_in_page, Some(1));
        assert_eq!(reconciler.start(&request, &cancel).await.unwrap(), paused);
        let conflicting = Request {
            selection: Selection::Purchases,
            ..request.clone()
        };
        assert!(matches!(
            reconciler.start(&conflicting, &cancel).await,
            Err(Error::Conflict)
        ));

        let expected = row.control;
        row.control.version += 1;
        row.state.payment_reconciliation = capture;
        assert!(
            write_state(store.as_ref(), &scope, Some(expected), &mut row, None)
                .await
                .unwrap()
        );
        let held = reconciler
            .inspect(&request.key, &cancel)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(held.status(), Status::Paused);
        assert_eq!(held.pending.unwrap().results, prefix);
        reconciler
            .set_paused(&request.key, false, &cancel)
            .await
            .unwrap();
        let completed = reconciler.drive(&request.key, &cancel).await.unwrap();
        assert_eq!(completed.status(), Status::AtEnd);
        assert_eq!((completed.pages, completed.transactions), (1, 2));
        let receipt = reconciler
            .page(&request.key, 0, &cancel)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&receipt.batch.results[..1], prefix);
    }

    #[tokio::test]
    async fn pause_winning_the_attachment_cas_leaves_the_capture_recoverable() {
        let store = Arc::new(MemoryStore::default());
        let snapshot = native_page("", None, None);
        let request = Request {
            key: Key {
                bot: snapshot.query.bot,
                id: Uuid::new_v4(),
            },
            query: snapshot.query.clone(),
            selection: Selection::All,
        };
        let scope = request.key.partition().unwrap();
        // The original capture must be reused; a new fetch would have a
        // different query and be rejected by the fixture.
        let (reconciler, _) = fixture(store.clone(), [native_page("other", None, None)]);
        let cancel = CancellationToken::new();
        reconciler.start(&request, &cancel).await.unwrap();
        let mut run = reconciler
            .inspect(&request.key, &cancel)
            .await
            .unwrap()
            .unwrap();
        let token = reconciler
            .repository
            .claim(&scope, Uuid::new_v4(), Duration::from_secs(30))
            .await
            .unwrap();
        let work = reconciler.io(&cancel).unwrap();
        let checked = reconciler
            .check_before_work(&scope, &mut run, token, work)
            .await
            .unwrap();
        let id = Uuid::new_v4();
        let admitted_at_ms = reconciler.clock.now();
        reconciler
            .create_immutable(
                &request.key.scope("capture:0").unwrap(),
                Box::new(StoredEntry::Capture(Capture {
                    id,
                    request: request.clone(),
                    index: 0,
                    snapshot: snapshot.clone(),
                    admitted_at_ms,
                })),
                work,
            )
            .await
            .unwrap();

        let paused = reconciler
            .set_paused(&request.key, true, &cancel)
            .await
            .unwrap();
        run.pending = Some(Batch {
            capture_id: id,
            snapshot,
            admitted_at_ms,
            results: Vec::new(),
        });
        reconciler
            .write_progress(&scope, token, &mut run, Progress::Attach, checked, work)
            .await
            .unwrap();
        assert_eq!(run.status(), Status::Paused);
        assert_eq!(run.revision, paused.revision);
        assert!(run.pending.is_none());
        assert_eq!(
            reconciler.inspect(&request.key, &cancel).await.unwrap(),
            Some(run)
        );
        reconciler.repository.release(&scope, token).await.unwrap();
        reconciler
            .set_paused(&request.key, false, &cancel)
            .await
            .unwrap();
        let completed = reconciler.drive(&request.key, &cancel).await.unwrap();
        assert_eq!(completed.status(), Status::AtEnd);
        let page = reconciler
            .page(&request.key, 0, &cancel)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(page.batch.capture_id, id);
    }

    #[tokio::test]
    async fn a_published_receipt_is_reused_when_the_finish_checkpoint_was_not_written() {
        #[cfg(feature = "redb")]
        let dir = tempfile::tempdir().unwrap();
        #[cfg(feature = "redb")]
        let store = Arc::new(crate::store::RedbStore::open(dir.path().join("store")).unwrap());
        #[cfg(not(feature = "redb"))]
        let store = Arc::new(MemoryStore::default());
        let snapshot = native_page("", None, None);
        let request = Request {
            key: Key {
                bot: snapshot.query.bot,
                id: Uuid::new_v4(),
            },
            query: snapshot.query.clone(),
            selection: Selection::All,
        };
        let (reconciler, _) = fixture(store.clone(), [native_page("unexpected fetch", None, None)]);
        let cancel = CancellationToken::new();
        let work = reconciler.io(&cancel).unwrap();
        let scope = request.key.partition().unwrap();
        reconciler.start(&request, &cancel).await.unwrap();
        let mut run = reconciler
            .inspect(&request.key, &cancel)
            .await
            .unwrap()
            .unwrap();
        let token = reconciler
            .repository
            .claim(&scope, Uuid::new_v4(), Duration::from_secs(30))
            .await
            .unwrap();
        let checked = reconciler
            .check_before_work(&scope, &mut run, token, work)
            .await
            .unwrap();
        let id = Uuid::new_v4();
        let admitted_at_ms = reconciler.clock.now();
        reconciler
            .create_immutable(
                &request.key.scope("capture:0").unwrap(),
                Box::new(StoredEntry::Capture(Capture {
                    id,
                    request: request.clone(),
                    index: 0,
                    snapshot: snapshot.clone(),
                    admitted_at_ms,
                })),
                work,
            )
            .await
            .unwrap();
        run.pending = Some(Batch {
            capture_id: id,
            snapshot,
            admitted_at_ms,
            results: Vec::new(),
        });
        reconciler
            .write_progress(&scope, token, &mut run, Progress::Attach, checked, work)
            .await
            .unwrap();
        let receipt_scope = request.key.scope("page:0").unwrap();
        reconciler
            .create_immutable(
                &receipt_scope,
                Box::new(StoredEntry::Page(StoredPage {
                    request: request.clone(),
                    index: 0,
                    capture_id: id,
                    results: Vec::new(),
                })),
                work,
            )
            .await
            .unwrap();
        reconciler.repository.release(&scope, token).await.unwrap();
        let before = reconciler
            .page(&request.key, 0, &cancel)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before.batch.capture_id, id);

        let finished = reconciler.drive(&request.key, &cancel).await.unwrap();
        assert_eq!(finished.status(), Status::AtEnd);
        assert_eq!((finished.pages, finished.transactions), (1, 0));
        assert_eq!(
            reconciler.page(&request.key, 0, &cancel).await.unwrap(),
            Some(before)
        );
    }

    #[tokio::test]
    async fn native_cycles_do_not_commit_a_page_and_allow_a_corrected_retry() {
        let cancel = CancellationToken::new();
        let root = "initial";
        let first = "opaque \"λ\"";
        let current = "opaque/β";
        let charge = "cyclic-page-charge";
        for repeated in [root, first] {
            #[cfg(feature = "redb")]
            let dir = tempfile::tempdir().unwrap();
            #[cfg(feature = "redb")]
            let store = Arc::new(crate::store::RedbStore::open(dir.path().join("store")).unwrap());
            #[cfg(not(feature = "redb"))]
            let store = Arc::new(MemoryStore::default());
            let subscription_id = "s".repeat(stars::MAX_TEXT);
            let page = |offset, next, charge| {
                let mut snapshot = native_page(offset, next, charge);
                let StarsRequest::History {
                    direction,
                    subscription_id: filter,
                    ..
                } = &mut snapshot.query.request
                else {
                    unreachable!("native page fixture uses a history query");
                };
                *direction = Some(stars::Direction::Incoming);
                *filter = Some(subscription_id.clone());
                snapshot
            };
            let head = page(root, Some(first), None);
            let request = Request {
                key: Key {
                    bot: head.query.bot,
                    id: Uuid::new_v4(),
                },
                query: head.query.clone(),
                selection: Selection::All,
            };
            let (reconciler, ledger) = fixture(
                store.clone(),
                [
                    head,
                    page(first, Some(current), None),
                    page(current, Some(repeated), Some(charge)),
                    page(current, None, None),
                ],
            );
            reconciler.start(&request, &cancel).await.unwrap();
            let advanced = reconciler.drive(&request.key, &cancel).await.unwrap();
            assert_eq!(advanced.pages, 1);
            assert_eq!(advanced.next, Some(stars::Offset::Native(first.into())));
            let summary = reconciler.scan(None, 16, &cancel).await.unwrap();
            let [summary] = summary.entries.as_slice() else {
                panic!("expected one reconciliation run");
            };
            assert_eq!(summary.request, request);
            assert_eq!(summary.next, advanced.next);
            let before = reconciler.drive(&request.key, &cancel).await.unwrap();
            assert_eq!(before.pages, 2);
            assert!(matches!(
                reconciler.drive(&request.key, &cancel).await,
                Err(Error::CursorLoop)
            ));
            assert_eq!(
                reconciler.inspect(&request.key, &cancel).await.unwrap(),
                Some(before)
            );
            let capture_scope = request.key.scope("capture:2").unwrap();
            assert!(store.load_state(&capture_scope).await.unwrap().is_none());
            assert!(
                reconciler
                    .page(&request.key, 2, &cancel)
                    .await
                    .unwrap()
                    .is_none()
            );
            let ledger_key = ledger::Key {
                bot: request.key.bot,
                business: None,
                charge: charge.into(),
            };
            assert!(
                ledger
                    .inspect(&ledger_key, &cancel)
                    .await
                    .unwrap()
                    .is_none()
            );

            let completed = reconciler.drive(&request.key, &cancel).await.unwrap();
            assert_eq!(completed.status(), Status::AtEnd);
            assert_eq!((completed.pages, completed.transactions), (3, 0));
        }
    }

    #[tokio::test]
    async fn invalid_checkpoint_offsets_are_rejected_before_claiming_a_lease() {
        let store = Arc::new(MemoryStore::default());
        let snapshot = native_page("initial", Some("next"), None);
        let request = Request {
            key: Key {
                bot: snapshot.query.bot,
                id: Uuid::new_v4(),
            },
            query: snapshot.query.clone(),
            selection: Selection::All,
        };
        let (reconciler, _) = fixture(store.clone(), [snapshot]);
        let cancel = CancellationToken::new();
        let scope = request.key.partition().unwrap();
        reconciler.start(&request, &cancel).await.unwrap();
        let advanced = reconciler.drive(&request.key, &cancel).await.unwrap();
        assert_eq!(advanced.pages, 1);
        let mut record = store.load_state(&scope).await.unwrap().unwrap();
        for offset in [
            stars::Offset::Native("initial".into()),
            stars::Offset::Native(String::new()),
            stars::Offset::Native("x".repeat(stars::MAX_TEXT + 1)),
            stars::Offset::BotApi(1),
        ] {
            let control = record.control;
            let Some(StoredEntry::Run(checkpoint)) =
                record.state.payment_reconciliation.as_deref_mut()
            else {
                panic!("expected persisted run checkpoint");
            };
            checkpoint.next = Some(offset);
            record.control.version += 1;
            assert!(
                write_state(store.as_ref(), &scope, Some(control), &mut record, None)
                    .await
                    .unwrap()
            );
            assert!(matches!(
                reconciler.drive(&request.key, &cancel).await,
                Err(Error::Store(StoreError::Corrupt(_)))
            ));
            assert_eq!(
                store.load_control(&scope).await.unwrap(),
                Some(record.control)
            );
        }
    }

    #[cfg(feature = "archive")]
    #[tokio::test]
    async fn capture_admission_preserves_the_archive_depth_limit() {
        use crate::{codec::MAX_JSON_DEPTH, store::archive};

        // The snapshot capture encloses the gift in thirteen containers.
        let limit = MAX_JSON_DEPTH - 13;
        let cancel = CancellationToken::new();
        for depth in [limit, limit + 1] {
            let gift = (0..depth).fold(serde_json::Value::Null, |child, _| {
                serde_json::Value::Object(serde_json::Map::from_iter([("child".into(), child)]))
            });
            let store = Arc::new(MemoryStore::default());
            let (request, snapshot) = history(0, 16, Some(gift));
            let (reconciler, _) = fixture(store.clone(), [snapshot]);
            reconciler.start(&request, &cancel).await.unwrap();
            let result = reconciler.drive(&request.key, &cancel).await;
            if depth == limit {
                assert_eq!(result.unwrap().pages, 1);
                let config = archive::Config::default();
                let mut bytes = Vec::new();
                let manifest = archive::export(store.as_ref(), &mut bytes, &config, &cancel)
                    .await
                    .unwrap();
                assert_eq!(manifest.records, 4);
                assert_eq!(
                    archive::verify(bytes.as_slice(), &config, &cancel)
                        .await
                        .unwrap(),
                    manifest
                );
            } else {
                assert!(matches!(result, Err(Error::Invalid)));
                assert!(
                    store
                        .load_state(&request.key.scope("capture:0").unwrap())
                        .await
                        .unwrap()
                        .is_none()
                );
            }
        }
    }
}
