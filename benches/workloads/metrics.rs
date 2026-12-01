use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use serde::Serialize;
use tokio::time::Instant;
use uigram::{
    inbox::{Partition, ReceiptOutcome},
    lifecycle::handoff::{Metadata, Receipt},
    model::Scope,
    store::{
        HandoffDestinationRow, HandoffRow, InboxRow, OperationId, Page, ReadyCursor, ReadyPage,
        Record, RecordControl, RecordUpdate, State, StateRow, Store, StoreError, WriteDeadline,
    },
};

#[derive(Clone, Default)]
pub struct Sample {
    pub scheduled: Option<Instant>,
    pub submitted: Option<Instant>,
    pub admitted: Option<Instant>,
    pub started: Option<Instant>,
    pub finished: Option<Instant>,
    pub committed: Option<Instant>,
    pub query: bool,
}

pub type Samples = Arc<Mutex<Vec<Sample>>>;

#[derive(Default)]
pub struct Counters {
    loads: AtomicU64,
    load_batches: AtomicU64,
    scans: AtomicU64,
    cas_attempts: AtomicU64,
    cas_conflicts: AtomicU64,
    cas_commits: AtomicU64,
    control_loads: AtomicU64,
    lease_attempts: AtomicU64,
    lease_conflicts: AtomicU64,
    lease_commits: AtomicU64,
    peak_committed_queue_per_scope: AtomicU64,
}

#[derive(Serialize)]
pub struct StoreMetrics {
    loads: u64,
    /// Backend batch calls, not the number of requested records.
    load_batches: u64,
    scans: u64,
    cas_attempts: u64,
    cas_conflicts: u64,
    cas_commits: u64,
    control_loads: u64,
    lease_attempts: u64,
    lease_conflicts: u64,
    lease_commits: u64,
    pub peak_committed_queue_per_scope: u64,
}

impl Counters {
    pub fn snapshot(&self) -> StoreMetrics {
        StoreMetrics {
            loads: self.loads.load(Ordering::Relaxed),
            load_batches: self.load_batches.load(Ordering::Relaxed),
            scans: self.scans.load(Ordering::Relaxed),
            cas_attempts: self.cas_attempts.load(Ordering::Relaxed),
            cas_conflicts: self.cas_conflicts.load(Ordering::Relaxed),
            cas_commits: self.cas_commits.load(Ordering::Relaxed),
            control_loads: self.control_loads.load(Ordering::Relaxed),
            lease_attempts: self.lease_attempts.load(Ordering::Relaxed),
            lease_conflicts: self.lease_conflicts.load(Ordering::Relaxed),
            lease_commits: self.lease_commits.load(Ordering::Relaxed),
            peak_committed_queue_per_scope: self
                .peak_committed_queue_per_scope
                .load(Ordering::Relaxed),
        }
    }
}

/// Count storage operations without serializing backend payloads a second time.
pub struct MeasuredStore {
    pub inner: Arc<dyn Store>,
    pub counts: Counters,
    pub delay: Duration,
    pub samples: Option<Samples>,
}

impl MeasuredStore {
    async fn delay(&self) {
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
    }

    fn inbox_metrics(&self, inbox: &Partition) -> (usize, Option<usize>) {
        let completed = self
            .samples
            .as_ref()
            .and_then(|_| inbox.receipts.back())
            .filter(|receipt| receipt.outcome == ReceiptOutcome::Completed)
            .and_then(|receipt| receipt.id.0.parse().ok());
        (inbox.queue.len(), completed)
    }

    fn record_cas(&self, committed: bool, inbox: impl FnOnce() -> Option<(usize, Option<usize>)>) {
        if committed {
            if let Some((queued, completed)) = inbox() {
                if let Some(samples) = &self.samples
                    && let Some(index) = completed
                {
                    let now = Instant::now();
                    let mut samples = samples.lock().expect("samples lock");
                    if let Some(sample) = samples.get_mut(index) {
                        sample.committed =
                            Some(sample.committed.map_or(now, |first| first.min(now)));
                    }
                }
                self.counts
                    .peak_committed_queue_per_scope
                    .fetch_max(queued as u64, Ordering::Relaxed);
            }
            self.counts.cas_commits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.counts.cas_conflicts.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[async_trait]
impl Store for MeasuredStore {
    async fn load(&self, scope: &Scope) -> Result<Option<Record>, StoreError> {
        self.counts.loads.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        self.inner.load(scope).await
    }

    async fn load_if_changed(
        &self,
        scope: &Scope,
        known: Option<u64>,
    ) -> Result<RecordUpdate, StoreError> {
        self.delay().await;
        let update = self.inner.load_if_changed(scope, known).await;
        let counter = if matches!(update, Ok(RecordUpdate::Unchanged)) {
            &self.counts.control_loads
        } else {
            &self.counts.loads
        };
        counter.fetch_add(1, Ordering::Relaxed);
        update
    }

    async fn load_batch(&self, scopes: &[Scope]) -> Result<Vec<Option<Record>>, StoreError> {
        self.counts.load_batches.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        self.inner.load_batch(scopes).await
    }

    async fn load_control(&self, scope: &Scope) -> Result<Option<RecordControl>, StoreError> {
        self.counts.control_loads.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        self.inner.load_control(scope).await
    }

    async fn load_handoff(&self, scope: &Scope) -> Result<Option<HandoffRow>, StoreError> {
        self.counts.loads.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        self.inner.load_handoff(scope).await
    }
    async fn load_handoff_destination(
        &self,
        scope: &Scope,
        revision: Option<u64>,
        additional_jobs: usize,
        now_ms: u64,
    ) -> Result<Option<HandoffDestinationRow>, StoreError> {
        self.counts.loads.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        self.inner
            .load_handoff_destination(scope, revision, additional_jobs, now_ms)
            .await
    }
    async fn compare_exchange_handoff_install(
        &self,
        scope: &Scope,
        expected: &HandoffRow,
        state: State,
        inbox: Option<Partition>,
        handoff: Metadata,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        self.counts.cas_attempts.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        let metrics = inbox.as_ref().map(|inbox| self.inbox_metrics(inbox));
        let committed = self
            .inner
            .compare_exchange_handoff_install(scope, expected, state, inbox, handoff, deadline)
            .await?;
        self.record_cas(committed, || metrics);
        Ok(committed)
    }
    async fn compare_exchange_handoff(
        &self,
        scope: &Scope,
        expected: &HandoffRow,
        handoff: Metadata,
        deadline: Option<WriteDeadline>,
    ) -> Result<Option<RecordControl>, StoreError> {
        self.counts.cas_attempts.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        let committed = self
            .inner
            .compare_exchange_handoff(scope, expected, handoff, deadline)
            .await?;
        self.record_cas(committed.is_some(), || None);
        Ok(committed)
    }
    async fn load_state(&self, scope: &Scope) -> Result<Option<StateRow>, StoreError> {
        self.counts.loads.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        self.inner.load_state(scope).await
    }

    async fn load_states(&self, scopes: &[Scope]) -> Result<Vec<Option<StateRow>>, StoreError> {
        self.counts.load_batches.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        self.inner.load_states(scopes).await
    }

    async fn compare_exchange_state(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: &StateRow,
        inbox: Option<&Partition>,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        self.counts.cas_attempts.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        let committed = self
            .inner
            .compare_exchange_state(scope, expected, next, inbox, deadline)
            .await?;
        self.record_cas(committed, || inbox.map(|inbox| self.inbox_metrics(inbox)));
        Ok(committed)
    }

    async fn compare_exchange_lease(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: RecordControl,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        self.counts.lease_attempts.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        let committed = self
            .inner
            .compare_exchange_lease(scope, expected, next, deadline)
            .await?;
        let counter = if committed {
            &self.counts.lease_commits
        } else {
            &self.counts.lease_conflicts
        };
        counter.fetch_add(1, Ordering::Relaxed);
        Ok(committed)
    }

    async fn load_inboxes(&self, scopes: &[Scope]) -> Result<Vec<Option<InboxRow>>, StoreError> {
        self.counts.load_batches.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        self.inner.load_inboxes(scopes).await
    }

    async fn load_inbox_head(
        &self,
        scope: &Scope,
        now_ms: u64,
        max_attempts: Option<u32>,
        budget: uigram::store::StorageBudget,
    ) -> Result<Option<uigram::store::InboxHeadRow>, StoreError> {
        self.counts.loads.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        self.inner
            .load_inbox_head(scope, now_ms, max_attempts, budget)
            .await
    }

    async fn load_retired_inbox(
        &self,
        scope: &Scope,
        handoff: OperationId,
    ) -> Result<(InboxRow, Receipt), StoreError> {
        self.counts.loads.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        self.inner.load_retired_inbox(scope, handoff).await
    }

    async fn compare_exchange_inbox(
        &self,
        scope: &Scope,
        expected: RecordControl,
        inbox: &Partition,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        self.counts.cas_attempts.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        let committed = self
            .inner
            .compare_exchange_inbox(scope, expected, inbox, deadline)
            .await?;
        self.record_cas(committed, || Some(self.inbox_metrics(inbox)));
        Ok(committed)
    }

    async fn compare_exchange(
        &self,
        scope: &Scope,
        expected: Option<RecordControl>,
        next: &Record,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        self.counts.cas_attempts.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        let committed = self
            .inner
            .compare_exchange(scope, expected, next, deadline)
            .await?;
        self.record_cas(committed, || Some(self.inbox_metrics(&next.inbox)));
        Ok(committed)
    }

    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Page, StoreError> {
        self.counts.scans.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        self.inner.scan(after, limit).await
    }

    async fn scan_ready(
        &self,
        after: Option<&ReadyCursor>,
        now_ms: u64,
        limit: usize,
    ) -> Result<ReadyPage, StoreError> {
        self.counts.scans.fetch_add(1, Ordering::Relaxed);
        self.delay().await;
        self.inner.scan_ready(after, now_ms, limit).await
    }
}

#[derive(Debug, Serialize)]
pub struct Distribution {
    count: usize,
    min_us: f64,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    max_us: f64,
    mean_us: f64,
}

impl Distribution {
    pub fn new(mut values: Vec<Duration>) -> Option<Self> {
        if values.is_empty() {
            return None;
        }
        values.sort_unstable();
        let us = |value: Duration| value.as_secs_f64() * 1e6;
        // Exact nearest-rank percentiles; no interpolation or synthetic samples.
        let percentile = |percent: usize| us(values[(values.len() * percent).div_ceil(100) - 1]);
        Some(Self {
            count: values.len(),
            min_us: us(values[0]),
            p50_us: percentile(50),
            p95_us: percentile(95),
            p99_us: percentile(99),
            max_us: us(*values.last().expect("nonempty")),
            mean_us: values.iter().copied().map(us).sum::<f64>() / values.len() as f64,
        })
    }
}

#[derive(Serialize)]
pub struct Latencies {
    scheduling_lag: Option<Distribution>,
    admission_including_backpressure: Option<Distribution>,
    scheduled_to_handler: Option<Distribution>,
    handler: Option<Distribution>,
    scheduled_to_durable_completion: Option<Distribution>,
}

pub fn latencies(samples: &[Sample], query: Option<bool>) -> Latencies {
    let measure = |start: fn(&Sample) -> Option<Instant>, end: fn(&Sample) -> Option<Instant>| {
        Distribution::new(
            samples
                .iter()
                .filter(|sample| query.is_none_or(|query| sample.query == query))
                .filter_map(|sample| {
                    start(sample).zip(end(sample)).map(|(start, end)| {
                        end.checked_duration_since(start)
                            .expect("monotonic timestamps")
                    })
                })
                .collect(),
        )
    };
    Latencies {
        scheduling_lag: measure(|s| s.scheduled, |s| s.submitted),
        admission_including_backpressure: measure(|s| s.submitted, |s| s.admitted),
        scheduled_to_handler: measure(|s| s.scheduled, |s| s.started),
        handler: measure(|s| s.started, |s| s.finished),
        scheduled_to_durable_completion: measure(|s| s.scheduled, |s| s.committed),
    }
}

#[derive(Serialize)]
pub struct Memory {
    pub rss_kib: Option<u64>,
    pub peak_rss_kib: Option<u64>,
}

pub fn memory() -> Memory {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| {
        status.lines().find_map(|line| {
            line.strip_prefix(name)?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
    };
    Memory {
        rss_kib: field("VmRSS:"),
        peak_rss_kib: field("VmHWM:"),
    }
}
