use super::{
    Config, Error, Phase,
    metrics::{MeasuredStore, memory},
    rpc,
};
use async_trait::async_trait;
use hdrhistogram::Histogram;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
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

const LAG: usize = 0;
const ADMISSION: usize = 1;
const DISPATCH: usize = 2;
const HANDLER: usize = 3;
const COMPLETION: usize = 4;
const NAMES: [&str; 5] = [
    "scheduling_lag",
    "admission_including_backpressure",
    "scheduled_to_handler",
    "handler",
    "scheduled_to_durable_completion",
];
fn invalid(reason: &str) -> StoreError {
    StoreError::Invalid(reason.into())
}
fn histogram(max: u64) -> Result<Histogram<u64>, Error> {
    Ok(Histogram::new_with_bounds(1, max, 3)?)
}
fn record(hist: &mut Histogram<u64>, duration: Duration) -> Result<(), StoreError> {
    let us = u64::try_from(duration.as_nanos().div_ceil(1000))
        .map_err(|_| invalid("load latency overflow"))?
        .max(1);
    // A histogram's final bucket can extend beyond its configured maximum.
    // Reject that range explicitly rather than hiding a deadline violation.
    if us > hist.high() {
        return Err(invalid("load latency exceeds configured deadline"));
    }
    hist.record(us)
        .map_err(|_| invalid("load latency exceeds histogram bounds"))
}
fn summary(hist: &Histogram<u64>) -> serde_json::Value {
    if hist.is_empty() {
        return serde_json::Value::Null;
    }
    let mut quantiles = hist.value_at_quantiles([0.5, 0.95, 0.99]);
    let [p50, p95, p99] = std::array::from_fn(|_| quantiles.next().expect("ascending quantiles"));
    serde_json::json!({"count":hist.len(), "min_us":hist.min(), "max_us":hist.max(), "mean_us":hist.mean(),
        "p50_us":p50, "p95_us":p95, "p99_us":p99})
}
struct Metrics(Vec<Histogram<u64>>);
impl Metrics {
    fn new(max: u64) -> Result<Self, Error> {
        Ok(Self(
            (0..5).map(|_| histogram(max)).collect::<Result<_, _>>()?,
        ))
    }
    fn report(metrics: Option<&Self>) -> serde_json::Value {
        serde_json::Value::Object(
            NAMES
                .into_iter()
                .enumerate()
                .map(|(index, name)| {
                    let value = metrics.map_or(serde_json::Value::Null, |m| summary(&m.0[index]));
                    (name.into(), value)
                })
                .collect(),
        )
    }
}
#[derive(Default, Clone, Copy, serde::Serialize)]
struct Counts {
    submitted: u64,
    admitted: u64,
    started: u64,
    finished: u64,
    completed: u64,
    capacity_retries: u64,
}
struct Pending {
    scheduled: Instant,
    submitted: Instant,
    started: Option<Instant>,
    finished: Option<Instant>,
    admitted: bool,
    completed: bool,
}
struct Data {
    start: Option<Instant>,
    last_sample: Option<Instant>,
    last_sample_completed: u64,
    last_completion: Option<Instant>,
    counts: Counts,
    pending: BTreeMap<u64, Pending>,
    peak_pending: usize,
    peak_active: u64,
    starts: Vec<u64>,
    completions: Vec<u64>,
    cohorts: Vec<[Option<Metrics>; 2]>,
    window: [Option<Histogram<u64>>; 2],
}
pub struct Telemetry {
    config: Config,
    phases: Vec<Phase>,
    scopes: Vec<Scope>,
    data: Mutex<Data>,
}
impl Telemetry {
    pub fn new(config: &Config) -> Result<Arc<Self>, Error> {
        let max = config.timeout_seconds * 1_000_000;
        let phases = config.phases();
        let has_queries = config.scenario == super::Scenario::HotScope;
        let cohorts = phases
            .iter()
            .map(|_| {
                Ok([
                    Some(Metrics::new(max)?),
                    has_queries.then(|| Metrics::new(max)).transpose()?,
                ])
            })
            .collect::<Result<_, Error>>()?;
        Ok(Arc::new(Self {
            config: config.clone(),
            phases,
            scopes: (0..config.scopes).map(rpc::scope).collect(),
            data: Mutex::new(Data {
                start: None,
                last_sample: None,
                last_sample_completed: 0,
                last_completion: None,
                counts: Counts::default(),
                pending: BTreeMap::new(),
                peak_pending: 0,
                peak_active: 0,
                starts: vec![0; config.scopes],
                completions: vec![0; config.scopes],
                cohorts,
                window: [
                    Some(histogram(max)?),
                    has_queries.then(|| histogram(max)).transpose()?,
                ],
            }),
        }))
    }
    pub fn start(&self, start: Instant) {
        let mut data = self.data.lock().expect("telemetry lock");
        assert!(data.start.replace(start).is_none());
    }
    pub fn scheduled(&self, index: u64, start: Instant) -> Instant {
        let p = &self.phases[self.cohort(index)];
        start
            + Duration::from_secs(p.start_seconds)
            + Duration::from_nanos((index - p.first) * 1_000_000_000 / p.rate)
    }
    fn cohort(&self, index: u64) -> usize {
        self.phases
            .iter()
            .position(|p| index >= p.first && index < p.first + p.events)
            .expect("load index")
    }
    fn due(&self, elapsed: Duration) -> u64 {
        self.phases
            .iter()
            .map(|p| {
                let begin = Duration::from_secs(p.start_seconds);
                if elapsed < begin {
                    0
                } else {
                    (((elapsed - begin).as_nanos() + 1) * u128::from(p.rate))
                        .div_ceil(1_000_000_000)
                        .min(u128::from(p.events)) as u64
                }
            })
            .sum()
    }
    fn population(&self, index: u64) -> usize {
        usize::from(self.config.query(index))
    }
    fn metric<'a>(&self, data: &'a mut Data, index: u64, metric: usize) -> &'a mut Histogram<u64> {
        &mut data.cohorts[self.cohort(index)][self.population(index)]
            .as_mut()
            .expect("configured cohort population")
            .0[metric]
    }
    pub fn submit(&self, index: u64, scheduled: Instant) -> Result<(), StoreError> {
        let mut data = self.data.lock().expect("telemetry lock");
        let now = Instant::now();
        let lag = now
            .checked_duration_since(scheduled)
            .ok_or_else(|| invalid("load submitted before intended arrival"))?;
        if data
            .pending
            .insert(
                index,
                Pending {
                    scheduled,
                    submitted: now,
                    started: None,
                    finished: None,
                    admitted: false,
                    completed: false,
                },
            )
            .is_some()
        {
            return Err(invalid("duplicate load submission"));
        }
        if data.pending.len() > self.config.scopes * (self.config.capacity_per_scope + 1) {
            return Err(invalid("load telemetry admission bound exceeded"));
        }
        data.peak_pending = data.peak_pending.max(data.pending.len());
        data.counts.submitted += 1;
        record(self.metric(&mut data, index, LAG), lag)
    }
    pub fn retry(&self) {
        self.data
            .lock()
            .expect("telemetry lock")
            .counts
            .capacity_retries += 1;
    }
    pub fn admitted(&self, index: u64) -> Result<(), StoreError> {
        let mut data = self.data.lock().expect("telemetry lock");
        let (elapsed, remove) = {
            let p = data
                .pending
                .get_mut(&index)
                .ok_or_else(|| invalid("missing admitted load event"))?;
            if p.admitted {
                return Err(invalid("duplicate load admission"));
            }
            p.admitted = true;
            (p.submitted.elapsed(), p.completed)
        };
        record(self.metric(&mut data, index, ADMISSION), elapsed)?;
        data.counts.admitted += 1;
        if remove {
            data.pending.remove(&index);
        }
        Ok(())
    }
    pub fn started(&self, index: u64, attempt: u32) -> Result<(), StoreError> {
        let mut data = self.data.lock().expect("telemetry lock");
        let (slot, ordinal) = self.config.coordinates(index);
        if attempt != 1 || data.starts[slot] != ordinal {
            return Err(invalid("load retry or scope FIFO violation"));
        }
        let now = Instant::now();
        let scheduled = {
            let p = data
                .pending
                .get_mut(&index)
                .ok_or_else(|| invalid("load handler before submission"))?;
            if p.started.replace(now).is_some() {
                return Err(invalid("duplicate load handler"));
            }
            p.scheduled
        };
        record(
            self.metric(&mut data, index, DISPATCH),
            now.duration_since(scheduled),
        )?;
        data.starts[slot] += 1;
        data.counts.started += 1;
        data.peak_active = data
            .peak_active
            .max(data.counts.started - data.counts.finished);
        Ok(())
    }
    pub fn finished(&self, index: u64) -> Result<(), StoreError> {
        let mut data = self.data.lock().expect("telemetry lock");
        let now = Instant::now();
        let started = {
            let p = data
                .pending
                .get_mut(&index)
                .ok_or_else(|| invalid("load handler lost its event"))?;
            if p.finished.replace(now).is_some() {
                return Err(invalid("duplicate load handler return"));
            }
            p.started
                .ok_or_else(|| invalid("load returned before starting"))?
        };
        record(
            self.metric(&mut data, index, HANDLER),
            now.duration_since(started),
        )?;
        data.counts.finished += 1;
        Ok(())
    }
    fn committed(&self, scope: &Scope, index: u64) -> Result<(), StoreError> {
        let mut data = self.data.lock().expect("telemetry lock");
        let (slot, ordinal) = self.config.coordinates(index);
        if scope != &self.scopes[slot] {
            return Err(invalid("load completion changed scope"));
        }
        // Other CAS operations copy the most recent receipt; acknowledgements of
        // those writes may arrive later. Count only the next completion per scope.
        if ordinal < data.completions[slot] {
            return Ok(());
        }
        if ordinal != data.completions[slot] {
            return Err(invalid("load durable completion skipped an event"));
        }
        let completed = Instant::now();
        let (elapsed, remove) = {
            let p = data
                .pending
                .get_mut(&index)
                .ok_or_else(|| invalid("load completion lost its event"))?;
            if p.finished.is_none() || p.completed {
                return Err(invalid("invalid load completion order"));
            }
            p.completed = true;
            (completed.duration_since(p.scheduled), p.admitted)
        };
        record(self.metric(&mut data, index, COMPLETION), elapsed)?;
        let window = data.window[self.population(index)]
            .as_mut()
            .expect("configured window population");
        record(window, elapsed)?;
        data.last_completion = Some(completed);
        data.completions[slot] += 1;
        data.counts.completed += 1;
        if remove {
            data.pending.remove(&index);
        }
        Ok(())
    }
    pub fn snapshot(&self) -> Result<serde_json::Value, Error> {
        let mut data = self.data.lock().expect("telemetry lock");
        let now = Instant::now();
        let start = data.start.expect("load started");
        let elapsed = now.duration_since(start);
        let since = now.duration_since(data.last_sample.unwrap_or(start));
        let due = self.due(elapsed);
        let completed = data.counts.completed - data.last_sample_completed;
        if due < data.counts.completed
            || data.counts.submitted < data.counts.completed
            || data
                .window
                .iter()
                .flatten()
                .map(Histogram::len)
                .sum::<u64>()
                != completed
        {
            return Err("load observation counter conservation failed".into());
        }
        let mut value = serde_json::json!({
            "elapsed_us":elapsed.as_secs_f64()*1e6, "interval_us":since.as_secs_f64()*1e6,
            "phase":self.phases.iter().find(|p|elapsed<Duration::from_secs(p.start_seconds+p.seconds)).map_or("drain",|p|p.name),
            "counts":data.counts,"scheduled_due":due,"scheduled_outstanding":due-data.counts.completed,
            "submitted_outstanding":data.counts.submitted-data.counts.completed,"tracked_pending":data.pending.len(),
            "active_handlers":data.counts.started-data.counts.finished,"interval_completed":completed,
            "completion_rate":if since.is_zero(){None}else{Some(completed as f64/since.as_secs_f64())},
            "completion_latency_normal":data.window[0].as_ref().map(summary),
            "completion_latency_query":data.window[1].as_ref().map(summary),
        });
        for h in data.window.iter_mut().flatten().filter(|h| !h.is_empty()) {
            h.reset();
        }
        data.last_sample = Some(now);
        data.last_sample_completed = data.counts.completed;
        drop(data);
        value["memory"] = serde_json::to_value(memory())?;
        Ok(value)
    }
    pub fn report(&self) -> Result<(serde_json::Value, Instant), Error> {
        let data = self.data.lock().expect("telemetry lock");
        let events = self.config.events();
        let c = data.counts;
        if [c.submitted, c.admitted, c.started, c.finished, c.completed]
            .iter()
            .any(|n| *n != events)
            || !data.pending.is_empty()
            || data.peak_active > self.config.workers as u64
            || (0..self.config.scopes).any(|s| {
                data.starts[s] != self.config.per_scope(s)
                    || data.completions[s] != self.config.per_scope(s)
            })
        {
            return Err("load final counters/FIFO/worker bounds do not match".into());
        }
        let mut cohorts = Vec::with_capacity(self.phases.len());
        let mut histogram_count = data.window.iter().flatten().count();
        for (index, p) in self.phases.iter().enumerate() {
            let queries = if self.config.scenario == super::Scenario::HotScope {
                (p.first + p.events) / 10 - p.first / 10
            } else {
                0
            };
            let metrics = &data.cohorts[index];
            for (population, expected) in [p.events - queries, queries].into_iter().enumerate() {
                let valid = metrics[population]
                    .as_ref()
                    .map_or(expected == 0, |metrics| {
                        histogram_count += metrics.0.len();
                        metrics
                            .0
                            .iter()
                            .all(|h| h.len() == expected && !h.is_auto_resize())
                    });
                if !valid {
                    return Err("load cohort omitted or duplicated a latency sample".into());
                }
            }
            cohorts.push(serde_json::json!({"phase":p,"normal":Metrics::report(metrics[0].as_ref()),"query":Metrics::report(metrics[1].as_ref())}));
        }
        let buckets = data.window[0]
            .as_ref()
            .expect("normal window")
            .distinct_values();
        Ok((
            serde_json::json!({"counts":c,"cohorts":cohorts,"peak_tracked_pending":data.peak_pending,
            "tracked_pending_bound":self.config.scopes*(self.config.capacity_per_scope+1),"peak_active_handlers":data.peak_active,
            "histogram":{"unit":"microseconds, rounded up; minimum 1","significant_digits":3,
                "highest_trackable_us":self.config.timeout_seconds*1_000_000,"auto_resize":false,
                "count":histogram_count,"buckets_per_histogram":buckets,"synthetic_samples":false}}),
            data.last_completion.ok_or("missing final completion")?,
        ))
    }
}

pub struct ObservedStore {
    pub measured: Arc<MeasuredStore>,
    pub telemetry: Arc<Telemetry>,
    pub capacity: usize,
    pub receipts: usize,
}

impl ObservedStore {
    fn completion(&self, inbox: &Partition) -> Result<Option<u64>, StoreError> {
        if inbox.queue.len() > self.capacity || inbox.receipts.len() > self.receipts {
            return Err(invalid("load durable retention/admission bound exceeded"));
        }
        inbox
            .receipts
            .back()
            .filter(|r| r.outcome == ReceiptOutcome::Completed)
            .map(|r| {
                r.id.0
                    .parse::<u64>()
                    .map_err(|_| invalid("invalid load receipt identity"))
            })
            .transpose()
    }
}
#[async_trait]
impl Store for ObservedStore {
    async fn load(&self, scope: &Scope) -> Result<Option<Record>, StoreError> {
        self.measured.load(scope).await
    }

    async fn load_if_changed(
        &self,
        scope: &Scope,
        known: Option<u64>,
    ) -> Result<RecordUpdate, StoreError> {
        self.measured.load_if_changed(scope, known).await
    }
    async fn load_batch(&self, scopes: &[Scope]) -> Result<Vec<Option<Record>>, StoreError> {
        self.measured.load_batch(scopes).await
    }
    async fn load_control(&self, scope: &Scope) -> Result<Option<RecordControl>, StoreError> {
        self.measured.load_control(scope).await
    }
    async fn compare_exchange_lease(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: RecordControl,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        self.measured
            .compare_exchange_lease(scope, expected, next, deadline)
            .await
    }
    async fn load_handoff(&self, scope: &Scope) -> Result<Option<HandoffRow>, StoreError> {
        self.measured.load_handoff(scope).await
    }
    async fn load_handoff_destination(
        &self,
        scope: &Scope,
        revision: Option<u64>,
        additional_jobs: usize,
        now_ms: u64,
    ) -> Result<Option<HandoffDestinationRow>, StoreError> {
        self.measured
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
        if state.applied_events.len() > self.receipts {
            return Err(invalid("load durable retention/admission bound exceeded"));
        }
        let completed = inbox
            .as_ref()
            .map(|inbox| self.completion(inbox))
            .transpose()?
            .flatten();
        let committed = self
            .measured
            .compare_exchange_handoff_install(scope, expected, state, inbox, handoff, deadline)
            .await?;
        if committed && let Some(index) = completed {
            self.telemetry.committed(scope, index)?;
        }
        Ok(committed)
    }
    async fn compare_exchange_handoff(
        &self,
        scope: &Scope,
        expected: &HandoffRow,
        handoff: Metadata,
        deadline: Option<WriteDeadline>,
    ) -> Result<Option<RecordControl>, StoreError> {
        self.measured
            .compare_exchange_handoff(scope, expected, handoff, deadline)
            .await
    }
    async fn load_state(&self, scope: &Scope) -> Result<Option<StateRow>, StoreError> {
        self.measured.load_state(scope).await
    }
    async fn load_states(&self, scopes: &[Scope]) -> Result<Vec<Option<StateRow>>, StoreError> {
        self.measured.load_states(scopes).await
    }
    async fn compare_exchange_state(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: &StateRow,
        inbox: Option<&Partition>,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        if next.state.applied_events.len() > self.receipts {
            return Err(invalid("load durable retention/admission bound exceeded"));
        }
        let completed = inbox
            .map(|inbox| self.completion(inbox))
            .transpose()?
            .flatten();
        let committed = self
            .measured
            .compare_exchange_state(scope, expected, next, inbox, deadline)
            .await?;
        if committed && let Some(index) = completed {
            self.telemetry.committed(scope, index)?;
        }
        Ok(committed)
    }
    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Page, StoreError> {
        self.measured.scan(after, limit).await
    }
    async fn scan_ready(
        &self,
        after: Option<&ReadyCursor>,
        now_ms: u64,
        limit: usize,
    ) -> Result<ReadyPage, StoreError> {
        self.measured.scan_ready(after, now_ms, limit).await
    }
    async fn load_inboxes(&self, scopes: &[Scope]) -> Result<Vec<Option<InboxRow>>, StoreError> {
        self.measured.load_inboxes(scopes).await
    }
    async fn load_inbox_head(
        &self,
        scope: &Scope,
        now_ms: u64,
        max_attempts: Option<u32>,
        budget: uigram::store::StorageBudget,
    ) -> Result<Option<uigram::store::InboxHeadRow>, StoreError> {
        self.measured
            .load_inbox_head(scope, now_ms, max_attempts, budget)
            .await
    }
    async fn load_retired_inbox(
        &self,
        scope: &Scope,
        handoff: OperationId,
    ) -> Result<(InboxRow, Receipt), StoreError> {
        self.measured.load_retired_inbox(scope, handoff).await
    }
    async fn compare_exchange_inbox(
        &self,
        scope: &Scope,
        expected: RecordControl,
        inbox: &Partition,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let completed = self.completion(inbox)?;
        let committed = self
            .measured
            .compare_exchange_inbox(scope, expected, inbox, deadline)
            .await?;
        if committed && let Some(index) = completed {
            self.telemetry.committed(scope, index)?;
        }
        Ok(committed)
    }
    async fn compare_exchange(
        &self,
        scope: &Scope,
        expected: Option<RecordControl>,
        next: &Record,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        if next.state.applied_events.len() > self.receipts {
            return Err(invalid("load durable retention/admission bound exceeded"));
        }
        let completed = self.completion(&next.inbox)?;
        let committed = self
            .measured
            .compare_exchange(scope, expected, next, deadline)
            .await?;
        if committed && let Some(index) = completed {
            self.telemetry.committed(scope, index)?;
        }
        Ok(committed)
    }
}
