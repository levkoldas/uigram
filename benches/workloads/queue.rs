use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use tokio::{task::JoinSet, time::Instant};
use tokio_util::sync::CancellationToken;
use uigram::{
    engine::{Engine, Transition},
    event::{Envelope, Event, EventId},
    inbox::{Admission, Claim, Inbox, InboxConfig},
    model::{BotId, Message, Scope, Screen, UserId},
    runtime::{Context, Handler, HandlerError, Pipeline, Runtime, RuntimeConfig},
    simulation::{CallKind, SimulatedTransport},
    store::{Record, Store, StoreError},
};

use super::{
    Config, Error, Scenario, crash,
    metrics::{Counters, MeasuredStore, Sample, Samples, latencies, memory},
};

pub(super) fn scope(slot: usize) -> Scope {
    Scope::private(BotId(1), UserId(slot as i64 + 1))
}

fn envelope(config: &Config, index: usize) -> Envelope {
    let id = index.to_string();
    Envelope {
        id: EventId(id.clone()),
        scope: scope(config.slot(index)),
        actor: Some(UserId(config.slot(index) as i64 + 1)),
        actor_language_code: None,
        received_at_ms: 1,
        message_metadata: None,
        raw: None,
        event: if config.query(index) {
            Event::InlineQuery {
                query_id: (index as i64 + 1).into(),
                query: id,
                offset: String::new(),
                chat_type: None,
                location: None,
            }
        } else {
            Event::Internal {
                name: id,
                payload: serde_json::Value::Null.into(),
            }
        },
    }
}

pub(super) fn inbox(config: &Config, store: Arc<dyn Store>) -> Result<Inbox, Error> {
    Ok(Inbox::new(
        store,
        InboxConfig {
            capacity_per_scope: config.capacity(),
            receipt_capacity: config.events,
            ..Default::default()
        },
    )?)
}

pub async fn prepare(config: &Config, store: Arc<dyn Store>) -> Result<(), Error> {
    let inbox = inbox(config, store)?;
    for index in 0..config.events {
        if inbox.ingest(envelope(config, index)).await? != Admission::Accepted {
            return Err("preload encountered a duplicate event".into());
        }
    }
    Ok(())
}

fn screen(text: String) -> Screen {
    Screen {
        id: "workload".into(),
        messages: vec![Message::text("body", text)],
    }
}

struct Work {
    config: Config,
    samples: Samples,
    engine: Engine,
    active: AtomicUsize,
    peak: AtomicUsize,
    order: Mutex<Vec<usize>>,
    per_scope: Mutex<BTreeMap<Scope, usize>>,
    interrupted: Option<crash::Interrupted>,
    inbox: Inbox,
    recovery: Mutex<Option<serde_json::Value>>,
}

struct Active<'a>(&'a AtomicUsize);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[async_trait]
impl Handler for Work {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        let index: usize = context.envelope.id.0.parse().expect("benchmark event ID");
        let started = Instant::now();
        {
            let mut samples = self.samples.lock().expect("samples lock");
            if samples[index].started.replace(started).is_some() {
                return Err(HandlerError::Rejected(
                    "duplicate handler invocation".into(),
                ));
            }
        }
        {
            let previous = self
                .per_scope
                .lock()
                .expect("order lock")
                .insert(context.envelope.scope.clone(), index);
            if previous.is_some_and(|previous| previous >= index) {
                return Err(HandlerError::Rejected("scope FIFO violated".into()));
            }
        }
        self.order.lock().expect("order lock").push(index);
        let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
        let _active = Active(&self.active);
        self.peak.fetch_max(active, Ordering::Relaxed);
        if let Some(interrupted) = &self.interrupted
            && index == interrupted.marker.index
        {
            if crash::now_ms() < interrupted.lease.expires_at_ms
                || context.attempt != 2
                || context.fence.token.owner == interrupted.claim.token.owner
                || context.fence.token.fence != interrupted.claim.token.fence + 1
                || context.fence.sequence != interrupted.claim.entry.sequence
            {
                return Err(HandlerError::Rejected(
                    "crash takeover violated lease, identity or attempt contract".into(),
                ));
            }
            if self.inbox.complete(&interrupted.claim).await != Err(StoreError::LeaseLost) {
                return Err(HandlerError::Rejected(
                    "old process claim accepted after takeover".into(),
                ));
            }
            *self.recovery.lock().expect("recovery lock") = Some(serde_json::json!({
                "interrupted_event_index": index,
                "previous_handler_starts": 1, "previous_durable_completions": 0,
                "recovered_attempt": context.attempt,
                "previous_fence": interrupted.claim.token.fence,
                "recovered_fence": context.fence.token.fence,
                "remaining_lease_ms_at_inspection": interrupted.remaining_lease_ms,
                "stale_completion_rejected": true,
                "duplicate_replay_rejected": true,
            }));
        }
        if self.config.handler_delay_us > 0 {
            tokio::time::sleep(Duration::from_micros(self.config.handler_delay_us)).await;
        }
        if matches!(
            self.config.scenario,
            Scenario::ChangedRender | Scenario::UnchangedRender
        ) {
            let text = if self.config.scenario == Scenario::ChangedRender {
                index.to_string()
            } else {
                "unchanged".into()
            };
            self.engine
                .transition(
                    &context.envelope.scope,
                    context.bind(Transition::managed(screen(text))),
                    None,
                    &context.cancel,
                )
                .await
                .map_err(|error| match error.retry_schedule() {
                    Some(schedule) => HandlerError::Retry {
                        message: error.to_string(),
                        schedule,
                    },
                    None => HandlerError::Rejected(error.to_string()),
                })?;
        }
        self.samples.lock().expect("samples lock")[index].finished = Some(Instant::now());
        Ok(())
    }
}

pub async fn run(
    config: Config,
    inner: Arc<dyn Store>,
    startup: Duration,
) -> Result<serde_json::Value, Error> {
    if config.idle_scopes != 0 || config.record_payload_bytes != 0 {
        let mut record = Record::default();
        if config.record_payload_bytes != 0 {
            record.state.data.insert(
                "workload-payload".into(),
                serde_json::Value::String("x".repeat(config.record_payload_bytes)),
            );
            for slot in 0..config.scopes {
                if !inner
                    .compare_exchange(&scope(slot), None, &record, None)
                    .await?
                {
                    return Err("active workload seed would replace an existing record".into());
                }
            }
        }
        let mut idle = scope(0);
        for ordinal in 0..config.idle_scopes {
            idle.viewport = format!("idle-{ordinal:05}");
            if !inner.compare_exchange(&idle, None, &record, None).await? {
                return Err("idle workload seed would replace an existing record".into());
            }
        }
    }
    let simulator = Arc::new(SimulatedTransport::default());
    if matches!(
        config.scenario,
        Scenario::ChangedRender | Scenario::UnchangedRender
    ) {
        let seed = Engine::new(inner.clone(), simulator.clone());
        for slot in 0..config.scopes {
            seed.render(
                &scope(slot),
                screen("unchanged".into()),
                None,
                &CancellationToken::new(),
            )
            .await?;
        }
    }
    let seeded_calls = simulator.call_count()?;
    if config.scenario == Scenario::Fairness {
        prepare(&config, inner.clone()).await?;
    }
    let mut interrupted = None;
    if config.preloaded() {
        let mut marker = if config.scenario == Scenario::CrashRestart {
            Some(crash::load(&config)?)
        } else {
            None
        };
        let inspection = inbox(&config, inner.clone())?;
        for slot in 0..config.scopes {
            let partition = inspection.inspect(&scope(slot)).await?;
            let matches = partition
                .queue
                .iter()
                .map(|entry| entry.envelope.id.0.as_str())
                .eq(config.indices(slot).map(|index| index.to_string()));
            if !matches || !partition.receipts.is_empty() {
                return Err("preloaded queue does not match this workload".into());
            }
            let is_interrupted = marker.as_ref().is_some_and(|m| m.scope == scope(slot));
            if is_interrupted {
                let marker = marker.take().ok_or("missing interrupted scope")?;
                let lease = partition.lease.ok_or("crash left no durable lease")?;
                let entry = partition
                    .queue
                    .front()
                    .ok_or("crash left no durable head")?
                    .clone();
                let remaining = lease.expires_at_ms.saturating_sub(crash::now_ms());
                if remaining == 0
                    || lease.token != marker.token
                    || entry.sequence != marker.sequence
                    || entry.envelope.id.0 != marker.index.to_string()
                    || partition.head_attempts != 1
                {
                    return Err("interrupted claim mismatch or lease expired before recovery; increase crash_lease_ms".into());
                }
                interrupted = Some(crash::Interrupted {
                    marker,
                    claim: Claim {
                        token: lease.token,
                        entry,
                        attempt: partition.head_attempts,
                    },
                    lease,
                    remaining_lease_ms: remaining,
                });
            } else if partition.lease.is_some() || partition.head_attempts != 0 {
                return Err("unexpected preloaded worker claim".into());
            }
        }
        if config.scenario == Scenario::CrashRestart && interrupted.is_none() {
            return Err("crash did not preserve an interrupted claim".into());
        }
    }
    let samples: Samples = Arc::new(Mutex::new(vec![Sample::default(); config.events]));
    let store = Arc::new(MeasuredStore {
        inner,
        counts: Counters::default(),
        delay: Duration::from_micros(config.store_delay_us),
        samples: Some(samples.clone()),
    });
    let queue = inbox(&config, store.clone())?;
    let handler = Arc::new(Work {
        config: config.clone(),
        samples: samples.clone(),
        engine: Engine::new(store.clone(), simulator.clone()),
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        order: Mutex::new(Vec::with_capacity(config.events)),
        per_scope: Mutex::new(BTreeMap::new()),
        interrupted,
        inbox: queue.clone(),
        recovery: Mutex::new(None),
    });
    let runtime = Runtime::new(
        queue,
        Pipeline::new(handler.clone()),
        RuntimeConfig {
            workers: config.workers,
            ready_capacity: 128,
            query_burst: config.query_burst,
            poll_interval: Duration::from_millis(5),
            shutdown_grace: Duration::from_secs(5),
            ..Default::default()
        },
    )?;
    let ingress = runtime.ingress();
    let stop = CancellationToken::new();
    let _stop_guard = stop.drop_guard_ref();
    let start_memory = memory();
    let start = Instant::now();
    // JoinSet aborts owned tasks on early error; nothing is detached.
    if let Some(interrupted) = &handler.interrupted
        && ingress
            .submit(interrupted.claim.entry.envelope.as_ref().clone())
            .await?
            != Admission::Duplicate
    {
        return Err("interrupted event replay was admitted twice".into());
    }
    let mut runtime_task = JoinSet::new();
    runtime_task.spawn(runtime.run(stop.clone()));
    let capacity_retries = Arc::new(AtomicUsize::new(0));
    let mut producers = JoinSet::new();
    if !config.preloaded() {
        for slot in 0..config.scopes {
            let mut indices = config.indices(slot).peekable();
            if indices.peek().is_none() {
                continue;
            }
            let config = config.clone();
            let ingress = ingress.clone();
            let samples = samples.clone();
            let capacity_retries = capacity_retries.clone();
            producers.spawn(async move {
                for index in indices {
                    let scheduled =
                        start + Duration::from_micros(config.arrival_interval_us * index as u64);
                    if Instant::now() < scheduled {
                        tokio::time::sleep_until(scheduled).await;
                    }
                    samples.lock().expect("samples lock")[index].submitted = Some(Instant::now());
                    let event = envelope(&config, index);
                    loop {
                        match ingress.submit(event.clone()).await {
                            Ok(Admission::Accepted) => break,
                            Ok(Admission::Duplicate) => {
                                return Err("unexpected duplicate admission".into());
                            }
                            Err(StoreError::Capacity) => {
                                capacity_retries.fetch_add(1, Ordering::Relaxed);
                                tokio::time::sleep(Duration::from_millis(1)).await;
                            }
                            Err(error) => return Err(Error::from(error)),
                        }
                    }
                    samples.lock().expect("samples lock")[index].admitted = Some(Instant::now());
                }
                Ok::<_, Error>(())
            });
        }
    }
    loop {
        let health = ingress.health();
        if health.held > 0 || health.retried > 0 || health.panicked > 0 || health.storage_errors > 0
        {
            return Err(format!("workload failed: {health:?}").into());
        }
        if health.completed == config.events as u64 && producers.is_empty() {
            break;
        }
        tokio::select! {
            result = runtime_task.join_next(), if !runtime_task.is_empty() => {
                return Err(format!("runtime exited before completion: {result:?}").into());
            },
            result = producers.join_next(), if !producers.is_empty() => {
                result.ok_or("producer disappeared")???;
            },
            _ = tokio::time::sleep(Duration::from_millis(1)) => {},
        }
    }
    let store_metrics = store.counts.snapshot();
    if store_metrics.peak_committed_queue_per_scope > config.capacity() as u64 {
        return Err("durable scope capacity exceeded".into());
    }
    let end_memory = memory();
    stop.cancel();
    let shutdown = runtime_task
        .join_next()
        .await
        .ok_or("missing runtime")???;
    if shutdown.interrupted != 0 || !shutdown.ready_work_drained {
        return Err("workload failed to drain".into());
    }
    let peak_active = handler.peak.load(Ordering::Relaxed);
    if peak_active > config.workers || handler.active.load(Ordering::Relaxed) != 0 {
        return Err("worker bound or cleanup violated".into());
    }
    // Inspection uses the underlying backend: validation IO is excluded from metrics.
    let inspection = inbox(&config, store.inner.clone())?;
    for slot in 0..config.scopes {
        if !inspection.inspect(&scope(slot)).await?.queue.is_empty() {
            return Err("completed workload left queued work".into());
        }
    }
    let expected_edits = if config.scenario == Scenario::ChangedRender {
        config.events
    } else {
        0
    };
    let calls = simulator
        .inspect_calls(|calls| {
            let calls = calls.get(seeded_calls..)?;
            (calls.len() == expected_edits && calls.iter().all(|call| call.kind == CallKind::Edit))
                .then_some(calls.len())
        })?
        .ok_or("unexpected transport call count or kind")?;
    let mut samples = samples.lock().expect("samples lock");
    let mut completed = start;
    for (index, sample) in samples.iter_mut().enumerate() {
        let committed = sample
            .committed
            .ok_or("missing durable completion sample")?;
        if sample.started.is_none() || sample.finished.is_none() {
            return Err("missing handler sample".into());
        }
        completed = completed.max(committed);
        sample.scheduled =
            Some(start + Duration::from_micros(config.arrival_interval_us * index as u64));
        sample.query = config.query(index);
    }
    let elapsed = completed.duration_since(start).as_secs_f64();
    let mut recovery = handler.recovery.lock().expect("recovery lock").clone();
    if let Some(interrupted) = &handler.interrupted {
        let evidence = recovery.as_mut().ok_or("missing crash recovery evidence")?;
        let first = samples[interrupted.marker.index]
            .started
            .ok_or("missing recovered start")?;
        evidence["reclaimed_after_start_us"] =
            serde_json::json!(first.duration_since(start).as_secs_f64() * 1e6);
    }
    let order = handler.order.lock().expect("order lock");
    let first_normal_start_rank = order.iter().position(|index| !config.query(*index));
    let first_query_start_rank = order.iter().position(|index| config.query(*index));
    let last_normal_rank = order.iter().rposition(|index| !config.query(*index));
    let mut query_run = 0;
    let mut max_query_run_while_normal_pending = 0;
    for index in order
        .iter()
        .take(last_normal_rank.map_or(0, |rank| rank + 1))
    {
        if config.query(*index) {
            query_run += 1;
            max_query_run_while_normal_pending = max_query_run_while_normal_pending.max(query_run);
        } else {
            query_run = 0;
        }
    }
    Ok(serde_json::json!({
        "crash_recovery": recovery,
        "config": config,
        "arrival_model": if config.preloaded() { "preloaded-burst" } else { "fixed-schedule-bounded-per-scope-producers" },
        "startup_us": startup.as_secs_f64() * 1e6,
        "elapsed_us": elapsed * 1e6,
        "events_per_second": config.events as f64 / elapsed,
        "completed": ingress.health().completed,
        "capacity_retries": capacity_retries.load(Ordering::Relaxed),
        "effective_capacity_per_scope": config.capacity(),
        "peak_active_handlers": peak_active,
        "tokio_worker_threads": 2,
        "store": store_metrics,
        "memory_before": start_memory,
        "memory_after": end_memory,
        "latency_all": latencies(&samples, None),
        "latency_normal": latencies(&samples, Some(false)),
        "latency_query": latencies(&samples, Some(true)),
        "first_normal_start_rank": first_normal_start_rank,
        "first_query_start_rank": first_query_start_rank,
        "max_query_run_while_normal_pending": max_query_run_while_normal_pending,
        "transport_calls": calls,
        "transport_calls_per_event": calls as f64 / config.events as f64,
        "simulated_transport": true,
    }))
}
