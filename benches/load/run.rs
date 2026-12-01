use super::{
    Config, Error,
    metrics::{Counters, MeasuredStore, memory},
    observe::{ObservedStore, Telemetry},
    rpc,
};
use async_trait::async_trait;
use std::{sync::Arc, time::Duration};
use tokio::{
    task::JoinSet,
    time::{Instant, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;
use uigram::{
    engine::{Engine, EngineConfig, Transition},
    event::{Envelope, Event, EventId},
    inbox::{Admission, Inbox, InboxConfig, ReceiptOutcome},
    model::UserId,
    runtime::{Context, Handler, HandlerError, Pipeline, Runtime, RuntimeConfig},
    store::{Store, StoreError},
};

fn envelope(config: &Config, index: u64) -> Envelope {
    let (slot, _) = config.coordinates(index);
    Envelope {
        id: EventId(index.to_string()),
        scope: rpc::scope(slot),
        actor: Some(UserId(1000 + slot as i64)),
        actor_language_code: None,
        received_at_ms: 1,
        message_metadata: None,
        raw: None,
        event: if config.query(index) {
            Event::InlineQuery {
                query_id: (index as i64 + 1).into(),
                query: "load".into(),
                offset: String::new(),
                chat_type: None,
                location: None,
            }
        } else {
            Event::Internal {
                name: "load".into(),
                payload: serde_json::Value::Null.into(),
            }
        },
    }
}
fn inbox(config: &Config, store: Arc<dyn Store>) -> Result<Inbox, Error> {
    Ok(Inbox::new(
        store,
        InboxConfig {
            capacity_per_scope: config.capacity_per_scope,
            receipt_capacity: config.receipt_capacity,
            receipt_retention: Duration::from_secs(config.timeout_seconds + 1),
            ..Default::default()
        },
    )?)
}
fn engine(
    config: &Config,
    store: Arc<dyn Store>,
    transport: Arc<uigram::telegram::GrammersTransport>,
) -> Result<Engine, Error> {
    Ok(Engine::new(store, transport).configured(EngineConfig {
        transition_receipts: config.receipt_capacity,
        max_attempts: 1,
        ..Default::default()
    })?)
}
struct Work {
    config: Config,
    telemetry: Arc<Telemetry>,
    engine: Engine,
}
#[async_trait]
impl Handler for Work {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        let invalid = |error: StoreError| HandlerError::Rejected(error.to_string());
        let index: u64 = context
            .envelope
            .id
            .0
            .parse()
            .map_err(|_| HandlerError::Rejected("invalid load event ID".into()))?;
        self.telemetry
            .started(index, context.attempt)
            .map_err(invalid)?;
        if self.config.handler_delay_us != 0 {
            tokio::time::sleep(Duration::from_micros(self.config.handler_delay_us)).await;
        }
        if self.config.render() {
            let (_, ordinal) = self.config.coordinates(index);
            self.engine
                .transition(
                    &context.envelope.scope,
                    context.bind(Transition::managed(rpc::screen(ordinal.div_ceil(2)))),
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
        self.telemetry.finished(index).map_err(invalid)
    }
}

pub async fn run(
    config: Config,
    inner: Arc<dyn Store>,
    startup: Duration,
) -> Result<serde_json::Value, Error> {
    let fixture = rpc::Fixture::new(&config);
    let transport = fixture.adapter();
    let cancel = CancellationToken::new();
    if config.render() {
        let seed = engine(&config, inner.clone(), transport.clone())?;
        for slot in 0..config.scopes {
            seed.render(&rpc::scope(slot), rpc::screen(0), None, &cancel)
                .await?;
        }
    }
    fixture.start(&config)?;
    let telemetry = Telemetry::new(&config)?;
    let measured = Arc::new(MeasuredStore {
        inner,
        counts: Counters::default(),
        delay: Duration::ZERO,
        samples: None,
    });
    let observed = Arc::new(ObservedStore {
        measured: measured.clone(),
        telemetry: telemetry.clone(),
        capacity: config.capacity_per_scope,
        receipts: config.receipt_capacity,
    });
    let work = Arc::new(Work {
        config: config.clone(),
        telemetry: telemetry.clone(),
        engine: engine(&config, observed.clone(), transport.clone())?,
    });
    let runtime = Runtime::new(
        inbox(&config, observed)?,
        Pipeline::new(work),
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
    let before_memory = memory();
    let mut observations = Vec::with_capacity(
        (config.timeout_seconds * 1000 / config.sample_interval_ms + 2) as usize,
    );
    let started = Instant::now();
    telemetry.start(started);
    observations.push(telemetry.snapshot()?);
    let mut runtime_task = JoinSet::new();
    runtime_task.spawn(runtime.run(stop.clone()));
    let mut producers = JoinSet::new();
    let events = config.events();
    for slot in 0..config.scopes {
        let config = config.clone();
        let telemetry = telemetry.clone();
        let ingress = ingress.clone();
        producers.spawn(async move {
            let mut ordinal = 0;
            loop {
                let index = config.index(slot, ordinal);
                if index >= events {
                    break;
                }
                let scheduled = telemetry.scheduled(index, started);
                if Instant::now() < scheduled {
                    tokio::time::sleep_until(scheduled).await;
                }
                telemetry.submit(index, scheduled)?;
                let event = envelope(&config, index);
                loop {
                    match ingress.submit(event.clone()).await {
                        Ok(Admission::Accepted) => break,
                        Ok(Admission::Duplicate) => {
                            return Err(Error::from("duplicate load admission"));
                        }
                        Err(StoreError::Capacity) => {
                            telemetry.retry();
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                        Err(error) => return Err(Error::from(error)),
                    }
                }
                telemetry.admitted(index)?;
                ordinal += 1;
            }
            Ok::<_, Error>(())
        });
    }
    let sample_interval = Duration::from_millis(config.sample_interval_ms);
    let mut ticker = tokio::time::interval_at(started + sample_interval, sample_interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let planned_end = started + Duration::from_secs(config.seconds());
    loop {
        let health = ingress.health();
        if health.held != 0
            || health.retried != 0
            || health.panicked != 0
            || health.storage_errors != 0
            || health.duplicates != 0
        {
            return Err(format!("sustained runtime failed: {health:?}").into());
        }
        let done = health.completed == events && health.active == 0 && producers.is_empty();
        if done && Instant::now() >= planned_end {
            break;
        }
        tokio::select! {
            result = runtime_task.join_next(), if !runtime_task.is_empty() => return Err(format!("sustained runtime exited early: {result:?}").into()),
            result = producers.join_next(), if !producers.is_empty() => { result.ok_or("load producer disappeared")???; },
            _ = ticker.tick() => {
                if observations.len() >= (config.timeout_seconds*1000/config.sample_interval_ms+1) as usize { return Err("load observation budget exceeded".into()); }
                observations.push(telemetry.snapshot()?);
            },
            _ = tokio::time::sleep_until(planned_end), if done => {},
            _ = tokio::time::sleep(Duration::from_millis(2)), if !done => {},
        }
    }
    observations.push(telemetry.snapshot()?);
    let store_metrics = measured.counts.snapshot();
    let after_memory = memory();
    let (trace, last_completion) = telemetry.report()?;
    let elapsed = last_completion.max(planned_end).duration_since(started);
    let health = ingress.health();
    if health.admitted != events
        || health.completed != events
        || health.active != 0
        || health.admission_rejected
            != trace["counts"]["capacity_retries"]
                .as_u64()
                .ok_or("missing capacity retry count")?
        || store_metrics.peak_committed_queue_per_scope > config.capacity_per_scope as u64
    {
        return Err("sustained health/admission counts do not match".into());
    }
    fixture.validate(&config)?;
    let rpc = fixture.counts();
    stop.cancel();
    let shutdown = runtime_task
        .join_next()
        .await
        .ok_or("missing sustained runtime shutdown")???;
    if !shutdown.ready_work_drained || shutdown.interrupted != 0 {
        return Err("sustained runtime did not drain".into());
    }
    let health = ingress.health();

    // Check bounded retained tails and final remote state with uninstrumented IO.
    let inspector = inbox(&config, measured.inner.clone())?;
    let validation = engine(&config, measured.inner.clone(), transport)?;
    let mut checked_receipts = 0;
    for slot in 0..config.scopes {
        let scope = rpc::scope(slot);
        let record = measured
            .inner
            .load(&scope)
            .await?
            .ok_or("missing sustained scope")?;
        let count = config.per_scope(slot);
        let retained = count.min(config.receipt_capacity as u64);
        if !record.inbox.queue.is_empty()
            || record.inbox.lease.is_some()
            || record.lease.is_some()
            || record.inbox.receipts.len() as u64 != retained
            || !record.state.pending.is_empty()
        {
            return Err(
                "load scope did not finish with bounded receipts and released leases".into(),
            );
        }
        for (offset, receipt) in record.inbox.receipts.iter().enumerate() {
            if receipt.id.0
                != config
                    .index(slot, count - retained + offset as u64)
                    .to_string()
                || receipt.outcome != ReceiptOutcome::Completed
            {
                return Err("load durable receipt tail lost its exact FIFO order".into());
            }
            checked_receipts += 1;
        }
        if config.render() {
            let desired = rpc::screen(count / 2);
            if record.state.applied_events.len() as u64 != retained
                || record
                    .state
                    .applied_events
                    .iter()
                    .enumerate()
                    .any(|(offset, id)| {
                        id.0 != config
                            .index(slot, count - retained + offset as u64)
                            .to_string()
                    })
                || record.state.observed.len() != 1
                || record.state.observed[0].remote != rpc::remote(slot)
                || record.state.desired.as_ref() != Some(&desired)
                || record.state.observed[0].message != desired.messages[0]
            {
                return Err("load render retained the wrong state/event tail".into());
            }
            validation.render(&scope, desired, None, &cancel).await?;
        } else if !record.state.applied_events.is_empty() || !record.state.observed.is_empty() {
            return Err("queue-only load changed render state".into());
        }
        if inspector
            .ingest(envelope(&config, config.index(slot, count - 1)))
            .await?
            != Admission::Duplicate
        {
            return Err("load retained receipt did not suppress duplicate admission".into());
        }
    }
    if fixture.counts() != rpc {
        return Err("sustained unchanged validation issued an RPC".into());
    }
    Ok(serde_json::json!({
        "config":config,"completed":events,"elapsed_us":elapsed.as_secs_f64()*1e6,
        "arrival_model":"fixed-schedule-bounded-per-scope-producers","scheduled_duration_seconds":config.seconds(),
        "drain_after_scheduled_end_us":last_completion.saturating_duration_since(planned_end).as_secs_f64()*1e6,
        "events_per_second":events as f64/elapsed.as_secs_f64(),"telemetry":trace,"observations":observations,
        "health":health,"store":store_metrics,"store_startup_us":startup.as_secs_f64()*1e6,
        "memory_before":before_memory,"memory_after":after_memory,"rpc":rpc,"checked_retained_receipts":checked_receipts,
        "duplicate_rejections":config.scopes,"unchanged_validation_rpc_calls":0,"exact_scope_fifo_verified":true,
        "bounded_retention_verified":true,"simulated_transport":true,"native_adapter":true,
        "tl_layer":uigram::telegram::LAYER,"tokio_worker_threads":2,
    }))
}
