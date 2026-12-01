use super::{
    Config, Error, Scenario,
    fixture::{self, Fixture, Peers, Source},
    metrics::{Counters, Distribution, MeasuredStore, memory},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{task::JoinSet, time::Instant};
use tokio_util::sync::CancellationToken;
use uigram::{
    engine::{DeliveryResolution, Engine, EngineConfig, EngineError},
    model::*,
    store::{DeliveryState, OperationId, Store},
    telegram::{
        GrammersTransport,
        grammers_client::{
            SenderPool,
            sender::{ConnectionParams, NoRetries},
            session::storages::MemorySession,
        },
        references,
    },
    text::Text,
    transport::TransportError,
};

pub(super) fn scope(index: usize) -> Scope {
    Scope::private(BotId(123), UserId(index as i64 + 1000))
}
pub(super) fn screen(config: &Config, index: usize) -> Screen {
    let mut message = Message::text("document", "");
    message.content = Content::Media {
        media: Arc::new(Media {
            kind: MediaKind::Document,
            source: MediaSource::Reference(fixture::reference(config, index)),
            mime_type: "application/octet-stream".into(),
            filename: Some("payload.bin".into()),
            duration_seconds: None,
            width: None,
            height: None,
            performer: None,
            title: None,
            spoiler: false,
            options: Default::default(),
            live_photo_video: None,
        }),
        caption: Text::plain(format!("document {index}")),
        caption_above: false,
    };
    message.options.silent = true;
    message.options.protect_content = true;
    Screen::new("native-workload", [message])
}

pub(super) fn adapter(
    config: &Config,
    fixture: Arc<dyn uigram::telegram::render_rpc::RenderRpc>,
    source: Arc<dyn references::Refresher>,
) -> Result<Arc<GrammersTransport>, Error> {
    let pool = SenderPool::with_configuration(
        Arc::new(MemorySession::default()),
        1,
        ConnectionParams {
            retry_policy: Box::new(NoRetries),
            ..Default::default()
        },
    );
    // No sender runner is started. Any RPC missing the explicit fixture fails locally.
    Ok(Arc::new(
        GrammersTransport::new(BotId(123), pool.handle, Arc::new(Peers))
            .with_render_rpc(fixture)
            .with_reference_source(source)
            .with_reference_cache(references::Cache::new(references::Config {
                concurrency: config.refresh_concurrency,
                ..Default::default()
            })?),
    ))
}
fn engine(
    config: &Config,
    store: Arc<dyn Store>,
    transport: Arc<GrammersTransport>,
) -> Result<Engine, Error> {
    Ok(Engine::new(store, transport).configured(EngineConfig {
        max_attempts: 1,
        request_timeout: Duration::from_secs(config.timeout_seconds),
        ..Default::default()
    })?)
}
struct Sample {
    index: usize,
    elapsed: Duration,
    recovery: Option<Duration>,
    operation: Option<OperationId>,
    remote: RemoteMessage,
}
struct Work {
    config: Config,
    store: Arc<MeasuredStore>,
    engine: Engine,
    fixture: Arc<Fixture>,
    source: Arc<Source>,
    active: AtomicUsize,
    peak: AtomicUsize,
}
struct Active<'a>(&'a AtomicUsize);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
impl Work {
    async fn operation(&self, index: usize) -> Result<Sample, Error> {
        let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
        let _active = Active(&self.active);
        self.peak.fetch_max(active, Ordering::Relaxed);
        let scope = scope(index);
        let cancel = CancellationToken::new();
        let started = Instant::now();
        let result = self
            .engine
            .render(&scope, screen(&self.config, index), None, &cancel)
            .await;
        let (state, recovery, operation) = if self.config.scenario.replay() {
            if !matches!(
                result,
                Err(EngineError::Transport(TransportError::Uncertain(_)))
            ) {
                return Err(
                    format!("native fixture did not leave an uncertain send: {result:?}").into(),
                );
            }
            let (_, saved) = self.engine.repository().load(&scope).await?;
            let pending = saved
                .pending
                .front()
                .ok_or("missing uncertain send")?
                .clone();
            if saved.pending.len() != 1
                || !saved.observed.is_empty()
                || pending.delivery != DeliveryState::Uncertain
                || pending.attempts != 1
            {
                return Err("native unknown result did not retain its first attempt".into());
            }
            // Both engine and reference cache are new; the journal supplies the original send ID.
            let fresh = engine(
                &self.config,
                self.store.clone(),
                adapter(&self.config, self.fixture.clone(), self.source.clone())?,
            )?;
            let recovery_started = Instant::now();
            let recovered = fresh.recover(&scope, &cancel).await;
            let state = if self.config.scenario == Scenario::ReplayDuplicate {
                if !matches!(
                    recovered,
                    Err(EngineError::Transport(TransportError::Uncertain(_)))
                ) {
                    return Err(
                        "RANDOM_ID_DUPLICATE was falsely treated as delivery confirmation".into(),
                    );
                }
                let (_, held) = fresh.repository().load(&scope).await?;
                let current = held
                    .pending
                    .front()
                    .ok_or("duplicate ID lost the operation")?;
                if current.id != pending.id
                    || current.planned != pending.planned
                    || current.attempts != 2
                    || current.delivery != DeliveryState::Uncertain
                    || !held.observed.is_empty()
                {
                    return Err(
                        "duplicate-ID uncertainty changed or confirmed the original send".into(),
                    );
                }
                let id = self
                    .fixture
                    .remote(pending.id.random_id())
                    .ok_or("missing independent delivery evidence")?;
                fresh
                    .resolve_send(
                        &scope,
                        pending.id,
                        DeliveryResolution::Delivered(RemoteMessage::Chat(MessageId(id))),
                        &cancel,
                    )
                    .await?;
                fresh.recover(&scope, &cancel).await?
            } else {
                recovered?
            };
            (state, Some(recovery_started.elapsed()), Some(pending.id))
        } else {
            (result?, None, None)
        };
        let elapsed = started.elapsed();
        if !state.pending.is_empty() || state.observed.len() != 1 {
            return Err("native operation did not converge".into());
        }
        let remote = state.observed[0].remote.clone();
        if let Some(operation) = operation
            && remote
                != RemoteMessage::Chat(MessageId(
                    self.fixture
                        .remote(operation.random_id())
                        .ok_or("missing deduplicated result")?,
                ))
        {
            return Err("native replay changed its remote identity".into());
        }
        Ok(Sample {
            index,
            elapsed,
            recovery,
            operation,
            remote,
        })
    }
}

pub async fn run(
    config: Config,
    inner: Arc<dyn Store>,
    startup: Duration,
) -> Result<serde_json::Value, Error> {
    let fixture = Fixture::new(config.clone());
    let source = Arc::new(Source {
        delay: Duration::from_micros(config.refresh_delay_us),
        ..Default::default()
    });
    let transport = adapter(&config, fixture.clone(), source.clone())?;
    if config.scenario == Scenario::Warm {
        engine(&config, inner.clone(), transport.clone())?
            .render(
                &Scope::private(BotId(123), UserId(999)),
                screen(&config, 0),
                None,
                &CancellationToken::new(),
            )
            .await?;
        if source.calls.load(Ordering::Relaxed) != 1 || fixture.counts().expired_rejections != 1 {
            return Err("warm setup did not renew exactly one reference".into());
        }
    }
    let before = fixture.counts();
    let source_before = source.calls.load(Ordering::Relaxed);
    source.peak.store(0, Ordering::Relaxed);
    let measured = Arc::new(MeasuredStore {
        inner,
        counts: Counters::default(),
        delay: Duration::ZERO,
        samples: None,
    });
    let work = Arc::new(Work {
        config: config.clone(),
        store: measured.clone(),
        engine: engine(&config, measured.clone(), transport.clone())?,
        fixture: fixture.clone(),
        source: source.clone(),
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
    });
    let before_memory = memory();
    let start = Instant::now();
    let mut tasks = JoinSet::new();
    let mut next = 0;
    let mut samples = Vec::with_capacity(config.events);
    let concurrency = if config.scenario.parallel() {
        config.concurrency
    } else {
        1
    };
    while next < config.events || !tasks.is_empty() {
        while next < config.events && tasks.len() < concurrency {
            let work = work.clone();
            let index = next;
            tasks.spawn(async move { work.operation(index).await });
            next += 1;
        }
        samples.push(tasks.join_next().await.ok_or("missing native worker")???);
    }
    let elapsed = start.elapsed();
    let store_counts = measured.counts.snapshot();
    let after_memory = memory();
    let counts = fixture.counts().since(before);
    let refreshes = source.calls.load(Ordering::Relaxed) - source_before;
    let n = config.events as u64;
    let expected_refreshes = match config.scenario {
        Scenario::Refresh | Scenario::Bounded => n,
        Scenario::Coalesced => 1,
        Scenario::RefreshReplay => 2 * n,
        _ => 0,
    };
    let expected_expired = if config.scenario == Scenario::Coalesced {
        counts.expired_rejections
    } else {
        expected_refreshes
    };
    let replays = if config.scenario.replay() { n } else { 0 };
    if samples.len() != config.events
        || counts.accepted != n
        || counts.lost_responses != replays
        || counts.deduplicated_replays != replays
        || counts.duplicate_errors
            != if config.scenario == Scenario::ReplayDuplicate {
                n
            } else {
                0
            }
        || counts.expired_rejections != expected_expired
        || refreshes as u64 != expected_refreshes
        || counts.calls != n + expected_expired + replays
        || (config.scenario == Scenario::Coalesced
            && !(1..=n.min(concurrency as u64)).contains(&expected_expired))
        || work.active.load(Ordering::Relaxed) != 0
        || work.peak.load(Ordering::Relaxed) > concurrency
        || source.active.load(Ordering::Relaxed) != 0
        || source.peak.load(Ordering::Relaxed) > config.refresh_concurrency
    {
        return Err(format!(
            "native workload count/admission mismatch: {counts:?}, refreshes={refreshes}"
        )
        .into());
    }
    // Validation uses uninstrumented storage and checks real-adapter no-op behavior.
    let validation = engine(&config, measured.inner.clone(), transport)?;
    for sample in &samples {
        let record = measured
            .inner
            .load(&scope(sample.index))
            .await?
            .ok_or("missing final native state")?;
        if !record.state.pending.is_empty()
            || record.state.observed.len() != 1
            || record.state.observed[0].remote != sample.remote
        {
            return Err("native final journal differs from confirmed result".into());
        }
        validation
            .render(
                &scope(sample.index),
                screen(&config, sample.index),
                None,
                &CancellationToken::new(),
            )
            .await?;
    }
    if fixture.counts().calls != before.calls + counts.calls
        || source.calls.load(Ordering::Relaxed) != source_before + refreshes
    {
        return Err("unchanged native rerender made an RPC or refreshed a reference".into());
    }
    Ok(serde_json::json!({
        "config":config,"completed":samples.len(),
        "arrival_model":if config.scenario.parallel() { "bounded-concurrent-closed-loop" } else { "sequential-closed-loop" },
        "store_startup_us":startup.as_secs_f64()*1e6,"elapsed_us":elapsed.as_secs_f64()*1e6,
        "operations_per_second":config.events as f64/elapsed.as_secs_f64(),
        "operation_latency":Distribution::new(samples.iter().map(|s|s.elapsed).collect()),
        "recovery_latency":Distribution::new(samples.iter().filter_map(|s|s.recovery).collect()),
        "recovered_operations":samples.iter().filter(|s|s.operation.is_some()).count(),
        "rpc":counts,"source_refreshes":refreshes,"peak_active_refreshes":source.peak.load(Ordering::Relaxed),
        "peak_active_operations":work.peak.load(Ordering::Relaxed),"transport_calls_per_operation":counts.calls as f64/config.events as f64,
        "unchanged_rerender_rpc_calls":0,"non_reference_wire_bytes_preserved":true,
        "store":store_counts,"memory_before":before_memory,"memory_after":after_memory,
        "simulated_transport":true,"native_adapter":true,"tl_layer":uigram::telegram::LAYER,"tokio_worker_threads":2,
        "recovery_process_boundary":false,
    }))
}
