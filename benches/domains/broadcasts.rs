use super::{
    Config, Error, Scenario, albums,
    fixture::{self, Fixture, Source},
    metrics::{Counters, Distribution, MeasuredStore, memory},
};
use async_trait::async_trait;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uigram::{
    album,
    broadcast::{self, Broadcaster, RecipientCommand, RecipientSource, Request, Status},
    engine::{Engine, EngineConfig},
    inbox::{Inbox, InboxConfig, Partition},
    lifecycle::handoff::{Metadata, Receipt},
    model::*,
    operation,
    runtime::{Context, Handler, HandlerError, Health, Pipeline, Runtime, RuntimeConfig},
    store::{
        HandoffDestinationRow, HandoffRow, InboxRow, OperationId, ReadyCursor, ReadyPage, Record,
        RecordControl, RecordUpdate, State, StateRow, Store, StoreError, WriteDeadline,
    },
    telegram::GrammersTransport,
};
use uuid::Uuid;

struct Audience {
    config: Config,
    calls: AtomicUsize,
    peak: AtomicUsize,
}
fn key(index: usize) -> String {
    format!("{index:06}")
}
#[async_trait]
impl RecipientSource for Audience {
    async fn page(
        &self,
        snapshot: &serde_json::Value,
        after: Option<&str>,
        limit: usize,
    ) -> Result<broadcast::Page, HandlerError> {
        let invalid =
            || HandlerError::Rejected("invalid benchmark audience cursor/snapshot".into());
        let (start, end) = <(usize, usize)>::deserialize(snapshot).map_err(|_| invalid())?;
        if limit == 0
            || limit > self.config.batch_size
            || !(0..self.config.campaigns).any(|i| self.config.range(i) == (start..end))
        {
            return Err(invalid());
        }
        let next = if let Some(cursor) = after {
            let index = cursor.parse::<usize>().map_err(|_| invalid())?;
            if index < start || index >= end || key(index) != cursor {
                return Err(invalid());
            }
            index + 1
        } else {
            start
        };
        let until = (next + limit).min(end);
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.peak.fetch_max(until - next, Ordering::Relaxed);
        Ok(broadcast::Page {
            recipients: (next..until)
                .map(|i| broadcast::Recipient {
                    key: key(i),
                    target: fixture::scope(i).target,
                })
                .collect(),
            done: until == end,
        })
    }
}

// Capture the first committed Complete progress record without serializing the
// campaign again. The normal measured wrapper still counts all engine/store IO.
struct ObservedStore {
    measured: Arc<MeasuredStore>,
    completed: Mutex<BTreeMap<usize, Instant>>,
}

impl ObservedStore {
    fn completed_campaign(state: &State) -> Option<usize> {
        let progress = state.broadcast.as_ref()?;
        if progress.status != Status::Complete {
            return None;
        }
        usize::try_from(progress.request.id.as_u128())
            .ok()
            .and_then(|id| id.checked_sub(1))
    }

    fn record_completion(&self, campaign: Option<usize>) {
        if let Some(campaign) = campaign {
            self.completed
                .lock()
                .expect("completion lock")
                .entry(campaign)
                .or_insert_with(Instant::now);
        }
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
        let campaign = Self::completed_campaign(&state);
        let committed = self
            .measured
            .compare_exchange_handoff_install(scope, expected, state, inbox, handoff, deadline)
            .await?;
        if committed {
            self.record_completion(campaign);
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
        let committed = self
            .measured
            .compare_exchange_state(scope, expected, next, inbox, deadline)
            .await?;
        if committed {
            self.record_completion(Self::completed_campaign(&next.state));
        }
        Ok(committed)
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
        self.measured
            .compare_exchange_inbox(scope, expected, inbox, deadline)
            .await
    }
    async fn scan(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<uigram::store::Page, StoreError> {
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
    async fn compare_exchange(
        &self,
        scope: &Scope,
        expected: Option<RecordControl>,
        next: &Record,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let committed = self
            .measured
            .compare_exchange(scope, expected, next, deadline)
            .await?;
        if committed {
            self.record_completion(Self::completed_campaign(&next.state));
        }
        Ok(committed)
    }
}
#[derive(Default)]
struct Trace {
    active: AtomicUsize,
    peak: AtomicUsize,
    events: Mutex<BTreeSet<(Scope, String)>>,
    durations: Mutex<Vec<Duration>>,
}
struct ObservedHandler {
    broadcast: Broadcaster,
    trace: Arc<Trace>,
}
#[async_trait]
impl Handler for ObservedHandler {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        if context.attempt != 1
            || !self.trace.events.lock().expect("event lock").insert((
                context.envelope.scope.clone(),
                context.envelope.id.0.clone(),
            ))
        {
            return Err(HandlerError::Rejected(
                "broadcast job unexpectedly retried".into(),
            ));
        }
        let _active = fixture::enter(&self.trace.active, &self.trace.peak);
        let start = Instant::now();
        let result = self.broadcast.handle(context).await;
        if let Err(error) = &result {
            eprintln!(
                "broadcast continuation {} failed: {error}",
                context.envelope.id.0
            );
        }
        self.trace
            .durations
            .lock()
            .expect("duration lock")
            .push(start.elapsed());
        result
    }
}
fn build(
    config: &Config,
    store: Arc<dyn Store>,
    transport: Arc<GrammersTransport>,
    audience: Arc<Audience>,
) -> Result<(Broadcaster, Arc<album::Journal>), Error> {
    let journal = albums::journal(config, store.clone())?;
    let engine = Engine::new(store, transport.clone()).configured(EngineConfig {
        max_attempts: 1,
        // Keep every continuation receipt for the final independent audit.
        transition_receipts: config.events + 2 * config.campaigns,
        request_timeout: Duration::from_secs(config.timeout_seconds),
        ..Default::default()
    })?;
    let mut broadcaster = Broadcaster::new(
        engine,
        broadcast::Config {
            batch_size: config.batch_size,
            ..Default::default()
        },
    )?
    .with_albums(journal.clone(), transport);
    broadcaster.register("benchmark-audience:v1".into(), audience)?;
    Ok((broadcaster, journal))
}
fn inbox(config: &Config, store: Arc<dyn Store>) -> Result<Inbox, Error> {
    Ok(Inbox::new(
        store,
        InboxConfig {
            capacity_per_scope: 4,
            receipt_capacity: config.events + 2 * config.campaigns,
            ..Default::default()
        },
    )?)
}
async fn drain(
    config: &Config,
    store: Arc<dyn Store>,
    broadcaster: Broadcaster,
    trace: Arc<Trace>,
) -> Result<Health, Error> {
    let runtime = Runtime::new(
        inbox(config, store)?,
        Pipeline::new(Arc::new(ObservedHandler {
            broadcast: broadcaster,
            trace,
        })),
        RuntimeConfig {
            workers: config.workers,
            ready_capacity: 64,
            poll_interval: Duration::from_millis(5),
            handler_timeout: Duration::from_secs(config.timeout_seconds),
            shutdown_grace: Duration::from_secs(config.timeout_seconds),
            ..Default::default()
        },
    )?;
    let ingress = runtime.ingress();
    let stop = CancellationToken::new();
    stop.cancel();
    let shutdown = runtime.run(stop).await?;
    let health = ingress.health();
    if !shutdown.ready_work_drained
        || shutdown.interrupted != 0
        || health.active != 0
        || health.held != 0
        || health.retried != 0
        || health.panicked != 0
        || health.storage_errors != 0
    {
        return Err(format!("broadcast runtime did not drain cleanly: {health:?}").into());
    }
    Ok(health)
}
struct Campaign {
    base: Scope,
    control: Scope,
    request: Request,
}
pub async fn run(
    config: Config,
    inner: Arc<dyn Store>,
    startup: Duration,
) -> Result<serde_json::Value, Error> {
    let measured = Arc::new(MeasuredStore {
        inner,
        counts: Counters::default(),
        delay: Duration::ZERO,
        samples: None,
    });
    let store = Arc::new(ObservedStore {
        measured: measured.clone(),
        completed: Mutex::new(BTreeMap::new()),
    });
    let fixture = Fixture::new(&config);
    let source = Source::new(&config);
    let transport = fixture::adapter(&config, fixture.clone(), source.clone())?;
    let audience = Arc::new(Audience {
        config: config.clone(),
        calls: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
    });
    let (broadcaster, _) = build(&config, store.clone(), transport, audience.clone())?;
    let trace = Arc::new(Trace::default());
    let cancel = CancellationToken::new();
    let before_memory = memory();
    let started = Instant::now();
    let mut campaigns = vec![];
    for index in 0..config.campaigns {
        let range = config.range(index);
        let base = Scope::private(BotId(123), UserId(900_000 + index as i64));
        let request = Request {
            id: Uuid::from_u128(index as u128 + 1),
            source: "benchmark-audience:v1".into(),
            snapshot: serde_json::json!([range.start, range.end]),
            delivery: if config.scenario.album() {
                broadcast::AlbumTemplate::from_command(fixture::command(&config, 0)).into()
            } else {
                fixture::screen().into()
            },
        };
        let control = broadcaster.start(&base, request.clone(), &cancel).await?;
        campaigns.push(Campaign {
            base,
            control,
            request,
        });
    }
    let mut health = vec![drain(&config, store.clone(), broadcaster.clone(), trace.clone()).await?];
    let mut resolved = 0;
    if config.scenario == Scenario::BroadcastAlbumResume {
        if fixture.counts().accepted_operations != config.campaigns as u64
            || !store.completed.lock().expect("completion lock").is_empty()
        {
            return Err("album campaigns did not stop at the first unresolved recipient".into());
        }
        let fresh = fixture::adapter(&config, fixture.clone(), source.clone())?;
        let (reopened, journal) = build(&config, store.clone(), fresh.clone(), audience.clone())?;
        for (index, campaign) in campaigns.iter().enumerate() {
            let progress = reopened.status(&campaign.control).await?;
            let active = progress
                .active
                .as_ref()
                .ok_or("blocked campaign lost its active recipient")?;
            let blocked = progress
                .blocked
                .as_ref()
                .ok_or("blocked campaign lost its operation identity")?;
            if progress.status != Status::AwaitingResolution
                || progress.delivered != 0
                || progress.cursor.is_some()
                || active.key != key(config.range(index).start)
            {
                return Err("campaign advanced past uncertain delivery".into());
            }
            if !matches!(
                reopened
                    .set_status(&campaign.control, Status::Running, &cancel)
                    .await,
                Err(broadcast::BroadcastError::Invalid(_))
            ) {
                return Err("campaign resumed before resolving its album".into());
            }
            let RecipientCommand::Album(command) = campaign
                .request
                .for_recipient(&campaign.control, active.target.clone())?
            else {
                return Err("expected blocked album command".into());
            };
            if command.id != blocked.command {
                return Err("campaign changed its frozen command".into());
            }
            if !matches!(journal.send(fresh.as_ref(),&command,&cancel).await,Err(operation::Error::Uncertain {attempt,partial:None}) if attempt==blocked.attempt)
            {
                return Err("recreated campaign journal replayed an uncertain album".into());
            }
            let saved = journal
                .inspect(&command, &cancel)
                .await?
                .ok_or("missing campaign album")?;
            if saved.attempts != 1 {
                return Err("uncertain campaign album gained another attempt".into());
            }
            let evidence = fixture.evidence(&command)?;
            fixture.validate_outcome(config.range(index).start, &command, &evidence)?;
            journal
                .resolve(
                    &command,
                    blocked.attempt,
                    operation::Resolution::Confirmed(Box::new(evidence)),
                    &cancel,
                )
                .await?;
            reopened
                .set_status(&campaign.control, Status::Running, &cancel)
                .await?;
            resolved += 1;
        }
        health.push(drain(&config, store.clone(), reopened, trace.clone()).await?);
    }
    let elapsed = started.elapsed();
    let store_counts = measured.counts.snapshot();
    let after_memory = memory();
    let counts = fixture.counts();
    let completions = store.completed.lock().expect("completion lock").clone();
    let events = trace.events.lock().expect("event lock").clone();
    let handled = events.len();
    let durations = trace.durations.lock().expect("duration lock").clone();
    let returned = durations.len();
    let audience_pages = audience.calls.load(Ordering::Relaxed);
    if completions.len() != config.campaigns
        || counts.calls != config.events as u64
        || counts.accepted_operations != config.events as u64
        || counts.accepted_messages
            != (config.events
                * if config.scenario.album() {
                    config.album_items
                } else {
                    1
                }) as u64
        || counts.expired_rejections != 0
        || counts.lost_responses != resolved as u64
        || source.calls.load(Ordering::Relaxed) != 0
        || trace.active.load(Ordering::Relaxed) != 0
        || trace.peak.load(Ordering::Relaxed) > config.workers
        || audience.peak.load(Ordering::Relaxed) > config.batch_size
        || health.iter().map(|h| h.completed).sum::<u64>() > handled as u64
        || returned > handled
        || handled > config.events + 2 * config.campaigns
        || store_counts.peak_committed_queue_per_scope > 4
    {
        return Err(format!(
            "broadcast completion/count/admission mismatch: {counts:?}; campaigns={}, resolved={resolved}, source={}, active={}, peak={}, page_peak={}, health={health:?}, handled={handled}, queue_peak={}",
            completions.len(), source.calls.load(Ordering::Relaxed), trace.active.load(Ordering::Relaxed),
            trace.peak.load(Ordering::Relaxed), audience.peak.load(Ordering::Relaxed), store_counts.peak_committed_queue_per_scope,
        ).into());
    }
    // Inspect final progress, every recipient journal and idempotent submission
    // with the underlying backend, outside measured store counters and timing.
    let fresh = fixture::adapter(&config, fixture.clone(), source.clone())?;
    let (validation, journal) = build(
        &config,
        measured.inner.clone(),
        fresh.clone(),
        audience.clone(),
    )?;
    let inspector = inbox(&config, measured.inner.clone())?;
    let mut committed = BTreeSet::new();
    for (campaign_index, campaign) in campaigns.iter().enumerate() {
        // A continuation can replace/cancel its own job in its final atomic
        // transition. Lease renewal may then cancel the returning handler before
        // Runtime counts it completed. Its persisted event receipt, not that
        // counter, proves the progress transition committed.
        let record = measured
            .inner
            .load(&campaign.control)
            .await?
            .ok_or("missing campaign control record")?;
        for event in record.state.applied_events {
            if !committed.insert((campaign.control.clone(), event.0)) {
                return Err("duplicate committed broadcast continuation".into());
            }
        }
        let range = config.range(campaign_index);
        let progress = validation.status(&campaign.control).await?;
        if progress.status != Status::Complete
            || progress.delivered != range.len() as u64
            || progress.forbidden != 0
            || progress.partial != 0
            || progress.skipped != 0
            || progress.active.is_some()
            || progress.blocked.is_some()
            || progress.cursor.as_deref() != Some(key(range.end - 1).as_str())
            || progress.request != campaign.request
            || !inspector.inspect(&campaign.control).await?.queue.is_empty()
        {
            return Err("final broadcast progress/queue is incomplete".into());
        }
        if validation
            .start(&campaign.base, campaign.request.clone(), &cancel)
            .await?
            != campaign.control
        {
            return Err("idempotent campaign submission changed control scope".into());
        }
        for index in range {
            match campaign
                .request
                .for_recipient(&campaign.control, fixture::scope(index).target)?
            {
                RecipientCommand::Album(command) => {
                    let saved = journal
                        .inspect(&command, &cancel)
                        .await?
                        .ok_or("missing broadcast album receipt")?;
                    if saved.attempts != 1
                        || !matches!(saved.status, operation::Status::Confirmed { .. })
                    {
                        return Err("broadcast album journal is not confirmed once".into());
                    }
                    let outcome = journal.send(fresh.as_ref(), &command, &cancel).await?;
                    fixture.validate_outcome(index, &command, &outcome)?;
                }
                RecipientCommand::Screen { scope, screen } => {
                    let record = measured
                        .inner
                        .load(&scope)
                        .await?
                        .ok_or("missing broadcast screen")?;
                    if !record.state.pending.is_empty()
                        || record.state.observed.len() != 1
                        || record.state.observed[0].remote
                            != RemoteMessage::Chat(MessageId(fixture.remote(index, 0)))
                    {
                        return Err("broadcast screen receipt changed".into());
                    }
                    Engine::new(measured.inner.clone(), fresh.clone())
                        .render(&scope, screen, None, &cancel)
                        .await?;
                }
                _ => return Err("unexpected broadcast delivery".into()),
            }
        }
    }
    if committed != events {
        return Err("broadcast continuations differ from durable transition receipts".into());
    }
    let validation_trace = Arc::new(Trace::default());
    let validation_health = drain(
        &config,
        measured.inner.clone(),
        validation,
        validation_trace.clone(),
    )
    .await?;
    if validation_health.completed != 0
        || !validation_trace
            .events
            .lock()
            .expect("event lock")
            .is_empty()
        || fixture.counts() != counts
        || source.calls.load(Ordering::Relaxed) != 0
        || audience.calls.load(Ordering::Relaxed) != audience_pages
    {
        return Err("confirmed broadcast replay performed new work".into());
    }
    Ok(serde_json::json!({
        "config":config,"completed":config.events,"messages":counts.accepted_messages,"completed_campaigns":completions.len(),
        "arrival_model":"bounded-runtime-paged-campaigns","elapsed_us":elapsed.as_secs_f64()*1e6,"operations_per_second":config.events as f64/elapsed.as_secs_f64(),
        "campaign_progress_latency":Distribution::new(completions.values().map(|t|t.duration_since(started)).collect()),"continuation_handler_return_latency":Distribution::new(durations),
        "rpc":counts,"source_refreshes":0,"handled_continuations":handled,"committed_continuations":committed.len(),"continuations_without_observed_return":handled-returned,"runtime_phases":health,"peak_active_handlers":trace.peak.load(Ordering::Relaxed),
        "audience_pages":audience_pages,"peak_audience_page_size":audience.peak.load(Ordering::Relaxed),"resolved_recipients":resolved,
        "unresolved_resume_rejections":resolved,"confirmed_replay_rpc_calls":0,"confirmed_replay_continuations":0,
        "receipt_correlations_verified":true,"reusable_media_origins_verified":config.scenario.album(),"non_reference_wire_bytes_preserved":true,
        "store":store_counts,"store_startup_us":startup.as_secs_f64()*1e6,"memory_before":before_memory,"memory_after":after_memory,
        "simulated_transport":true,"native_adapter":true,"recovery_process_boundary":false,"tl_layer":uigram::telegram::LAYER,"tokio_worker_threads":2,
    }))
}
