use super::{
    Config, Error, Scenario,
    fixture::{self, Fixture, Source},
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
use uigram::{album, operation, store::Store, telegram::GrammersTransport};

pub fn journal(config: &Config, store: Arc<dyn Store>) -> Result<Arc<album::Journal>, Error> {
    Ok(Arc::new(album::Journal::new(
        store,
        operation::Config {
            request_timeout: Duration::from_secs(config.timeout_seconds),
            ..Default::default()
        },
    )?))
}
struct Work {
    config: Config,
    store: Arc<MeasuredStore>,
    fixture: Arc<Fixture>,
    transport: Arc<GrammersTransport>,
    journal: Arc<album::Journal>,
    active: AtomicUsize,
    peak: AtomicUsize,
}
struct Sample {
    index: usize,
    command: album::Command,
    elapsed: Duration,
    recovery: Option<Duration>,
}
impl Work {
    async fn execute(&self, index: usize) -> Result<Sample, Error> {
        let _active = fixture::enter(&self.active, &self.peak);
        let started = Instant::now();
        let cancel = CancellationToken::new();
        let command = fixture::command(&self.config, index);
        let result = self
            .journal
            .send(self.transport.as_ref(), &command, &cancel)
            .await;
        let mut recovery = None;
        let outcome = if self.config.scenario == Scenario::AlbumUncertain {
            let attempt = match result {
                Err(operation::Error::Uncertain {
                    attempt,
                    partial: None,
                }) => attempt,
                other => {
                    return Err(format!(
                        "album did not retain its uncertain acceptance: {other:?}"
                    )
                    .into());
                }
            };
            let started = Instant::now();
            let reopened = journal(&self.config, self.store.clone())?;
            if !matches!(reopened.send(self.transport.as_ref(),&command,&cancel).await,Err(operation::Error::Uncertain { attempt:actual,partial:None }) if actual==attempt)
            {
                return Err("uncertain album was replayed after journal recreation".into());
            }
            let saved = reopened
                .inspect(&command, &cancel)
                .await?
                .ok_or("uncertain album journal disappeared")?;
            if saved.attempt != attempt
                || saved.attempts != 1
                || saved.command != command
                || !matches!(saved.status, operation::Status::Uncertain { partial: None })
            {
                return Err("uncertain album identity/status changed".into());
            }
            let evidence = self.fixture.evidence(&command)?;
            self.fixture.validate_outcome(index, &command, &evidence)?;
            reopened
                .resolve(
                    &command,
                    attempt,
                    operation::Resolution::Confirmed(Box::new(evidence)),
                    &cancel,
                )
                .await?;
            let outcome = reopened
                .send(self.transport.as_ref(), &command, &cancel)
                .await?;
            recovery = Some(started.elapsed());
            outcome
        } else {
            result?
        };
        let elapsed = started.elapsed();
        self.fixture.validate_outcome(index, &command, &outcome)?;
        Ok(Sample {
            index,
            command,
            elapsed,
            recovery,
        })
    }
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
    let fixture = Fixture::new(&config);
    let source = Source::new(&config);
    let transport = fixture::adapter(&config, fixture.clone(), source.clone())?;
    let work = Arc::new(Work {
        config: config.clone(),
        store: measured.clone(),
        fixture: fixture.clone(),
        transport,
        journal: journal(&config, measured.clone())?,
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
    });
    let before_memory = memory();
    let started = Instant::now();
    let mut tasks = JoinSet::new();
    let mut next = 0;
    let mut samples = vec![];
    while next < config.events || !tasks.is_empty() {
        while next < config.events && tasks.len() < config.concurrency {
            let work = work.clone();
            let index = next;
            next += 1;
            tasks.spawn(async move { work.execute(index).await });
        }
        samples.push(
            tasks
                .join_next()
                .await
                .ok_or("album task disappeared")???,
        );
    }
    let elapsed = started.elapsed();
    let store_counts = measured.counts.snapshot();
    let after_memory = memory();
    let counts = fixture.counts();
    let refreshes = source.calls.load(Ordering::Relaxed);
    let expected_rejections = if config.scenario == Scenario::AlbumRefresh {
        config.events
    } else {
        0
    };
    if counts.calls != (config.events + expected_rejections) as u64
        || counts.accepted_operations != config.events as u64
        || counts.accepted_messages != (config.events * config.album_items) as u64
        || counts.expired_rejections != expected_rejections as u64
        || counts.lost_responses
            != if config.scenario == Scenario::AlbumUncertain {
                config.events as u64
            } else {
                0
            }
        || refreshes != expected_rejections * config.album_items
        || source.active.load(Ordering::Relaxed) != 0
        || source.peak.load(Ordering::Relaxed) > config.refresh_concurrency
        || work.active.load(Ordering::Relaxed) != 0
        || work.peak.load(Ordering::Relaxed) > config.concurrency
    {
        return Err("album workload count/concurrency mismatch".into());
    }
    let validation = journal(&config, measured.inner.clone())?;
    let fresh = fixture::adapter(&config, fixture.clone(), source.clone())?;
    for sample in &samples {
        let saved = validation
            .inspect(&sample.command, &CancellationToken::new())
            .await?
            .ok_or("missing confirmed album")?;
        if saved.attempts != 1 || !matches!(saved.status, operation::Status::Confirmed { .. }) {
            return Err("album did not retain one confirmed journal attempt".into());
        }
        let outcome = validation
            .send(fresh.as_ref(), &sample.command, &CancellationToken::new())
            .await?;
        fixture.validate_outcome(sample.index, &sample.command, &outcome)?;
    }
    if fixture.counts() != counts || source.calls.load(Ordering::Relaxed) != refreshes {
        return Err("confirmed album replay made a transport call".into());
    }
    Ok(serde_json::json!({
        "config":config,"completed":samples.len(),"messages":samples.len()*config.album_items,
        "arrival_model":"bounded-concurrent-closed-loop","elapsed_us":elapsed.as_secs_f64()*1e6,"operations_per_second":samples.len() as f64/elapsed.as_secs_f64(),
        "operation_latency":Distribution::new(samples.iter().map(|s|s.elapsed).collect()),"evidence_resolution_latency":Distribution::new(samples.iter().filter_map(|s|s.recovery).collect()),
        "rpc":counts,"source_refreshes":refreshes,"peak_active_operations":work.peak.load(Ordering::Relaxed),"peak_active_refreshes":source.peak.load(Ordering::Relaxed),
        "recreated_journals":samples.iter().filter(|s|s.recovery.is_some()).count(),"confirmed_replay_rpc_calls":0,"confirmed_replay_source_refreshes":0,
        "receipt_correlations_verified":true,"reusable_media_origins_verified":true,"non_reference_wire_bytes_preserved":true,
        "store":store_counts,"store_startup_us":startup.as_secs_f64()*1e6,"memory_before":before_memory,"memory_after":after_memory,
        "simulated_transport":true,"native_adapter":true,"recovery_process_boundary":false,"tl_layer":uigram::telegram::LAYER,"tokio_worker_threads":2,
    }))
}
