use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc, time::Duration};

use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::{io::AsyncWriteExt, sync::broadcast, task::JoinSet, time::Instant};
use tokio_util::sync::CancellationToken;
use uigram::{
    asset::Reference,
    assets::{AssetTransport, Assets, Limits, object_store},
    bot_api::Client,
    engine::{DeliveryResolution, Engine, EngineError},
    model::{
        BotId, Content, Media, MediaKind, MediaSource, Message, MessageId, RemoteMessage, Scope,
        Screen, UserId,
    },
    store::{DeliveryState, Store},
    text::Text,
    transfer::upload::{UploadEvent, UploadPhase, UploadProgress},
    transport::TransportError,
    upload_cache::{Stats, UploadCache},
};

use super::{
    Config, Error, Scenario,
    http::{Mode, Server},
    metrics::{Counters, Distribution, MeasuredStore, memory},
};

#[derive(Default, Serialize)]
struct CacheCounts {
    hits: u64,
    misses: u64,
    read_failures: u64,
    write_failures: u64,
    persistence_dropped: u64,
    coalescing_skipped: u64,
}
impl CacheCounts {
    fn add(&mut self, after: Stats, before: Stats) {
        self.hits += after.hits - before.hits;
        self.misses += after.misses - before.misses;
        self.read_failures += after.read_failures - before.read_failures;
        self.write_failures += after.write_failures - before.write_failures;
        self.persistence_dropped += after.persistence_dropped - before.persistence_dropped;
        self.coalescing_skipped += after.coalescing_skipped - before.coalescing_skipped;
    }
}

#[derive(Default, Serialize)]
struct ProgressCounts {
    transfers: u64,
    source_read_bytes: u64,
    succeeded: u64,
    stopped: u64,
    peak_active_transfers: usize,
}

async fn progress(
    mut receiver: broadcast::Receiver<UploadEvent>,
    stop: CancellationToken,
) -> Result<ProgressCounts, Error> {
    let mut counts = ProgressCounts::default();
    let mut active = BTreeMap::new();
    loop {
        let event = if stop.is_cancelled() {
            match receiver.try_recv() {
                Ok(event) => event,
                Err(
                    broadcast::error::TryRecvError::Empty | broadcast::error::TryRecvError::Closed,
                ) => break,
                Err(error) => return Err(error.into()),
            }
        } else {
            tokio::select! {
                event = receiver.recv() => event?,
                _ = stop.cancelled() => continue,
            }
        };
        if event.context.operation.is_none() || event.context.bot != BotId(123) {
            return Err("upload observation lost its engine operation/bot identity".into());
        }
        let previous = active.insert(event.id, event.read_bytes);
        if previous.is_none() {
            counts.transfers += 1;
        }
        counts.source_read_bytes += event
            .read_bytes
            .checked_sub(previous.unwrap_or(0))
            .ok_or("upload progress moved backwards")?;
        counts.peak_active_transfers = counts.peak_active_transfers.max(active.len());
        match event.phase {
            UploadPhase::RequestSucceeded => {
                counts.succeeded += 1;
                active.remove(&event.id);
            }
            UploadPhase::Stopped => {
                counts.stopped += 1;
                active.remove(&event.id);
            }
            _ => {}
        }
    }
    if !active.is_empty() {
        return Err("unterminated upload observations".into());
    }
    Ok(counts)
}

pub(super) fn scope(index: usize) -> Scope {
    Scope::private(BotId(123), UserId(index as i64 + 1000))
}

pub(super) fn screen(reference: Reference) -> Screen {
    let mut message = Message::text("document", "");
    message.content = Content::Media {
        media: Arc::new(Media {
            kind: MediaKind::Document,
            source: MediaSource::Stored(reference),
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
        caption: Text::default(),
        caption_above: false,
    };
    Screen::new("upload-workload", [message])
}

pub(super) fn make_engine(
    store: Arc<dyn Store>,
    client: Client,
    assets: Arc<Assets>,
    cache: Arc<UploadCache>,
) -> Engine {
    Engine::new(
        store,
        Arc::new(AssetTransport::new(Arc::new(client), assets).with_upload_cache(cache)),
    )
}

pub(super) fn cache(config: &Config) -> Result<Arc<UploadCache>, Error> {
    let cache = UploadCache::default();
    Ok(Arc::new(
        if matches!(config.scenario, Scenario::Reopen | Scenario::CrashReuse) {
            cache.with_store(
                "metadata",
                Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
                    config.workspace_path.join("cache"),
                )?),
            )?
        } else {
            cache
        },
    ))
}

pub(super) async fn fixture(
    config: &Config,
    assets: &Assets,
    prepare: bool,
) -> Result<(Reference, [u8; 32]), Error> {
    let bytes = [0x5a; 32 * 1024];
    let mut hash = Sha256::new();
    let mut left = config.payload_bytes;
    let make_file = if config.scenario.crash() {
        prepare && config.crash_index == 0
    } else {
        prepare || config.scenario != Scenario::Reopen
    };
    let source = config.workspace_path.join("payload.bin");
    let mut output = if make_file {
        Some(tokio::fs::File::create(&source).await?)
    } else {
        None
    };
    while left > 0 {
        let length = left.min(bytes.len() as u64) as usize;
        hash.update(&bytes[..length]);
        if let Some(output) = &mut output {
            output.write_all(&bytes[..length]).await?;
        }
        left -= length as u64;
    }
    if let Some(output) = &mut output {
        output.flush().await?;
    }
    drop(output);
    let expected = hash.finalize().into();
    let reference: Reference = if make_file {
        assets.import_file(&source).await?
    } else {
        serde_json::from_slice(
            &tokio::fs::read(config.workspace_path.join("reference.json")).await?,
        )?
    };
    reference.validate()?;
    if reference.sha256 != expected
        || reference.size != config.payload_bytes
        || reference.namespace != "files"
    {
        return Err("prepared asset identity differs from workload".into());
    }
    Ok((reference, expected))
}

struct Operation {
    elapsed: Duration,
    hold: Option<Duration>,
    resolution: Option<Duration>,
}

async fn operation(
    index: usize,
    engine: Engine,
    recovery: Option<Engine>,
    screen: Screen,
    uncertain: bool,
    server: &Server,
) -> Result<Operation, Error> {
    let scope = scope(index);
    let cancel = CancellationToken::new();
    let start = Instant::now();
    let result = engine.render(&scope, screen, None, &cancel).await;
    let (hold, resolution, state) = if uncertain {
        if !matches!(
            result,
            Err(EngineError::Transport(TransportError::Uncertain(_)))
                | Err(EngineError::Ambiguous(_))
        ) {
            return Err(format!("expected ambiguous delivery, received {result:?}").into());
        }
        drop(engine);
        let recovered = recovery.ok_or("missing independently constructed recovery engine")?;
        let (_, state) = recovered.repository().load(&scope).await?;
        let pending = state
            .pending
            .front()
            .ok_or("lost response missing durable operation")?;
        if pending.delivery != DeliveryState::Uncertain {
            return Err("unknown result was not durably held".into());
        }
        let id = pending.id;
        let before = server.counts()?.requests;
        // A fresh engine object must consult the retained journal, not resend.
        let hold_start = Instant::now();
        if !matches!(recovered.recover(&scope, &cancel).await, Err(EngineError::Ambiguous(found)) if found == id)
        {
            return Err("recovery did not preserve uncertain identity".into());
        }
        let hold = hold_start.elapsed();
        if server.counts()?.requests != before {
            return Err("uncertain recovery replayed a request".into());
        }
        // Evidence is the fixture's accepted-delivery record, independent of the lost reply.
        let remote = RemoteMessage::Chat(MessageId(
            server
                .delivered(index as i64 + 1000)
                .ok_or("fixture has no delivery evidence")?,
        ));
        let resolution_start = Instant::now();
        recovered
            .resolve_send(
                &scope,
                id,
                DeliveryResolution::Delivered(remote.clone()),
                &cancel,
            )
            .await?;
        let state = recovered.recover(&scope, &cancel).await?;
        let resolution = resolution_start.elapsed();
        if server.counts()?.requests != before
            || state
                .observed
                .first()
                .is_none_or(|message| message.remote != remote)
        {
            return Err("evidence resolution produced another send or wrong identity".into());
        }
        (Some(hold), Some(resolution), state)
    } else {
        (None, None, result?)
    };
    if !state.pending.is_empty() || state.observed.len() != 1 {
        return Err("operation did not converge".into());
    }
    Ok(Operation {
        elapsed: start.elapsed(),
        hold,
        resolution,
    })
}

pub(super) async fn assets(config: &Config) -> Result<Arc<Assets>, Error> {
    for directory in ["objects", "cache", "spool"] {
        tokio::fs::create_dir_all(config.workspace_path.join(directory)).await?;
    }
    Ok(Arc::new(
        Assets::new(
            "files",
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
                config.workspace_path.join("objects"),
            )?),
        )?
        .with_limits(Limits {
            spool_directory: Some(config.workspace_path.join("spool")),
            concurrency: config.asset_concurrency,
            ..Default::default()
        })?,
    ))
}

pub async fn run(
    config: Config,
    inner: Arc<dyn Store>,
    prepare: bool,
) -> Result<serde_json::Value, Error> {
    let preparation = Instant::now();
    let assets = assets(&config).await?;
    let (reference, sha256) = fixture(&config, &assets, prepare).await?;
    let preparation_us = preparation.elapsed().as_secs_f64() * 1e6;
    let screen = screen(reference.clone());
    let mut server = Server::start(config.payload_bytes, sha256).await?;
    let uploads = cache(&config)?;
    if prepare || config.scenario.seed() {
        let seed = make_engine(
            inner.clone(),
            server.client.clone(),
            assets.clone(),
            uploads.clone(),
        );
        seed.render(
            &Scope::private(BotId(123), UserId(1)),
            screen.clone(),
            None,
            &CancellationToken::new(),
        )
        .await?;
        if prepare {
            let flush = uploads.flush(&CancellationToken::new()).await;
            if flush.written != 1 || flush.failed != 0 || flush.pending != 0 {
                return Err("cache preparation failed to persist receipt".into());
            }
            tokio::fs::write(
                config.workspace_path.join("reference.json"),
                serde_json::to_vec(&reference)?,
            )
            .await?;
            let requests = server.counts()?;
            if requests.multipart_requests != 1
                || requests.verified_file_bytes != config.payload_bytes
            {
                return Err("cache preparation did not upload exactly once".into());
            }
            server.shutdown().await?;
            return Ok(
                serde_json::json!({"prepared": 1, "fixture": requests, "asset_preparation_us": preparation_us}),
            );
        }
    }
    if config.scenario == Scenario::Renewal {
        server.mode(Mode::RejectReuse);
    }
    if config.scenario.uncertain() {
        server.mode(Mode::LoseResponse);
    }
    server.response_delay(Duration::from_millis(config.response_delay_ms));
    let before = server.counts()?;
    let before_cache = uploads.stats();
    let progress_monitor = UploadProgress::new(
        256,
        NonZeroU64::new(config.payload_bytes).expect("positive size"),
    )?;
    let client = server.client.with_upload_progress(progress_monitor.clone());
    let progress_stop = CancellationToken::new();
    let _progress_guard = progress_stop.drop_guard_ref();
    let mut monitor_task = JoinSet::new();
    monitor_task.spawn(progress(
        progress_monitor.subscribe(),
        progress_stop.clone(),
    ));
    let measured = Arc::new(MeasuredStore {
        inner,
        counts: Counters::default(),
        delay: Duration::ZERO,
        samples: None,
    });
    let shared_engine = make_engine(
        measured.clone(),
        client.clone(),
        assets.clone(),
        uploads.clone(),
    );
    let before_memory = memory();
    let start = Instant::now();
    let mut results = Vec::with_capacity(config.events);
    let mut cache_counts = CacheCounts::default();
    if matches!(
        config.scenario,
        Scenario::Coalesced | Scenario::ReuseParallel
    ) {
        // Bound admission and task ownership. Cold contenders share one upload;
        // the preseeded parallel workload must use cached references throughout.
        let mut tasks = JoinSet::new();
        let mut next = 0;
        while next < config.events || !tasks.is_empty() {
            while next < config.events && tasks.len() < config.concurrency {
                let engine = shared_engine.clone();
                let screen = screen.clone();
                let index = next;
                tasks.spawn(async move {
                    let start = Instant::now();
                    let state = engine
                        .render(&scope(index), screen, None, &CancellationToken::new())
                        .await?;
                    if !state.pending.is_empty() || state.observed.len() != 1 {
                        return Err(Error::from("coalesced operation did not converge"));
                    }
                    Ok(Operation {
                        elapsed: start.elapsed(),
                        hold: None,
                        resolution: None,
                    })
                });
                next += 1;
            }
            results.push(tasks.join_next().await.ok_or("missing upload task")???);
        }
    } else {
        for index in 0..config.events {
            let cold = if config.scenario.cold() {
                Some(cache(&config)?)
            } else {
                None
            };
            let engine = if let Some(cache) = &cold {
                make_engine(
                    measured.clone(),
                    client.clone(),
                    assets.clone(),
                    cache.clone(),
                )
            } else {
                shared_engine.clone()
            };
            let recovery = config.scenario.uncertain().then(|| {
                make_engine(
                    measured.clone(),
                    client.clone(),
                    assets.clone(),
                    cold.clone().unwrap_or_else(|| uploads.clone()),
                )
            });
            results.push(
                operation(
                    index,
                    engine,
                    recovery,
                    screen.clone(),
                    config.scenario.uncertain(),
                    &server,
                )
                .await?,
            );
            if let Some(cache) = cold {
                cache_counts.add(cache.stats(), Stats::default());
            }
        }
    }
    let elapsed = start.elapsed();
    let end_memory = memory();
    let store_counts = measured.counts.snapshot();
    progress_stop.cancel();
    let progress = monitor_task
        .join_next()
        .await
        .ok_or("missing progress monitor")???;
    if !config.scenario.cold() {
        cache_counts.add(uploads.stats(), before_cache);
    }
    let counts = server.counts()?.since(before);
    let operations = config.events as u64;
    let expected_uploads = match config.scenario {
        Scenario::Cold | Scenario::UncertainCold | Scenario::Renewal => operations,
        Scenario::Coalesced => 1,
        _ => 0,
    };
    let expected_rejected = if config.scenario == Scenario::Renewal {
        operations
    } else {
        0
    };
    let expected_lost = if config.scenario.uncertain() {
        operations
    } else {
        0
    };
    if counts.accepted != operations
        || counts.requests != operations + expected_rejected
        || counts.multipart_requests != expected_uploads
        || counts.rejected != expected_rejected
        || counts.lost_responses != expected_lost
        || counts.verified_file_bytes != expected_uploads * config.payload_bytes
        || progress.transfers != expected_uploads
        || progress.source_read_bytes != counts.verified_file_bytes
        || progress.stopped
            != if config.scenario == Scenario::UncertainCold {
                operations
            } else {
                0
            }
        || progress.succeeded + progress.stopped != expected_uploads
        || cache_counts.read_failures
            + cache_counts.write_failures
            + cache_counts.persistence_dropped
            + cache_counts.coalescing_skipped
            != 0
    {
        return Err(format!(
            "upload accounting mismatch: fixture={counts:?}, expected uploads={expected_uploads}"
        )
        .into());
    }
    if config.scenario == Scenario::Reopen && cache_counts.hits == 0 {
        return Err("reopened cache was not used".into());
    }
    for index in 0..config.events {
        let record = measured
            .inner
            .load(&scope(index))
            .await?
            .ok_or("missing durable render")?;
        let expected = RemoteMessage::Chat(MessageId(
            server
                .delivered(index as i64 + 1000)
                .ok_or("missing accepted fixture delivery")?,
        ));
        if !record.state.pending.is_empty()
            || record.state.observed.len() != 1
            || record.state.observed[0].remote != expected
        {
            return Err("final render journal differs from completion".into());
        }
    }
    server.shutdown().await?;
    Ok(serde_json::json!({
        "config": config, "completed": config.events,
        "arrival_model": if matches!(config.scenario, Scenario::Coalesced | Scenario::ReuseParallel) { "bounded-concurrent-closed-loop" } else { "sequential-closed-loop" },
        "asset_preparation_us": preparation_us,
        "elapsed_us": elapsed.as_secs_f64() * 1e6,
        "operations_per_second": config.events as f64 / elapsed.as_secs_f64(),
        "operation_latency": Distribution::new(results.iter().map(|result| result.elapsed).collect()),
        "uncertain_recovery_hold_latency": Distribution::new(results.iter().filter_map(|result| result.hold).collect()),
        "evidence_resolution_latency": Distribution::new(results.iter().filter_map(|result| result.resolution).collect()),
        "cache": cache_counts,
        "cache_lookup_hit_ratio": if cache_counts.hits + cache_counts.misses == 0 { None } else { Some(cache_counts.hits as f64 / (cache_counts.hits + cache_counts.misses) as f64) },
        "fixture": counts, "upload_progress": progress,
        "transport_calls_per_operation": counts.requests as f64 / config.events as f64,
        "store": store_counts, "memory_before": before_memory, "memory_after": end_memory,
        "tokio_worker_threads": 2, "simulated_transport": false, "local_http_fixture": true,
    }))
}
