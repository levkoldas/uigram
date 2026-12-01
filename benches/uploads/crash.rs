//! Process-death recovery with independent, live HTTP delivery evidence.
use std::{
    collections::BTreeMap,
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{task::JoinSet, time::Instant};
use tokio_util::sync::CancellationToken;
use uigram::{
    bot_api::{Client, Config as HttpConfig},
    engine::{DeliveryResolution, EngineConfig, EngineError},
    model::{MessageId, RemoteMessage},
    store::{DeliveryState, Lease, PendingOperation, Store, StoreError},
};

use super::{
    Config, Error, Scenario,
    http::{Counts, Mode, Server},
    metrics::{Counters, MeasuredStore, memory},
    run,
};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn publish(path: &Path, value: &impl Serialize) -> Result<(), Error> {
    let temporary = path.with_extension("pending");
    let mut file = std::fs::File::create_new(&temporary)?;
    serde_json::to_writer(&mut file, value)?;
    file.sync_all()?;
    std::fs::rename(temporary, path)?;
    Ok(())
}

fn read<T: serde::de::DeserializeOwned>(path: &Path, limit: u64) -> Result<T, Error> {
    if std::fs::metadata(path)?.len() > limit {
        return Err("crash evidence exceeds bound".into());
    }
    Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    process_id: u32,
    counts: Counts,
    delivered: BTreeMap<i64, i32>,
}

fn snapshot(config: &Config) -> Result<Snapshot, Error> {
    let value: Snapshot = read(
        &config.workspace_path.join("fixture-state.json"),
        2 * 1024 * 1024,
    )?;
    if value.process_id == 0 {
        return Err("invalid independent fixture evidence".into());
    }
    Ok(value)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    process_id: u32,
    index: usize,
    fixture_process_id: u32,
    remote_id: i32,
    operation: PendingOperation,
    lease: Lease,
}

pub async fn serve(config: &Config) -> Result<(), Error> {
    let mut hash = Sha256::new();
    let bytes = [0x5a; 32 * 1024];
    let mut left = config.payload_bytes;
    while left > 0 {
        let length = left.min(bytes.len() as u64) as usize;
        hash.update(&bytes[..length]);
        left -= length as u64;
    }
    let mut server = Server::start(config.payload_bytes, hash.finalize().into()).await?;
    server.mode(Mode::HoldResponse);
    let mut last_requests = None;
    loop {
        let (counts, delivered) = server.snapshot()?;
        let evidence = Snapshot {
            process_id: std::process::id(),
            counts,
            delivered,
        };
        if last_requests != Some(counts.requests) {
            publish(&config.workspace_path.join("fixture-state.json"), &evidence)?;
            last_requests = Some(counts.requests);
        }
        let ready = config.workspace_path.join("fixture-ready.json");
        if !ready.exists() {
            publish(
                &ready,
                &serde_json::json!({
                    "process_id": std::process::id(), "address": server.address.to_string(),
                }),
            )?;
        }
        if config.workspace_path.join("fixture-stop").exists() {
            server.shutdown().await?;
            let (counts, delivered) = server.snapshot()?;
            publish(
                &config.workspace_path.join("fixture-final.json"),
                &Snapshot {
                    process_id: std::process::id(),
                    counts,
                    delivered,
                },
            )?;
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

pub async fn run(
    config: Config,
    inner: Arc<dyn Store>,
    prepare: bool,
) -> Result<serde_json::Value, Error> {
    let address: std::net::SocketAddr = config
        .crash_fixture_address
        .as_deref()
        .ok_or("missing fixture address")?
        .parse()?;
    if !address.ip().is_loopback() || address.port() == 0 {
        return Err("crash fixture must be a loopback server".into());
    }
    let marker_path = config
        .crash_marker_path
        .as_deref()
        .ok_or("missing crash marker")?;
    if prepare && marker_path.exists() {
        return Err("crash preparation requires a fresh marker".into());
    }
    let preparation = Instant::now();
    let assets = run::assets(&config).await?;
    let (reference, _) = run::fixture(&config, &assets, prepare).await?;
    if prepare && config.crash_index == 0 {
        publish(&config.workspace_path.join("reference.json"), &reference)?;
    }
    let screen = run::screen(reference);
    let uploads = run::cache(&config)?;
    let client = Client::new(
        "123:OFFLINE_FIXTURE".into(),
        HttpConfig {
            api_base: format!("http://{address}"),
            request_timeout: Duration::from_secs(config.timeout_seconds),
            max_upload_bytes: config.payload_bytes,
            ..Default::default()
        },
    )?;
    let scope = run::scope(config.crash_index);
    if prepare {
        if inner.load(&scope).await?.is_some() {
            return Err("crash worker scope must be fresh".into());
        }
        let engine = run::make_engine(inner.clone(), client, assets, uploads.clone()).configured(
            EngineConfig {
                lease_duration: Duration::from_millis(config.crash_lease_ms),
                request_timeout: Duration::from_secs(config.timeout_seconds),
                ..Default::default()
            },
        )?;
        if config.scenario == Scenario::CrashReuse && config.crash_index == 0 {
            engine
                .render(
                    &uigram::model::Scope::private(
                        uigram::model::BotId(123),
                        uigram::model::UserId(1),
                    ),
                    screen.clone(),
                    None,
                    &CancellationToken::new(),
                )
                .await?;
            let flushed = uploads.flush(&CancellationToken::new()).await;
            if flushed.written != 1 || flushed.failed != 0 || flushed.pending != 0 {
                return Err("crash reuse seed did not persist one receipt".into());
            }
        }
        let mut tasks = JoinSet::new();
        let sending_scope = scope.clone();
        tasks.spawn(async move {
            engine
                .render(&sending_scope, screen, None, &CancellationToken::new())
                .await
        });
        loop {
            if let Some(result) = tasks.try_join_next() {
                return Err(format!("send returned before SIGKILL: {result:?}").into());
            }
            let evidence = snapshot(&config)?;
            if let Some(remote_id) = evidence.delivered.get(&(config.crash_index as i64 + 1000)) {
                let record = inner
                    .load(&scope)
                    .await?
                    .ok_or("accepted send has no journal")?;
                let lease = record.lease.ok_or("accepted send has no owner")?;
                let operation = record
                    .state
                    .pending
                    .front()
                    .ok_or("accepted send has no pending operation")?;
                if record.state.pending.len() != 1
                    || !record.state.observed.is_empty()
                    || operation.delivery != DeliveryState::InFlight
                    || operation.attempts != 1
                    || lease.expires_at_ms <= now_ms()
                {
                    return Err("accepted send was not held in flight".into());
                }
                publish(
                    marker_path,
                    &Marker {
                        process_id: std::process::id(),
                        index: config.crash_index,
                        fixture_process_id: evidence.process_id,
                        remote_id: *remote_id,
                        operation: operation.clone(),
                        lease,
                    },
                )?;
                // The request must remain unresolved until the parent kills this process.
                let result = tasks.join_next().await;
                return Err(format!(
                    "send returned after readiness but before SIGKILL: {result:?}"
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    let marker: Marker = read(marker_path, 64 * 1024)?;
    let before = snapshot(&config)?;
    let record = inner
        .load(&scope)
        .await?
        .ok_or("recovery lost the journal")?;
    let lease = record.lease.ok_or("recovery lost the old owner")?;
    let remaining = lease.expires_at_ms.saturating_sub(now_ms());
    if marker.index != config.crash_index
        || marker.fixture_process_id != before.process_id
        || before.delivered.get(&(config.crash_index as i64 + 1000)) != Some(&marker.remote_id)
        || record.state.pending.len() != 1
        || record.state.pending.front() != Some(&marker.operation)
        || marker.operation.delivery != DeliveryState::InFlight
        || marker.operation.attempts != 1
        || !record.state.observed.is_empty()
        || lease.token != marker.lease.token
        || remaining == 0
    {
        return Err(
            "crash evidence/journal mismatch or expired lease; increase crash_lease_ms".into(),
        );
    }
    let preparation_us = preparation.elapsed().as_secs_f64() * 1e6;
    let measured = Arc::new(MeasuredStore {
        inner,
        counts: Counters::default(),
        delay: Duration::ZERO,
        samples: None,
    });
    let engine = run::make_engine(measured.clone(), client, assets, uploads);
    let cancel = CancellationToken::new();
    let before_memory = memory();
    let start = Instant::now();
    if !matches!(
        engine.recover(&scope, &cancel).await,
        Err(EngineError::Store(StoreError::Busy { .. }))
    ) {
        return Err("recovery did not reject the still-owned render".into());
    }
    tokio::time::sleep(Duration::from_millis(
        lease.expires_at_ms.saturating_sub(now_ms()) + 2,
    ))
    .await;
    let hold_start = Instant::now();
    if !matches!(engine.recover(&scope, &cancel).await, Err(EngineError::Ambiguous(id)) if id == marker.operation.id)
    {
        return Err("crashed send was replayed or lost its uncertain identity".into());
    }
    let hold_us = hold_start.elapsed().as_secs_f64() * 1e6;
    let retained = measured
        .inner
        .load(&scope)
        .await?
        .ok_or("held journal disappeared")?;
    if retained.fence != marker.lease.token.fence + 1
        || retained.state.pending.front() != Some(&marker.operation)
        || !retained.state.observed.is_empty()
        || engine
            .repository()
            .renew(&scope, marker.lease.token, Duration::from_secs(1))
            .await
            != Err(StoreError::LeaseLost)
    {
        return Err("recovery changed the operation or accepted the stale owner".into());
    }
    let remote = RemoteMessage::Chat(MessageId(marker.remote_id));
    let resolution_start = Instant::now();
    engine
        .resolve_send(
            &scope,
            marker.operation.id,
            DeliveryResolution::Delivered(remote.clone()),
            &cancel,
        )
        .await?;
    let state = engine.recover(&scope, &cancel).await?;
    let resolution_us = resolution_start.elapsed().as_secs_f64() * 1e6;
    let elapsed_us = start.elapsed().as_secs_f64() * 1e6;
    let after = snapshot(&config)?;
    let final_record = measured
        .inner
        .load(&scope)
        .await?
        .ok_or("resolved journal disappeared")?;
    if !state.pending.is_empty()
        || state.observed.len() != 1
        || state.observed[0].remote != remote
        || final_record.state != state
        || after.process_id != before.process_id
        || after.counts.requests != before.counts.requests
        || after.delivered != before.delivered
    {
        return Err("crash recovery duplicated a request or lost its delivery evidence".into());
    }
    Ok(serde_json::json!({
        "config": config, "completed": 1,
        "elapsed_us": elapsed_us, "asset_preparation_us": preparation_us,
        "uncertain_recovery_hold_us": hold_us, "evidence_resolution_us": resolution_us,
        "store": measured.counts.snapshot(), "memory_before": before_memory, "memory_after": memory(),
        "crash_recovery": {
            "index": marker.index, "initial_delivery": "in-flight", "send_attempts": marker.operation.attempts,
            "previous_fence": marker.lease.token.fence, "held_fence": retained.fence,
            "remaining_lease_ms_at_inspection": remaining, "live_lease_rejected": true,
            "stale_owner_rejected": true, "ambiguous_replay_held": true,
            "recovery_http_requests": 0, "resolved_from_independent_evidence": true,
        },
        "simulated_transport": false, "local_http_fixture": true, "tokio_worker_threads": 2,
    }))
}
