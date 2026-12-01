//! Native send recovery after a verified SIGKILL, with independent TL evidence.
use super::{
    Config, Error, Scenario,
    crash_rpc::{self, publish, read, snapshot},
    metrics::{Counters, MeasuredStore, memory},
    run,
};
use serde::{Deserialize, Serialize};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{task::JoinSet, time::Instant};
use tokio_util::sync::CancellationToken;
use uigram::{
    engine::{DeliveryResolution, Engine, EngineConfig, EngineError},
    model::{MessageId, RemoteMessage},
    store::{DeliveryState, Lease, PendingOperation, Store, StoreError},
    transport::TransportError,
};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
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
fn engine(config: &Config, store: Arc<dyn Store>) -> Result<Engine, Error> {
    let rpc = crash_rpc::Client::new(config)?;
    let transport = run::adapter(config, rpc.clone(), rpc)?;
    Ok(Engine::new(store, transport).configured(EngineConfig {
        max_attempts: 1,
        lease_duration: Duration::from_millis(config.crash_lease_ms),
        request_timeout: Duration::from_secs(config.timeout_seconds),
        ..Default::default()
    })?)
}

pub async fn run(
    config: Config,
    inner: Arc<dyn Store>,
    startup: Duration,
    prepare: bool,
) -> Result<serde_json::Value, Error> {
    let scope = run::scope(config.crash_index);
    let marker_path = config
        .crash_marker_path
        .as_deref()
        .ok_or("missing native crash marker")?;
    let screen = run::screen(&config, config.crash_index);
    if prepare {
        if marker_path.exists() || inner.load(&scope).await?.is_some() {
            return Err("native crash worker requires fresh scope and marker".into());
        }
        let engine = engine(&config, inner.clone())?;
        let mut tasks = JoinSet::new();
        let sending_scope = scope.clone();
        tasks.spawn(async move {
            engine
                .render(&sending_scope, screen, None, &CancellationToken::new())
                .await
        });
        loop {
            if let Some(result) = tasks.try_join_next() {
                return Err(format!("native send returned before SIGKILL: {result:?}").into());
            }
            let evidence = snapshot(&config)?;
            if let Some((random_id, delivery)) = evidence
                .delivered
                .iter()
                .find(|(_, d)| d.chat == config.crash_index as i64 + 1000)
            {
                let record = inner
                    .load(&scope)
                    .await?
                    .ok_or("accepted native send has no journal")?;
                let lease = record.lease.ok_or("accepted native send has no owner")?;
                let operation = record
                    .state
                    .pending
                    .front()
                    .ok_or("accepted native send has no operation")?;
                if record.state.pending.len() != 1
                    || !record.state.observed.is_empty()
                    || operation.delivery != DeliveryState::InFlight
                    || operation.attempts != 1
                    || operation.id.random_id() != *random_id
                    || lease.expires_at_ms <= now_ms()
                {
                    return Err("accepted native send was not retained in flight".into());
                }
                publish(
                    marker_path,
                    &Marker {
                        process_id: std::process::id(),
                        index: config.crash_index,
                        fixture_process_id: evidence.process_id,
                        remote_id: delivery.remote,
                        operation: operation.clone(),
                        lease,
                    },
                )?;
                let result = tasks.join_next().await;
                return Err(format!(
                    "native send returned after readiness but before SIGKILL: {result:?}"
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
        .ok_or("native recovery lost the journal")?;
    let lease = record.lease.ok_or("native recovery lost the owner")?;
    let remaining = lease.expires_at_ms.saturating_sub(now_ms());
    if marker.process_id == std::process::id()
        || marker.index != config.crash_index
        || marker.fixture_process_id != before.process_id
        || before.delivered.get(&marker.operation.id.random_id())
            != Some(&super::fixture::Delivery {
                chat: config.crash_index as i64 + 1000,
                remote: marker.remote_id,
            })
        || record.state.pending.len() != 1
        || record.state.pending.front() != Some(&marker.operation)
        || marker.operation.delivery != DeliveryState::InFlight
        || marker.operation.attempts != 1
        || !record.state.observed.is_empty()
        || lease.token != marker.lease.token
        || remaining == 0
    {
        return Err(
            "native crash evidence/journal mismatch or expired lease; increase crash_lease_ms"
                .into(),
        );
    }
    let measured = Arc::new(MeasuredStore {
        inner,
        counts: Counters::default(),
        delay: Duration::ZERO,
        samples: None,
    });
    let engine = engine(&config, measured.clone())?;
    let cancel = CancellationToken::new();
    let before_memory = memory();
    let start = Instant::now();
    if !matches!(
        engine.recover(&scope, &cancel).await,
        Err(EngineError::Store(StoreError::Busy { .. }))
    ) {
        return Err("native recovery did not reject the live lease".into());
    }
    let busy = snapshot(&config)?;
    if busy.counts != before.counts || busy.source_refreshes != before.source_refreshes {
        return Err("native recovery dispatched while the old lease was live".into());
    }
    tokio::time::sleep(Duration::from_millis(
        lease.expires_at_ms.saturating_sub(now_ms()) + 2,
    ))
    .await;
    let replay_start = Instant::now();
    let recovered = engine.recover(&scope, &cancel).await;
    let replay_us = replay_start.elapsed().as_secs_f64() * 1e6;
    let retained = measured
        .inner
        .load(&scope)
        .await?
        .ok_or("native recovery journal disappeared")?;
    if retained.fence != marker.lease.token.fence + 1
        || engine
            .repository()
            .renew(&scope, marker.lease.token, Duration::from_secs(1))
            .await
            != Err(StoreError::LeaseLost)
    {
        return Err("native recovery did not fence out the old owner".into());
    }
    let remote = RemoteMessage::Chat(MessageId(marker.remote_id));
    let mut resolution_us = None;
    let state = if config.scenario.duplicate() {
        if !matches!(
            recovered,
            Err(EngineError::Transport(TransportError::Uncertain(_)))
        ) {
            return Err("native duplicate ID was falsely treated as confirmation".into());
        }
        let current = retained
            .state
            .pending
            .front()
            .ok_or("duplicate ID lost the pending native send")?;
        if retained.state.pending.len() != 1
            || !retained.state.observed.is_empty()
            || current.id != marker.operation.id
            || current.planned != marker.operation.planned
            || current.delivery != DeliveryState::Uncertain
            || current.attempts != 2
        {
            return Err(
                "native duplicate replay changed the original operation or marked it delivered"
                    .into(),
            );
        }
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
        resolution_us = Some(resolution_start.elapsed().as_secs_f64() * 1e6);
        state
    } else {
        recovered?
    };
    let elapsed_us = start.elapsed().as_secs_f64() * 1e6;
    let after = snapshot(&config)?;
    let delta = after.counts.since(before.counts);
    let refreshes = after
        .source_refreshes
        .checked_sub(before.source_refreshes)
        .ok_or("fixture source count decreased")?;
    let expected_refresh = usize::from(config.scenario == Scenario::CrashRefresh);
    if !state.pending.is_empty()
        || state.observed.len() != 1
        || state.observed[0].remote != remote
        || after.process_id != before.process_id
        || after.delivered != before.delivered
        || delta.calls != 1 + expected_refresh as u64
        || delta.accepted != 0
        || delta.lost_responses != 0
        || delta.deduplicated_replays != 1
        || delta.duplicate_errors != u64::from(config.scenario.duplicate())
        || delta.expired_rejections != expected_refresh as u64
        || refreshes != expected_refresh
    {
        return Err("native crash recovery failed exact replay or delivery accounting".into());
    }
    let store_counts = measured.counts.snapshot();
    let after_memory = memory();
    // Exclude the final unchanged-render assertion from measured store work and latency.
    let validation = self::engine(&config, measured.inner.clone())?;
    validation.render(&scope, screen, None, &cancel).await?;
    let unchanged = snapshot(&config)?;
    let final_record = measured
        .inner
        .load(&scope)
        .await?
        .ok_or("native final journal disappeared")?;
    if final_record.state != state
        || unchanged.counts != after.counts
        || unchanged.source_refreshes != after.source_refreshes
    {
        return Err("unchanged native rerender dispatched or changed the confirmed state".into());
    }
    Ok(serde_json::json!({
        "config":config, "completed":1,
        "elapsed_us":elapsed_us, "store_startup_us":startup.as_secs_f64()*1e6,
        "replay_us":replay_us, "evidence_resolution_us":resolution_us,
        "store":store_counts, "memory_before":before_memory, "memory_after":after_memory,
        "crash_recovery": {
            "index":marker.index, "initial_delivery":"in-flight", "initial_send_attempts":marker.operation.attempts,
            "previous_fence":marker.lease.token.fence, "takeover_fence":retained.fence,
            "remaining_lease_ms_at_inspection":remaining, "live_lease_rejected":true, "stale_owner_rejected":true,
            "recovery_rpc":delta, "recovery_source_refreshes":refreshes, "random_id_preserved":true,
            "non_reference_wire_bytes_preserved":true, "resolved_from_independent_evidence":config.scenario.duplicate(),
            "duplicate_replay_attempts":if config.scenario.duplicate() { Some(2) } else { None },
            "unchanged_rerender_rpc_calls":0, "unchanged_rerender_source_refreshes":0,
        },
        "simulated_transport":true, "native_adapter":true, "local_tl_fixture":true,
        "recovery_process_boundary":true, "tokio_worker_threads":2, "tl_layer":uigram::telegram::LAYER,
    }))
}
