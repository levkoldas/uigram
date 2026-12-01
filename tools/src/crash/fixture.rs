use std::{
    collections::{BTreeMap, HashSet},
    fs::{File, OpenOptions},
    net::SocketAddr,
    path::Path,
    time::{Duration, Instant},
};

use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    Result,
    process::{Child, Control, require_support},
};

use super::{
    Fixture,
    unix::{
        EVIDENCE_LIMIT, EXIT_TIMEOUT, POLL, command, diagnostic, prepare_bench, present, read_json,
        redirect,
    },
};

const READY: &str = "fixture-ready.json";
const STOP: &str = "fixture-stop";
const FINAL: &str = "fixture-final.json";
const STATE: &str = "fixture-state.json";
const READY_TIMEOUT: Duration = Duration::from_secs(30);
const FIRST_CHAT: i64 = 1000;

impl Fixture {
    fn label(self) -> &'static str {
        match self {
            Self::Upload => "HTTP",
            Self::Native => "TL",
        }
    }

    fn log_name(self) -> &'static str {
        match self {
            Self::Upload => "http-fixture.log",
            Self::Native => "tl-fixture.log",
        }
    }
}

#[derive(Deserialize)]
struct Settings<'a> {
    #[serde(borrow)]
    workspace_path: &'a Path,
    events: u32,
    scenario: &'a str,
    payload_bytes: Option<u64>,
}

#[derive(Deserialize)]
struct Ready {
    process_id: u32,
    address: SocketAddr,
}

#[derive(Deserialize, Serialize)]
struct UploadCounts {
    connections: u64,
    requests: u64,
    multipart_requests: u64,
    json_requests: u64,
    request_body_bytes: u64,
    verified_file_bytes: u64,
    rejected: u64,
    accepted: u64,
    lost_responses: u64,
    withheld_responses: u64,
    peak_delayed_responses: u64,
}

#[derive(Deserialize)]
struct UploadEvidence {
    process_id: u32,
    counts: UploadCounts,
    delivered: BTreeMap<i64, i32>,
}

#[derive(Deserialize, Serialize)]
struct RpcCounts {
    calls: u64,
    expired_rejections: u64,
    accepted: u64,
    lost_responses: u64,
    deduplicated_replays: u64,
    duplicate_errors: u64,
    logical_request_tl_bytes: u64,
    logical_response_tl_bytes: u64,
}

#[derive(Deserialize)]
struct NativeDelivery {
    chat: i64,
    remote: i32,
}

#[derive(Deserialize)]
struct NativeEvidence {
    process_id: u32,
    counts: RpcCounts,
    delivered: BTreeMap<i64, NativeDelivery>,
    source_refreshes: u64,
    peak_active_refreshes: u64,
}

#[derive(Deserialize)]
struct RecoveryIndex {
    index: u32,
}

#[derive(Deserialize)]
struct Recovery {
    completed: u32,
    elapsed_us: f64,
    evidence_resolution_us: Option<f64>,
    replay_us: Option<f64>,
    uncertain_recovery_hold_us: Option<f64>,
    crash_recovery: RecoveryIndex,
}

#[derive(Serialize)]
struct Distribution {
    count: usize,
    min_us: f64,
    max_us: f64,
    mean_us: f64,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
}

fn distribution(mut values: Vec<f64>) -> Option<Distribution> {
    if values.is_empty() {
        return None;
    }
    values.sort_unstable_by(f64::total_cmp);
    let count = values.len();
    let nearest_rank = |percent: usize| values[(count * percent).div_ceil(100) - 1];
    Some(Distribution {
        count,
        min_us: values[0],
        max_us: values[count - 1],
        mean_us: values.iter().sum::<f64>() / count as f64,
        p50_us: nearest_rank(50),
        p95_us: nearest_rank(95),
        p99_us: nearest_rank(99),
    })
}

pub(crate) fn run_fixture(
    kind: Fixture,
    executable: &Path,
    config: &Value,
    ctl: &Control,
    invoke: impl Fn(&Path, &Value, &Control) -> Result<Value>,
) -> Result<Value> {
    ctl.check()?;
    require_support()?;
    let settings = Settings::deserialize(config).context("invalid crash fixture configuration")?;
    let count = match kind {
        Fixture::Upload => 10_000,
        Fixture::Native => 64,
    };
    ensure!(
        (1..=count).contains(&settings.events),
        "invalid crash fixture operation count"
    );
    let directory = settings.workspace_path;
    let label = kind.label();
    for name in [READY, STATE, STOP, FINAL] {
        ensure!(
            !present(&directory.join(name))?,
            "{label} crash requires a fresh fixture workspace"
        );
    }
    let start = Instant::now();
    let log = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(directory.join(kind.log_name()))?;
    let mut fixture_command = command(executable, "--serve-crash-fixture", config)?;
    redirect(&mut fixture_command, &log)?;
    let mut server = Child::spawn(&mut fixture_command)
        .with_context(|| format!("starting {label} crash fixture"))?;
    let mut report = run_fixture_operations(
        kind,
        executable,
        config,
        &settings,
        ctl,
        &mut server,
        invoke,
    )
    .map_err(|error| fixture_failure(label, server, &log, error))?;
    report["subprocess_wall_seconds"] = json!(start.elapsed().as_secs_f64());
    Ok(report)
}

fn fixture_failure(
    label: &str,
    mut server: Child,
    log: &File,
    error: anyhow::Error,
) -> anyhow::Error {
    // Record any exit observed before cleanup so our own signal is not
    // reported as the cause of a worker failure.
    let error = match server.try_wait() {
        Ok(Some(status)) => error.context(format!("{label} fixture exit status: {status}")),
        Ok(None) => error,
        Err(poll_error) => error.context(format!("polling {label} fixture: {poll_error:#}")),
    };
    drop(server);
    error.context(format!("{label} fixture log tail:\n{}", diagnostic(log)))
}

fn run_fixture_operations(
    kind: Fixture,
    executable: &Path,
    config: &Value,
    settings: &Settings<'_>,
    ctl: &Control,
    server: &mut Child,
    invoke: impl Fn(&Path, &Value, &Control) -> Result<Value>,
) -> Result<Value> {
    let directory = settings.workspace_path;
    let label = kind.label();
    let ready = wait_ready(directory, label, server, ctl)?;

    let mut operation_config = config.clone();
    operation_config["crash_fixture_address"] = json!(ready.address);
    let mut operations = Vec::with_capacity(settings.events as usize);
    let mut elapsed = Vec::with_capacity(operations.capacity());
    let mut replay_or_hold = Vec::with_capacity(operations.capacity());
    let mut resolution = Vec::new();
    let mut public_config = None;
    for index in 0..settings.events {
        ensure!(
            server.try_wait()?.is_none(),
            "{label} fixture exited before crash operation {index}"
        );
        operation_config["crash_index"] = json!(index);
        operation_config["crash_marker_path"] =
            serde_json::to_value(directory.join(format!("crash-{index}.json")))?;
        let preparation = prepare_bench(executable, &operation_config, ctl)
            .with_context(|| format!("preparing {label} crash operation {index}"))?;
        let mut result = invoke(executable, &operation_config, ctl)
            .with_context(|| format!("recovering {label} crash operation {index}"))?;
        let recovery = Recovery::deserialize(&result).context("invalid crash recovery report")?;
        ensure!(
            recovery.completed == 1 && recovery.crash_recovery.index == index,
            "{label} crash recovery did not complete the expected operation"
        );
        ensure!(
            server.try_wait()?.is_none(),
            "{label} fixture did not survive worker death and recovery for operation {index}"
        );
        elapsed.push(recovery.elapsed_us);
        match kind {
            Fixture::Upload => {
                replay_or_hold.push(
                    recovery
                        .uncertain_recovery_hold_us
                        .context("missing uncertain recovery hold latency")?,
                );
                resolution.push(
                    recovery
                        .evidence_resolution_us
                        .context("missing upload evidence resolution latency")?,
                );
            }
            Fixture::Native => {
                replay_or_hold.push(
                    recovery
                        .replay_us
                        .context("missing native replay latency")?,
                );
                resolution.extend(recovery.evidence_resolution_us);
            }
        }
        let result_object = result
            .as_object_mut()
            .context("crash recovery report is not an object")?;
        let current_config = result_object
            .remove("config")
            .context("missing public crash operation configuration")?;
        if let Some(expected) = &public_config {
            ensure!(
                expected == &current_config,
                "{label} crash operation configurations differ"
            );
        } else {
            public_config = Some(current_config);
        }
        result_object.insert("preparation".into(), preparation.into_operation());
        operations.push(result);
    }
    ctl.check()?;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(directory.join(STOP))?;
    let status = server
        .wait(ctl, EXIT_TIMEOUT)
        .with_context(|| format!("waiting for {label} fixture to stop"))?;
    ensure!(status.success(), "{label} fixture failed to stop cleanly");

    let elapsed_us = elapsed.iter().sum::<f64>();
    ensure!(
        elapsed_us.is_finite() && elapsed_us > 0.0,
        "invalid crash recovery elapsed time"
    );
    let mut report = json!({
        "completed": settings.events,
        "arrival_model": "sequential-process-crash-and-recovery",
        "elapsed_us": elapsed_us,
        "operations_per_second": f64::from(settings.events) * 1e6 / elapsed_us,
        "operation_latency": distribution(elapsed),
        "evidence_resolution_latency": distribution(resolution),
    });
    report["config"] = public_config.context("missing crash operation configuration")?;
    report["operations"] = Value::Array(operations);
    let final_path = directory.join(FINAL);
    match kind {
        Fixture::Upload => add_upload_evidence(
            &mut report,
            &final_path,
            settings,
            server.id(),
            replay_or_hold,
        )?,
        Fixture::Native => add_native_evidence(
            &mut report,
            &final_path,
            settings,
            server.id(),
            replay_or_hold,
        )?,
    }
    Ok(report)
}

fn wait_ready(directory: &Path, label: &str, server: &mut Child, ctl: &Control) -> Result<Ready> {
    let path = directory.join(READY);
    let start = Instant::now();
    let remaining_budget = || {
        let remaining = READY_TIMEOUT.saturating_sub(start.elapsed());
        ensure!(
            !remaining.is_zero(),
            "{label} fixture did not publish readiness within {READY_TIMEOUT:?}"
        );
        Ok(remaining)
    };
    loop {
        ctl.check()?;
        ensure!(
            server.try_wait()?.is_none(),
            "{label} fixture exited before publishing readiness"
        );
        let remaining = remaining_budget()?;
        if present(&path)? {
            let ready: Ready = read_json(&path, EVIDENCE_LIMIT, "fixture readiness")?;
            ensure!(
                ready.process_id == server.id(),
                "{label} readiness does not identify the owned fixture"
            );
            ensure!(
                ready.address.ip().is_loopback() && ready.address.port() != 0,
                "{label} fixture must listen on loopback"
            );
            ctl.check()?;
            remaining_budget()?;
            return Ok(ready);
        }
        ctl.pause(POLL.min(remaining))?;
    }
}

fn add_upload_evidence(
    report: &mut Value,
    path: &Path,
    settings: &Settings<'_>,
    owner: u32,
    hold: Vec<f64>,
) -> Result<()> {
    let UploadEvidence {
        process_id,
        counts,
        delivered,
    } = read_json(path, EVIDENCE_LIMIT, "HTTP fixture completion")?;
    ensure!(
        process_id == owner,
        "HTTP completion does not identify the owned fixture"
    );
    let events = u64::from(settings.events);
    let seed = u64::from(settings.scenario == "upload-crash-reuse");
    let uploads = if seed == 1 { 1 } else { events };
    let payload = settings
        .payload_bytes
        .context("missing upload payload size")?;
    let verified = uploads
        .checked_mul(payload)
        .context("verified file bytes exceed bound")?;
    let expected_deliveries = (seed == 1)
        .then_some(1)
        .into_iter()
        .chain(FIRST_CHAT..FIRST_CHAT + i64::from(settings.events));
    ensure!(
        counts.requests == events + seed
            && counts.accepted == events + seed
            && counts.withheld_responses == events
            && counts.multipart_requests == uploads
            && counts.json_requests == events * seed
            && counts.verified_file_bytes == verified
            && counts.rejected == 0
            && counts.lost_responses == 0
            && delivered.keys().copied().eq(expected_deliveries)
            && delivered.values().copied().collect::<HashSet<_>>().len() == delivered.len(),
        "independent fixture detected duplicate delivery or wrong upload accounting"
    );
    report["uncertain_recovery_hold_latency"] = json!(distribution(hold));
    report["fixture_includes_seed"] = json!(seed == 1);
    report["seed_uploads"] = json!(seed);
    report["workload_verified_file_bytes"] = json!(verified - seed * payload);
    report["transport_calls_per_operation"] =
        json!((counts.requests - seed) as f64 / events as f64);
    report["fixture"] = serde_json::to_value(counts)?;
    report["simulated_transport"] = json!(false);
    report["local_http_fixture"] = json!(true);
    Ok(())
}

fn add_native_evidence(
    report: &mut Value,
    path: &Path,
    settings: &Settings<'_>,
    owner: u32,
    replay: Vec<f64>,
) -> Result<()> {
    let NativeEvidence {
        process_id,
        counts,
        delivered,
        source_refreshes,
        peak_active_refreshes,
    } = read_json(path, EVIDENCE_LIMIT, "TL fixture completion")?;
    ensure!(
        process_id == owner,
        "TL completion does not identify the owned fixture"
    );
    let events = u64::from(settings.events);
    let refresh = u64::from(settings.scenario == "native-crash-refresh");
    let duplicate = u64::from(settings.scenario == "native-crash-duplicate");
    let chats = delivered
        .values()
        .map(|delivery| delivery.chat)
        .collect::<HashSet<_>>();
    ensure!(
        counts.calls == events * (2 + 2 * refresh)
            && counts.accepted == events
            && counts.lost_responses == events
            && counts.deduplicated_replays == events
            && counts.duplicate_errors == events * duplicate
            && counts.expired_rejections == 2 * events * refresh
            && source_refreshes == 2 * events * refresh
            && peak_active_refreshes == refresh
            && delivered.len() == settings.events as usize
            && chats.len() == delivered.len()
            && (FIRST_CHAT..FIRST_CHAT + i64::from(settings.events))
                .all(|chat| chats.contains(&chat))
            && delivered
                .values()
                .map(|delivery| delivery.remote)
                .collect::<HashSet<_>>()
                .len()
                == delivered.len(),
        "independent TL fixture detected duplicate delivery or wrong replay accounting"
    );
    report["replay_latency"] = json!(distribution(replay));
    report["source_refreshes"] = json!(source_refreshes);
    report["peak_active_refreshes"] = json!(peak_active_refreshes);
    report["withheld_responses"] = json!(counts.lost_responses);
    report["transport_calls_per_operation"] = json!(counts.calls as f64 / events as f64);
    report["rpc"] = serde_json::to_value(counts)?;
    report["simulated_transport"] = json!(true);
    report["native_adapter"] = json!(true);
    report["local_tl_fixture"] = json!(true);
    report["recovery_process_boundary"] = json!(true);
    Ok(())
}
