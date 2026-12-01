//! Offline real native renderer/reference-cache workloads with a TL RPC fixture.
#[path = "workloads/backend.rs"]
mod backend;
#[path = "native/crash.rs"]
mod crash;
#[path = "native/crash_rpc.rs"]
mod crash_rpc;
#[path = "native/fixture.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "workloads/metrics.rs"]
mod metrics;
#[path = "native/run.rs"]
mod run;

use backend::Backend;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};

type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Scenario {
    #[serde(rename = "native-reuse")]
    Reuse,
    #[serde(rename = "native-refresh")]
    Refresh,
    #[serde(rename = "native-refresh-warm")]
    Warm,
    #[serde(rename = "native-refresh-coalesced")]
    Coalesced,
    #[serde(rename = "native-refresh-bounded")]
    Bounded,
    #[serde(rename = "native-replay-receipt")]
    ReplayReceipt,
    #[serde(rename = "native-replay-duplicate")]
    ReplayDuplicate,
    #[serde(rename = "native-refresh-replay")]
    RefreshReplay,
    #[serde(rename = "native-crash-receipt")]
    CrashReceipt,
    #[serde(rename = "native-crash-duplicate")]
    CrashDuplicate,
    #[serde(rename = "native-crash-refresh")]
    CrashRefresh,
}
impl Scenario {
    fn crash(self) -> bool {
        matches!(
            self,
            Self::CrashReceipt | Self::CrashDuplicate | Self::CrashRefresh
        )
    }
    fn duplicate(self) -> bool {
        matches!(self, Self::ReplayDuplicate | Self::CrashDuplicate)
    }
    fn shared(self) -> bool {
        matches!(self, Self::Warm | Self::Coalesced)
    }
    fn parallel(self) -> bool {
        matches!(self, Self::Coalesced | Self::Bounded)
    }
    fn expired(self) -> bool {
        matches!(
            self,
            Self::Refresh
                | Self::Warm
                | Self::Coalesced
                | Self::Bounded
                | Self::RefreshReplay
                | Self::CrashRefresh
        )
    }
    fn replay(self) -> bool {
        matches!(
            self,
            Self::ReplayReceipt
                | Self::ReplayDuplicate
                | Self::RefreshReplay
                | Self::CrashReceipt
                | Self::CrashDuplicate
                | Self::CrashRefresh
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    scenario: Scenario,
    backend: Backend,
    events: usize,
    concurrency: usize,
    refresh_concurrency: usize,
    refresh_delay_us: u64,
    timeout_seconds: u64,
    storage_path: Option<PathBuf>,
    #[serde(default, skip_serializing)]
    database_url: Option<String>,
    #[serde(default = "backend::default_pool_size")]
    database_pool_size: usize,
    #[serde(default, skip_serializing)]
    workspace_path: Option<PathBuf>,
    #[serde(default = "default_crash_lease")]
    crash_lease_ms: u64,
    #[serde(default, skip_serializing)]
    crash_marker_path: Option<PathBuf>,
    #[serde(default, skip_serializing)]
    crash_fixture_address: Option<String>,
    #[serde(default, skip_serializing)]
    crash_index: usize,
}

fn default_crash_lease() -> u64 {
    2000
}

fn main() -> Result<(), Error> {
    let mut args = std::env::args().skip(1).filter(|arg| arg != "--bench");
    let mode = args.next();
    let prepare = mode.as_deref() == Some("--prepare-crash");
    let serve = mode.as_deref() == Some("--serve-crash-fixture");
    match mode.as_deref() {
        Some("--config" | "--prepare-crash" | "--serve-crash-fixture") => {}
        None | Some("--help") => {
            println!("Use cargo run --locked -p uigram-tools -- workloads --suite native");
            return Ok(());
        }
        _ => return Err("expected --config, --prepare-crash or --serve-crash-fixture".into()),
    }
    let config: Config = serde_json::from_str(&args.next().ok_or("missing JSON config")?)?;
    if args.next().is_some()
        || !(1..=10_000).contains(&config.events)
        || !(1..=64).contains(&config.concurrency)
        || !(1..=64).contains(&config.refresh_concurrency)
        || config.refresh_delay_us > 1_000_000
        || !(1..=3600).contains(&config.timeout_seconds)
    {
        return Err("invalid native workload bounds".into());
    }
    config.backend.validate(
        config.storage_path.as_deref(),
        config.database_url.as_deref(),
        config.database_pool_size,
    )?;
    if config.scenario.crash() {
        if config.backend == Backend::Memory
            || config.events > 64
            || !(100..=30_000).contains(&config.crash_lease_ms)
            || config.crash_lease_ms >= config.timeout_seconds * 1000
            || config.crash_index >= config.events
            || config.workspace_path.as_ref().is_none_or(|p| !p.is_dir())
            || (!serve
                && (config.crash_marker_path.is_none() || config.crash_fixture_address.is_none()))
        {
            return Err("native crash requires persistent storage, 1..=64 operations, a workspace/fixture/marker and a bounded lease shorter than timeout".into());
        }
    } else if prepare
        || serve
        || config.workspace_path.is_some()
        || config.crash_marker_path.is_some()
        || config.crash_fixture_address.is_some()
        || config.crash_index != 0
    {
        return Err("crash settings require a native crash scenario".into());
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        if serve {
            return crash_rpc::serve(&config).await;
        }
        let result = tokio::time::timeout(Duration::from_secs(config.timeout_seconds), async {
            let start = tokio::time::Instant::now();
            let store = backend::open(
                config.backend,
                config.storage_path.as_deref(),
                config.database_url.as_deref(),
                config.database_pool_size,
            )
            .await?;
            let startup = start.elapsed();
            if config.scenario.crash() {
                crash::run(config, store, startup, prepare).await
            } else {
                run::run(config, store, startup).await
            }
        })
        .await??;
        println!("{}", serde_json::to_string(&result)?);
        Ok::<_, Error>(())
    })
}
