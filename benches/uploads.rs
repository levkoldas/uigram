//! Offline real HTTP adapter/upload-cache workloads; see cargo run --locked -p uigram-tools -- workloads.
#[path = "workloads/backend.rs"]
mod backend;
#[path = "uploads/crash.rs"]
mod crash;
#[path = "uploads/http.rs"]
mod http;
#[allow(dead_code)]
#[path = "workloads/metrics.rs"]
mod metrics;
#[path = "uploads/run.rs"]
mod run;

use backend::Backend;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};

type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Scenario {
    #[serde(rename = "upload-cold")]
    Cold,
    #[serde(rename = "upload-reuse")]
    Reuse,
    #[serde(rename = "upload-reuse-parallel")]
    ReuseParallel,
    #[serde(rename = "upload-reopen")]
    Reopen,
    #[serde(rename = "upload-renewal")]
    Renewal,
    #[serde(rename = "upload-uncertain")]
    Uncertain,
    #[serde(rename = "upload-uncertain-cold")]
    UncertainCold,
    #[serde(rename = "upload-coalesced")]
    Coalesced,
    #[serde(rename = "upload-crash-cold")]
    CrashCold,
    #[serde(rename = "upload-crash-reuse")]
    CrashReuse,
}
impl Scenario {
    fn crash(self) -> bool {
        matches!(self, Self::CrashCold | Self::CrashReuse)
    }
    fn cold(self) -> bool {
        matches!(self, Self::Cold | Self::UncertainCold)
    }
    fn uncertain(self) -> bool {
        matches!(self, Self::Uncertain | Self::UncertainCold)
    }
    fn seed(self) -> bool {
        matches!(
            self,
            Self::Reuse | Self::ReuseParallel | Self::Renewal | Self::Uncertain
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    scenario: Scenario,
    backend: Backend,
    events: usize,
    payload_bytes: u64,
    concurrency: usize,
    #[serde(default = "default_asset_concurrency")]
    asset_concurrency: usize,
    #[serde(default)]
    response_delay_ms: u64,
    timeout_seconds: u64,
    workspace_path: PathBuf,
    storage_path: Option<PathBuf>,
    #[serde(default, skip_serializing)]
    database_url: Option<String>,
    #[serde(default = "backend::default_pool_size")]
    database_pool_size: usize,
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

fn default_asset_concurrency() -> usize {
    2
}

fn main() -> Result<(), Error> {
    let mut args = std::env::args().skip(1).filter(|arg| arg != "--bench");
    let mode = args.next();
    let crash_worker = mode.as_deref() == Some("--prepare-crash");
    let crash_server = mode.as_deref() == Some("--serve-crash-fixture");
    let prepare = match mode.as_deref() {
        Some("--config" | "--serve-crash-fixture") => false,
        Some("--prepare" | "--prepare-crash") => true,
        None | Some("--help") => {
            println!(
                "Run cargo run --locked -p uigram-tools -- workloads --suite uploads; direct: uploads --config '<JSON>'"
            );
            return Ok(());
        }
        _ => {
            return Err(
                "expected --config, --prepare, --prepare-crash or --serve-crash-fixture".into(),
            );
        }
    };
    let config: Config = serde_json::from_str(&args.next().ok_or("missing JSON configuration")?)?;
    config.backend.validate(
        config.storage_path.as_deref(),
        config.database_url.as_deref(),
        config.database_pool_size,
    )?;
    if args.next().is_some() {
        return Err("unexpected argument".into());
    }
    if !(1..=10_000).contains(&config.events)
        || !(1..=50 * 1024 * 1024).contains(&config.payload_bytes)
        || !(1..=64).contains(&config.concurrency)
        || !(1..=64).contains(&config.asset_concurrency)
        || config.response_delay_ms > 5000
        || !(1..=3600).contains(&config.timeout_seconds)
        || !config.workspace_path.is_dir()
        || (config.backend == Backend::Memory && config.storage_path.is_some())
        || (prepare && !crash_worker && config.scenario != Scenario::Reopen)
        || ((crash_worker || crash_server) && !config.scenario.crash())
    {
        return Err("invalid upload workload configuration".into());
    }
    if config.scenario.crash() {
        if config.backend == Backend::Memory
            || !(100..=30_000).contains(&config.crash_lease_ms)
            || config.crash_lease_ms >= config.timeout_seconds * 1000
            || config.crash_index >= config.events
            || (!crash_server
                && (config.crash_marker_path.is_none() || config.crash_fixture_address.is_none()))
        {
            return Err("upload crash requires persistent storage, fixture/marker and a bounded lease shorter than timeout".into());
        }
    } else if config.crash_marker_path.is_some()
        || config.crash_fixture_address.is_some()
        || config.crash_index != 0
    {
        return Err("crash settings require an upload crash scenario".into());
    }
    let manifest = config.workspace_path.join("reference.json");
    if prepare && (!crash_worker || config.crash_index == 0) && manifest.exists() {
        return Err("prepare requires a fresh workspace".into());
    }
    if !prepare && config.scenario == Scenario::Reopen && !manifest.is_file() {
        return Err("upload-reopen requires a separately prepared workspace".into());
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        if crash_server {
            return crash::serve(&config).await;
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
            let startup_us = start.elapsed().as_secs_f64() * 1e6;
            let mut result = if config.scenario.crash() {
                crash::run(config, store, crash_worker).await?
            } else {
                run::run(config, store, prepare).await?
            };
            result["store_startup_us"] = serde_json::json!(startup_us);
            Ok::<_, Error>(result)
        })
        .await??;
        println!("{}", serde_json::to_string(&result)?);
        Ok::<_, Error>(())
    })
}
