//! Finite, offline end-to-end workloads. Run through cargo run --locked -p uigram-tools -- workloads.
#[path = "workloads/backend.rs"]
mod backend;
#[path = "workloads/crash.rs"]
mod crash;
#[path = "workloads/metrics.rs"]
mod metrics;
#[path = "workloads/queue.rs"]
mod queue;

use std::{path::PathBuf, time::Duration};

use backend::Backend;
use serde::{Deserialize, Serialize};

type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Scenario {
    Distributed,
    HotScope,
    SlowStore,
    Fairness,
    ChangedRender,
    UnchangedRender,
    Restart,
    CrashRestart,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Config {
    scenario: Scenario,
    backend: Backend,
    events: usize,
    scopes: usize,
    idle_scopes: usize,
    record_payload_bytes: usize,
    workers: usize,
    capacity_per_scope: usize,
    query_burst: usize,
    arrival_interval_us: u64,
    handler_delay_us: u64,
    store_delay_us: u64,
    timeout_seconds: u64,
    storage_path: Option<PathBuf>,
    #[serde(skip_serializing)]
    database_url: Option<String>,
    database_pool_size: usize,
    crash_lease_ms: u64,
    #[serde(skip_serializing)]
    crash_marker_path: Option<PathBuf>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            scenario: Scenario::Distributed,
            backend: Backend::Memory,
            events: 64,
            scopes: 8,
            idle_scopes: 0,
            record_payload_bytes: 0,
            workers: 4,
            capacity_per_scope: 16,
            query_burst: 4,
            arrival_interval_us: 0,
            handler_delay_us: 0,
            store_delay_us: 0,
            timeout_seconds: 120,
            storage_path: None,
            database_url: None,
            database_pool_size: backend::default_pool_size(),
            crash_lease_ms: 2000,
            crash_marker_path: None,
        }
    }
}

impl Config {
    fn validate(&self) -> Result<(), Error> {
        if !(1..=100_000).contains(&self.events)
            || !(2..=128).contains(&self.scopes)
            || self.scopes > self.events
            || !(1..=128).contains(&self.workers)
            || !(1..=10_000).contains(&self.capacity_per_scope)
            || !(1..=128).contains(&self.query_burst)
            || !(1..=3600).contains(&self.timeout_seconds)
            || self.arrival_interval_us > 1_000_000
            || self.handler_delay_us > 1_000_000
            || self.store_delay_us > 1_000_000
            || self.arrival_interval_us * (self.events as u64 - 1)
                >= self.timeout_seconds * 1_000_000
        {
            return Err("invalid workload bounds or arrival schedule exceeds timeout".into());
        }
        if self.idle_scopes > 10_000 || self.record_payload_bytes > 262_144 {
            return Err(
                "require idle scopes in 0..=10000 and record payload bytes in 0..=262144".into(),
            );
        }
        if (self.idle_scopes != 0 || self.record_payload_bytes != 0) && self.restarts() {
            return Err("seeded records are not supported for restart or crash-restart".into());
        }
        if self
            .scopes
            .checked_add(self.idle_scopes)
            .and_then(|count| count.checked_mul(self.record_payload_bytes))
            .is_none_or(|bytes| bytes > 256 * 1024 * 1024)
        {
            return Err("aggregate seeded payload must not exceed 256 MiB".into());
        }
        if self.restarts() && self.backend == Backend::Memory {
            return Err("restart requires persistent storage and separate preparation".into());
        }
        if self.scenario == Scenario::CrashRestart
            && (self.crash_marker_path.is_none()
                || !(100..=30_000).contains(&self.crash_lease_ms)
                || self.crash_lease_ms >= self.timeout_seconds * 1000)
        {
            return Err("crash restart requires a marker and a 100..=30000ms lease shorter than the timeout".into());
        }
        if self.scenario != Scenario::CrashRestart && self.crash_marker_path.is_some() {
            return Err("crash marker is only valid for crash restart".into());
        }
        self.backend.validate(
            self.storage_path.as_deref(),
            self.database_url.as_deref(),
            self.database_pool_size,
        )?;
        if self.preloaded() && self.arrival_interval_us != 0 {
            return Err(
                "preloaded fairness/restart workloads require a burst arrival schedule".into(),
            );
        }
        if self.scenario == Scenario::SlowStore && self.store_delay_us == 0 {
            return Err("slow-store requires a positive per-operation delay".into());
        }
        Ok(())
    }

    fn preloaded(&self) -> bool {
        self.scenario == Scenario::Fairness || self.restarts()
    }

    fn restarts(&self) -> bool {
        matches!(self.scenario, Scenario::Restart | Scenario::CrashRestart)
    }

    fn slot(&self, index: usize) -> usize {
        if self.scenario == Scenario::HotScope {
            if index % 10 == 9 {
                1 + (index / 10) % (self.scopes - 1)
            } else {
                0
            }
        } else {
            index % self.scopes
        }
    }

    fn indices(&self, slot: usize) -> impl Iterator<Item = usize> + use<> {
        let hot = self.scenario == Scenario::HotScope;
        let (start, step) = match (hot, slot) {
            (true, 0) => (0, 1),
            (true, slot) => (10 * slot - 1, 10 * (self.scopes - 1)),
            (false, slot) => (slot, self.scopes),
        };
        (start..self.events)
            .step_by(step)
            .filter(move |index| !(hot && slot == 0 && index % 10 == 9))
    }

    fn query(&self, index: usize) -> bool {
        match self.scenario {
            Scenario::HotScope => self.slot(index) != 0,
            Scenario::Fairness => self.slot(index) >= self.scopes.div_ceil(4),
            _ => false,
        }
    }

    fn capacity(&self) -> usize {
        if self.preloaded() {
            self.capacity_per_scope
                .max(self.events.div_ceil(self.scopes))
        } else {
            self.capacity_per_scope
        }
    }
}

fn main() -> Result<(), Error> {
    let mut args = std::env::args().skip(1).filter(|arg| arg != "--bench");
    let (config, prepare, crash_worker) = match args.next().as_deref() {
        None => (Config::default(), false, false),
        Some(mode @ ("--config" | "--prepare" | "--prepare-crash")) => {
            let crash_worker = mode == "--prepare-crash";
            let prepare = mode != "--config";
            let config: Config = serde_json::from_str(&args.next().ok_or("missing JSON config")?)?;
            if args.next().is_some() {
                return Err("unexpected additional arguments".into());
            }
            (config, prepare, crash_worker)
        }
        Some("--help") => {
            println!(
                "Use cargo run --locked -p uigram-tools -- workloads; direct: workloads --config '<JSON>'"
            );
            return Ok(());
        }
        Some(_) => return Err("expected --config, --prepare, --prepare-crash, or --help".into()),
    };
    config.validate()?;
    if crash_worker && config.scenario != Scenario::CrashRestart {
        return Err("--prepare-crash is only for crash-restart workloads".into());
    }
    if prepare && !crash_worker && config.scenario != Scenario::Restart {
        return Err("--prepare is only for restart workloads".into());
    }
    if prepare
        && config
            .crash_marker_path
            .as_ref()
            .is_some_and(|p| p.exists())
    {
        return Err("crash preparation requires a new marker path".into());
    }
    if prepare
        && config
            .storage_path
            .as_ref()
            .is_some_and(|path| path.exists())
    {
        return Err("preparation requires a new database path".into());
    }
    if !prepare
        && config.restarts()
        && config.backend == Backend::Redb
        && !config
            .storage_path
            .as_ref()
            .is_some_and(|path| path.is_file())
    {
        return Err("restart requires an existing prepared database".into());
    }
    let process_work_start = tokio::time::Instant::now();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let result = tokio::time::timeout(Duration::from_secs(config.timeout_seconds), async {
            let store = backend::open(
                config.backend,
                config.storage_path.as_deref(),
                config.database_url.as_deref(),
                config.database_pool_size,
            )
            .await?;
            let startup = process_work_start.elapsed();
            if crash_worker {
                crash::prepare_and_block(&config, store).await
            } else if prepare {
                queue::prepare(&config, store).await?;
                Ok(serde_json::json!({"prepared": config.events}))
            } else {
                queue::run(config, store, startup).await
            }
        })
        .await??;
        println!("{}", serde_json::to_string(&result)?);
        Ok::<_, Error>(())
    })
}
