//! Sustained offline load with bounded telemetry and fixed intended arrivals.
#[path = "workloads/backend.rs"]
mod backend;
#[path = "workloads/metrics.rs"]
#[allow(dead_code)]
mod metrics;
#[path = "load/observe.rs"]
mod observe;
#[path = "load/rpc.rs"]
mod rpc;
#[path = "load/run.rs"]
mod run;

use backend::Backend;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};

type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Scenario {
    #[serde(rename = "sustained-steady")]
    Steady,
    #[serde(rename = "sustained-step")]
    Step,
    #[serde(rename = "sustained-hot-scope")]
    HotScope,
    #[serde(rename = "sustained-render")]
    Render,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    scenario: Scenario,
    backend: Backend,
    warmup_seconds: u64,
    load_seconds: u64,
    recovery_seconds: u64,
    base_rate: u64,
    load_multiplier: u64,
    scopes: usize,
    workers: usize,
    capacity_per_scope: usize,
    receipt_capacity: usize,
    query_burst: usize,
    handler_delay_us: u64,
    sample_interval_ms: u64,
    timeout_seconds: u64,
    storage_path: Option<PathBuf>,
    #[serde(default, skip_serializing)]
    database_url: Option<String>,
    #[serde(default = "backend::default_pool_size")]
    database_pool_size: usize,
}

#[derive(Clone, Debug, Serialize)]
struct Phase {
    name: &'static str,
    start_seconds: u64,
    seconds: u64,
    rate: u64,
    first: u64,
    events: u64,
}

impl Config {
    fn load_rate(&self) -> u64 {
        match self.scenario {
            Scenario::Step | Scenario::HotScope => self.base_rate * self.load_multiplier,
            Scenario::Steady | Scenario::Render => self.base_rate,
        }
    }

    fn phases(&self) -> Vec<Phase> {
        let mut first = 0;
        let mut start_seconds = 0;
        [
            ("warmup", self.warmup_seconds, self.base_rate),
            ("load", self.load_seconds, self.load_rate()),
            ("recovery", self.recovery_seconds, self.base_rate),
        ]
        .into_iter()
        .map(|(name, seconds, rate)| {
            let phase = Phase {
                name,
                start_seconds,
                seconds,
                rate,
                first,
                events: seconds * rate,
            };
            first += phase.events;
            start_seconds += seconds;
            phase
        })
        .collect()
    }
    fn validate(&self) -> Result<(), Error> {
        if !(1..=300).contains(&self.warmup_seconds)
            || !(1..=1800).contains(&self.load_seconds)
            || !(1..=300).contains(&self.recovery_seconds)
            || !(1..=100_000).contains(&self.base_rate)
            || !(1..=100).contains(&self.load_multiplier)
            || self.load_rate() > 100_000
            || !(2..=128).contains(&self.scopes)
            || !(1..=128).contains(&self.workers)
            || !(1..=1024).contains(&self.capacity_per_scope)
            || !(1..=4096).contains(&self.receipt_capacity)
            || !(1..=128).contains(&self.query_burst)
            || self.handler_delay_us > 1_000_000
            || !(100..=60_000).contains(&self.sample_interval_ms)
            || !(1..=3600).contains(&self.timeout_seconds)
            || self.timeout_seconds * 1000 / self.sample_interval_ms > 1200
            || self.seconds() >= self.timeout_seconds
        {
            return Err("invalid sustained workload bounds or observation budget".into());
        }
        let events = self.events();
        if events > 10_000_000 || (0..self.scopes).any(|slot| self.index(slot, 0) >= events) {
            return Err("require <=10000000 events and at least one event per scope".into());
        }
        self.backend.validate(
            self.storage_path.as_deref(),
            self.database_url.as_deref(),
            self.database_pool_size,
        )?;
        Ok(())
    }
    fn seconds(&self) -> u64 {
        self.warmup_seconds + self.load_seconds + self.recovery_seconds
    }
    fn events(&self) -> u64 {
        (self.warmup_seconds + self.recovery_seconds) * self.base_rate
            + self.load_seconds * self.load_rate()
    }
    fn index(&self, slot: usize, ordinal: u64) -> u64 {
        if self.scenario == Scenario::HotScope {
            if slot == 0 {
                ordinal / 9 * 10 + ordinal % 9
            } else {
                (ordinal * (self.scopes as u64 - 1) + slot as u64 - 1) * 10 + 9
            }
        } else {
            ordinal * self.scopes as u64 + slot as u64
        }
    }
    fn coordinates(&self, index: u64) -> (usize, u64) {
        if self.scenario == Scenario::HotScope {
            if index % 10 == 9 {
                (
                    1 + (index / 10 % (self.scopes as u64 - 1)) as usize,
                    index / 10 / (self.scopes as u64 - 1),
                )
            } else {
                (0, index / 10 * 9 + index % 10)
            }
        } else {
            (
                (index % self.scopes as u64) as usize,
                index / self.scopes as u64,
            )
        }
    }
    fn per_scope(&self, slot: usize) -> u64 {
        let events = self.events();
        if self.scenario == Scenario::HotScope {
            let queries = events / 10;
            if slot == 0 {
                events - queries
            } else {
                (queries + self.scopes as u64 - 2 - (slot as u64 - 1)) / (self.scopes as u64 - 1)
            }
        } else {
            (events + self.scopes as u64 - 1 - slot as u64) / self.scopes as u64
        }
    }
    fn query(&self, index: u64) -> bool {
        self.scenario == Scenario::HotScope && index % 10 == 9
    }
    fn render(&self) -> bool {
        self.scenario == Scenario::Render
    }
}

fn main() -> Result<(), Error> {
    let mut args = std::env::args().skip(1).filter(|arg| arg != "--bench");
    match args.next().as_deref() {
        Some("--config") => {}
        None | Some("--help") => {
            println!("Use cargo run --locked -p uigram-tools -- workloads --suite load");
            return Ok(());
        }
        _ => return Err("expected --config".into()),
    }
    let config: Config = serde_json::from_str(&args.next().ok_or("missing JSON config")?)?;
    if args.next().is_some() {
        return Err("unexpected arguments".into());
    }
    config.validate()?;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let result = tokio::time::timeout(Duration::from_secs(config.timeout_seconds), async {
                let started = tokio::time::Instant::now();
                let inner = backend::open(
                    config.backend,
                    config.storage_path.as_deref(),
                    config.database_url.as_deref(),
                    config.database_pool_size,
                )
                .await?;
                run::run(config, inner, started.elapsed()).await
            })
            .await??;
            println!("{}", serde_json::to_string(&result)?);
            Ok::<_, Error>(())
        })
}
