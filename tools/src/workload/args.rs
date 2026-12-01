use std::path::PathBuf;

use anyhow::{bail, ensure};
use clap::{Args as ClapArgs, ValueEnum, builder::PossibleValuesParser};

use crate::{Result, backend::Backend};

pub(crate) const MAX_REPETITIONS: u64 = 100;
pub(crate) const MAX_LOAD_SAMPLE_INTERVALS: u64 = 1200;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Suite {
    Queues,
    Uploads,
    Native,
    Domains,
    Load,
}

impl Suite {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Queues => "queues",
            Self::Uploads => "uploads",
            Self::Native => "native",
            Self::Domains => "domains",
            Self::Load => "load",
        }
    }

    pub(super) fn target(self) -> &'static str {
        match self {
            Self::Queues => "workloads",
            _ => self.name(),
        }
    }

    pub(super) const fn scenarios(self) -> &'static [&'static str] {
        match self {
            Self::Queues => &[
                "distributed",
                "hot-scope",
                "slow-store",
                "fairness",
                "changed-render",
                "unchanged-render",
                "restart",
                "crash-restart",
            ],
            Self::Uploads => &[
                "upload-cold",
                "upload-reuse",
                "upload-reuse-parallel",
                "upload-reopen",
                "upload-renewal",
                "upload-uncertain",
                "upload-uncertain-cold",
                "upload-coalesced",
                "upload-crash-cold",
                "upload-crash-reuse",
            ],
            Self::Native => &[
                "native-reuse",
                "native-refresh",
                "native-refresh-warm",
                "native-refresh-coalesced",
                "native-refresh-bounded",
                "native-replay-receipt",
                "native-replay-duplicate",
                "native-refresh-replay",
                "native-crash-receipt",
                "native-crash-duplicate",
                "native-crash-refresh",
            ],
            Self::Domains => &[
                "album-send",
                "album-refresh",
                "album-uncertain",
                "broadcast-screen",
                "broadcast-album",
                "broadcast-album-resume",
            ],
            Self::Load => &[
                "sustained-steady",
                "sustained-step",
                "sustained-hot-scope",
                "sustained-render",
            ],
        }
    }
}

fn scenario_parser() -> PossibleValuesParser {
    PossibleValuesParser::new(
        Suite::value_variants()
            .iter()
            .flat_map(|suite| suite.scenarios().iter().copied()),
    )
}

fn scenario_help() -> String {
    let mut help = String::from("Select cases from the chosen --suite. Available cases:");
    for suite in Suite::value_variants() {
        help.push_str("\n\n");
        help.push_str(suite.name());
        help.push_str(": ");
        for (index, scenario) in suite.scenarios().iter().enumerate() {
            if index != 0 {
                help.push_str(", ");
            }
            help.push_str(scenario);
        }
    }
    help
}

pub(super) fn is_crash(scenario: &str) -> bool {
    scenario == "crash-restart"
        || scenario.starts_with("native-crash-")
        || scenario.starts_with("upload-crash-")
}

pub(super) fn needs_persistence(scenario: &str) -> bool {
    scenario == "restart" || is_crash(scenario)
}

#[derive(ClapArgs, Debug)]
pub(crate) struct Args {
    #[arg(long, value_enum, default_value = "queues")]
    pub(super) suite: Suite,
    /// Events/operations per run: 512 for queues, 32 for uploads/native/domains; load derives the count.
    #[arg(long)]
    pub(super) events: Option<u64>,
    #[arg(long, default_value_t = 16)]
    pub(super) scopes: u64,
    /// Inactive UI records preceding the first active scope (queues suite).
    #[arg(long, default_value_t = 0)]
    pub(super) idle_scopes: u64,
    /// Bytes of application data per seeded UI record (queues suite).
    #[arg(long, default_value_t = 0)]
    pub(super) record_payload_bytes: u64,
    #[arg(long, default_value_t = 4)]
    pub(super) workers: u64,
    #[arg(long, default_value_t = 32)]
    pub(super) capacity: u64,
    #[arg(long, default_value_t = 3)]
    pub(super) repetitions: u64,
    #[arg(long, value_enum, num_args = 1.., default_values = ["memory", "redb"])]
    pub(super) backends: Vec<Backend>,
    #[arg(long, default_value_t = 8)]
    pub(super) database_pool_size: u64,
    /// Lease held by each deliberately killed worker.
    #[arg(long, default_value_t = 2000)]
    pub(super) crash_lease_ms: u64,
    /// Directory for per-run files/servers; defaults to the system temporary directory.
    #[arg(long)]
    pub(super) temporary_root: Option<PathBuf>,
    /// Select cases from the chosen suite; see --help for the grouped list.
    #[arg(long, num_args = 1.., value_parser = scenario_parser(), hide_possible_values = true, long_help = scenario_help())]
    pub(super) scenarios: Vec<String>,
    /// Sustained load warmup duration.
    #[arg(long, default_value_t = 5)]
    pub(super) warmup_seconds: u64,
    /// Sustained load measurement duration.
    #[arg(long, default_value_t = 30)]
    pub(super) load_seconds: u64,
    /// Sustained load lower-rate recovery duration.
    #[arg(long, default_value_t = 10)]
    pub(super) recovery_seconds: u64,
    /// Sustained intended arrivals per second (1..=100000).
    #[arg(long, default_value_t = 25)]
    pub(super) base_rate: u64,
    /// Measurement-phase rate multiplier (1..=100); only step/hot-scope apply it.
    #[arg(long, default_value_t = 16)]
    pub(super) load_multiplier: u64,
    /// Bounded per-scope inbox and engine receipt retention for load.
    #[arg(long, default_value_t = 64)]
    pub(super) receipt_capacity: u64,
    /// Sustained backlog/RSS observation interval.
    #[arg(long, default_value_t = 1000)]
    pub(super) sample_interval_ms: u64,
    /// Documents per domain album (2..=10).
    #[arg(long, default_value_t = 10)]
    pub(super) album_items: u64,
    /// Independent campaigns sharing the domain runtime.
    #[arg(long, default_value_t = 4)]
    pub(super) campaigns: u64,
    /// Maximum recipients per broadcast continuation.
    #[arg(long, default_value_t = 8)]
    pub(super) broadcast_batch_size: u64,
    /// Native reference-refetch permits.
    #[arg(long, default_value_t = 2)]
    pub(super) refresh_concurrency: u64,
    /// Minimum synthetic source-refetch delay.
    #[arg(long, default_value_t = 1000)]
    pub(super) refresh_delay_us: u64,
    /// Upload document size (uploads suite).
    #[arg(long, default_value_t = 1024 * 1024)]
    pub(super) payload_bytes: u64,
    /// Maximum active operations in concurrent upload/native/album cases.
    #[arg(long, default_value_t = 8)]
    pub(super) concurrency: u64,
    /// Asset materialization permits (uploads suite).
    #[arg(long, default_value_t = 2)]
    pub(super) asset_concurrency: u64,
    /// Local fixture response delay, excluding seed uploads.
    #[arg(long, default_value_t = 0)]
    pub(super) response_delay_ms: u64,
    /// Microseconds between intended arrivals in scheduled queue scenarios.
    #[arg(long, default_value_t = 0)]
    pub(super) arrival_interval_us: u64,
    #[arg(long, default_value_t = 0)]
    pub(super) handler_delay_us: u64,
    #[arg(long, default_value_t = 1000)]
    pub(super) slow_store_delay_us: u64,
    #[arg(long, default_value_t = 120)]
    pub(super) timeout: u64,
    /// Use a debug build for local development, not performance comparisons.
    #[arg(long)]
    pub(super) debug: bool,
    /// Retain a report at this path; defaults to stdout. Use the null device to validate without a report.
    #[arg(long)]
    pub(super) output: Option<PathBuf>,
    /// Preview the validated run matrix and skipped cases on stdout without
    /// building benchmarks, probing fixtures, or creating workspaces or reports.
    /// Conflicts with --output.
    #[arg(long, conflicts_with = "output")]
    pub(super) dry_run: bool,
}

impl Args {
    pub(super) fn events(&self) -> u64 {
        self.events
            .unwrap_or(if self.suite == Suite::Queues { 512 } else { 32 })
    }

    pub(super) fn arrival_interval_for(&self, scenario: &str) -> u64 {
        if matches!(scenario, "fairness" | "restart" | "crash-restart") {
            0
        } else {
            self.arrival_interval_us
        }
    }

    pub(super) fn last_arrival_us(&self, scenario: &str) -> u64 {
        self.arrival_interval_for(scenario) * (self.events() - 1)
    }

    pub(super) fn validate(&mut self) -> Result<()> {
        let possibilities = self.suite.scenarios();
        if let Some(scenario) = self
            .scenarios
            .iter()
            .find(|s| !possibilities.contains(&s.as_str()))
        {
            bail!(
                "--scenarios value {scenario:?} is not in --suite {}; choose from: {}",
                self.suite.name(),
                possibilities.join(", ")
            );
        }
        let seeded = self.idle_scopes != 0 || self.record_payload_bytes != 0;
        ensure!(
            !seeded || self.suite == Suite::Queues,
            "--idle-scopes and --record-payload-bytes are only for queues"
        );
        ensure!(
            self.idle_scopes <= 10_000 && self.record_payload_bytes <= 262_144,
            "require idle scopes in 0..=10000 and record payload bytes in 0..=262144"
        );
        if seeded {
            ensure!(
                self.scopes
                    .checked_add(self.idle_scopes)
                    .and_then(|count| count.checked_mul(self.record_payload_bytes))
                    .is_some_and(|bytes| bytes <= 256 * 1024 * 1024),
                "aggregate seeded payload must not exceed 256 MiB"
            );
            ensure!(
                !self.scenarios.iter().any(|s| needs_persistence(s)),
                "seeded records are not supported for restart or crash-restart"
            );
            if self.scenarios.is_empty() {
                self.scenarios = ["distributed", "changed-render", "unchanged-render"]
                    .map(str::to_owned)
                    .into();
            }
        }
        let persistent = self.backends.iter().any(|b| *b != Backend::Memory);
        if self.scenarios.is_empty() {
            self.scenarios.extend(
                possibilities
                    .iter()
                    .copied()
                    .filter(|scenario| {
                        !scenario.starts_with("native-crash-")
                            && (cfg!(unix) || !is_crash(scenario))
                            && (persistent || !needs_persistence(scenario))
                    })
                    .map(str::to_owned),
            );
        }
        ensure!(
            self.backends
                .iter()
                .enumerate()
                .all(|(index, backend)| !self.backends[..index].contains(backend)),
            "--backends must not contain duplicates"
        );
        ensure!(
            self.scenarios
                .iter()
                .enumerate()
                .all(|(index, scenario)| !self.scenarios[..index].contains(scenario)),
            "--scenarios must not contain duplicates"
        );
        ensure!(
            self.suite == Suite::Queues || self.arrival_interval_us == 0,
            "--arrival-interval-us is only supported for --suite queues"
        );
        ensure!(
            self.suite != Suite::Load || self.events.is_none(),
            "load uses durations and base-rate, not --events"
        );
        ensure!(
            (1..=MAX_REPETITIONS).contains(&self.repetitions),
            "repetitions must be in 1..={MAX_REPETITIONS}"
        );
        ensure!(
            (1..=128).contains(&self.database_pool_size),
            "database pool size must be in 1..=128"
        );
        ensure!(
            (100..=30_000).contains(&self.crash_lease_ms),
            "crash lease must be in 100..=30000 milliseconds"
        );
        ensure!(
            (1..=3600).contains(&self.timeout),
            "timeout must be in 1..=3600"
        );
        ensure!(
            persistent || self.scenarios.iter().any(|s| !needs_persistence(s)),
            "restart and crash workloads require a persistent backend"
        );
        ensure!(
            !persistent
                || !self.scenarios.iter().any(|s| is_crash(s))
                || (cfg!(unix) && self.crash_lease_ms < self.timeout * 1000),
            "crash workloads require POSIX and a lease shorter than the workload timeout"
        );
        let events = self.events();
        ensure!(
            self.suite != Suite::Queues
                || ((2..=128).contains(&self.scopes) && (self.scopes..=100_000).contains(&events)),
            "require 2 <= scopes <= 128 and scopes <= events <= 100000"
        );
        ensure!(
            self.suite != Suite::Native
                || ((1..=10_000).contains(&events)
                    && (1..=64).contains(&self.concurrency)
                    && (1..=64).contains(&self.refresh_concurrency)
                    && self.refresh_delay_us <= 1_000_000),
            "native workloads require events in 1..=10000, concurrency/refresh-concurrency in 1..=64 and refresh-delay-us in 0..=1000000"
        );
        ensure!(
            !persistent
                || events <= 64
                || !self
                    .scenarios
                    .iter()
                    .any(|s| s.starts_with("native-crash-")),
            "native process-crash workloads require at most 64 operations"
        );
        ensure!(
            self.suite != Suite::Domains
                || ((1..=10_000).contains(&events)
                    && (2..=10).contains(&self.album_items)
                    && (1..=64).contains(&self.campaigns)
                    && (1..=64).contains(&self.workers)
                    && (1..=64).contains(&self.concurrency)
                    && (1..=1024).contains(&self.broadcast_batch_size)
                    && (1..=64).contains(&self.refresh_concurrency)
                    && self.refresh_delay_us <= 1_000_000
                    && (events >= self.campaigns
                        || !self.scenarios.iter().any(|s| s.starts_with("broadcast-")))),
            "domains require 1..=10000 operations, 2..=10 album items, 1..=64 campaigns/workers/concurrency/refresh permits, 1..=1024 recipients per batch and at least one recipient per campaign"
        );
        ensure!(
            (1..=128).contains(&self.workers) && (1..=10_000).contains(&self.capacity),
            "require workers in 1..=128 and capacity in 1..=10000"
        );
        if self.suite == Suite::Load {
            self.validate_load()?;
        }
        ensure!(
            self.suite != Suite::Uploads
                || ((1..=10_000).contains(&events)
                    && (1..=50 * 1024 * 1024).contains(&self.payload_bytes)
                    && (1..=64).contains(&self.concurrency)
                    && (1..=64).contains(&self.asset_concurrency)
                    && self.response_delay_ms <= 5000),
            "uploads require operations in 1..=10000, payload bytes in 1..=50MiB, concurrency/asset-concurrency in 1..=64, response-delay-ms in 0..=5000"
        );
        ensure!(
            self.arrival_interval_us <= 1_000_000
                && self.handler_delay_us <= 1_000_000
                && (1..=1_000_000).contains(&self.slow_store_delay_us),
            "delays must be in 0..=1000000 microseconds; slow-store delay must be positive"
        );
        ensure!(
            self.suite != Suite::Queues
                || self
                    .scenarios
                    .iter()
                    .all(|scenario| self.last_arrival_us(scenario) < self.timeout * 1_000_000),
            "final scheduled arrival must be before --timeout"
        );
        Ok(())
    }

    pub(super) fn load_schedule(&self, scenario: &str) -> (u64, u64) {
        let rate = match scenario {
            "sustained-step" | "sustained-hot-scope" => self.base_rate * self.load_multiplier,
            _ => self.base_rate,
        };
        let events = (self.warmup_seconds + self.recovery_seconds) * self.base_rate
            + self.load_seconds * rate;
        (rate, events)
    }

    fn validate_load(&self) -> Result<()> {
        ensure!(
            (1..=300).contains(&self.warmup_seconds)
                && (1..=1800).contains(&self.load_seconds)
                && (1..=300).contains(&self.recovery_seconds)
                && (1..=100_000).contains(&self.base_rate)
                && (1..=100).contains(&self.load_multiplier)
                && (2..=128).contains(&self.scopes)
                && (1..=1024).contains(&self.capacity)
                && (1..=4096).contains(&self.receipt_capacity)
                && (100..=60_000).contains(&self.sample_interval_ms)
                && self.timeout * 1000 / self.sample_interval_ms <= MAX_LOAD_SAMPLE_INTERVALS
                && self.warmup_seconds + self.load_seconds + self.recovery_seconds < self.timeout,
            "invalid load duration, rate, scope, retention or observation bounds; phases must fit inside timeout"
        );
        for scenario in &self.scenarios {
            let (load_rate, events) = self.load_schedule(scenario);
            ensure!(
                load_rate <= 100_000,
                "--scenarios value {scenario:?} has load-phase rate {load_rate} events/s; limit is 100000 events/s"
            );
            let minimum = if scenario == "sustained-hot-scope" {
                10 * (self.scopes - 1)
            } else {
                self.scopes
            };
            ensure!(
                (minimum..=10_000_000).contains(&events),
                "load requires at most 10000000 events and at least one event per scope"
            );
        }
        Ok(())
    }
}
