//! Offline album and durable-broadcast workloads through the native adapter.
#[path = "domains/albums.rs"]
mod albums;
#[path = "workloads/backend.rs"]
mod backend;
#[path = "domains/broadcasts.rs"]
mod broadcasts;
#[path = "domains/fixture.rs"]
mod fixture;
#[path = "workloads/metrics.rs"]
#[allow(dead_code)]
mod metrics;

use backend::Backend;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};
type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Scenario {
    AlbumSend,
    AlbumRefresh,
    AlbumUncertain,
    BroadcastScreen,
    BroadcastAlbum,
    BroadcastAlbumResume,
}
impl Scenario {
    fn broadcast(self) -> bool {
        matches!(
            self,
            Self::BroadcastScreen | Self::BroadcastAlbum | Self::BroadcastAlbumResume
        )
    }
    fn album(self) -> bool {
        self != Self::BroadcastScreen
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    scenario: Scenario,
    backend: Backend,
    events: usize,
    album_items: usize,
    concurrency: usize,
    campaigns: usize,
    batch_size: usize,
    workers: usize,
    refresh_concurrency: usize,
    refresh_delay_us: u64,
    timeout_seconds: u64,
    storage_path: Option<PathBuf>,
    #[serde(default, skip_serializing)]
    database_url: Option<String>,
    #[serde(default = "backend::default_pool_size")]
    database_pool_size: usize,
}
impl Config {
    fn range(&self, campaign: usize) -> std::ops::Range<usize> {
        self.events * campaign / self.campaigns..self.events * (campaign + 1) / self.campaigns
    }
    fn loses_reply(&self, index: usize) -> bool {
        self.scenario == Scenario::AlbumUncertain
            || self.scenario == Scenario::BroadcastAlbumResume
                && (0..self.campaigns).any(|c| self.range(c).start == index)
    }
}
fn main() -> Result<(), Error> {
    let mut args = std::env::args().skip(1).filter(|arg| arg != "--bench");
    match args.next().as_deref() {
        Some("--config") => {}
        None | Some("--help") => {
            println!("Use cargo run --locked -p uigram-tools -- workloads --suite domains");
            return Ok(());
        }
        _ => return Err("expected --config".into()),
    }
    let config: Config = serde_json::from_str(&args.next().ok_or("missing JSON config")?)?;
    if args.next().is_some()
        || !(1..=10000).contains(&config.events)
        || !(2..=10).contains(&config.album_items)
        || !(1..=64).contains(&config.concurrency)
        || !(1..=64).contains(&config.workers)
        || !(1..=64).contains(&config.campaigns)
        || config.scenario.broadcast() && config.events < config.campaigns
        || !(1..=1024).contains(&config.batch_size)
        || !(1..=64).contains(&config.refresh_concurrency)
        || config.refresh_delay_us > 1_000_000
        || !(1..=3600).contains(&config.timeout_seconds)
    {
        return Err("invalid domain workload bounds".into());
    }
    config.backend.validate(
        config.storage_path.as_deref(),
        config.database_url.as_deref(),
        config.database_pool_size,
    )?;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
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
                if config.scenario.broadcast() {
                    broadcasts::run(config, store, startup).await
                } else {
                    albums::run(config, store, startup).await
                }
            })
            .await??;
            println!("{}", serde_json::to_string(&result)?);
            Ok::<_, Error>(())
        })
}
