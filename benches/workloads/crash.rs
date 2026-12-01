//! Deliberately killed worker and independent recovery evidence.
use super::{Config, Error, queue};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio_util::sync::CancellationToken;
use uigram::{
    inbox::{Claim, Inbox},
    model::Scope,
    runtime::{Context, Handler, HandlerError, Pipeline, Runtime, RuntimeConfig},
    store::{Lease, LeaseToken, Store},
};

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Marker {
    pub process_id: u32,
    pub index: usize,
    pub scope: Scope,
    pub token: LeaseToken,
    pub sequence: u64,
    pub attempt: u32,
}

pub struct Interrupted {
    pub marker: Marker,
    pub claim: Claim,
    pub lease: Lease,
    pub remaining_lease_ms: u64,
}

pub fn load(config: &Config) -> Result<Marker, Error> {
    let path = config
        .crash_marker_path
        .as_deref()
        .ok_or("missing crash marker")?;
    if std::fs::metadata(path)?.len() > 64 * 1024 {
        return Err("crash marker exceeds bound".into());
    }
    let marker: Marker = serde_json::from_slice(&std::fs::read(path)?)?;
    if marker.index >= config.events
        || marker.attempt != 1
        || marker.scope != queue::scope(config.slot(marker.index))
        || marker.token.fence == 0
    {
        return Err("crash marker does not match workload".into());
    }
    Ok(marker)
}

fn publish(path: &Path, marker: &Marker) -> Result<(), Error> {
    let pending = path.with_extension("pending");
    let mut file = std::fs::File::create_new(&pending)?;
    serde_json::to_writer(&mut file, marker)?;
    file.sync_all()?;
    std::fs::rename(pending, path)?;
    Ok(())
}

struct Blocked {
    inbox: Inbox,
    config: Config,
}

#[async_trait]
impl Handler for Blocked {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        let result: Result<(), Error> = async {
            let partition = self.inbox.inspect(&context.envelope.scope).await?;
            let lease = partition
                .lease
                .ok_or("handler started without durable lease")?;
            let entry = partition
                .queue
                .front()
                .ok_or("handler started without durable entry")?;
            if lease.token != context.fence.token
                || entry.sequence != context.fence.sequence
                || entry.envelope != context.envelope
                || partition.head_attempts != 1
                || context.attempt != 1
                || !partition.receipts.is_empty()
            {
                return Err("crash worker observed an inconsistent claim".into());
            }
            publish(
                self.config
                    .crash_marker_path
                    .as_deref()
                    .ok_or("missing crash marker")?,
                &Marker {
                    process_id: std::process::id(),
                    index: context.envelope.id.0.parse()?,
                    scope: context.envelope.scope.clone(),
                    token: context.fence.token,
                    sequence: context.fence.sequence,
                    attempt: context.attempt,
                },
            )?;
            std::future::pending::<()>().await;
            Ok(())
        }
        .await;
        result.map_err(|error| HandlerError::Rejected(error.to_string()))
    }
}

pub async fn prepare_and_block(
    config: &Config,
    store: Arc<dyn Store>,
) -> Result<serde_json::Value, Error> {
    queue::prepare(config, store.clone()).await?;
    let inbox = queue::inbox(config, store)?;
    let runtime = Runtime::new(
        inbox.clone(),
        Pipeline::new(Arc::new(Blocked {
            inbox,
            config: config.clone(),
        })),
        RuntimeConfig {
            workers: 1,
            lease_duration: Duration::from_millis(config.crash_lease_ms),
            handler_timeout: Duration::from_secs(config.timeout_seconds),
            poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
    )?;
    let stop = CancellationToken::new();
    let _guard = stop.clone().drop_guard();
    runtime.run(stop).await?;
    Err("crash worker exited without being killed".into())
}
