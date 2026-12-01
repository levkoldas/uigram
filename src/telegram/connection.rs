//! Supervised connection lifecycle. Only batch acknowledgement advances the cursor.

use super::receiver::Receiver;
use super::updates::{BatchProjection, Normalizer, ScopeResolver};
use super::{
    GrammersTransport, SessionResolver, map_error,
    validation::{peer_id, session_transport_error},
};
use crate::{
    event::ScopeError,
    inbox::Admission,
    model::{BotId, Peer, Scope},
    runtime::{
        Ingress,
        scope::{ResolveScopeError, resolve_scope},
    },
    store::StoreError,
    time::{Clock, sleep_full},
    transport::TransportError,
};
use grammers_client::{
    SenderPool,
    sender::{ConnectionParams, NoRetries, SenderPoolHandle},
    tl,
};
use grammers_session::{
    Session,
    types::{PeerInfo, UpdatesState},
    updates::State,
};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::task::{JoinHandle, yield_now};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub struct Connection {
    pub transport: Arc<GrammersTransport>,
    bot_username: Option<String>,
    updates: Receiver,
    peer_cache: Arc<dyn BatchPeerCache>,
    pending: Option<PendingBatch>,
    clock: Clock,
    handle: SenderPoolHandle,
    runner: Option<JoinHandle<()>>,
}

// Erase only the interface we need. Grammers' erased Session falls back to
// individual peer writes even when the real Session overrides cache_peers.
#[async_trait::async_trait]
trait BatchPeerCache: Send + Sync {
    async fn cache_batch(&self, peers: Vec<PeerInfo>) -> Result<(), IngestionError>;
}

#[async_trait::async_trait]
impl<S> BatchPeerCache for S
where
    S: Session,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    async fn cache_batch(&self, peers: Vec<PeerInfo>) -> Result<(), IngestionError> {
        self.cache_peers(peers).await.map_err(|error| {
            ingestion_session_error(error.into(), "could not persist update peers")
        })
    }
}

/// An entire gap-recovered batch. Persist every update before acknowledging it.
/// Preserving the batch boundary prevents advancing a cursor past SDK-buffered events.
pub struct UpdateBatch {
    pub nonce: Uuid,
    pub updates: Vec<(tl::enums::Update, State)>,
    pub users: Vec<tl::enums::User>,
    pub chats: Vec<tl::enums::Chat>,
}

#[derive(Debug, thiserror::Error)]
pub enum IngestionError {
    #[error("native update channel closed")]
    StreamClosed,
    #[error("Telegram update history was truncated; explicit resynchronization is required")]
    CommonHistoryTruncated,
    #[error("Telegram channel history was truncated; explicit resynchronization is required")]
    ChannelHistoryTruncated,
    #[error(transparent)]
    Scope(ScopeError),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl IngestionError {
    pub(super) fn is_transient(&self) -> bool {
        matches!(
            self,
            Self::Transport(TransportError::Retryable(_))
                | Self::Scope(ScopeError::TimedOut)
                | Self::Store(
                    StoreError::Unavailable(_)
                        | StoreError::Conflict
                        | StoreError::Busy { .. }
                        | StoreError::LeaseLost
                        | StoreError::Capacity
                        | StoreError::RecordCapacity
                )
        )
    }
}

impl From<ScopeError> for IngestionError {
    fn from(error: ScopeError) -> Self {
        match error {
            ScopeError::Store(error) => Self::Store(error),
            ScopeError::Transport(error) => Self::Transport(error),
            other => Self::Scope(other),
        }
    }
}

pub(super) fn ingestion_session_error(
    error: Box<dyn std::error::Error + Send + Sync>,
    unavailable: &'static str,
) -> IngestionError {
    IngestionError::Store(match error.downcast::<StoreError>() {
        Ok(error) => *error,
        Err(_) => StoreError::Unavailable(unavailable.into()),
    })
}

#[derive(Debug, Default)]
pub struct BatchAdmission {
    pub accepted: usize,
    pub duplicates: usize,
}

async fn supervise_ingestion(
    cancel: &CancellationToken,
    clock: Clock,
    mut attempt: impl AsyncFnMut() -> Result<BatchAdmission, IngestionError>,
) -> Result<(), IngestionError> {
    const INITIAL_DELAY: Duration = Duration::from_millis(100);
    const MAX_DELAY: Duration = Duration::from_secs(5);
    let mut delay = INITIAL_DELAY;
    loop {
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(()),
            result = attempt() => result,
        };
        let wait = match result {
            Ok(admission) => {
                delay = INITIAL_DELAY;
                if admission.accepted == 0 && admission.duplicates == 0 {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Ok(()),
                        _ = yield_now() => {},
                    }
                }
                continue;
            }
            Err(IngestionError::Transport(TransportError::FloodWait(until))) => {
                until.remaining(clock.now_nanos())
            }
            Err(error) if error.is_transient() => {
                let wait = delay;
                delay = (delay * 2).min(MAX_DELAY);
                wait
            }
            Err(error) => return Err(error),
        };
        if wait.is_zero() {
            continue;
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(()),
            _ = sleep_full(wait) => {},
        }
    }
}

struct PendingBatch {
    batch: UpdateBatch,
    received_at_ms: u64,
    stage: BatchStage,
}

enum BatchStage {
    Unexposed {
        next_observation: Option<usize>,
    },
    Exposed,
    Ingesting {
        projection: Option<BatchProjection>,
        admission: BatchAdmission,
        in_flight_scope: Option<Scope>,
    },
    Admitted(BatchAdmission),
}

impl PendingBatch {
    fn new(batch: UpdateBatch, received_at_ms: u64) -> Self {
        Self {
            batch,
            received_at_ms,
            stage: BatchStage::Unexposed {
                next_observation: None,
            },
        }
    }
}

fn cacheable_peer(peer: Peer, source: impl Into<PeerInfo>) -> Option<PeerInfo> {
    peer_id(peer)?;
    Some(source.into())
}

/// Whether the stopped connection still held a batch without an acknowledgement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum ShutdownOutcome {
    NoPendingBatch,
    /// Recover from the persisted session cursor; shutdown does not advance it.
    UnacknowledgedBatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ShutdownError {
    #[error("Telegram connection runner failed")]
    RunnerFailed,
    #[error("Telegram connection shutdown timed out")]
    TimedOut,
}

struct StartingRunner {
    handle: SenderPoolHandle,
    task: Option<JoinHandle<()>>,
}
impl Drop for StartingRunner {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            self.handle.quit();
            task.abort();
        }
    }
}

fn verified_bot_username(
    expected: i64,
    me: grammers_client::peer::User,
) -> Result<Option<String>, TransportError> {
    if !me.is_bot() || me.id().bare_id() != Some(expected) {
        return Err(TransportError::Invalid(
            "session does not belong to the expected bot account".into(),
        ));
    }
    Ok(match me.raw {
        tl::enums::User::User(account) => account.username.filter(|name| !name.is_empty()),
        tl::enums::User::Empty(_) => None,
    })
}

fn require_fresh_sign_in(
    state: Result<UpdatesState, Box<dyn std::error::Error + Send + Sync>>,
) -> Result<(), TransportError> {
    let state = state.map_err(|error| {
        session_transport_error(
            error.as_ref(),
            "could not read the native update cursor; automatic bot sign-in was not attempted",
        )
    })?;
    if state != UpdatesState::default() {
        return Err(TransportError::Invalid(
            "cannot automatically sign in with a saved native update cursor; preserve the session and explicitly recover it before reauthorizing".into(),
        ));
    }
    Ok(())
}

fn validate_startup(
    api_id: i32,
    api_hash: &str,
    token: &str,
    update_capacity: NonZeroUsize,
) -> Result<i64, TransportError> {
    if api_id <= 0
        || api_hash.is_empty()
        || api_hash
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(TransportError::Invalid(
            "API ID and hash are required".into(),
        ));
    }
    if update_capacity.get() > tokio::sync::Semaphore::MAX_PERMITS {
        return Err(TransportError::Invalid(
            "update capacity exceeds the channel limit".into(),
        ));
    }
    token
        .split_once(':')
        .filter(|(id, secret)| {
            !id.is_empty()
                && id.bytes().all(|byte| byte.is_ascii_digit())
                && !secret.is_empty()
                && !secret.chars().any(|c| c.is_whitespace() || c.is_control())
        })
        .and_then(|(id, _)| id.parse().ok())
        .filter(|id| *id > 0)
        .ok_or_else(|| TransportError::Invalid("invalid bot token format".into()))
}

impl Connection {
    /// Authenticate the expected bot using the published Grammers client.
    /// Malformed startup settings fail before a sender pool starts.
    /// If authorization has been lost, a saved update cursor blocks automatic
    /// sign-in: preserve the session and explicitly recover it before reauthorizing.
    /// Dropping this future also stops the startup runner; callers can impose a
    /// deadline with `tokio::time::timeout` without leaving a connection behind.
    pub async fn bot<S>(
        session: Arc<S>,
        api_id: i32,
        api_hash: &str,
        token: &str,
        update_capacity: NonZeroUsize,
    ) -> Result<Self, TransportError>
    where
        S: Session,
        S::Error: std::error::Error + Send + Sync + 'static,
    {
        let expected = validate_startup(api_id, api_hash, token, update_capacity)?;
        let pool = SenderPool::with_configuration(
            session.clone(),
            api_id,
            ConnectionParams {
                retry_policy: Box::new(NoRetries),
                updates_channel_capacity: update_capacity,
                ..Default::default()
            },
        );
        let handle = pool.handle.thin.clone();
        let erased_session = pool.handle.session.clone();
        let transport = GrammersTransport::new(
            BotId(expected),
            pool.handle,
            Arc::new(SessionResolver(session.clone())),
        );
        let client = transport.client();
        let mut starting = StartingRunner {
            handle: handle.clone(),
            task: Some(tokio::spawn(pool.runner.run())),
        };
        let me = if client.is_authorized().await.map_err(map_error)? {
            client.get_me().await.map_err(map_error)?
        } else {
            // Grammers replaces the full update state during bot_sign_in.
            // Never reset a recoverable cursor as a side effect of startup.
            require_fresh_sign_in(erased_session.updates_state().await)?;
            client
                .bot_sign_in(token, api_hash)
                .await
                .map_err(map_error)?
        };
        let bot_username = verified_bot_username(expected, me)?;
        let updates = Receiver::new(client.clone(), erased_session, pool.updates).await?;
        Ok(Self {
            transport: Arc::new(transport),
            bot_username,
            updates,
            peer_cache: session,
            pending: None,
            clock: Clock::new(),
            handle,
            runner: starting.task.take(),
        })
    }

    /// The public username (without `@`) observed when authenticating this bot.
    /// This is a startup snapshot; reading it makes no network request.
    pub fn bot_username(&self) -> Option<&str> {
        self.bot_username.as_deref()
    }

    /// Persist batch peers and business observations before exposing the updates.
    /// Repeated calls return the same batch until it has been acknowledged.
    pub async fn next_batch(&mut self) -> Result<&UpdateBatch, IngestionError> {
        Ok(&self.expose_pending().await?.batch)
    }

    async fn expose_pending(&mut self) -> Result<&mut PendingBatch, IngestionError> {
        if self.pending.is_none() {
            let (updates, users, chats) = self.updates.next().await?;
            let received_at_ms = self.clock.now();
            self.pending = Some(PendingBatch::new(
                UpdateBatch {
                    nonce: Uuid::new_v4(),
                    updates,
                    users,
                    chats,
                },
                received_at_ms,
            ));
        }
        let pending = self.pending.as_mut().expect("batch installed");
        if let BatchStage::Unexposed { next_observation } = &mut pending.stage {
            let start = if let Some(start) = *next_observation {
                start
            } else {
                Self::persist_batch_peers(self.peer_cache.as_ref(), &pending.batch).await?;
                0
            };
            for (index, (update, _)) in pending.batch.updates.iter().enumerate().skip(start) {
                if let tl::enums::Update::BotBusinessConnect(update) = update {
                    let tl::enums::BotBusinessConnection::Connection(connection) =
                        &update.connection;
                    // Keep the first observation not yet installed. Retrying
                    // a full business cache need not rewrite peers or replay
                    // observations that already succeeded.
                    *next_observation = Some(index);
                    self.transport.business.observe_update(connection.clone())?;
                }
            }
            pending.stage = BatchStage::Exposed;
        }
        Ok(pending)
    }

    /// Ingest every event before advancing Telegram's cursor. Retries keep the
    /// admitted prefix and the scope of any submission not yet confirmed.
    /// Once all events are durable, retries only write the checkpoint and
    /// return the recorded admission counts.
    pub async fn ingest_next(
        &mut self,
        normalizer: &Normalizer,
        ingress: &Ingress,
    ) -> Result<BatchAdmission, IngestionError> {
        self.ingest(normalizer, ingress, None).await
    }

    /// Use a resolver for topic callbacks and custom workflow/view ownership.
    /// Like `ingest_next`, a checkpoint retry does not resolve admitted events again.
    pub async fn ingest_next_routed(
        &mut self,
        normalizer: &Normalizer,
        ingress: &Ingress,
        resolver: &dyn ScopeResolver,
    ) -> Result<BatchAdmission, IngestionError> {
        self.ingest(normalizer, ingress, Some(resolver)).await
    }

    /// Supervise durable ingestion on this connection until cancellation or a
    /// terminal error. Retries keep pending batches and checkpoints in place.
    /// This borrows the connection; the caller still drains and shuts it down.
    pub async fn run(
        &mut self,
        normalizer: &Normalizer,
        ingress: &Ingress,
        cancel: &CancellationToken,
    ) -> Result<(), IngestionError> {
        supervise_ingestion(cancel, self.clock.clone(), async || {
            self.ingest(normalizer, ingress, None).await
        })
        .await
    }

    /// Supervise durable ingestion with an application scope resolver.
    pub async fn run_routed(
        &mut self,
        normalizer: &Normalizer,
        ingress: &Ingress,
        resolver: &dyn ScopeResolver,
        cancel: &CancellationToken,
    ) -> Result<(), IngestionError> {
        supervise_ingestion(cancel, self.clock.clone(), async || {
            self.ingest(normalizer, ingress, Some(resolver)).await
        })
        .await
    }

    async fn ingest(
        &mut self,
        normalizer: &Normalizer,
        ingress: &Ingress,
        resolver: Option<&dyn ScopeResolver>,
    ) -> Result<BatchAdmission, IngestionError> {
        let bot = self.transport.bot();
        if normalizer.bot() != bot {
            return Err(TransportError::Invalid("normalizer belongs to another bot".into()).into());
        }
        let pending = self.expose_pending().await?;
        if matches!(pending.stage, BatchStage::Exposed) {
            pending.stage = BatchStage::Ingesting {
                admission: BatchAdmission::default(),
                projection: BatchProjection::new(&pending.batch),
                in_flight_scope: None,
            };
        }
        if let BatchStage::Ingesting {
            admission,
            projection,
            in_flight_scope,
        } = &mut pending.stage
        {
            let batch = &pending.batch;
            for index in admission.accepted + admission.duplicates..batch.updates.len() {
                let mut envelope = normalizer.normalize_with_projection(
                    batch,
                    index,
                    pending.received_at_ms,
                    projection.as_mut(),
                )?;
                if let Some(scope) = in_flight_scope {
                    envelope.scope.clone_from(scope);
                } else {
                    envelope = resolve_scope(envelope, resolver, bot)
                        .await
                        .map_err(|error| match error {
                            ResolveScopeError::Resolver(error) => IngestionError::from(error),
                            ResolveScopeError::WrongBot => {
                                IngestionError::Transport(TransportError::Invalid(
                                    "event scope belongs to another bot".into(),
                                ))
                            }
                        })?;
                }
                let result = ingress
                    .submit_before(envelope, None, |scope| {
                        // Only a submission that passed inbox validation can
                        // commit without acknowledgement. Pin its partition.
                        in_flight_scope.get_or_insert_with(|| scope.clone());
                    })
                    .await?;
                match result {
                    Admission::Accepted => admission.accepted += 1,
                    Admission::Duplicate => admission.duplicates += 1,
                }
                *in_flight_scope = None;
            }
            // Keep the completed admission before awaiting a fallible cursor write.
            pending.stage = BatchStage::Admitted(std::mem::take(admission));
        }
        Ok(self
            .acknowledge_pending()
            .await?
            .expect("managed ingestion completed admission"))
    }

    /// Acknowledge only after durable ingestion. A failed write leaves the batch
    /// available for retry, and the Telegram cursor never advances on shutdown alone.
    /// A batch being managed by `ingest_next` or `run` must finish admission
    /// through a managed ingestion method before it can be acknowledged.
    pub async fn acknowledge_batch(&mut self) -> Result<(), IngestionError> {
        self.acknowledge_pending().await.map(|_| ())
    }

    async fn acknowledge_pending(&mut self) -> Result<Option<BatchAdmission>, IngestionError> {
        let Some(pending) = &self.pending else {
            return Ok(None);
        };
        match pending.stage {
            BatchStage::Unexposed { .. } => {
                return Err(
                    TransportError::Invalid("update batch has not been exposed".into()).into(),
                );
            }
            BatchStage::Ingesting { .. } => {
                return Err(TransportError::Invalid(
                    "managed update batch admission is incomplete".into(),
                )
                .into());
            }
            BatchStage::Exposed | BatchStage::Admitted(_) => {}
        }
        self.updates.sync_update_state().await?;
        match self.pending.take().expect("batch still pending").stage {
            BatchStage::Admitted(result) => Ok(Some(result)),
            BatchStage::Exposed => Ok(None),
            BatchStage::Unexposed { .. } | BatchStage::Ingesting { .. } => {
                unreachable!("pending stage checked before checkpoint write")
            }
        }
    }

    async fn persist_batch_peers(
        cache: &dyn BatchPeerCache,
        batch: &UpdateBatch,
    ) -> Result<(), IngestionError> {
        // Leave malformed peers in the batch's raw evidence, but validate
        // addressability before projecting any cache metadata for them.
        let users = batch
            .users
            .iter()
            .filter_map(|user| cacheable_peer(Peer::User(user.id()), user));
        let chats = batch.chats.iter().filter_map(|chat| {
            use tl::enums::Chat as C;
            match chat {
                C::Empty(chat) => cacheable_peer(Peer::Group(chat.id), chat),
                C::Chat(chat) => cacheable_peer(Peer::Group(chat.id), chat),
                C::Forbidden(chat) => cacheable_peer(Peer::Group(chat.id), chat),
                C::Channel(channel) => cacheable_peer(Peer::Channel(channel.id), channel),
                C::ChannelForbidden(channel) => cacheable_peer(Peer::Channel(channel.id), channel),
                C::Community(community) => cacheable_peer(Peer::Channel(community.id), community),
                C::CommunityForbidden(community) => {
                    cacheable_peer(Peer::Channel(community.id), community)
                }
            }
        });
        let peers = users.chain(chats).collect::<Vec<_>>();
        if !peers.is_empty() {
            cache.cache_batch(peers).await?;
        }
        Ok(())
    }

    /// Stop the network runner after the application has drained. This never
    /// acknowledges pending input. A successful stop reports an unacknowledged
    /// batch separately from runner failures.
    pub async fn shutdown(mut self) -> Result<ShutdownOutcome, ShutdownError> {
        self.handle.quit();
        // Keep the handle owned by `self` across awaits so dropping the shutdown
        // future still aborts an unfinished runner.
        let result = if let Some(runner) = self.runner.as_mut() {
            match tokio::time::timeout(Duration::from_secs(10), &mut *runner).await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(_)) => Err(ShutdownError::RunnerFailed),
                Err(_) => {
                    runner.abort();
                    let _ = runner.await;
                    Err(ShutdownError::TimedOut)
                }
            }
        } else {
            Ok(())
        };
        self.runner.take();
        result?;
        Ok(if self.pending.is_some() {
            ShutdownOutcome::UnacknowledgedBatch
        } else {
            ShutdownOutcome::NoPendingBatch
        })
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if let Some(task) = self.runner.take() {
            self.handle.quit();
            task.abort();
            tracing::warn!("Telegram connection dropped before explicit shutdown finished");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rate::Deadline;

    #[tokio::test(start_paused = true)]
    async fn ingestion_retries_at_the_observed_flood_deadline() {
        let clock = Clock::new();
        let cancel = CancellationToken::new();
        let start = clock.now();
        let until = Deadline::from_millis(u128::from(start) + 5_000);
        let mut attempts = 0;
        let mut retried_at = 0;

        supervise_ingestion(&cancel, clock.clone(), async || {
            attempts += 1;
            match attempts {
                1 => sleep_full(Duration::from_secs(3)).await,
                2 => {
                    retried_at = clock.now();
                    assert!((start + 5_000..start + 6_000).contains(&retried_at));
                }
                3 => {
                    assert_eq!(clock.now(), retried_at);
                    cancel.cancel();
                    return Ok(BatchAdmission::default());
                }
                _ => unreachable!(),
            }
            Err(TransportError::FloodWait(until).into())
        })
        .await
        .unwrap();
        assert_eq!(attempts, 3);
    }
}
