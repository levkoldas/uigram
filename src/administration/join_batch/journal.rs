use super::{Batch, Command, DecisionResult, MAX_DECISIONS, Outcome, Snapshot, invalid};
use crate::{
    model::{BotId, Scope, Target},
    operation::{self, Status},
    store::{
        BatchSize, MAX_LOAD_BATCH, OperationId, PayloadSizeError, StateRow, StorageBudget, Store,
        StoreError, binary_payload_size, write_state,
    },
    transport::TransportError,
};
use std::{future::Future, sync::Arc};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
pub struct Config {
    pub operation: operation::Config,
    /// Compact encoded manifest bytes, independent of the per-item journal bound.
    pub max_manifest_bytes: usize,
    /// Maximum nonterminal items serviced by one call to `run`.
    pub steps_per_run: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            operation: operation::Config {
                max_bytes: 16 * 1024,
                ..Default::default()
            },
            max_manifest_bytes: 256 * 1024,
            steps_per_run: 32,
        }
    }
}
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error("join batch storage access cancelled")]
    Cancelled,
    #[error("join batch ID belongs to different immutable intent")]
    Conflict,
    #[error("join batch manifest does not exist")]
    Missing,
    /// None only during journal configuration. Child errors retain dispatch
    /// fences, retry deadlines and any outcome that could not be stored.
    #[error("join batch operation at {index:?}: {source}")]
    Operation {
        index: Option<usize>,
        #[source]
        source: operation::Error<Outcome>,
    },
}
impl Error {
    fn item(index: usize, source: operation::Error<Outcome>) -> Self {
        Self::Operation {
            index: Some(index),
            source,
        }
    }
}
/// Observations in manifest order, not an atomic snapshot of all records.
/// Inspecting never dispatches unfinished entries or infers results from membership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    pub batch: Batch,
    pub items: Vec<Option<Snapshot>>,
}
impl Progress {
    pub fn complete(&self) -> bool {
        !self.items.is_empty()
            && self.items.iter().all(|item| {
                matches!(
                    item,
                    Some(Snapshot {
                        status: Status::Confirmed { .. },
                        ..
                    })
                )
            })
    }
    pub fn acknowledged(&self) -> usize {
        self.items
            .iter()
            .filter(|item| {
                matches!(item,
            Some(Snapshot { status: Status::Confirmed { outcome }, .. })
            if matches!(outcome.result, DecisionResult::Acknowledged))
            })
            .count()
    }
    pub fn rejected(&self) -> usize {
        self.items
            .iter()
            .filter(|item| {
                matches!(item,
            Some(Snapshot { status: Status::Confirmed { outcome }, .. })
            if matches!(outcome.result, DecisionResult::Rejected(_)))
            })
            .count()
    }
}
enum ReadItems {
    Remaining,
    ConfirmedPrefix,
}

/// Each applicant shares the existing operation journal's atomic dispatch claim.
/// Concurrent runners cannot overtake an unfinished earlier item. No batch lease
/// expires into an automatic replay of an ambiguous RPC.
pub struct Journal {
    store: Arc<dyn Store>,
    items: operation::Journal<Command>,
    config: Config,
}
impl Journal {
    pub fn new(store: Arc<dyn Store>, config: Config) -> Result<Self, Error> {
        if config.max_manifest_bytes == 0
            || config.max_manifest_bytes > 1024 * 1024
            || config.steps_per_run == 0
            || config.steps_per_run > MAX_DECISIONS
            || config.operation.max_bytes < 16 * 1024
        {
            return Err(invalid("invalid join batch journal bounds").into());
        }
        let items =
            operation::Journal::new(store.clone(), config.operation.clone()).map_err(|source| {
                Error::Operation {
                    index: None,
                    source,
                }
            })?;
        Ok(Self {
            store,
            items,
            config,
        })
    }
    pub fn rate_controller(&self) -> &Arc<crate::rate::RateController> {
        self.items.rate_controller()
    }
    pub fn partition(bot: BotId, id: OperationId) -> Result<Scope, TransportError> {
        if bot.0 <= 0 || id.0.is_nil() {
            return Err(invalid("invalid join batch identity"));
        }
        Ok(Scope {
            bot,
            target: Target::Inline {
                id: format!("join-batch:{}", id.0),
            },
            owner: None,
            viewport: "join-batch".into(),
        })
    }
    async fn io<T, F>(
        &self,
        cancel: &CancellationToken,
        work: impl FnOnce(StorageBudget) -> F,
    ) -> Result<T, Error>
    where
        F: Future<Output = Result<T, Error>>,
    {
        let value = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            result = StorageBudget::run(
                self.config.operation.io_timeout,
                "join batch storage access timed out",
                work,
            ) => result?,
        };
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        Ok(value)
    }
    fn corrupt_manifest() -> StoreError {
        StoreError::Corrupt("invalid join batch manifest".into())
    }

    fn take_manifest(&self, record: StateRow) -> Result<Batch, StoreError> {
        let corrupt = Self::corrupt_manifest;
        let batch = record.state.join_batch.ok_or_else(corrupt)?;
        self.check_manifest_size(&batch).map_err(|_| corrupt())?;
        Ok(*batch)
    }

    fn check_manifest_size(&self, batch: &Batch) -> Result<usize, PayloadSizeError> {
        binary_payload_size(batch, self.config.max_manifest_bytes)
    }

    fn validate_manifest(batch: &Batch, bot: BotId, id: OperationId) -> Result<(), StoreError> {
        if batch.id != id || batch.validate(bot, batch.protocol).is_err() {
            return Err(Self::corrupt_manifest());
        }
        Ok(())
    }
    async fn load(
        &self,
        bot: BotId,
        id: OperationId,
        cancel: &CancellationToken,
    ) -> Result<Option<Batch>, Error> {
        let scope = Self::partition(bot, id)?;
        self.io(cancel, |_| async {
            let Some(record) = self.store.load_state(&scope).await? else {
                return Ok(None);
            };
            let batch = self.take_manifest(record)?;
            Self::validate_manifest(&batch, bot, id)?;
            Ok(Some(batch))
        })
        .await
    }
    /// Persist all authorized decisions before the first RPC. Reusing this ID
    /// requires exact equality, including protocol, target, decision and order.
    pub async fn register(&self, batch: &Batch, cancel: &CancellationToken) -> Result<(), Error> {
        batch.validate(batch.bot, batch.protocol)?;
        self.register_validated(batch, cancel).await.map(drop)
    }

    /// `Some` is the existing manifest; `None` means this call installed it.
    async fn register_validated(
        &self,
        batch: &Batch,
        cancel: &CancellationToken,
    ) -> Result<Option<Batch>, Error> {
        let scope = Self::partition(batch.bot, batch.id)?;
        self.io(cancel, |budget| async move {
            let mut proposal = None;
            for _ in 0..64 {
                let loaded = self.store.load_state(&scope).await?;
                budget.check()?;
                if cancel.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                if let Some(record) = loaded {
                    drop(proposal);
                    let stored = self.take_manifest(record)?;
                    if stored == *batch {
                        return Ok(Some(stored));
                    }
                    // Preserve corruption errors for invalid stored intent, rather
                    // than reporting a conflict with another authorized batch.
                    Self::validate_manifest(&stored, batch.bot, batch.id)?;
                    return Err(Error::Conflict);
                }
                let next = match &mut proposal {
                    Some(next) => next,
                    slot @ None => {
                        self.check_manifest_size(batch)
                            .map_err(|error| match error {
                                PayloadSizeError::TooLarge => StoreError::Capacity,
                                PayloadSizeError::TooDeep | PayloadSizeError::Encoding => {
                                    StoreError::Corrupt("join batch encoding failed".into())
                                }
                            })?;
                        let mut record = StateRow::default();
                        record.state.join_batch = Some(Box::new(batch.clone()));
                        slot.insert(record)
                    }
                };
                budget.check()?;
                if cancel.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                if write_state(self.store.as_ref(), &scope, None, next, None).await? {
                    return Ok(None);
                }
                tokio::task::yield_now().await;
            }
            Err(StoreError::Conflict.into())
        })
        .await
    }
    pub async fn inspect(
        &self,
        bot: BotId,
        id: OperationId,
        cancel: &CancellationToken,
    ) -> Result<Option<Progress>, Error> {
        let Some(batch) = self.load(bot, id, cancel).await? else {
            return Ok(None);
        };
        let mut items = Vec::with_capacity(batch.decisions.len());
        self.read_items(&batch, &mut items, ReadItems::Remaining, cancel)
            .await?;
        Ok(Some(Progress { batch, items }))
    }

    /// Read at most one bounded chunk of state bodies at once, and never use
    /// these observations for a dispatch claim.
    async fn read_items(
        &self,
        batch: &Batch,
        items: &mut Vec<Option<Snapshot>>,
        mode: ReadItems,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        let capacity = (batch.decisions.len() - items.len()).min(MAX_LOAD_BATCH);
        let mut scopes = Vec::with_capacity(capacity);
        let mut ids = [None; MAX_LOAD_BATCH];
        let mut batch_size = BatchSize::default();
        let confirmed_prefix = matches!(mode, ReadItems::ConfirmedPrefix);
        while items.len() < batch.decisions.len() {
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let start = items.len();
            let len = batch_size.count(batch.decisions.len() - start);
            for (offset, slot) in ids[..len].iter_mut().enumerate().skip(scopes.len()) {
                let index = start + offset;
                let id = Command::id_for(batch.id, index as u32);
                let scope = operation::Journal::<Command>::partition_id(batch.bot, id)
                    .map_err(|error| Error::item(index, error.into()))?;
                scopes.push(scope);
                *slot = Some(id);
            }
            let (count, records) = self
                .io(cancel, |budget| {
                    let batch_size = &mut batch_size;
                    let scopes = &scopes;
                    async move {
                        let check = || {
                            if cancel.is_cancelled() {
                                Err(Error::Cancelled)
                            } else {
                                budget.check().map_err(Error::from)
                            }
                        };
                        let mut pending = scopes.as_slice();
                        loop {
                            let (count, result) = batch_size
                                .load(pending, |keys| self.store.load_states(keys), check)
                                .await;
                            match result {
                                Err(Error::Store(error @ StoreError::Corrupt(_)))
                                    if confirmed_prefix =>
                                {
                                    if count == 1 {
                                        // A point read may omit this metadata.
                                        return Err(Error::item(start, error.into()));
                                    }
                                    // A bad later row must not prevent an earlier
                                    // item from running. Keep testing the earlier
                                    // half, under the original read deadline.
                                    check()?;
                                    pending = &pending[..count.div_ceil(2)];
                                }
                                result => return result.map(|records| (count, records)),
                            }
                        }
                    }
                })
                .await?;
            if records.len() != count {
                return Err(
                    StoreError::Corrupt("store returned a mismatched state batch".into()).into(),
                );
            }
            for (offset, record) in records.into_iter().enumerate() {
                let index = start + offset;
                tokio::task::consume_budget().await;
                if cancel.is_cancelled() {
                    return Err(Error::item(index, operation::Error::Cancelled));
                }
                let snapshot = if let Some(mut record) = record {
                    let id = ids[offset].expect("prepared item identity");
                    let snapshot = self
                        .items
                        .take_snapshot(&mut record, batch.bot, id)
                        .map_err(|error| Error::item(index, error.into()))?;
                    let command = &snapshot.command;
                    if command.batch_id != batch.id
                        || command.index as usize != index
                        || command.item != batch.decisions[index]
                    {
                        return Err(Error::item(index, operation::Error::Conflict));
                    }
                    Some(snapshot)
                } else {
                    None
                };
                if confirmed_prefix
                    && !matches!(
                        snapshot,
                        Some(Snapshot {
                            status: Status::Confirmed { .. },
                            ..
                        })
                    )
                {
                    return Ok(());
                }
                items.push(snapshot);
            }
            // A reduced read consumes only the front. Keep the suffix's keys
            // and derived IDs for the next read instead of rebuilding them.
            ids.copy_within(count..scopes.len(), 0);
            drop(scopes.drain(..count));
        }
        Ok(())
    }

    /// Resume explicitly, in manifest order, with one RPC per claimed item. Stops
    /// on the first nonterminal error. Confirmed rejections are terminal and let
    /// later items proceed. Cancellation stops this run, not future authorized runs.
    pub async fn run<T: operation::Transport<Command> + ?Sized>(
        &self,
        batch: &Batch,
        transport: &T,
        cancel: &CancellationToken,
    ) -> Result<Progress, Error> {
        batch.validate(transport.bot(), transport.protocol())?;
        let stored = self.register_validated(batch, cancel).await?;
        let manifest = stored.as_ref().unwrap_or(batch);
        let mut items = Vec::with_capacity(manifest.decisions.len());
        if stored.is_some() {
            // Confirmed items cannot change. Stop at the first unfinished item
            // and let execute_step freshly load and claim it before any RPC.
            self.read_items(manifest, &mut items, ReadItems::ConfirmedPrefix, cancel)
                .await?;
        }
        let mut steps = 0;
        while items.len() < manifest.decisions.len() && steps < self.config.steps_per_run {
            let index = items.len();
            let command = manifest.command(index).expect("validated manifest index");
            let (item, worked) = self
                .items
                .execute_step(transport, &command, cancel)
                .await
                .map_err(|error| Error::item(index, error))?;
            if cancel.is_cancelled() {
                return Err(Error::item(index, operation::Error::Cancelled));
            }
            steps += usize::from(worked);
            items.push(Some(item));
        }
        self.read_items(manifest, &mut items, ReadItems::Remaining, cancel)
            .await?;
        Ok(Progress {
            batch: stored.unwrap_or_else(|| batch.clone()),
            items,
        })
    }
    /// Quiesce the original attempt and supply authoritative evidence. A missing
    /// request or current membership does not prove this attempt's outcome.
    pub async fn resolve(
        &self,
        bot: BotId,
        id: OperationId,
        index: usize,
        attempt: OperationId,
        resolution: operation::Resolution<Outcome>,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, Error> {
        let batch = self.load(bot, id, cancel).await?.ok_or(Error::Missing)?;
        let command = batch
            .command(index)
            .ok_or_else(|| invalid("invalid join batch item index"))?;
        self.items
            .resolve(&command, attempt, resolution, cancel)
            .await
            .map_err(|e| Error::item(index, e))
    }
}
