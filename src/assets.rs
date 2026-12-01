//! Immutable media snapshots shared by every rendering adapter.
//!
//! The configured object store must outlive journaled screens. Memory is useful for
//! tests; local and cloud stores support restart recovery. Large writes require
//! a create-only copy and are not published until its destination is verified.
//! Configure lifecycle rules for incomplete multipart uploads and
//! `uigram/asset-staging/v1/` after process death. Published assets are never
//! deleted by this module.

use async_trait::async_trait;
mod callback_replies;
use bytes::Bytes;
pub use callback_replies::CallbackReplyTransport;
use futures_util::StreamExt;
use moka::ops::compute::{CompResult, Op};
use object_store::{MultipartUpload, ObjectStore, ObjectStoreExt, PutMode};
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    collections::BTreeMap,
    convert::Infallible,
    future::ready,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWrite, AsyncWriteExt, BufWriter},
    sync::{Notify, OnceCell, Semaphore},
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use crate::{
    asset::Reference,
    model::*,
    plan::{ActionBatch, ActionRef, EditKind, ProjectedMessage},
    receipt::{MediaPart, MediaReceipt, Protocol, ReusableMedia, SendReceipt, reusable_kind},
    store::OperationId,
    transport::{Capabilities, ScreenPreparation, Transport, TransportError},
    upload_cache::{Key, UploadCache, UploadTurn, UploadUse},
};

/// Use the same crate version and configured store in applications.
pub use object_store;
mod albums;
pub use albums::AlbumTransport;

const COPY_BUFFER: usize = 256 * 1024;
const PART_BYTES: usize = 5 * 1024 * 1024;
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(10);
type Result<T> = std::result::Result<T, TransportError>;
fn invalid(message: impl Into<String>) -> TransportError {
    TransportError::Invalid(message.into())
}
fn io_error(_: std::io::Error) -> TransportError {
    TransportError::Retryable("asset IO failed".into())
}

async fn read_file_buffer(
    input: &mut (impl AsyncRead + Unpin),
    buffer: &mut Vec<u8>,
) -> Result<usize> {
    loop {
        match input.read_buf(buffer).await {
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {
                tokio::task::consume_budget().await;
            }
            result => return result.map_err(io_error),
        }
    }
}

fn store_error(error: object_store::Error) -> TransportError {
    match error {
        object_store::Error::NotFound { .. } => invalid("stored asset is missing"),
        object_store::Error::PermissionDenied { .. }
        | object_store::Error::Unauthenticated { .. } => {
            TransportError::Forbidden("asset store denied access".into())
        }
        object_store::Error::NotSupported { .. } | object_store::Error::NotImplemented { .. } => {
            TransportError::Unsupported(
                "asset store does not support the requested operation".into(),
            )
        }
        _ => TransportError::Retryable("asset store IO failed".into()),
    }
}

async fn cancellable_preparation<T>(
    cancel: &CancellationToken,
    work: impl Future<Output = Result<T>>,
    reason: &'static str,
) -> Result<T> {
    let cancelled = || TransportError::Retryable(reason.into());
    let prepared = tokio::select! { biased;
        _ = cancel.cancelled() => return Err(cancelled()),
        result = work => result?,
    };
    // Successful preparation can coincide with cancellation in the same
    // poll. It no longer authorizes dispatch; preserve definite errors above.
    if cancel.is_cancelled() {
        return Err(cancelled());
    }
    Ok(prepared)
}

#[derive(Debug, Clone)]
pub struct Limits {
    pub max_asset_bytes: u64,
    pub max_plan_bytes: u64,
    pub max_sources: usize,
    /// Bounds active snapshot/materialization operations, including temporary files
    /// retained through upload requests. Cached Telegram references use no slot;
    /// configure transport concurrency/rate limits separately.
    pub concurrency: usize,
    /// Best-effort weighted temporary-file cache budget, separate from active
    /// snapshots. Entries cost at least 1 KiB and must fit a `u32` weight.
    pub cache_bytes: u64,
    /// Temporary directories are private; files retain their original presentation name.
    pub spool_directory: Option<PathBuf>,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_asset_bytes: 2_000_000_000,
            max_plan_bytes: 4_000_000_000,
            max_sources: 64,
            concurrency: 2,
            cache_bytes: 64 * 1024 * 1024,
            spool_directory: None,
        }
    }
}

/// Content-addressed bytes, separate from Telegram's expiring upload references.
pub struct Assets {
    namespace: String,
    store: Arc<dyn ObjectStore>,
    limits: Limits,
    slots: Semaphore,
    cleanup_slots: Arc<Semaphore>,
    cache: moka::future::Cache<Reference, Arc<Snapshot>>,
    // Coalesce in-flight reads and hand verified imports to those readers.
    loads: Loads,
}

impl Assets {
    pub fn new(namespace: impl Into<String>, store: Arc<dyn ObjectStore>) -> Result<Self> {
        let namespace = namespace.into();
        crate::asset::validate_namespace(&namespace).map_err(invalid)?;
        let limits = Limits::default();
        Ok(Self {
            namespace,
            store,
            slots: Semaphore::new(limits.concurrency),
            cleanup_slots: Arc::new(Semaphore::new(limits.concurrency)),
            cache: cache(limits.cache_bytes),
            loads: Loads::default(),
            limits,
        })
    }
    pub fn with_limits(mut self, limits: Limits) -> Result<Self> {
        if limits.max_asset_bytes == 0
            || limits.max_plan_bytes < limits.max_asset_bytes
            || limits.max_sources == 0
            || limits.concurrency == 0
            || limits.concurrency > Semaphore::MAX_PERMITS
        {
            return Err(invalid("invalid asset limits"));
        }
        self.slots = Semaphore::new(limits.concurrency);
        self.cleanup_slots = Arc::new(Semaphore::new(limits.concurrency));
        self.cache = cache(limits.cache_bytes);
        self.limits = limits;
        Ok(self)
    }
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// Snapshot a regular file. Files up to 5 MiB do not require a local spool;
    /// cache warming remains best-effort for these files.
    pub async fn import_file(&self, path: &Path) -> Result<Reference> {
        self.import_file_bounded(path, self.limits.max_asset_bytes, MediaPart::Main)
            .await
    }

    async fn import_file_bounded(
        &self,
        path: &Path,
        remaining: u64,
        part: MediaPart,
    ) -> Result<Reference> {
        let mut limit = remaining.min(self.limits.max_asset_bytes);
        if part == MediaPart::Thumbnail {
            limit = limit.min(crate::media_options::THUMBNAIL_LIMIT - 1);
        }
        let filename = path
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| invalid("asset path needs a UTF-8 filename"))?;
        crate::asset::validate_filename(filename).map_err(invalid)?;
        let _slot = self
            .slots
            .acquire()
            .await
            .map_err(|_| invalid("asset store closed"))?;
        let (input, length) = crate::local_file::open_regular(path.to_owned())
            .await
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied => {
                    invalid("asset source cannot be opened")
                }
                std::io::ErrorKind::InvalidInput => invalid("asset source must be a regular file"),
                _ => io_error(error),
            })?;
        if length > limit {
            return Err(invalid("asset source is not a bounded regular file"));
        }
        self.import_reader(input, filename, length, part).await
    }

    /// Publish immutable bytes. Local cache warming is not required for import.
    pub async fn import_bytes(&self, bytes: Bytes, filename: &str) -> Result<Reference> {
        crate::asset::validate_filename(filename).map_err(invalid)?;
        let size = bytes.len() as u64;
        if size > self.limits.max_asset_bytes {
            return Err(invalid("asset exceeds size limit"));
        }
        let _slot = self
            .slots
            .acquire()
            .await
            .map_err(|_| invalid("asset store closed"))?;
        self.publish_bytes(bytes, filename).await
    }

    async fn publish_bytes(&self, bytes: Bytes, filename: &str) -> Result<Reference> {
        let size = bytes.len() as u64;
        let mut hash = Sha256::new();
        for chunk in bytes.chunks(COPY_BUFFER) {
            tokio::task::consume_budget().await;
            hash.update(chunk);
        }
        let reference = Reference {
            namespace: self.namespace.clone(),
            sha256: hash.finalize().into(),
            size,
            filename: filename.into(),
        };
        let warm = (can_retain(size, self.limits.cache_bytes)
            && !self.cache.contains_key(&reference))
        .then(|| bytes.clone());
        self.store_snapshot(&reference, SnapshotParts::Bytes(bytes))
            .await?;
        if let Some(bytes) = warm
            && let Err(error) = self.warm_snapshot(&reference, &bytes).await
        {
            // The durable object is already verified. Leave checkout to
            // materialize it when local storage becomes available.
            tracing::warn!(%error, "could not warm asset snapshot cache");
        }
        Ok(reference)
    }

    async fn warm_snapshot(&self, reference: &Reference, bytes: &[u8]) -> Result<()> {
        self.cache_snapshot(reference, async {
            let (mut file, snapshot) = self.spool(&reference.filename).await?;
            file.write_all(bytes).await.map_err(io_error)?;
            file.flush().await.map_err(io_error)?;
            Ok(snapshot)
        })
        .await
    }

    async fn import_reader(
        &self,
        mut input: impl AsyncRead + Unpin,
        filename: &str,
        size: u64,
        part: MediaPart,
    ) -> Result<Reference> {
        if size <= PART_BYTES as u64 {
            // Preserve exact opened-length validation before publication,
            // without writing and rereading a temporary file for one put.
            let bound = size + 1;
            let mut input = input.take(bound);
            let mut bytes = Vec::with_capacity(bound as usize);
            // A fixed ceiling also avoids read_to_end's spare-capacity
            // reserve for tiny files. Account for immediately ready readers.
            while input.limit() != 0 {
                if read_file_buffer(&mut input, &mut bytes).await? == 0 {
                    break;
                }
                tokio::task::consume_budget().await;
            }
            drop(input);
            match (bytes.len() as u64).cmp(&size) {
                std::cmp::Ordering::Less => {
                    return Err(invalid("asset source ended before its opened length"));
                }
                std::cmp::Ordering::Greater => return Err(invalid("asset exceeds its byte limit")),
                std::cmp::Ordering::Equal => {}
            }
            if part == MediaPart::Thumbnail {
                crate::media_options::validate_thumbnail(&bytes)
                    .map_err(|error| invalid(error.to_string()))?;
            }
            return self.publish_bytes(bytes.into(), filename).await;
        }
        let (file, snapshot) = self.spool(filename).await?;
        let mut copy = HashCopy::new(Some(file), size);
        copy.read(&mut input).await?;
        drop(input);
        let sha256 = copy
            .finish(|_, copied| {
                if copied != size {
                    return Err(invalid("asset source ended before its opened length"));
                }
                Ok(())
            })
            .await?;
        let reference = Reference {
            namespace: self.namespace.clone(),
            sha256,
            size,
            filename: filename.into(),
        };
        self.store_snapshot(
            &reference,
            SnapshotParts::File {
                path: &snapshot.path,
                opened: None,
            },
        )
        .await?;
        if can_retain(size, self.limits.cache_bytes) {
            if let Some(cached) = self.cache.get(&reference).await {
                self.loads.offer(&reference, || cached);
            } else {
                let load = self.loads.join(&reference);
                self.publish_snapshot(&load, snapshot).await;
            }
        } else {
            // Share the multipart spool with active readers without retaining it.
            self.loads.offer(&reference, || Arc::new(snapshot));
        }
        Ok(reference)
    }

    async fn store_snapshot(
        &self,
        reference: &Reference,
        mut parts: SnapshotParts<'_>,
    ) -> Result<()> {
        let key = reference.path_in_namespace(&self.namespace);
        let size = reference.size;
        if size <= PART_BYTES as u64 {
            let bytes = parts.read(size as usize).await?;
            match self
                .store
                .put_opts(&key, bytes.into(), PutMode::Create.into())
                .await
            {
                Ok(_) => return Ok(()),
                Err(object_store::Error::AlreadyExists { .. }) => {
                    return self.verify_existing(&key, reference).await;
                }
                Err(error) => return Err(store_error(error)),
            }
        }
        // Check for an existing large object before sending any multipart parts.
        match self.store.get(&key).await {
            Ok(result) => return verify_large_publication(result, &key, reference).await,
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(store_error(error)),
        }
        // Cancelled imports can still have a begin, complete, copy or cleanup
        // request in flight. Don't park an active asset slot behind them.
        let cleanup_slot = self
            .cleanup_slots
            .clone()
            .try_acquire_owned()
            .map_err(|error| match error {
                tokio::sync::TryAcquireError::NoPermits => {
                    TransportError::Retryable("multipart asset publication is busy".into())
                }
                tokio::sync::TryAcquireError::Closed => invalid("asset store closed"),
            })?;
        let nonce = uuid::Uuid::new_v4().to_string();
        let staging = object_store::path::Path::from_iter([
            "uigram",
            "asset-staging",
            "v1",
            &self.namespace,
            &nonce,
        ]);
        // Creating the upload may itself be a remote write. Keep it bounded
        // and let the guard abort a late upload if the importer has left.
        let store = self.store.clone();
        let (staging, mut upload) = tokio::spawn(async move {
            let upload = store.put_multipart(&staging).await.map_err(store_error)?;
            let guard = UploadGuard {
                upload: Some(upload),
                cleanup_slot: Some(cleanup_slot),
                runtime: tokio::runtime::Handle::current(),
            };
            Ok::<_, TransportError>((staging, guard))
        })
        .await
        .map_err(|error| store_error(error.into()))??;
        let active = upload.upload.as_mut().expect("active upload");
        let mut left = size;
        while left != 0 {
            tokio::task::consume_budget().await;
            let length = left.min(PART_BYTES as u64) as usize;
            active
                .put_part(parts.read(length).await?.into())
                .await
                .map_err(store_error)?;
            left -= length as u64;
        }
        drop(parts);
        // A backend can finish completion or copy after its caller drops the
        // future. Keep those writes and any definite cleanup ordered, but make
        // the potentially long, read-only destination verification cancellable.
        let (key, staged) = tokio::spawn(upload.publish(self.store.clone(), staging, key))
            .await
            .map_err(|error| store_error(error.into()))??;
        // Some providers acknowledge a copy before it finishes. Leave staging
        // to lifecycle expiry unless the destination verifies end to end.
        let result = match self.store.get(&key).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Err(copy_unconfirmed()),
            Err(error) => return Err(store_error(error)),
        };
        verify_large_publication(result, &key, reference).await?;
        let Some(staged) = staged else {
            return Ok(());
        };
        tokio::spawn(staged.remove(self.store.clone()))
            .await
            .map_err(|error| store_error(error.into()))
    }

    async fn publish_snapshot<'a>(
        &self,
        load: &'a Load<'_>,
        snapshot: Snapshot,
    ) -> &'a Arc<Snapshot> {
        // The verified file is usable even if a byte import is still warming.
        let snapshot = load.result.publish(|| Arc::new(snapshot));
        let result = self
            .cache
            .entry_by_ref(load.reference)
            .and_try_compute_if_nobody_else(|entry| {
                ready(Ok::<_, Infallible>(if entry.is_some() {
                    Op::Nop
                } else {
                    Op::Put(snapshot.clone())
                }))
            })
            .await
            .unwrap();
        if matches!(result, CompResult::Inserted(_)) {
            self.cache.run_pending_tasks().await;
        }
        snapshot
    }

    // Only one byte import warms the file at a time. If a read was already
    // in flight, let its verified snapshot finish warming instead.
    async fn cache_snapshot(
        &self,
        reference: &Reference,
        create: impl Future<Output = Result<Snapshot>> + Send,
    ) -> Result<()> {
        if let Some(snapshot) = self.cache.get(reference).await {
            self.loads.offer(reference, || snapshot);
            return Ok(());
        }
        let result = self
            .cache
            .entry_by_ref(reference)
            .and_try_compute_with(async move |entry| {
                if let Some(entry) = entry {
                    self.loads.offer(reference, || entry.value().clone());
                    return Ok(Op::Nop);
                }
                let snapshot = if let Some(active) = self.loads.active(reference) {
                    tokio::select! {
                        biased;
                        snapshot = active.wait_for_publication() => snapshot.clone(),
                        result = create => {
                            let snapshot = result?;
                            active.publish(|| Arc::new(snapshot)).clone()
                        },
                    }
                } else {
                    Arc::new(create.await?)
                };
                Ok::<_, TransportError>(Op::Put(snapshot))
            })
            .await?;
        if let CompResult::Inserted(entry) = result {
            // Catch readers that joined after the initializer looked up the
            // in-flight read but before the cache entry became visible.
            self.loads.offer(reference, || entry.into_value());
            self.cache.run_pending_tasks().await;
        }
        Ok(())
    }

    fn check(&self, reference: &Reference) -> Result<()> {
        reference.validate().map_err(invalid)?;
        if reference.namespace != self.namespace {
            return Err(invalid("asset belongs to another store namespace"));
        }
        if reference.size > self.limits.max_asset_bytes {
            return Err(invalid("asset exceeds size limit"));
        }
        Ok(())
    }

    /// Validate the complete object against the reference with one GET, bypassing
    /// the snapshot cache. Verification never writes a file and works even when
    /// the configured spool directory does not exist. No Telegram request occurs.
    pub async fn verify(&self, reference: &Reference) -> Result<()> {
        self.check(reference)?;
        let _slot = self
            .slots
            .acquire()
            .await
            .map_err(|_| invalid("asset store closed"))?;
        let key = reference.path_in_namespace(&self.namespace);
        self.verify_existing(&key, reference).await
    }

    async fn verify_existing(
        &self,
        key: &object_store::path::Path,
        reference: &Reference,
    ) -> Result<()> {
        let result = self.store.get(key).await.map_err(store_error)?;
        verify_payload(sized_payload(result, key, reference.size)?, reference, None).await
    }

    /// Release cached temporary files. Active transfers keep their own references.
    pub async fn clear_cache(&self) {
        self.cache.invalidate_all();
        self.cache.run_pending_tasks().await;
    }

    /// Materialize a verified immutable upload snapshot. Keep the lease alive
    /// until the request finishes; its permit bounds active materializations.
    /// The path is private temporary data and must not be modified by callers.
    pub async fn checkout(&self, reference: &Reference) -> Result<Lease<'_>> {
        self.check(reference)?;
        let permit = self
            .slots
            .acquire()
            .await
            .map_err(|_| invalid("asset store closed"))?;
        let snapshot = self.materialize_checked(reference).await?;
        Ok(Lease {
            snapshot,
            _permit: permit,
        })
    }

    async fn materialize_checked(&self, reference: &Reference) -> Result<Arc<Snapshot>> {
        let retain = can_retain(reference.size, self.limits.cache_bytes);
        if retain && let Some(snapshot) = self.cache.get(reference).await {
            return Ok(snapshot);
        }
        let load = self.loads.join(reference);
        let loaded = load
            .result
            .checkout
            .get_or_init(|| async {
                // An import may have completed before we joined the load.
                if retain && let Some(snapshot) = self.cache.get(reference).await {
                    return Ok(load.result.publish(|| snapshot).clone());
                }
                // An independent verified import can satisfy every waiter,
                // even while this checkout's GET or body is still pending.
                let downloaded = tokio::select! {
                    biased;
                    snapshot = load.result.wait_for_publication() => return Ok(snapshot.clone()),
                    result = self.download_snapshot(reference) => result,
                };
                if let Some(snapshot) = load.result.published.get() {
                    return Ok(snapshot.clone());
                }
                let downloaded = downloaded?;
                if retain {
                    Ok(self.publish_snapshot(&load, downloaded).await.clone())
                } else {
                    Ok(load.result.publish(|| Arc::new(downloaded)).clone())
                }
            })
            .await;
        // An import can win after the initializer observed a failed GET,
        // while other callers are still waiting on the same load.
        if loaded.is_err()
            && let Some(snapshot) = load.result.published.get()
        {
            return Ok(snapshot.clone());
        }
        loaded.clone()
    }

    async fn download_snapshot(&self, reference: &Reference) -> Result<Snapshot> {
        let key = reference.path_in_namespace(&self.namespace);
        // A sequential cloud read needs one GET, not a range request per buffer.
        let result = self.store.get(&key).await.map_err(store_error)?;
        let payload = sized_payload(result, &key, reference.size)?;
        let (file, snapshot) = self.spool(&reference.filename).await?;
        verify_payload(payload, reference, Some(file)).await?;
        Ok(snapshot)
    }

    async fn spool(&self, filename: &str) -> Result<(tokio::fs::File, Snapshot)> {
        let root = self.limits.spool_directory.clone();
        let filename = filename.to_owned();
        // Create the directory and file in one blocking job. If cancelled,
        // no detached file creation can race deletion of its parent directory.
        let (file, snapshot) = AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
            let mut builder = tempfile::Builder::new();
            builder.prefix("uigram-asset-");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                builder.permissions(std::fs::Permissions::from_mode(0o700));
            }
            let directory = match root {
                Some(root) => builder.tempdir_in(root),
                None => builder.tempdir(),
            }?;
            let path = directory.path().join(filename);
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let file = options.open(&path)?;
            Ok((
                file,
                Snapshot {
                    _directory: directory,
                    path,
                },
            ))
        }))
        .await
        .map_err(|_| invalid("asset spool worker failed"))?
        .map_err(io_error)?;
        Ok((tokio::fs::File::from_std(file), snapshot))
    }
}

fn sized_payload(
    result: object_store::GetResult,
    key: &object_store::path::Path,
    size: u64,
) -> Result<object_store::GetResultPayload> {
    if &result.meta.location != key {
        return Err(invalid("asset store returned a different object key"));
    }
    if result.meta.size != size || result.range != (0..size) {
        return Err(invalid(
            "stored asset size does not match its journaled identity",
        ));
    }
    Ok(result.payload)
}

fn copy_unconfirmed() -> TransportError {
    TransportError::Retryable("asset copy has not been confirmed".into())
}

async fn verify_large_publication(
    result: object_store::GetResult,
    key: &object_store::path::Path,
    reference: &Reference,
) -> Result<()> {
    // A pending server-side copy can present an empty destination, including
    // during a subsequent import. Do not publish or start another copy.
    if result.meta.size == 0 && result.range == (0..0) && &result.meta.location == key {
        return Err(copy_unconfirmed());
    }
    verify_payload(sized_payload(result, key, reference.size)?, reference, None).await
}

struct Snapshot {
    _directory: tempfile::TempDir,
    path: PathBuf,
}

#[derive(Default)]
struct LoadCell {
    checkout: OnceCell<Result<Arc<Snapshot>>>,
    published: OnceLock<Arc<Snapshot>>,
    publication: Notify,
}

impl LoadCell {
    fn publish(&self, make: impl FnOnce() -> Arc<Snapshot>) -> &Arc<Snapshot> {
        let mut published = false;
        let snapshot = self.published.get_or_init(|| {
            let snapshot = make();
            published = true;
            snapshot
        });
        if published {
            self.publication.notify_waiters();
        }
        snapshot
    }

    async fn wait_for_publication(&self) -> &Arc<Snapshot> {
        // Register before checking so notify_waiters cannot race this read.
        let notified = self.publication.notified();
        if let Some(snapshot) = self.published.get() {
            return snapshot;
        }
        notified.await;
        self.published
            .get()
            .expect("snapshot publication precedes notification")
    }
}

#[derive(Default)]
struct Loads(Mutex<BTreeMap<Reference, ActiveLoad>>);

struct ActiveLoad {
    result: Arc<LoadCell>,
    users: usize,
}

struct Load<'a> {
    registry: &'a Loads,
    reference: &'a Reference,
    result: Arc<LoadCell>,
}

impl Loads {
    fn active(&self, reference: &Reference) -> Option<Arc<LoadCell>> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(reference)
            .map(|active| active.result.clone())
    }

    fn offer(&self, reference: &Reference, make: impl FnOnce() -> Arc<Snapshot>) {
        if let Some(result) = self.active(reference) {
            result.publish(make);
        }
    }

    fn join<'a>(&'a self, reference: &'a Reference) -> Load<'a> {
        let mut active = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let result = if let Some(load) = active.get_mut(reference) {
            load.users += 1;
            load.result.clone()
        } else {
            let result = Arc::new(LoadCell::default());
            active.insert(
                reference.clone(),
                ActiveLoad {
                    result: result.clone(),
                    users: 1,
                },
            );
            result
        };
        Load {
            registry: self,
            reference,
            result,
        }
    }
}

impl Drop for Load<'_> {
    fn drop(&mut self) {
        let mut active = self.registry.0.lock().unwrap_or_else(|e| e.into_inner());
        let load = active
            .get_mut(self.reference)
            .expect("an active load owns a registration");
        load.users -= 1;
        if load.users == 0 {
            // Drop the cell (and its snapshot) outside the registry lock.
            // No completed load remains registered after its last caller leaves.
            active.remove(self.reference);
        }
    }
}

enum SnapshotParts<'a> {
    Bytes(Bytes),
    File {
        path: &'a Path,
        opened: Option<tokio::fs::File>,
    },
}
impl SnapshotParts<'_> {
    async fn read(&mut self, length: usize) -> Result<Bytes> {
        match self {
            Self::Bytes(bytes) => Ok(bytes.split_to(length)),
            Self::File { path, opened } => {
                let file = match opened {
                    Some(file) => file,
                    slot @ None => {
                        slot.insert(tokio::fs::File::open(*path).await.map_err(io_error)?)
                    }
                };
                let mut part = Vec::with_capacity(length);
                let mut reader = file.take(length as u64);
                while reader.limit() != 0 {
                    if read_file_buffer(&mut reader, &mut part).await? == 0 {
                        return Err(io_error(std::io::ErrorKind::UnexpectedEof.into()));
                    }
                }
                Ok(part.into())
            }
        }
    }
}

/// One admission slot for all local files in a plan/request, acquired only if
/// cache substitution leaves a stored source to materialize. Field order releases
/// active snapshots before the permit. The spool cache may retain its own copies.
/// The wrapper has already budgeted and validated every stored reference in
/// the original action or command, including ones replaced by cache hits.
struct Materialization<'a> {
    snapshots: BTreeMap<Reference, Arc<Snapshot>>,
    slot: Option<tokio::sync::SemaphorePermit<'a>>,
    assets: &'a Assets,
}
impl<'a> Materialization<'a> {
    fn new(assets: &'a Assets) -> Self {
        Self {
            snapshots: BTreeMap::new(),
            slot: None,
            assets,
        }
    }
    async fn replace_stored(&mut self, source: &mut MediaSource) -> Result<()> {
        let MediaSource::Stored(reference) = source else {
            return Ok(());
        };
        if let Some(snapshot) = self.snapshots.get(reference) {
            *source = MediaSource::File(snapshot.path.clone());
            return Ok(());
        }
        if self.slot.is_none() {
            self.slot = Some(
                self.assets
                    .slots
                    .acquire()
                    .await
                    .map_err(|_| invalid("asset store closed"))?,
            );
        }
        let snapshot = self.assets.materialize_checked(reference).await?;
        let path = MediaSource::File(snapshot.path.clone());
        let MediaSource::Stored(reference) = std::mem::replace(source, path) else {
            unreachable!("source was a stored reference");
        };
        self.snapshots.insert(reference, snapshot);
        Ok(())
    }
    async fn replace_media_sources(&mut self, media: &mut Media) -> Result<()> {
        for source in media.sources_mut() {
            self.replace_stored(source).await?;
        }
        Ok(())
    }

    async fn replace_message_sources(&mut self, message: &mut Message) -> Result<()> {
        for media in message.content.media_items_mut_if(contains_stored) {
            self.replace_media_sources(media).await?;
        }
        Ok(())
    }
}

/// A verified snapshot held independently from the cache. Dropping a lease
/// releases admission; cache policy controls any remaining temporary-file retention.
pub struct Lease<'a> {
    snapshot: Arc<Snapshot>,
    _permit: tokio::sync::SemaphorePermit<'a>,
}
impl Lease<'_> {
    pub fn path(&self) -> &Path {
        &self.snapshot.path
    }
}
impl std::fmt::Debug for Lease<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AssetLease").finish_non_exhaustive()
    }
}

fn snapshot_weight(size: u64) -> u64 {
    size.max(1024)
}

fn can_retain(size: u64, capacity: u64) -> bool {
    let weight = snapshot_weight(size);
    weight <= capacity && weight <= u64::from(u32::MAX)
}

fn cache(capacity: u64) -> moka::future::Cache<Reference, Arc<Snapshot>> {
    moka::future::Cache::builder()
        .max_capacity(capacity)
        .weigher(|reference: &Reference, _: &Arc<Snapshot>| {
            u32::try_from(snapshot_weight(reference.size)).expect("admitted snapshot weight")
        })
        .time_to_idle(Duration::from_secs(600))
        .build()
}

async fn verify_payload(
    payload: object_store::GetResultPayload,
    reference: &Reference,
    output: Option<tokio::fs::File>,
) -> Result<()> {
    let check = |digest: &[u8; 32], size| {
        if *digest != reference.sha256 || size != reference.size {
            return Err(invalid("stored asset checksum mismatch"));
        }
        Ok(())
    };
    match payload {
        #[cfg(not(target_arch = "wasm32"))]
        object_store::GetResultPayload::File(file, _) => {
            let mut copy = HashCopy::new(output, reference.size);
            let mut reader = tokio::fs::File::from_std(file);
            reader
                .seek(std::io::SeekFrom::Start(0))
                .await
                .map_err(io_error)?;
            copy.read(&mut reader).await?;
            drop(reader);
            copy.finish(check).await?;
        }
        object_store::GetResultPayload::Stream(mut stream) => {
            let mut next = stream.next().await.transpose().map_err(store_error)?;
            let output = output.map(|file| {
                // Batch fragmented responses; an already complete first
                // chunk (or EOF) needs no additional write buffer.
                let capacity = if next
                    .as_ref()
                    .is_none_or(|chunk| chunk.len() as u64 >= reference.size)
                {
                    0
                } else {
                    reference.size.min(COPY_BUFFER as u64) as usize
                };
                BufWriter::with_capacity(capacity, file)
            });
            let mut copy = HashCopy::new(output, reference.size);
            while let Some(chunk) = next {
                copy.push(&chunk).await?;
                drop(chunk);
                next = stream.next().await.transpose().map_err(store_error)?;
            }
            // The stream may own a backend request permit even after EOF.
            drop(stream);
            copy.finish(check).await?;
        }
    }
    Ok(())
}

struct HashCopy<W> {
    output: Option<W>,
    hash: Sha256,
    count: u64,
    limit: u64,
}

impl<W: AsyncWrite + Unpin> HashCopy<W> {
    fn new(output: Option<W>, limit: u64) -> Self {
        Self {
            output,
            hash: Sha256::new(),
            count: 0,
            limit,
        }
    }

    async fn read(&mut self, input: &mut (impl AsyncRead + Unpin)) -> Result<()> {
        // One extra byte distinguishes EOF at the bound from a growing file.
        let bound = (self.limit - self.count).saturating_add(1);
        let mut input = input.take(bound);
        let mut buffer = Vec::with_capacity(bound.min(COPY_BUFFER as u64) as usize);
        while read_file_buffer(&mut input, &mut buffer).await? != 0 {
            self.push(&buffer).await?;
            buffer.clear();
        }
        Ok(())
    }

    async fn push(&mut self, chunk: &[u8]) -> Result<()> {
        self.count = self
            .count
            .checked_add(chunk.len() as u64)
            .filter(|n| *n <= self.limit)
            .ok_or_else(|| invalid("asset exceeds its byte limit"))?;
        // Check the whole chunk before hashing or writing any of it. In-memory
        // stores can deliver an entire object in one immediately ready chunk.
        if chunk.is_empty() {
            tokio::task::consume_budget().await;
        }
        for part in chunk.chunks(COPY_BUFFER) {
            self.hash.update(part);
            if let Some(output) = &mut self.output {
                output.write_all(part).await.map_err(io_error)?;
            }
            tokio::task::consume_budget().await;
        }
        Ok(())
    }

    async fn finish(
        mut self,
        check: impl FnOnce(&[u8; 32], u64) -> Result<()>,
    ) -> Result<[u8; 32]> {
        let digest = self.hash.finalize().into();
        check(&digest, self.count)?;
        if let Some(output) = &mut self.output {
            output.flush().await.map_err(io_error)?;
        }
        Ok(digest)
    }
}

// Cancellation drops the upload future before this guard; abort owns no active part
// future. A process crash still requires the store's incomplete-upload lifecycle rule.
struct UploadGuard {
    upload: Option<Box<dyn MultipartUpload>>,
    cleanup_slot: Option<tokio::sync::OwnedSemaphorePermit>,
    runtime: tokio::runtime::Handle,
}

struct StagedCopy {
    path: object_store::path::Path,
    _cleanup_slot: tokio::sync::OwnedSemaphorePermit,
}

impl StagedCopy {
    async fn remove(self, store: Arc<dyn ObjectStore>) {
        remove_staged(store.as_ref(), &self.path).await;
    }
}

impl UploadGuard {
    async fn publish(
        mut self,
        store: Arc<dyn ObjectStore>,
        staging: object_store::path::Path,
        key: object_store::path::Path,
    ) -> Result<(object_store::path::Path, Option<StagedCopy>)> {
        let upload = self.upload.as_mut().expect("active upload");
        if let Err(error) = upload.complete().await {
            abort_upload(self.upload.take().expect("active upload")).await;
            remove_staged(store.as_ref(), &staging).await;
            return Err(store_error(error));
        }
        self.upload = None;

        let result = match store.copy_if_not_exists(&staging, &key).await {
            Ok(()) => {
                let staged = StagedCopy {
                    path: staging,
                    _cleanup_slot: self.cleanup_slot.take().expect("active cleanup slot"),
                };
                return Ok((key, Some(staged)));
            }
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => Ok((key, None)),
            Err(object_store::Error::NotFound { .. }) => Err(TransportError::Retryable(
                "staged asset disappeared before publication".into(),
            )),
            Err(
                error @ (object_store::Error::NotSupported { .. }
                | object_store::Error::NotImplemented { .. }),
            ) => Err(store_error(error)),
            // An ambiguous copy may still read staging. Let lifecycle expiry
            // collect it without interrupting the backend.
            Err(error) => return Err(store_error(error)),
        };
        remove_staged(store.as_ref(), &staging).await;
        result
    }
}

async fn remove_staged(store: &dyn ObjectStore, staging: &object_store::path::Path) {
    if !matches!(
        tokio::time::timeout(CLEANUP_TIMEOUT, store.delete(staging)).await,
        Ok(Ok(()) | Err(object_store::Error::NotFound { .. }))
    ) {
        tracing::warn!("could not remove staged asset");
    }
}

async fn abort_upload(mut upload: Box<dyn MultipartUpload>) {
    if !matches!(
        tokio::time::timeout(CLEANUP_TIMEOUT, upload.abort()).await,
        Ok(Ok(()) | Err(object_store::Error::NotFound { .. }))
    ) {
        tracing::warn!("could not abort asset multipart upload");
    }
}

impl Drop for UploadGuard {
    fn drop(&mut self) {
        if let Some(upload) = self.upload.take() {
            let cleanup_slot = self.cleanup_slot.take();
            self.runtime.spawn(async move {
                // Keep admission bounded even after the caller's future is dropped.
                let _cleanup_slot = cleanup_slot;
                abort_upload(upload).await;
            });
        }
    }
}

/// Wrap either Telegram adapter to snapshot file/byte sources before the engine's
/// intent commit and resolve verified snapshots for subsequent sends and edits.
pub struct AssetTransport {
    inner: Arc<dyn Transport>,
    assets: Arc<Assets>,
    uploads: Arc<UploadCache>,
}

struct DispatchAssets<'a> {
    materialization: Materialization<'a>,
    _uploads: Vec<UploadTurn<'a>>,
}

struct Binding<'a> {
    position: MediaPosition<'a>,
    video: bool,
    part: MediaPart,
    key: Key,
    kind: MediaKind,
    observed: Option<UploadUse<'a>>,
}
impl Binding<'_> {
    fn apply_cached(&self, media: &mut Media, cached: &ReusableMedia) {
        let source = cached.source();
        if self.part == MediaPart::Cover {
            media.options.cover = Some(source);
        } else if self.video {
            media.live_photo_video = Some(source);
            media.options.native = Default::default();
        } else {
            media.source = source;
            media.filename = None;
            media.options.thumbnail = None;
            media.options.supports_streaming = None;
            media.options.attached_stickers.clear();
            if media.kind != MediaKind::LivePhoto {
                media.options.native = Default::default();
            }
        }
    }
}

#[derive(Default)]
struct Budget {
    bytes: u64,
    sources: usize,
    has_stored: bool,
    needs_freezing: bool,
}

fn declared_size(source: &MediaSource) -> u64 {
    match source {
        MediaSource::Stored(reference) => reference.size,
        MediaSource::Bytes { data, .. } => data.len() as u64,
        _ => 0,
    }
}

fn needs_freezing(media: &Media) -> bool {
    media
        .sources()
        .any(|source| matches!(source, MediaSource::File(_) | MediaSource::Bytes { .. }))
}

fn contains_stored(media: &Media) -> bool {
    media
        .sources()
        .any(|source| matches!(source, MediaSource::Stored(_)))
}

/// Dispatch changes only the attachment media. Restore the immutable inputs
/// without rebuilding a rich block tree when the projection still owns it.
fn restore_media_projection(mapped: &mut Message, original: &Message) {
    match (&mut mapped.content, &original.content) {
        (Content::Media { media, .. }, Content::Media { media: source, .. }) => {
            media.clone_from(source);
        }
        (Content::Rich(rich), Content::Rich(source)) => {
            if Arc::ptr_eq(rich, source) {
                return;
            }
            if let Some(rich) = Arc::get_mut(rich) {
                // Materialization preserves the map's keys and order.
                for (media, source) in rich.media.values_mut().zip(source.media.values()) {
                    media.clone_from(source);
                }
            } else {
                // An adapter may still hold an Arc to the rejected projection.
                rich.clone_from(source);
            }
        }
        (content, source) => content.clone_from(source),
    }
}

impl AssetTransport {
    pub fn new(inner: Arc<dyn Transport>, assets: Arc<Assets>) -> Self {
        Self {
            inner,
            assets,
            uploads: Arc::new(UploadCache::default()),
        }
    }
    pub fn with_upload_cache(mut self, uploads: Arc<UploadCache>) -> Self {
        self.uploads = uploads;
        self
    }
    pub fn upload_cache(&self) -> &Arc<UploadCache> {
        &self.uploads
    }
    fn bindings<'a>(&'a self, scope: &Scope, message: &'a Message) -> Vec<Binding<'a>> {
        self.bind_media(scope, message.content.media_items_with_positions())
    }

    fn bind_media<'a>(
        &'a self,
        scope: &Scope,
        media: impl Iterator<Item = (MediaPosition<'a>, &'a Media)>,
    ) -> Vec<Binding<'a>> {
        let Some(protocol) = self.inner.media_protocol() else {
            return Vec::new();
        };
        let mut result = Vec::new();
        for (position, media) in media {
            for (video, part, source) in media.parts() {
                if !matches!(source, MediaSource::Stored(_)) {
                    continue;
                }
                let Some(kind) = reusable_kind(protocol, media.kind, video, part) else {
                    continue;
                };
                let key = match part {
                    MediaPart::Main => Key::new(scope, protocol, media, video),
                    MediaPart::Cover => Key::cover(scope, protocol, source),
                    MediaPart::Thumbnail => None,
                };
                if let Some(key) = key {
                    result.push(Binding {
                        position,
                        video,
                        part,
                        key,
                        kind,
                        observed: None,
                    });
                }
            }
        }
        result
    }

    async fn dispatch_assets(&self, keys: impl IntoIterator<Item = Key>) -> DispatchAssets<'_> {
        let uploads = self.uploads.coalesce(keys).await;
        DispatchAssets {
            materialization: Materialization::new(&self.assets),
            _uploads: uploads,
        }
    }

    async fn dispatch_message<'a>(
        &'a self,
        message: &mut Message,
        bindings: &mut [Binding<'a>],
    ) -> Result<DispatchAssets<'a>> {
        let mut dispatch = self
            .dispatch_assets(bindings.iter().map(|binding| binding.key.clone()))
            .await;
        self.apply_message_cache(message, bindings, true).await?;
        dispatch
            .materialization
            .replace_message_sources(message)
            .await?;
        Ok(dispatch)
    }

    fn remember(&self, bindings: &[Binding<'_>], receipts: &[MediaReceipt]) {
        if bindings.is_empty() || receipts.is_empty() {
            return;
        }
        fn slot(receipt: &MediaReceipt) -> (Option<&str>, MediaPart, bool) {
            (
                receipt.slot.attachment.as_deref(),
                receipt.slot.part,
                receipt.slot.video,
            )
        }
        // A single binding can scan without allocating. For multiple bindings
        // and receipts, index borrowed names once and retain disagreement.
        let by_slot = (bindings.len() > 1 && receipts.len() > 1).then(|| {
            let mut by_slot = BTreeMap::new();
            for receipt in receipts {
                by_slot
                    .entry(slot(receipt))
                    .and_modify(|agreed: &mut Option<&ReusableMedia>| {
                        if agreed.is_some_and(|media| media != &receipt.media) {
                            *agreed = None;
                        }
                    })
                    .or_insert(Some(&receipt.media));
            }
            by_slot
        });
        for binding in bindings {
            let Some(observed) = &binding.observed else {
                continue;
            };
            let name = match binding.position {
                MediaPosition::Single => None,
                MediaPosition::Paid(index) => Some(Cow::Owned(crate::paid_media::slot(index))),
                MediaPosition::Poll(slot) => Some(Cow::Owned(slot.to_string())),
                MediaPosition::Rich(name) => Some(Cow::Borrowed(name)),
            };
            let wanted = (name.as_deref(), binding.part, binding.video);
            let agreed = if let Some(by_slot) = &by_slot {
                by_slot.get(&wanted).copied().flatten()
            } else {
                let mut matching = receipts.iter().filter(|receipt| slot(receipt) == wanted);
                matching.next().and_then(|first| {
                    matching
                        .all(|other| other.media == first.media)
                        .then_some(&first.media)
                })
            };
            if let Some(media) = agreed {
                observed.remember(binding.kind, media);
            }
        }
    }
    pub fn assets(&self) -> &Arc<Assets> {
        &self.assets
    }

    fn budget<'a>(
        &self,
        bot: BotId,
        messages: impl Iterator<Item = &'a Message>,
    ) -> Result<Budget> {
        self.budget_media(bot, messages.flat_map(|m| m.content.media_items()))
    }

    fn budget_media<'a>(
        &self,
        bot: BotId,
        media: impl Iterator<Item = &'a Media>,
    ) -> Result<Budget> {
        let mut budget = Budget::default();
        budget.has_stored = self.budget_extend(bot, media, &mut budget)?;
        Ok(budget)
    }

    fn budget_extend<'a>(
        &self,
        bot: BotId,
        media: impl Iterator<Item = &'a Media>,
        budget: &mut Budget,
    ) -> Result<bool> {
        let mut has_stored = false;
        for media in media {
            if self.inner.media_protocol() == Some(Protocol::BotApi)
                && (!media.options.native.is_empty() || !media.options.attached_stickers.is_empty())
            {
                return Err(TransportError::Unsupported(
                    "native media upload options are unavailable through the HTTP Bot API".into(),
                ));
            }
            media
                .options
                .validate(media)
                .map_err(|e| invalid(e.to_string()))?;
            media
                .options
                .validate_bot(bot)
                .map_err(|e| invalid(e.to_string()))?;
            budget.sources = budget
                .sources
                .checked_add(media.options.attached_stickers.len())
                .ok_or_else(|| invalid("too many media sources"))?;
            for source in media.sources() {
                budget.sources = budget
                    .sources
                    .checked_add(1)
                    .ok_or_else(|| invalid("too many media sources"))?;
                match source {
                    MediaSource::Stored(reference) => {
                        self.assets.check(reference)?;
                        has_stored = true;
                    }
                    MediaSource::Bytes { data, .. } => {
                        if data.len() as u64 > self.assets.limits.max_asset_bytes {
                            return Err(invalid("asset exceeds size limit"));
                        }
                        budget.needs_freezing = true;
                    }
                    MediaSource::File(_) => budget.needs_freezing = true,
                    _ => {}
                }
                budget.bytes = budget
                    .bytes
                    .checked_add(declared_size(source))
                    .ok_or_else(|| invalid("asset size overflow"))?;
                if budget.sources > self.assets.limits.max_sources
                    || budget.bytes > self.assets.limits.max_plan_bytes
                {
                    return Err(invalid("media plan exceeds asset limits"));
                }
            }
        }
        Ok(has_stored)
    }

    fn remaining_file_bytes(&self, budget: Budget) -> u64 {
        // Known bytes are counted up front, including sources later in the plan.
        self.assets.limits.max_plan_bytes - budget.bytes
    }

    async fn freeze_screen(&self, bot: BotId, input: &mut ScreenPreparation<'_>) -> Result<()> {
        let budget = self.budget(bot, input.screen().messages.iter())?;
        if !budget.needs_freezing {
            return Ok(());
        }
        let mut remaining = self.remaining_file_bytes(budget);
        for message in &mut input.edit().messages {
            self.freeze(message, &mut remaining).await?;
        }
        Ok(())
    }

    async fn freeze(&self, message: &mut Message, remaining: &mut u64) -> Result<()> {
        for media in message.content.media_items_mut_if(needs_freezing) {
            self.freeze_media(media, remaining).await?;
        }
        Ok(())
    }

    async fn freeze_media(&self, media: &mut Media, remaining: &mut u64) -> Result<()> {
        for (_, part, source) in media.parts_mut() {
            *source = match source {
                MediaSource::File(path) => {
                    let reference = self
                        .assets
                        .import_file_bounded(path, *remaining, part)
                        .await?;
                    *remaining -= reference.size;
                    MediaSource::Stored(reference)
                }
                MediaSource::Bytes { data, filename } => {
                    let reference = self
                        .assets
                        .import_bytes(std::mem::take(data), filename)
                        .await?;
                    MediaSource::Stored(reference)
                }
                _ => continue,
            };
        }
        Ok(())
    }

    async fn apply_message_cache<'a>(
        &'a self,
        message: &mut Message,
        bindings: &mut [Binding<'a>],
        dispatch: bool,
    ) -> Result<()> {
        self.apply_cached_sources(bindings, dispatch, |binding, cached| {
            let media = message
                .content
                .media_item_mut(binding.position)
                .ok_or_else(|| invalid("asset binding does not match message content"))?;
            binding.apply_cached(media, cached);
            Ok(())
        })
        .await
    }

    async fn apply_cached_sources<'a>(
        &'a self,
        bindings: &mut [Binding<'a>],
        dispatch: bool,
        mut apply: impl FnMut(&Binding<'_>, &ReusableMedia) -> Result<()>,
    ) -> Result<()> {
        for binding in bindings {
            let entry;
            let cached = if dispatch {
                binding.observed = self.uploads.observe(&binding.key, binding.kind).await;
                binding.observed.as_ref().and_then(UploadUse::media)
            } else {
                entry = self.uploads.get(&binding.key, binding.kind).await;
                entry.as_deref().and_then(|entry| entry.media.as_ref())
            };
            if let Some(cached) = cached {
                apply(binding, cached)?;
            }
        }
        Ok(())
    }

    fn reject_cached<'binding, 'data: 'binding>(
        &self,
        bindings: impl Iterator<Item = &'binding Binding<'data>>,
        error: &TransportError,
    ) -> bool {
        if matches!(error, TransportError::Uncertain(_)) || !self.inner.is_reuse_rejection(error) {
            return false;
        }
        let mut rejected = false;
        for observed in bindings.filter_map(|binding| binding.observed.as_ref()) {
            if observed.media().is_some() {
                observed.invalidate();
                rejected = true;
            }
        }
        rejected
    }

    fn validation_projection<'a>(
        &self,
        scope: &Scope,
        actions: ActionBatch<'a>,
    ) -> Result<Vec<ProjectedMessage<'a>>> {
        let mut budget = Budget::default();
        let mut replacements = Vec::new();
        // An edit or adoption that keeps the existing attachment has no
        // media input to budget, even when its snapshot names a stored asset.
        for (index, action) in actions.iter().enumerate() {
            if let Some(message) = action.media_message()
                && self.budget_extend(scope.bot, message.content.media_items(), &mut budget)?
            {
                replacements.push((index, Cow::Borrowed(message)));
            }
        }
        for (_, message) in &mut replacements {
            for media in message.to_mut().content.media_items_mut_if(contains_stored) {
                self.placeholder_media(scope, media)?;
            }
        }
        Ok(replacements)
    }

    fn placeholder_media(&self, scope: &Scope, media: &mut Media) -> Result<()> {
        let mut reused_primary = false;
        let kind = media.kind;
        let native_upload = !media.options.native.is_empty();
        let upload_only = media.options.thumbnail.is_some()
            || media.options.supports_streaming.is_some()
            || !media.options.attached_stickers.is_empty();
        for (video, part, source) in media.parts_mut() {
            let MediaSource::Stored(reference) = source else {
                continue;
            };
            // Structural validation permits either upload or reuse. IO preflight
            // resolves the actual source before the engine commits or deletes.
            if part == MediaPart::Thumbnail
                || (part.is_main()
                    && ((!video && upload_only)
                        || (native_upload && video == (kind == MediaKind::LivePhoto))))
            {
                *source = MediaSource::File(PathBuf::from(&reference.filename));
                continue;
            }
            *source = match self.inner.media_protocol() {
                Some(protocol) => {
                    reused_primary |= part.is_main() && !video;
                    let kind = reusable_kind(protocol, kind, video, part)
                        .ok_or_else(|| invalid("invalid stored media slot"))?;
                    match protocol {
                        Protocol::BotApi => MediaSource::BotApi(BotApiFile {
                            bot: scope.bot,
                            kind,
                            file_id: "preflight-placeholder".into(),
                            file_unique_id: None,
                        }),
                        Protocol::Native => MediaSource::Reference(MediaReference {
                            bot: scope.bot,
                            kind,
                            id: 1,
                            access_hash: 1,
                            file_reference: Bytes::from_static(b"preflight-placeholder"),
                            dc_id: 2,
                            photo_size: None,
                            origin: None,
                        }),
                    }
                }
                None => MediaSource::File(PathBuf::from(&reference.filename)),
            };
        }
        if reused_primary {
            media.filename = None;
        }
        Ok(())
    }

    fn edit_uses_assets(&self, scope: &Scope, message: &Message, kind: EditKind) -> Result<bool> {
        if !kind.sets_media(&message.content) {
            return Ok(false);
        }
        crate::transport::reject_local_files(message.content.media_items())?;
        Ok(self.budget(scope.bot, std::iter::once(message))?.has_stored)
    }

    async fn edit_stored(
        &self,
        scope: &Scope,
        remote: &RemoteMessage,
        message: &Message,
        kind: EditKind,
    ) -> Result<Vec<MediaReceipt>> {
        let mut bindings = self.bindings(scope, message);
        let mut mapped = message.clone();
        let mut dispatch = self.dispatch_message(&mut mapped, &mut bindings).await?;
        let result = self
            .inner
            .edit_with_receipt(scope, remote, &mapped, kind)
            .await;
        let receipts = match result {
            Err(error) if self.reject_cached(bindings.iter(), &error) => {
                // Re-enter in key order, without holding any earlier turns
                // or spool admission. Another fallback may have refreshed a key.
                drop(dispatch);
                restore_media_projection(&mut mapped, message);
                dispatch = self.dispatch_message(&mut mapped, &mut bindings).await?;
                self.inner
                    .preflight(
                        scope,
                        ActionBatch::single(ActionRef::Edit {
                            remote,
                            message: &mapped,
                            kind,
                        }),
                    )
                    .await?;
                self.inner
                    .edit_with_receipt(scope, remote, &mapped, kind)
                    .await
                    .inspect_err(|error| {
                        self.reject_cached(bindings.iter(), error);
                    })?
            }
            other => other?,
        };
        self.remember(&bindings, &receipts);
        drop(dispatch);
        Ok(receipts)
    }
}

#[async_trait]
impl Transport for AssetTransport {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
    fn media_protocol(&self) -> Option<Protocol> {
        self.inner.media_protocol()
    }
    fn is_reuse_rejection(&self, error: &TransportError) -> bool {
        self.inner.is_reuse_rejection(error)
    }
    async fn prepare(&self, scope: &Scope, input: &mut ScreenPreparation<'_>) -> Result<()> {
        self.freeze_screen(scope.bot, input).await?;
        if input.prepare_nested(scope, self.inner.as_ref()).await? {
            // Only a changed screen can introduce new mutable media.
            self.freeze_screen(scope.bot, input).await?;
        }
        Ok(())
    }
    fn validate(&self, scope: &Scope, actions: ActionBatch<'_>) -> Result<()> {
        let replacements = self.validation_projection(scope, actions)?;
        self.inner
            .validate(scope, actions.project_messages(&replacements))
    }
    async fn preflight(&self, scope: &Scope, actions: ActionBatch<'_>) -> Result<()> {
        let mut replacements = self.validation_projection(scope, actions)?;
        crate::transport::reject_local_files(
            actions
                .iter()
                .filter_map(ActionRef::media_message)
                .flat_map(|message| message.content.media_items()),
        )?;
        if replacements.is_empty() {
            return self.inner.preflight(scope, actions).await;
        }
        // Check the complete batch before materializing any projected asset.
        self.inner
            .validate(scope, actions.project_messages(&replacements))?;
        for (index, message) in &mut replacements {
            let original = actions
                .action_at(*index)
                .message()
                .expect("a message projection originates from an action with a message");
            let message = message.to_mut();
            // Keep the owned projection, especially the rich block tree. The
            // structural pass only replaced stored sources and cleared filenames.
            for (position, original) in original.content.media_items_with_positions() {
                if !contains_stored(original) {
                    continue;
                }
                let projected = message
                    .content
                    .media_item_mut(position)
                    .expect("structural projection preserves media positions");
                if projected.filename.is_none() {
                    projected.filename.clone_from(&original.filename);
                }
                for ((_, _, source), (_, _, target)) in original.parts().zip(projected.parts_mut())
                {
                    if matches!(source, MediaSource::Stored(_)) {
                        target.clone_from(source);
                    }
                }
            }
            let mut bindings = self.bindings(scope, original);
            self.apply_message_cache(message, &mut bindings, false)
                .await?;
        }
        // Resolve optional remote credentials before taking a spool slot.
        // Keep all chosen local files alive through the entire validation.
        let mut materialization = Materialization::new(&self.assets);
        for (_, message) in &mut replacements {
            materialization
                .replace_message_sources(message.to_mut())
                .await?;
        }
        self.inner
            .preflight(scope, actions.project_messages(&replacements))
            .await
    }
    async fn send(
        &self,
        scope: &Scope,
        operation: OperationId,
        message: &Message,
    ) -> Result<RemoteMessage> {
        Ok(self
            .send_with_receipt(scope, operation, message)
            .await?
            .remote)
    }
    async fn send_with_receipt(
        &self,
        scope: &Scope,
        operation: OperationId,
        message: &Message,
    ) -> Result<SendReceipt> {
        let budget = self.budget(scope.bot, std::iter::once(message))?;
        crate::transport::reject_local_files(message.content.media_items())?;
        if !budget.has_stored {
            return self
                .inner
                .send_with_receipt(scope, operation, message)
                .await;
        }
        let mut bindings = self.bindings(scope, message);
        let mut mapped = message.clone();
        let mut dispatch = self.dispatch_message(&mut mapped, &mut bindings).await?;
        let result = self
            .inner
            .send_with_receipt(scope, operation, &mapped)
            .await;
        let receipt = match result {
            Err(error) if self.reject_cached(bindings.iter(), &error) => {
                drop(dispatch);
                restore_media_projection(&mut mapped, message);
                dispatch = self.dispatch_message(&mut mapped, &mut bindings).await?;
                self.inner
                    .preflight(
                        scope,
                        ActionBatch::single(ActionRef::Send { message: &mapped }),
                    )
                    .await?;
                self.inner
                    .send_with_receipt(scope, operation, &mapped)
                    .await
                    .inspect_err(|error| {
                        self.reject_cached(bindings.iter(), error);
                    })?
            }
            other => other?,
        };
        self.remember(&bindings, &receipt.media);
        drop(dispatch);
        Ok(receipt)
    }
    async fn edit(
        &self,
        scope: &Scope,
        remote: &RemoteMessage,
        message: &Message,
        kind: EditKind,
    ) -> Result<()> {
        if self.edit_uses_assets(scope, message, kind)? {
            self.edit_stored(scope, remote, message, kind)
                .await
                .map(|_| ())
        } else {
            self.inner.edit(scope, remote, message, kind).await
        }
    }
    async fn edit_with_receipt(
        &self,
        scope: &Scope,
        remote: &RemoteMessage,
        message: &Message,
        kind: EditKind,
    ) -> Result<Vec<MediaReceipt>> {
        if self.edit_uses_assets(scope, message, kind)? {
            self.edit_stored(scope, remote, message, kind).await
        } else {
            self.inner
                .edit_with_receipt(scope, remote, message, kind)
                .await
        }
    }
    async fn delete(&self, scope: &Scope, remote: &RemoteMessage) -> Result<()> {
        self.inner.delete(scope, remote).await
    }
}
