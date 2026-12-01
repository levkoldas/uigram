//! Fixed-size health observations; no error strings, event bodies or identity labels.
use crate::store::StoreError;
use serde::Serialize;
use std::{
    future::Future,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageStatus {
    Unknown,
    Healthy,
    Unhealthy,
    Stale,
}

/// Process-local, low-cardinality telemetry. Snapshots never contain payloads or
/// error text. Successful observations are advisory, not a separate write probe.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Health {
    pub ready: bool,
    pub accepting: bool,
    pub running: bool,
    pub storage_status: StorageStatus,
    pub storage_success_age_ms: Option<u64>,
    pub active: usize,
    pub admitted: u64,
    pub duplicates: u64,
    pub admission_rejected: u64,
    pub completed: u64,
    pub retried: u64,
    pub held: u64,
    pub panicked: u64,
    pub storage_errors: u64,
}

struct StorageObservation {
    status: StorageStatus,
    last_success: Option<Instant>,
}
impl Default for StorageObservation {
    fn default() -> Self {
        Self {
            status: StorageStatus::Unknown,
            last_success: None,
        }
    }
}

#[derive(Default)]
pub(super) struct Counters {
    pub running: AtomicBool,
    pub active: AtomicUsize,
    pub admitted: AtomicU64,
    pub duplicates: AtomicU64,
    pub admission_rejected: AtomicU64,
    pub completed: AtomicU64,
    pub retried: AtomicU64,
    pub held: AtomicU64,
    pub panicked: AtomicU64,
    // Also the failure epoch. Only the holder of `storage` updates it.
    storage_errors: AtomicU64,
    storage: Mutex<StorageObservation>,
}

pub(super) fn increment(counter: &AtomicU64) {
    counter.update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        value.saturating_add(1)
    });
}

impl Counters {
    pub async fn observe<T>(
        &self,
        operation: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        self.observe_with(operation, |result| result.as_ref().map(|_| ()))
            .await
    }

    pub(super) async fn observe_with<T>(
        &self,
        operation: impl Future<Output = T>,
        outcome: impl FnOnce(&T) -> Result<(), &StoreError>,
    ) -> T {
        let epoch = self.storage_errors.load(Ordering::Acquire);
        let result = operation.await;
        match outcome(&result) {
            Ok(_) if epoch != u64::MAX => {
                let mut storage = self.storage.lock().unwrap_or_else(|e| e.into_inner());
                if self.storage_errors.load(Ordering::Relaxed) == epoch {
                    storage.status = StorageStatus::Healthy;
                    storage.last_success = Some(Instant::now());
                }
            }
            Err(StoreError::Unavailable(_) | StoreError::Corrupt(_)) => self.failed(),
            // Validation, capacity, ownership and lifecycle rejections do not
            // signal recovery. Nor can a saturated epoch prove that no new
            // failure occurred during an otherwise successful operation.
            _ => {}
        }
        result
    }

    pub fn failed(&self) {
        let mut storage = self.storage.lock().unwrap_or_else(|e| e.into_inner());
        storage.status = StorageStatus::Unhealthy;
        let count = self.storage_errors.load(Ordering::Relaxed);
        self.storage_errors
            .store(count.saturating_add(1), Ordering::Release);
    }

    pub fn snapshot(&self, max_age: Duration, accepting: bool) -> Health {
        let (storage_status, age, storage_errors) = {
            let storage = self.storage.lock().unwrap_or_else(|e| e.into_inner());
            let age = storage.last_success.map(|last| last.elapsed());
            let status = if storage.status == StorageStatus::Healthy
                && age.is_some_and(|age| age >= max_age)
            {
                StorageStatus::Stale
            } else {
                storage.status
            };
            (status, age, self.storage_errors.load(Ordering::Relaxed))
        };
        let running = self.running.load(Ordering::Acquire);
        Health {
            ready: accepting && running && storage_status == StorageStatus::Healthy,
            accepting,
            running,
            storage_status,
            storage_success_age_ms: age.map(|age| age.as_millis().min(u128::from(u64::MAX)) as u64),
            active: self.active.load(Ordering::Relaxed),
            admitted: self.admitted.load(Ordering::Relaxed),
            duplicates: self.duplicates.load(Ordering::Relaxed),
            admission_rejected: self.admission_rejected.load(Ordering::Relaxed),
            completed: self.completed.load(Ordering::Relaxed),
            retried: self.retried.load(Ordering::Relaxed),
            held: self.held.load(Ordering::Relaxed),
            panicked: self.panicked.load(Ordering::Relaxed),
            storage_errors,
        }
    }
}
