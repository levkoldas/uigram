//! Shared real storage backends for queue and upload workloads.
use serde::{Deserialize, Serialize};
use std::{path::Path, sync::Arc};
use uigram::store::{MemoryStore, Store};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Backend {
    Memory,
    Redb,
    Postgres,
    Redis,
}

impl Backend {
    pub fn validate(
        self,
        path: Option<&Path>,
        database_url: Option<&str>,
        pool: usize,
    ) -> Result<(), super::Error> {
        if !(1..=128).contains(&pool) {
            return Err("database pool size must be in 1..=128".into());
        }
        match self {
            Self::Memory if path.is_some() || database_url.is_some() => {
                Err("memory cannot use persistent storage settings".into())
            }
            Self::Redb if path.is_none() || database_url.is_some() => {
                Err("redb requires only storage_path".into())
            }
            Self::Postgres | Self::Redis
                if path.is_some() || database_url.is_none_or(str::is_empty) =>
            {
                Err("server backend requires only database_url".into())
            }
            _ => Ok(()),
        }
    }
}

pub fn default_pool_size() -> usize {
    8
}

pub async fn open(
    backend: Backend,
    path: Option<&Path>,
    database_url: Option<&str>,
    pool: usize,
) -> Result<Arc<dyn Store>, super::Error> {
    backend.validate(path, database_url, pool)?;
    match backend {
        Backend::Memory => Ok(Arc::new(MemoryStore::default())),
        Backend::Redb => {
            #[cfg(feature = "redb")]
            {
                Ok(Arc::new(uigram::store::RedbStore::open(
                    path.ok_or("missing storage path")?,
                )?))
            }
            #[cfg(not(feature = "redb"))]
            {
                Err("compile with the redb feature".into())
            }
        }
        Backend::Postgres => {
            #[cfg(feature = "postgres")]
            {
                Ok(Arc::new(
                    uigram::store::PostgresStore::connect(
                        database_url.ok_or("missing database URL")?,
                        "uigram-benchmark",
                        pool.try_into()?,
                    )
                    .await?,
                ))
            }
            #[cfg(not(feature = "postgres"))]
            {
                Err("compile with the postgres feature".into())
            }
        }
        Backend::Redis => {
            #[cfg(feature = "redis")]
            {
                Ok(Arc::new(
                    uigram::store::RedisStore::connect(
                        database_url.ok_or("missing database URL")?,
                        "uigram-benchmark",
                        pool,
                    )
                    .await?,
                ))
            }
            #[cfg(not(feature = "redis"))]
            {
                Err("compile with the redis feature".into())
            }
        }
    }
}
