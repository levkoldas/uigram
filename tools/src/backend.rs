//! Private database fixtures for benchmark runs.
use std::{fmt, path::Path};

use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{Result, process::Control};

#[cfg(target_os = "linux")]
mod mounts;
#[cfg(unix)]
mod service;

#[cfg(target_os = "linux")]
pub(crate) use mounts::filesystem_info;

#[cfg(not(target_os = "linux"))]
pub(crate) fn filesystem_info(_: &Path) -> Result<Value> {
    Ok(Value::Null)
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Backend {
    Memory,
    Redb,
    Postgres,
    Redis,
}

impl Backend {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Redb => "redb",
            Self::Postgres => "postgres",
            Self::Redis => "redis",
        }
    }
}

impl fmt::Display for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

pub(crate) fn require_backends(backends: &[Backend]) -> Result<()> {
    let postgres = backends.contains(&Backend::Postgres);
    let redis = backends.contains(&Backend::Redis);
    if !postgres && !redis {
        return Ok(());
    }
    crate::process::require_support()?;
    #[cfg(unix)]
    {
        let pg = ["initdb", "postgres", "pg_isready", "psql"];
        let kv = ["redis-server", "redis-cli"];
        service::require_programs(
            pg.into_iter()
                .filter(|_| postgres)
                .chain(kv.into_iter().filter(|_| redis)),
        )?;
        if postgres {
            service::require_postgres_user()?;
        }
        Ok(())
    }
    #[cfg(not(unix))]
    anyhow::bail!("private database fixtures require Unix sockets")
}

pub(crate) struct Database {
    metadata: Value,
    #[cfg(unix)]
    service: Option<service::Service>,
}

impl Database {
    pub(crate) fn start(backend: Backend, directory: &Path, ctl: &Control) -> Result<Self> {
        ctl.check()?;
        match backend {
            Backend::Memory | Backend::Redb => Ok(Self {
                metadata: json!({ "kind": backend }),
                #[cfg(unix)]
                service: None,
            }),
            Backend::Postgres | Backend::Redis => {
                #[cfg(unix)]
                {
                    crate::process::require_support()?;
                    let (service, metadata) = service::Service::start(backend, directory, ctl)?;
                    Ok(Self {
                        metadata,
                        service: Some(service),
                    })
                }
                #[cfg(not(unix))]
                {
                    let _ = directory;
                    anyhow::bail!("private database fixtures require Unix sockets")
                }
            }
        }
    }

    pub(crate) fn url(&self) -> Option<&str> {
        #[cfg(unix)]
        return self.service.as_ref().map(|service| service.url());
        #[cfg(not(unix))]
        None
    }

    pub(crate) fn metadata(&self) -> &Value {
        &self.metadata
    }

    pub(crate) fn check(&mut self) -> Result<()> {
        #[cfg(unix)]
        if let Some(service) = &mut self.service {
            service.check("during the workload")?;
        }
        Ok(())
    }

    pub(crate) fn diagnose(&self, error: anyhow::Error) -> anyhow::Error {
        #[cfg(unix)]
        if let Some(service) = &self.service {
            return service.diagnose(error);
        }
        error
    }
}
