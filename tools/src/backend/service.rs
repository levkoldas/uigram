use std::{
    fs::{self, File, Permissions},
    io::{Read, Seek, SeekFrom},
    os::unix::{fs::PermissionsExt, net::SocketAddr},
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    time::{Duration, Instant},
};

use anyhow::{Context, ensure};
use reqwest::Url;
use rustix::{
    fs::{Access, access},
    process::geteuid,
};
use serde_json::{Map, Value, json};
use tempfile::TempDir;

use crate::{
    Result,
    process::{Child, Control, capture},
};

use super::Backend;

const POSTGRES_PORT: &str = "5432";
const REDIS_SOCKET: &str = "redis.sock";
const PROBE_INTERVAL: Duration = Duration::from_millis(50);
const READINESS_TIMEOUT: Duration = Duration::from_secs(15);
const QUERY_TIMEOUT: Duration = Duration::from_secs(15);
const LOG_TAIL: u64 = 4000;

const POSTGRES_SETTINGS: [(&str, &str); 4] = [
    ("fsync", "on"),
    ("synchronous_commit", "on"),
    ("full_page_writes", "on"),
    ("server_encoding", "UTF8"),
];
const REDIS_SETTINGS: [(&str, &str); 5] = [
    ("appendonly", "yes"),
    ("appendfsync", "always"),
    ("auto-aof-rewrite-percentage", "0"),
    ("maxmemory-policy", "noeviction"),
    ("save", ""),
];

pub(super) fn require_programs(names: impl IntoIterator<Item = &'static str>) -> Result<()> {
    let paths = std::env::var_os("PATH").context("PATH is not set")?;
    let missing: Vec<_> = names
        .into_iter()
        .filter(|name| {
            !std::env::split_paths(&paths).any(|directory| {
                let path = directory.join(name);
                path.is_file() && access(&path, Access::EXEC_OK).is_ok()
            })
        })
        .collect();
    ensure!(
        missing.is_empty(),
        "missing executables: {}",
        missing.join(", ")
    );
    Ok(())
}

pub(super) fn require_postgres_user() -> Result<()> {
    ensure!(
        !geteuid().is_root(),
        "PostgreSQL fixtures require a non-root user"
    );
    Ok(())
}

pub(super) struct Service {
    // Fields drop in declaration order: reap the group before removing its files.
    child: Child,
    _directory: TempDir,
    log_path: PathBuf,
    backend: Backend,
    url: String,
}

impl Service {
    pub(super) fn start(backend: Backend, parent: &Path, ctl: &Control) -> Result<(Self, Value)> {
        if backend == Backend::Postgres {
            require_postgres_user()?;
        }
        let parent = parent
            .canonicalize()
            .context("resolving database workspace")?;
        let directory = tempfile::Builder::new()
            .prefix("db-")
            .permissions(Permissions::from_mode(0o700))
            .tempdir_in(parent)
            .context("creating private database directory")?;
        let path = directory.path();
        let socket = match backend {
            Backend::Postgres => path.join(format!(".s.PGSQL.{POSTGRES_PORT}")),
            Backend::Redis => path.join(REDIS_SOCKET),
            Backend::Memory | Backend::Redb => anyhow::bail!("{backend} has no database server"),
        };
        SocketAddr::from_pathname(&socket).with_context(|| {
            format!(
                "{backend} fixture socket path {} exceeds the Unix pathname socket limit; \
                 choose a shorter temporary root (--temporary-root for workloads, TMPDIR otherwise)",
                socket.display()
            )
        })?;
        let log_path = path.join(format!("{backend}.log"));
        let log = File::create_new(&log_path).context("creating database log")?;

        let (child, url, metadata) = (|| -> Result<_> {
            let (mut child, url) = match backend {
                Backend::Postgres => postgres(path, &log, ctl)?,
                Backend::Redis => redis(path, &socket, &log)?,
                Backend::Memory | Backend::Redb => {
                    anyhow::bail!("{backend} has no database server")
                }
            };
            wait_ready(backend, path, &mut child, ctl)?;
            let (settings, binary) = match backend {
                Backend::Postgres => (postgres_settings(path, ctl)?, "postgres"),
                Backend::Redis => (redis_settings(path, ctl)?, "redis-server"),
                Backend::Memory | Backend::Redb => {
                    anyhow::bail!("{backend} has no database server")
                }
            };
            let version = read_command(Command::new(binary).arg("--version"), ctl)?;
            ensure!(
                !version.trim().is_empty(),
                "{backend} returned an empty version"
            );
            check_running(backend, &mut child, "during startup")?;
            let metadata = json!({
                "kind": backend,
                "version": version.trim(),
                "transport": "private-unix-socket",
                "settings": settings,
                "server_scope": "fresh-per-run; retained-between-prepare-and-replay",
                "memory_scope": "workload process only; database server excluded"
            });
            Ok((child, url, metadata))
        })()
        .map_err(|error| attach_log(error, backend, &log_path))?;
        Ok((
            Self {
                child,
                _directory: directory,
                log_path,
                backend,
                url,
            },
            metadata,
        ))
    }

    pub(super) fn url(&self) -> &str {
        &self.url
    }

    pub(super) fn check(&mut self, phase: &str) -> Result<()> {
        check_running(self.backend, &mut self.child, phase)
    }
    pub(super) fn diagnose(&self, error: anyhow::Error) -> anyhow::Error {
        attach_log(error, self.backend, &self.log_path)
    }
}

fn log_child(command: &mut Command, log: &File) -> Result<Child> {
    command
        .stdout(Stdio::from(log.try_clone()?))
        .stderr(Stdio::from(log.try_clone()?));
    Child::spawn(command)
}

fn postgres(path: &Path, log: &File, ctl: &Control) -> Result<(Child, String)> {
    let mut url = Url::parse("postgresql://uigram@localhost/postgres")?;
    let host = path
        .to_str()
        .context("PostgreSQL socket directory is not UTF-8")?;
    url.query_pairs_mut()
        .append_pair("host", host)
        .append_pair("port", POSTGRES_PORT);
    let data = path.join("pg");
    let mut initialization = log_child(
        Command::new("initdb").arg("-D").arg(&data).args([
            "-A",
            "trust",
            "--no-locale",
            "--encoding=UTF8",
            "-U",
            "uigram",
        ]),
        log,
    )?;
    let status = initialization.wait(ctl, Duration::from_secs(30))?;
    ensure!(
        status.success(),
        "PostgreSQL initialization exited with {status}"
    );
    let child = log_child(
        Command::new("postgres")
            .arg("-D")
            .arg(&data)
            .arg("-k")
            .arg(path)
            .args(["-h", "", "-p", POSTGRES_PORT])
            .args([
                "-c",
                "fsync=on",
                "-c",
                "synchronous_commit=on",
                "-c",
                "full_page_writes=on",
            ]),
        log,
    )?;
    Ok((child, url.into()))
}

fn redis(path: &Path, socket: &Path, log: &File) -> Result<(Child, String)> {
    let url = Url::from_file_path(socket)
        .map_err(|()| anyhow::anyhow!("cannot encode Redis Unix socket as a URL"))?;
    let url = format!("redis+unix://{}", url.path());
    let mut command = Command::new("redis-server");
    command
        .args(["--port", "0", "--unixsocket"])
        .arg(socket)
        .args(["--unixsocketperm", "700", "--dir"])
        .arg(path);
    for (key, value) in REDIS_SETTINGS {
        command.arg(format!("--{key}")).arg(value);
    }
    Ok((log_child(&mut command, log)?, url))
}

fn check_running(backend: Backend, child: &mut Child, phase: &str) -> Result<()> {
    if let Some(status) = child.try_wait()? {
        anyhow::bail!("{backend} exited {phase}: {status}");
    }
    Ok(())
}

fn postgres_client(binary: &str, path: &Path) -> Command {
    let mut command = Command::new(binary);
    command
        // libpq can use a host address (including one from a service file)
        // instead of the Unix socket passed with -h.
        .env_remove("PGHOSTADDR")
        .env_remove("PGSERVICE")
        .arg("-h")
        .arg(path)
        .args(["-p", POSTGRES_PORT, "-U", "uigram", "-d", "postgres"]);
    command
}

fn redis_client(path: &Path) -> Command {
    let mut command = Command::new("redis-cli");
    // Without -e a Redis error reply can be printed as successful raw output.
    command
        .arg("-s")
        .arg(path.join(REDIS_SOCKET))
        .args(["--raw", "-e"]);
    command
}

fn wait_ready(backend: Backend, path: &Path, child: &mut Child, ctl: &Control) -> Result<()> {
    let start = Instant::now();
    let mut probe = match backend {
        Backend::Postgres => postgres_client("pg_isready", path),
        Backend::Redis => {
            let mut command = redis_client(path);
            command.arg("PING");
            command
        }
        Backend::Memory | Backend::Redb => anyhow::bail!("{backend} has no readiness probe"),
    };
    loop {
        ctl.check()?;
        check_running(backend, child, "during startup")?;
        let remaining = READINESS_TIMEOUT.saturating_sub(start.elapsed());
        ensure!(!remaining.is_zero(), "{backend} startup timed out");
        let output = capture(ctl, &mut probe, remaining.min(Duration::from_secs(3)))?;
        if probe_ready(backend, &output)? {
            return Ok(());
        }
        ctl.pause(PROBE_INTERVAL.min(READINESS_TIMEOUT.saturating_sub(start.elapsed())))?;
    }
}

fn probe_ready(backend: Backend, output: &Output) -> Result<bool> {
    // pg_isready exits 3 when it did not attempt a connection. Unlike a
    // rejection or no response, retrying with the same parameters cannot help.
    if backend == Backend::Postgres && output.status.code() == Some(3) {
        let stderr = output.stderr.trim_ascii();
        let detail = if stderr.is_empty() {
            output.stdout.trim_ascii()
        } else {
            stderr
        };
        anyhow::bail!(
            "pg_isready did not attempt a connection ({}); check PostgreSQL client settings \
             such as PGSSLMODE: {}",
            output.status,
            String::from_utf8_lossy(detail)
        );
    }
    Ok(output.status.success()
        && (backend == Backend::Postgres || output.stdout.trim_ascii() == b"PONG"))
}

fn read_command(command: &mut Command, ctl: &Control) -> Result<String> {
    let output = capture(ctl, command, QUERY_TIMEOUT)?;
    ensure!(
        output.status.success(),
        "{:?} exited with {}: {}",
        command.get_program(),
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    );
    String::from_utf8(output.stdout).context("database command returned non-UTF-8 output")
}

fn postgres_settings(path: &Path, ctl: &Control) -> Result<Map<String, Value>> {
    let values = read_command(
        postgres_client("psql", path).args([
            "-X",
            "-w",
            "-At",
            "-F",
            "|",
            "--set=ON_ERROR_STOP=1",
            "-c",
            "SELECT current_setting('fsync'), current_setting('synchronous_commit'),
                    current_setting('full_page_writes'), current_setting('server_encoding')",
        ]),
        ctl,
    )?;
    let mut fields = values.trim().split('|');
    let mut settings = Map::new();
    for (key, expected) in POSTGRES_SETTINGS {
        ensure!(
            fields.next() == Some(expected),
            "PostgreSQL fixture setting {key} must be {expected}"
        );
        settings.insert(key.into(), Value::String(expected.into()));
    }
    ensure!(
        fields.next().is_none(),
        "PostgreSQL returned unexpected fixture settings"
    );
    Ok(settings)
}

fn redis_settings(path: &Path, ctl: &Control) -> Result<Map<String, Value>> {
    let output = read_command(
        redis_client(path)
            .args(["CONFIG", "GET"])
            .args(REDIS_SETTINGS.map(|(key, _)| key)),
        ctl,
    )
    .context("reading Redis fixture persistence settings (CONFIG GET)")?;
    parse_redis_settings(&output)
}

fn parse_redis_settings(output: &str) -> Result<Map<String, Value>> {
    // Do not trim: CONFIG GET returns the empty `save` value as a blank line.
    let mut fields = output.lines();
    let mut settings = Map::new();
    while let Some(key) = fields.next() {
        let value = fields
            .next()
            .context("Redis setting is missing its value")?;
        ensure!(
            settings
                .insert(key.into(), Value::String(value.into()))
                .is_none(),
            "Redis returned duplicate setting {key}"
        );
    }
    ensure!(
        settings.len() == REDIS_SETTINGS.len()
            && REDIS_SETTINGS
                .iter()
                .all(|&(key, value)| settings.get(key).and_then(Value::as_str) == Some(value)),
        "Redis persistence settings differ from the fixture contract"
    );
    Ok(settings)
}

fn attach_log(error: anyhow::Error, backend: Backend, path: &Path) -> anyhow::Error {
    let tail = (|| -> std::io::Result<Vec<u8>> {
        let mut file = fs::File::open(path)?;
        file.seek(SeekFrom::Start(
            file.metadata()?.len().saturating_sub(LOG_TAIL),
        ))?;
        let mut bytes = Vec::new();
        file.take(LOG_TAIL).read_to_end(&mut bytes)?;
        Ok(bytes)
    })();
    match tail {
        Ok(tail) if tail.is_empty() => error,
        Ok(tail) => error.context(format!(
            "{backend} log (tail):\n{}",
            String::from_utf8_lossy(&tail)
        )),
        Err(log_error) => error.context(format!("could not read {backend} log: {log_error}")),
    }
}
