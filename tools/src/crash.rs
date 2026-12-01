//! Coordinate deliberately killed benchmark workers without trusting PIDs in their evidence.

#[cfg(not(unix))]
use std::path::Path;

#[cfg(not(unix))]
use serde_json::Value;

#[cfg(not(unix))]
use crate::{Result, process::Control};

#[derive(Clone, Copy)]
pub(crate) enum Fixture {
    Upload,
    Native,
}

#[cfg(unix)]
mod fixture;

#[cfg(unix)]
pub(crate) use fixture::run_fixture;

#[cfg(not(unix))]
pub(crate) fn prepare(_: &Path, _: &Value, _: &Control) -> Result<Value> {
    anyhow::bail!("crash workloads require Unix process groups and SIGKILL")
}

#[cfg(not(unix))]
pub(crate) fn run_fixture(
    _: Fixture,
    _: &Path,
    _: &Value,
    _: &Control,
    _: impl Fn(&Path, &Value, &Control) -> Result<Value>,
) -> Result<Value> {
    anyhow::bail!("crash workloads require Unix process groups and SIGKILL")
}

#[cfg(unix)]
mod unix {
    use std::{
        fs::{self, File},
        io::{self, Read},
        os::unix::{fs::FileExt, process::ExitStatusExt},
        path::Path,
        process::Command,
        time::{Duration, Instant},
    };

    use anyhow::{Context, bail, ensure};
    use rustix::{
        fs::{Mode, OFlags, open},
        process::Signal,
    };
    use serde::{Deserialize, Serialize, de::DeserializeOwned};
    use serde_json::{Value, json};

    use crate::{
        Result,
        process::{Child, Control, require_support},
        root,
    };

    pub(super) const POLL: Duration = Duration::from_millis(10);
    pub(super) const EXIT_TIMEOUT: Duration = Duration::from_secs(10);
    pub(super) const EVIDENCE_LIMIT: usize = 2 * 1024 * 1024;
    const MARKER_LIMIT: usize = 64 * 1024;
    const SIGKILL: i32 = Signal::KILL.as_raw();
    const STARTUP_ALLOWANCE: Duration = Duration::from_secs(30);

    #[derive(Deserialize)]
    struct Settings<'a> {
        #[serde(borrow)]
        crash_marker_path: &'a Path,
        events: u64,
        timeout_seconds: u64,
        crash_index: Option<u64>,
    }

    #[derive(Deserialize)]
    struct Marker {
        process_id: u32,
        index: u64,
    }

    #[derive(Debug, Serialize)]
    pub(super) struct Preparation {
        prepared: u64,
        worker_count: u8,
        termination_signal: &'static str,
        exit_status: i32,
        interrupted_event_index: u64,
        until_claim_wall_seconds: f64,
        kill_wait_seconds: f64,
    }

    impl Preparation {
        pub(super) fn into_operation(self) -> Value {
            json!({
                "prepared": 1,
                "worker_count": self.worker_count,
                "termination_signal": self.termination_signal,
                "exit_status": self.exit_status,
                "interrupted_operation_index": self.interrupted_event_index,
                "until_inflight_wall_seconds": self.until_claim_wall_seconds,
                "kill_wait_seconds": self.kill_wait_seconds,
            })
        }
    }

    pub(super) fn command(executable: &Path, mode: &str, config: &Value) -> Result<Command> {
        let mut command = Command::new(executable);
        command
            .current_dir(root())
            .arg(mode)
            .arg(serde_json::to_string(config)?);
        Ok(command)
    }

    pub(super) fn redirect(command: &mut Command, log: &File) -> Result<()> {
        command.stdout(log.try_clone()?).stderr(log.try_clone()?);
        Ok(())
    }

    pub(super) fn diagnostic(log: &File) -> String {
        const LIMIT: u64 = 4000;
        let result = (|| -> io::Result<String> {
            let size = log.metadata()?.len();
            let mut bytes = vec![0; size.min(LIMIT) as usize];
            log.read_exact_at(&mut bytes, size.saturating_sub(LIMIT))?;
            Ok(String::from_utf8_lossy_owned(bytes))
        })();
        match result {
            Ok(text) => text,
            Err(error) => format!("could not read child diagnostics: {error}"),
        }
    }

    pub(super) fn present(path: &Path) -> io::Result<bool> {
        match fs::symlink_metadata(path) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(super) fn read_json<T: DeserializeOwned>(
        path: &Path,
        limit: usize,
        name: &str,
    ) -> Result<T> {
        // Check the opened file, not a prior path stat; use a bounded read even if it grows.
        let file = File::from(
            open(
                path,
                OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .with_context(|| format!("opening {name}"))?,
        );
        let metadata = file.metadata()?;
        ensure!(metadata.is_file(), "{name} is not a regular file");
        ensure!(metadata.len() <= limit as u64, "{name} exceeds bound");
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= limit, "{name} exceeds bound");
        serde_json::from_slice(&bytes)
            .with_context(|| format!("{name} is not valid JSON or has an invalid shape"))
    }

    pub(crate) fn prepare(executable: &Path, config: &Value, ctl: &Control) -> Result<Value> {
        Ok(serde_json::to_value(prepare_bench(
            executable, config, ctl,
        )?)?)
    }

    pub(super) fn prepare_bench(
        executable: &Path,
        config: &Value,
        ctl: &Control,
    ) -> Result<Preparation> {
        require_support()?;
        let settings =
            Settings::deserialize(config).context("invalid crash preparation configuration")?;
        let timeout = Duration::from_secs(settings.timeout_seconds)
            .checked_add(STARTUP_ALLOWANCE)
            .context("crash timeout exceeds bound")?;
        prepare_worker(
            &mut command(executable, "--prepare-crash", config)?,
            &settings,
            timeout,
            ctl,
        )
    }

    fn prepare_worker(
        command: &mut Command,
        settings: &Settings<'_>,
        timeout: Duration,
        ctl: &Control,
    ) -> Result<Preparation> {
        ctl.check()?;
        ensure!(
            !present(settings.crash_marker_path)?,
            "crash preparation requires a fresh marker"
        );
        let log = tempfile::tempfile()?;
        redirect(command, &log)?;
        let start = Instant::now();
        let check_budget = |elapsed| {
            let remaining = timeout.saturating_sub(elapsed);
            ensure!(
                !remaining.is_zero(),
                "worker did not publish a durable claim within {timeout:?}:\n{}",
                diagnostic(&log)
            );
            Ok(remaining)
        };
        let mut child = Child::spawn(command)?;
        let ready: Marker = loop {
            ctl.check()?;
            if let Some(status) = child.try_wait()? {
                bail!(
                    "crash worker exited before SIGKILL ({status}):\n{}",
                    diagnostic(&log)
                );
            }
            let remaining = check_budget(start.elapsed())?;
            if present(settings.crash_marker_path)? {
                break read_json(settings.crash_marker_path, MARKER_LIMIT, "crash marker")?;
            }
            ctl.pause(POLL.min(remaining))?;
        };
        // JSON only authenticates evidence from this run. It never supplies a signal target.
        ensure!(
            ready.process_id == child.id(),
            "crash marker does not identify the owned worker"
        );
        ensure!(
            ready.index < settings.events,
            "crash marker event index is out of bounds"
        );
        ensure!(
            settings
                .crash_index
                .is_none_or(|index| ready.index == index),
            "crash marker identifies the wrong operation"
        );
        ctl.check()?;
        let killed_at = Instant::now();
        let until_claim = killed_at.duration_since(start);
        check_budget(until_claim)?;
        child.kill()?;
        let status = child.wait(ctl, EXIT_TIMEOUT)?;
        ensure!(
            status.signal() == Some(SIGKILL),
            "worker did not terminate from SIGKILL: {status}\n{}",
            diagnostic(&log)
        );
        Ok(Preparation {
            prepared: settings.events,
            worker_count: 1,
            termination_signal: "SIGKILL",
            exit_status: -SIGKILL,
            interrupted_event_index: ready.index,
            until_claim_wall_seconds: until_claim.as_secs_f64(),
            kill_wait_seconds: killed_at.elapsed().as_secs_f64(),
        })
    }
}

#[cfg(unix)]
pub(crate) use unix::prepare;
