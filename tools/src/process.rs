//! Bounded waits and cancellation for subprocesses owned by the tooling.
use std::{
    fmt,
    fs::File,
    io::{Cursor, Seek},
    process::{Command, ExitStatus, Output},
    time::{Duration, Instant},
};

use anyhow::Context;

use crate::Result;

const POLL_INTERVAL: Duration = Duration::from_millis(20);
const WATCHDOG_STDERR_TAIL: u64 = 4096;
// Used by scalar host and database probes, not structured reports.
const PROBE_OUTPUT_LIMIT: u64 = 256 * 1024;

#[derive(Clone, Default)]
pub(crate) struct Control {
    #[cfg(unix)]
    handlers: Option<std::sync::Arc<signals::Handlers>>,
}

impl Control {
    pub(crate) fn with_signals() -> Result<Self> {
        #[cfg(unix)]
        return Ok(Self {
            handlers: Some(std::sync::Arc::new(signals::Handlers::register()?)),
        });
        #[cfg(not(unix))]
        Ok(Self::default())
    }

    pub(crate) fn signal(&self) -> Option<i32> {
        #[cfg(unix)]
        return self
            .handlers
            .as_ref()
            .and_then(|handlers| handlers.signal());
        #[cfg(not(unix))]
        None
    }

    pub(crate) fn check(&self) -> Result<()> {
        if let Some(signal) = self.signal() {
            anyhow::bail!("interrupted by signal {signal}");
        }
        Ok(())
    }

    pub(crate) fn pause(&self, duration: Duration) -> Result<()> {
        let start = Instant::now();
        loop {
            self.check()?;
            let remaining = duration.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                return Ok(());
            }
            std::thread::sleep(remaining.min(POLL_INTERVAL));
        }
    }
}

#[cfg(unix)]
mod signals {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use anyhow::Context;
    use signal_hook::{
        SigId,
        consts::signal::{SIGINT, SIGTERM},
        flag,
        low_level::unregister,
    };

    use crate::Result;

    pub(super) struct Handlers {
        received: Arc<AtomicUsize>,
        registrations: [SigId; 2],
    }

    impl Handlers {
        pub(super) fn register() -> Result<Self> {
            let received = Arc::new(AtomicUsize::new(0));
            let interrupt = flag::register_usize(SIGINT, received.clone(), SIGINT as usize)
                .context("registering SIGINT handler")?;
            let terminate = flag::register_usize(SIGTERM, received.clone(), SIGTERM as usize)
                .context("registering SIGTERM handler")
                .inspect_err(|_| {
                    unregister(interrupt);
                })?;
            Ok(Self {
                received,
                registrations: [interrupt, terminate],
            })
        }

        pub(super) fn signal(&self) -> Option<i32> {
            let signal = self.received.load(Ordering::SeqCst) as i32;
            (signal != 0).then_some(signal)
        }
    }

    impl Drop for Handlers {
        fn drop(&mut self) {
            for id in self.registrations {
                unregister(id);
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct WatchdogExpired {
    pid: u32,
    timeout: Duration,
    stderr_tail: Vec<u8>,
}

impl fmt::Display for WatchdogExpired {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            out,
            "process {} timed out after {:?}",
            self.pid, self.timeout
        )?;
        if !self.stderr_tail.is_empty() {
            let stderr = String::from_utf8_lossy(&self.stderr_tail);
            write!(
                out,
                "\nsubprocess stderr (last {} bytes):\n",
                self.stderr_tail.len()
            )?;
            // Terminal controls in child output can overwrite the timeout message.
            let stderr = stderr.trim_end_matches(['\r', '\n']);
            let mut start = 0;
            for (index, ch) in stderr.char_indices() {
                if ch.is_control() && !matches!(ch, '\n' | '\t') {
                    out.write_str(&stderr[start..index])?;
                    start = index + ch.len_utf8();
                    if ch != '\r' || !stderr[start..].starts_with('\n') {
                        write!(out, "{}", ch.escape_debug())?;
                    }
                }
            }
            out.write_str(&stderr[start..])?;
        }
        Ok(())
    }
}

impl std::error::Error for WatchdogExpired {}

// WNOWAIT keeps the leader's PID reserved until group signaling has finished.
#[cfg(any(
    target_os = "android",
    target_os = "dragonfly",
    target_os = "freebsd",
    target_os = "haiku",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
))]
#[path = "process/unix.rs"]
mod platform;

#[cfg(not(any(
    target_os = "android",
    target_os = "dragonfly",
    target_os = "freebsd",
    target_os = "haiku",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
)))]
mod platform {
    use std::{
        io::{Read, Seek, Write},
        process::{Command, ExitStatus},
        time::Duration,
    };

    use crate::{Result, process::Control};

    pub(crate) enum Child {}

    impl Child {
        pub(crate) fn spawn(_: &mut Command) -> Result<Self> {
            unsupported()
        }

        pub(crate) fn id(&self) -> u32 {
            match *self {}
        }

        pub(crate) fn try_wait(&mut self) -> Result<Option<ExitStatus>> {
            match *self {}
        }

        pub(crate) fn wait(&mut self, _: &Control, _: Duration) -> Result<ExitStatus> {
            match *self {}
        }

        #[cfg(unix)]
        pub(crate) fn kill(&self) -> Result<()> {
            match *self {}
        }
    }

    pub(super) fn supported() -> Result<()> {
        unsupported()
    }

    pub(super) fn capture_into(
        _: &Control,
        _: &mut Command,
        _: Duration,
        _: (&mut impl Write, u64),
        _: (&mut (impl Write + Read + Seek), u64),
    ) -> Result<ExitStatus> {
        unsupported()
    }

    fn unsupported<T>() -> Result<T> {
        anyhow::bail!("owned process groups require Unix waitid(WNOWAIT) support")
    }
}

pub(crate) use platform::Child;

pub(crate) fn require_support() -> Result<()> {
    platform::supported()
}

pub(crate) fn capture(ctl: &Control, command: &mut Command, timeout: Duration) -> Result<Output> {
    capture_bounded(
        ctl,
        command,
        timeout,
        PROBE_OUTPUT_LIMIT,
        PROBE_OUTPUT_LIMIT,
    )
}

pub(crate) fn capture_bounded(
    ctl: &Control,
    command: &mut Command,
    timeout: Duration,
    stdout_limit: u64,
    stderr_limit: u64,
) -> Result<Output> {
    let mut stdout = Vec::new();
    let mut stderr = Cursor::new(Vec::new());
    let status = platform::capture_into(
        ctl,
        command,
        timeout,
        (&mut stdout, stdout_limit),
        (&mut stderr, stderr_limit),
    )
    .with_context(|| format!("capturing subprocess {:?}", command.get_program()))?;
    Ok(Output {
        status,
        stdout,
        stderr: stderr.into_inner(),
    })
}

/// Spool bounded output to files instead of holding a whole build log in memory.
pub(crate) fn capture_streams(
    ctl: &Control,
    command: &mut Command,
    timeout: Duration,
    stdout_limit: u64,
    stderr_limit: u64,
) -> Result<(ExitStatus, File, File)> {
    ctl.check()?;
    let mut stdout = tempfile::tempfile().context("creating subprocess stdout capture")?;
    let mut stderr = tempfile::tempfile().context("creating subprocess stderr capture")?;
    let status = platform::capture_into(
        ctl,
        command,
        timeout,
        (&mut stdout, stdout_limit),
        (&mut stderr, stderr_limit),
    )
    .with_context(|| format!("capturing subprocess {:?}", command.get_program()))?;
    stdout.rewind().context("rewinding subprocess stdout")?;
    stderr.rewind().context("rewinding subprocess stderr")?;
    Ok((status, stdout, stderr))
}
