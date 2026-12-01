use std::{
    collections::VecDeque,
    io::{self, Read, Seek, SeekFrom, Write},
    os::{fd::AsFd, unix::process::CommandExt},
    process::{Command, ExitStatus, Stdio},
    time::{Duration, Instant},
};

use anyhow::{Context, ensure};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    io::{Errno, ioctl_fionbio, ioctl_fionread},
    process::{Pid, Signal, WaitId, WaitIdOptions, kill_process_group, waitid},
};

use crate::Result;

use super::{Control, POLL_INTERVAL, WATCHDOG_STDERR_TAIL, WatchdogExpired};

const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);
const KILL_GRACE: Duration = Duration::from_secs(5);

struct Watchdog {
    start: Instant,
    timeout: Duration,
}

impl Watchdog {
    fn new(timeout: Duration) -> Self {
        Self {
            start: Instant::now(),
            timeout,
        }
    }

    fn remaining(&self, ctl: &Control) -> Result<Duration> {
        ctl.check()?;
        Ok(self.timeout.saturating_sub(self.start.elapsed()))
    }
}

pub(crate) struct Child {
    child: std::process::Child,
    pgid: Option<Pid>,
    status: Option<ExitStatus>,
}

pub(super) fn supported() -> Result<()> {
    Ok(())
}

impl Child {
    pub(crate) fn spawn(command: &mut Command) -> Result<Self> {
        let child = command
            .process_group(0)
            .spawn()
            .with_context(|| format!("starting subprocess {:?}", command.get_program()))?;
        let pgid = Pid::from_child(&child);
        Ok(Self {
            child,
            pgid: Some(pgid),
            status: None,
        })
    }

    pub(crate) fn id(&self) -> u32 {
        self.child.id()
    }

    fn signal(&self, signal: Signal) -> Result<()> {
        if let Some(pgid) = self.pgid {
            match kill_process_group(pgid, signal) {
                Ok(()) | Err(Errno::SRCH) => (),
                Err(error) => {
                    return Err(error)
                        .with_context(|| format!("sending {signal:?} to process group {pgid}"));
                }
            }
        }
        Ok(())
    }

    fn terminate(&self) -> Result<()> {
        self.signal(Signal::TERM)
    }

    pub(crate) fn kill(&self) -> Result<()> {
        self.signal(Signal::KILL)
    }

    pub(crate) fn try_wait(&mut self) -> Result<Option<ExitStatus>> {
        if let Some(status) = self.status {
            return Ok(Some(status));
        }
        let pgid = self.pgid.context("owned process was reaped externally")?;
        loop {
            match waitid(
                WaitId::Pid(pgid),
                WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
            ) {
                Ok(None) => return Ok(None),
                Ok(Some(_)) => break,
                Err(Errno::INTR) => continue,
                Err(error) => {
                    if error == Errno::CHILD {
                        // We can no longer establish that this PID identifies our group.
                        self.pgid = None;
                    }
                    return Err(error).with_context(|| format!("polling process {pgid}"));
                }
            }
        }

        // Stop surviving descendants even after a successful leader exit, while
        // the unreaped leader still prevents reuse of its PID as another PGID.
        self.kill()?;
        let status = self
            .child
            .wait()
            .with_context(|| format!("reaping process {pgid}"))?;
        self.pgid = None;
        self.status = Some(status);
        Ok(Some(status))
    }

    pub(crate) fn wait(&mut self, ctl: &Control, timeout: Duration) -> Result<ExitStatus> {
        self.wait_until(ctl, &Watchdog::new(timeout), |delay| ctl.pause(delay))?
            .ok_or_else(|| {
                WatchdogExpired {
                    pid: self.id(),
                    timeout,
                    stderr_tail: Vec::new(),
                }
                .into()
            })
    }

    fn wait_until(
        &mut self,
        ctl: &Control,
        watchdog: &Watchdog,
        mut progress: impl FnMut(Duration) -> Result<()>,
    ) -> Result<Option<ExitStatus>> {
        loop {
            if watchdog.remaining(ctl)?.is_zero() {
                return Ok(None);
            }
            let status = self.try_wait()?;
            let remaining = watchdog.remaining(ctl)?;
            if remaining.is_zero() {
                return Ok(None);
            }
            if status.is_some() {
                return Ok(status);
            }
            progress(remaining.min(POLL_INTERVAL))?;
        }
    }

    fn stop(&mut self, mut progress: impl FnMut(Duration) -> Result<()>) -> Result<()> {
        if self.pgid.is_none() {
            return Ok(());
        }
        self.terminate()?;
        let ctl = Control::default();
        if self
            .wait_until(&ctl, &Watchdog::new(SHUTDOWN_GRACE), &mut progress)?
            .is_none()
        {
            self.kill()?;
            ensure!(
                self.wait_until(&ctl, &Watchdog::new(KILL_GRACE), progress)?
                    .is_some(),
                "process {} did not exit after SIGKILL",
                self.id()
            );
        }
        Ok(())
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        if let Err(error) = self.stop(|delay| {
            std::thread::sleep(delay);
            Ok(())
        }) {
            eprintln!("could not clean up subprocess {}: {error:#}", self.id());
        }
    }
}

pub(super) fn capture_into(
    ctl: &Control,
    command: &mut Command,
    timeout: Duration,
    (out, stdout_limit): (&mut impl Write, u64),
    (err, stderr_limit): (&mut (impl Write + Read + Seek), u64),
) -> Result<ExitStatus> {
    // If setup fails, close any readers before the group's fallback cleanup.
    ctl.check()?;
    let watchdog = Watchdog::new(timeout);
    let mut child = Child::spawn(command.stdout(Stdio::piped()).stderr(Stdio::piped()))?;
    let mut stdout = Pipe::new(
        child
            .child
            .stdout
            .take()
            .context("missing subprocess stdout pipe")?,
    )
    .context("setting subprocess stdout nonblocking")?;
    let mut stderr = Pipe::new(
        child
            .child
            .stderr
            .take()
            .context("missing subprocess stderr pipe")?,
    )
    .context("setting subprocess stderr nonblocking")?;
    let mut out = Capture::new(out, stdout_limit);
    let mut err = Capture::new(err, stderr_limit);
    let mut buffer = [0; 32 * 1024];
    let mut stderr_at_exit = None;
    let status = (|| -> Result<Option<ExitStatus>> {
        let Some(status) = child.wait_until(ctl, &watchdog, |_| {
            // One chunk from each stream per turn keeps the two pipes fair.
            let out_read = out
                .drain_chunk(&mut stdout, &mut buffer)
                .context("reading subprocess stdout")?;
            if watchdog.remaining(ctl)?.is_zero() {
                return Ok(());
            }
            let err_read = err
                .drain_chunk(&mut stderr, &mut buffer)
                .context("reading subprocess stderr")?;
            if out_read == 0 && err_read == 0 {
                let delay = watchdog.remaining(ctl)?.min(POLL_INTERVAL);
                if !delay.is_zero() {
                    wait_for_output(&stdout, &stderr, delay)
                        .context("waiting for subprocess output")?;
                }
            }
            Ok(())
        })?
        else {
            return Ok(None);
        };
        // Snapshot both pipes before writing either stream. An escaped
        // descendant can keep a pipe open and write while the sink is busy.
        let mut out_ready = stdout.pending().context("inspecting subprocess stdout")?;
        let err_ready =
            stderr_at_exit.insert(stderr.pending().context("inspecting subprocess stderr")?);
        if !out
            .drain_pending(&mut stdout, &mut out_ready, &mut buffer, ctl, &watchdog)
            .context("reading subprocess stdout")?
            || !err
                .drain_pending(&mut stderr, err_ready, &mut buffer, ctl, &watchdog)
                .context("reading subprocess stderr")?
        {
            return Ok(None);
        }
        Ok((!watchdog.remaining(ctl)?.is_zero()).then_some(status))
    })();
    match status {
        Ok(Some(status)) => Ok(status),
        Ok(None) => Err(timed_out(
            &mut child,
            timeout,
            &mut stdout,
            &mut stderr,
            &mut err,
            stderr_at_exit,
            &mut buffer,
        )),
        Err(error) => {
            // Cancellation and capture failures still allow the child to finish
            // its TERM handler. Drain both pipes without retaining more output.
            match stop_capturing(&mut child, &mut stdout, &mut stderr, &mut buffer, |_| {}) {
                Ok(()) => Err(error),
                Err(cleanup) => Err(error.context(format!(
                    "cleaning up failed subprocess capture: {cleanup:#}"
                ))),
            }
        }
    }
}

struct Capture<W> {
    sink: W,
    limit: u64,
    written: u64,
}

impl<W: Write> Capture<W> {
    fn new(sink: W, limit: u64) -> Self {
        Self {
            sink,
            limit,
            written: 0,
        }
    }

    fn drain_chunk(&mut self, source: &mut Pipe<impl Read>, buffer: &mut [u8]) -> Result<usize> {
        let remaining = self.limit - self.written;
        // Detect overflow, but never write even one byte beyond the budget.
        let read_max = remaining.saturating_add(1).min(buffer.len() as u64) as usize;
        let read = source.read_available(&mut buffer[..read_max])?;
        if read == 0 {
            return Ok(0);
        }
        self.check_budget(read as u64)?;
        self.write(&buffer[..read])?;
        Ok(read)
    }

    fn drain_pending(
        &mut self,
        source: &mut Pipe<impl Read>,
        ready: &mut u64,
        buffer: &mut [u8],
        ctl: &Control,
        watchdog: &Watchdog,
    ) -> Result<bool> {
        if watchdog.remaining(ctl)?.is_zero() {
            return Ok(false);
        }
        self.check_budget(*ready)?;
        while *ready != 0 {
            if watchdog.remaining(ctl)?.is_zero() {
                return Ok(false);
            }
            self.write(read_pending_chunk(&mut source.reader, ready, buffer)?)?;
        }
        Ok(true)
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.sink.write_all(bytes)?;
        self.written += bytes.len() as u64;
        Ok(())
    }

    fn check_budget(&self, bytes: u64) -> Result<()> {
        let limit = self.limit;
        ensure!(
            bytes <= limit - self.written,
            "output exceeds the {limit}-byte capture limit"
        );
        Ok(())
    }
}

impl<W: Read + Seek> Capture<W> {
    fn prepend_tail(&mut self, tail: &mut VecDeque<u8>, buffer: &mut [u8]) -> io::Result<()> {
        let len = self.written.min(WATCHDOG_STDERR_TAIL - tail.len() as u64) as usize;
        if len != 0 {
            self.sink.seek(SeekFrom::Start(self.written - len as u64))?;
            self.sink.read_exact(&mut buffer[..len])?;
            tail.extend(&buffer[..len]);
            tail.rotate_right(len);
        }
        Ok(())
    }
}

struct Pipe<R> {
    reader: R,
    closed: bool,
}

impl<R: Read + AsFd> Pipe<R> {
    fn new(reader: R) -> io::Result<Self> {
        ioctl_fionbio(&reader, true)?;
        Ok(Self {
            reader,
            closed: false,
        })
    }

    fn pending(&self) -> io::Result<u64> {
        if self.closed {
            Ok(0)
        } else {
            Ok(ioctl_fionread(&self.reader)?)
        }
    }
}

impl<R: Read> Pipe<R> {
    fn read_available(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.closed {
            return Ok(0);
        }
        loop {
            match self.reader.read(buffer) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(0),
                result => {
                    self.closed = !matches!(result, Ok(1..));
                    return result;
                }
            }
        }
    }
}

fn wait_for_output(
    stdout: &Pipe<impl AsFd>,
    stderr: &Pipe<impl AsFd>,
    delay: Duration,
) -> io::Result<()> {
    let mut fds = [
        PollFd::new(&stdout.reader, PollFlags::IN),
        PollFd::new(&stderr.reader, PollFlags::IN),
    ];
    // EOF itself stays readable; exclude closed pipes to avoid a busy loop.
    let active = &mut fds[usize::from(stdout.closed)..2 - usize::from(stderr.closed)];
    let timeout = Timespec::try_from(delay).expect("poll wait is at most POLL_INTERVAL");
    match poll(active, Some(&timeout)) {
        Ok(_) | Err(Errno::INTR) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn read_pending_chunk<'a>(
    source: &mut impl Read,
    ready: &mut u64,
    buffer: &'a mut [u8],
) -> io::Result<&'a [u8]> {
    let len = (*ready).min(buffer.len() as u64) as usize;
    let bytes = &mut buffer[..len];
    source.read_exact(bytes)?;
    *ready -= len as u64;
    Ok(bytes)
}

fn stop_capturing(
    child: &mut Child,
    stdout: &mut Pipe<impl Read + AsFd>,
    stderr: &mut Pipe<impl Read + AsFd>,
    buffer: &mut [u8],
    mut on_stderr: impl FnMut(&[u8]),
) -> Result<()> {
    let mut read_error = None;
    // A TERM handler can write more than a pipe buffer before it exits.
    let cleanup = child.stop(|delay| {
        let out = stdout.read_available(buffer);
        let err = stderr
            .read_available(buffer)
            .inspect(|&len| on_stderr(&buffer[..len]));
        let mut progressed = false;
        for read in [out, err] {
            match read {
                Ok(len) => progressed |= len != 0,
                Err(error) => {
                    read_error.get_or_insert_with(|| {
                        anyhow::Error::from(error).context("reading subprocess shutdown output")
                    });
                }
            }
        }
        if !progressed && let Err(error) = wait_for_output(stdout, stderr, delay) {
            read_error.get_or_insert_with(|| {
                anyhow::Error::from(error).context("waiting for subprocess shutdown output")
            });
            // Don't abandon group cleanup just because polling failed.
            std::thread::sleep(delay);
        }
        Ok(())
    });
    match (cleanup, read_error) {
        (Ok(()), None) => Ok(()),
        (Err(error), None) | (Ok(()), Some(error)) => Err(error),
        (Err(error), Some(read_error)) => Err(error.context(format!("{read_error:#}"))),
    }
}

fn timed_out(
    child: &mut Child,
    timeout: Duration,
    stdout: &mut Pipe<impl Read + AsFd>,
    stderr: &mut Pipe<impl Read + AsFd>,
    captured: &mut Capture<impl Read + Seek>,
    stderr_at_exit: Option<u64>,
    buffer: &mut [u8],
) -> anyhow::Error {
    let limit = WATCHDOG_STDERR_TAIL as usize;
    let mut tail = VecDeque::new();
    let mut append = |bytes: &[u8]| {
        let bytes = &bytes[bytes.len().saturating_sub(limit)..];
        let expired = (tail.len() + bytes.len()).saturating_sub(limit);
        tail.drain(..expired);
        tail.extend(bytes);
    };
    let cleanup = stop_capturing(child, stdout, stderr, buffer, &mut append);
    let last = stderr_at_exit
        .map_or_else(|| stderr.pending(), Ok)
        .and_then(|mut ready| {
            while ready != 0 {
                append(read_pending_chunk(&mut stderr.reader, &mut ready, buffer)?);
            }
            Ok(())
        });
    // Signal and drain the live group first; older captured data is needed
    // only if shutdown output did not already fill the tail.
    let previous = captured.prepend_tail(&mut tail, buffer);
    let mut error = anyhow::Error::from(WatchdogExpired {
        pid: child.id(),
        timeout,
        stderr_tail: tail.into(),
    });
    if let Err(read_error) = previous {
        error = error.context(format!("reading captured subprocess stderr: {read_error}"));
    }
    if let Err(read_error) = last {
        error = error.context(format!("reading subprocess shutdown output: {read_error}"));
    }
    if let Err(cleanup_error) = cleanup {
        error = error.context(format!(
            "cleaning up timed out subprocess: {cleanup_error:#}"
        ));
    }
    error
}
