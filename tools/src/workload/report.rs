mod notes;

use std::{
    ffi::OsStr,
    fs::{self, File},
    io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use anyhow::{Context, bail, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{
    Result,
    backend::Backend,
    process::{Control, WatchdogExpired, capture},
    root,
};

use super::{Args, Suite};

const OUTPUT_ERROR: &str =
    "output must be a regular file in an existing directory, or the null device";
const FIXED_INPUTS: &[&str] = &[
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    "tools/Cargo.toml",
];
const CARGO_CONFIGS: &[&str] = &[".cargo/config", ".cargo/config.toml"];
const SOURCE_TREES: &[&str] = &["src", "benches", "tools/src"];
const SOURCE_OUTPUT_ERROR: &str = "report output must not replace a workload source input";

pub(super) fn null_device() -> &'static Path {
    if cfg!(windows) {
        Path::new("NUL")
    } else {
        Path::new("/dev/null")
    }
}

pub(super) fn destination(path: &Path, ctl: &Control) -> Result<PathBuf> {
    ctl.check()?;
    let path = resolve_destination(path)?;
    if path != null_device() {
        check_source_output(root(), &path, ctl)?;
    }
    Ok(path)
}

fn resolve_destination(path: &Path) -> Result<PathBuf> {
    ensure!(entry_name(path).is_some(), OUTPUT_ERROR);
    if path == null_device() {
        return Ok(path.to_owned());
    }
    let resolved = resolve_entry(path.to_owned()).context(OUTPUT_ERROR)?;
    if resolved != null_device() {
        match resolved.symlink_metadata() {
            Ok(entry) => ensure!(entry.is_file(), OUTPUT_ERROR),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).context(OUTPUT_ERROR),
        }
    }
    Ok(resolved)
}

fn entry_name(path: &Path) -> Option<&OsStr> {
    let name = path.file_name()?;
    // Path components ignore trailing separators and `/.`; such spellings
    // cannot name a regular file or be turned into one by publication.
    path.as_os_str()
        .as_encoded_bytes()
        .ends_with(name.as_encoded_bytes())
        .then_some(name)
}

// Resolve the entry even if its final symlink target is not there yet.
fn resolve_entry(mut path: PathBuf) -> io::Result<PathBuf> {
    for _ in 0..40 {
        match path.canonicalize() {
            Ok(path) => return Ok(path),
            Err(missing) if missing.kind() == io::ErrorKind::NotFound => {
                let parent = path
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."));
                match path.read_link() {
                    Ok(target) => path = parent.join(target),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        let name = entry_name(&path).ok_or(missing)?;
                        let parent = parent.canonicalize()?;
                        if !parent.metadata()?.is_dir() {
                            return Err(io::ErrorKind::NotADirectory.into());
                        }
                        return Ok(parent.join(name));
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::other("too many symbolic links"))
}

pub(super) struct Evidence<'a> {
    path: Option<&'a Path>,
    ctl: &'a Control,
    pub(super) fields: Value,
    runs: tempfile::SpooledTempFile,
    committed_bytes: u64,
}

impl Evidence<'_> {
    pub(super) fn append(&mut self, result: Value) -> Result<()> {
        // A failed serialization or flush must not include a partial run in the
        // final failure checkpoint. Publish only the successfully written prefix.
        self.runs.seek(SeekFrom::Start(self.committed_bytes))?;
        let mut writer = BufWriter::new(&mut self.runs);
        if self.committed_bytes != 0 {
            writer.write_all(b",\n")?;
        }
        writer.write_all(b"    ")?;
        serde_json::to_writer(&mut writer, &result)?;
        writer.flush()?;
        drop(writer);
        self.committed_bytes = self.runs.stream_position()?;
        Ok(())
    }

    fn emit(&mut self, writer: impl Write, ctl: Option<&Control>) -> Result<()> {
        let mut writer = BufWriter::new(CheckedIo { inner: writer, ctl });
        let result = self
            .emit_json(&mut writer, ctl)
            .and_then(|()| Ok(writer.flush()?));
        // On cancellation/error, dropping BufWriter would attempt more I/O.
        let _ = writer.into_parts();
        result
    }

    fn emit_json(&mut self, mut writer: impl Write, ctl: Option<&Control>) -> Result<()> {
        ctl.map_or(Ok(()), Control::check)?;
        let fields = self.fields.as_object().context("invalid report fields")?;
        writer.write_all(b"{\n")?;
        for (key, value) in fields {
            writer.write_all(b"  ")?;
            serde_json::to_writer(&mut writer, key)?;
            writer.write_all(b": ")?;
            serde_json::to_writer(&mut writer, value)?;
            writer.write_all(b",\n")?;
        }
        writer.write_all(b"  \"runs\": [\n")?;
        self.runs.rewind()?;
        let runs = (&mut self.runs).take(self.committed_bytes);
        let copied = io::copy(&mut CheckedIo { inner: runs, ctl }, &mut writer)?;
        ensure!(copied == self.committed_bytes, "incomplete report spool");
        ctl.map_or(Ok(()), Control::check)?;
        writer.write_all(b"\n  ]\n}\n")?;
        Ok(())
    }

    pub(super) fn checkpoint(&mut self) -> Result<()> {
        let ctl = self.ctl;
        self.publish(Some(ctl))?;
        ctl.check()
    }

    fn publish(&mut self, ctl: Option<&Control>) -> Result<()> {
        if let Some(path) = self.path {
            write_report(path, ctl, |file| self.emit(file, ctl))?;
        }
        Ok(())
    }
}

struct CheckedIo<'a, T> {
    inner: T,
    ctl: Option<&'a Control>,
}

impl<T> CheckedIo<'_, T> {
    fn check(&self) -> io::Result<()> {
        self.ctl
            .map_or(Ok(()), Control::check)
            .map_err(io::Error::other)
    }
}

impl<R: Read> Read for CheckedIo<'_, R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.check()?;
        self.inner.read(buffer)
    }
}

impl<W: Write> Write for CheckedIo<'_, W> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.check()?;
        self.inner.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.check()?;
        self.inner.flush()
    }
}

fn write_report(
    path: &Path,
    ctl: Option<&Control>,
    write: impl FnOnce(&mut File) -> Result<()>,
) -> Result<()> {
    ctl.map_or(Ok(()), Control::check)?;
    let parent = path.parent().context(OUTPUT_ERROR)?;
    let mut staged = tempfile::Builder::new()
        .prefix(".uigram-report-")
        .suffix(".tmp")
        .tempfile_in(parent)?;
    write(staged.as_file_mut())?;
    ctl.map_or(Ok(()), Control::check)?;
    match path.symlink_metadata() {
        Ok(entry) => {
            ensure!(entry.is_file(), OUTPUT_ERROR);
            // Persist renames the staged inode over the destination, retaining its mode.
            #[cfg(unix)]
            {
                ctl.map_or(Ok(()), Control::check)?;
                staged
                    .as_file()
                    .set_permissions(entry.permissions())
                    .with_context(|| format!("setting report mode for {}", path.display()))?;
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    // Persist atomically replaces the path but syncs neither the data nor
    // the rename. Keep the parent open for the post-rename sync on Unix.
    #[cfg(unix)]
    let directory = {
        use rustix::fs::{Mode, OFlags, open};
        ctl.map_or(Ok(()), Control::check)?;
        open(
            parent,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map(File::from)
        .with_context(|| format!("opening report directory {}", parent.display()))?
    };
    ctl.map_or(Ok(()), Control::check)?;
    staged
        .as_file()
        .sync_all()
        .with_context(|| format!("syncing staged report for {}", path.display()))?;
    ctl.map_or(Ok(()), Control::check)?;
    staged
        .persist(path)
        .with_context(|| format!("publishing report to {}", path.display()))?;
    #[cfg(unix)]
    directory
        .sync_all()
        .with_context(|| format!("syncing report directory {}", parent.display()))?;
    Ok(())
}

pub(super) fn checkpointed(
    path: Option<&Path>,
    mut fields: Value,
    ctl: &Control,
    run: impl FnOnce(Option<&mut Evidence<'_>>) -> Result<()>,
) -> Result<()> {
    if path == Some(null_device()) {
        ctl.check()?;
        run(None)?;
        return ctl.check();
    }
    const RESIDENT_RUN_BYTES: usize = 1024 * 1024;
    let runs = match path.and_then(Path::parent) {
        Some(parent) => tempfile::spooled_tempfile_in(RESIDENT_RUN_BYTES, parent),
        None => tempfile::spooled_tempfile(RESIDENT_RUN_BYTES),
    };
    fields["status"] = json!("running");
    let mut report = Evidence {
        path,
        ctl,
        fields,
        runs,
        committed_bytes: 0,
    };
    report.publish(Some(ctl))?;
    if let Some(path) = path {
        eprintln!("Saving report checkpoints to {}", path.display());
    }
    let result = ctl
        .check()
        .and_then(|()| run(Some(&mut report)))
        .and_then(|()| {
            report.fields["status"] = json!("complete");
            if path.is_some() {
                report.checkpoint()
            } else {
                report.emit(io::stdout().lock(), Some(ctl))?;
                ctl.check()
            }
        });
    if let Err(error) = &result {
        let (status, error_type) = match ctl.signal() {
            Some(signal) => ("interrupted", interruption_type(signal)),
            None => ("failed", failure_type(error)),
        };
        report.fields["status"] = json!(status);
        report.fields["error_type"] = json!(error_type);
        // The last committed run prefix must survive a graceful interruption.
        // In particular, don't abort this publication on the signal it records.
        if let Err(checkpoint_error) = report.publish(None) {
            eprintln!(
                "Could not save final report checkpoint: {}",
                failure_type(&checkpoint_error)
            );
        }
    }
    result
}

fn interruption_type(signal: i32) -> &'static str {
    #[cfg(unix)]
    {
        use signal_hook::consts::signal::{SIGINT, SIGTERM};
        match signal {
            SIGINT => return "sigint",
            SIGTERM => return "sigterm",
            _ => {}
        }
    }
    let _ = signal;
    "interrupted"
}

fn failure_type(error: &anyhow::Error) -> &'static str {
    if error.is::<WatchdogExpired>() {
        "process_timeout"
    } else if let Some(error) = error.downcast_ref::<io::Error>() {
        match error.kind() {
            io::ErrorKind::TimedOut => "io_timeout",
            io::ErrorKind::NotFound => "not_found",
            io::ErrorKind::PermissionDenied => "permission_denied",
            _ => "io",
        }
    } else if error.is::<serde_json::Error>() {
        "invalid_json"
    } else {
        "workload_failure"
    }
}

pub(super) fn validate_configuration(
    suite: Suite,
    requested: &Value,
    result: &Value,
) -> Result<()> {
    let requested = requested
        .as_object()
        .context("requested workload configuration must be an object")?;
    let reported = result
        .get("config")
        .and_then(Value::as_object)
        .context("workload report is missing its configuration")?;
    let mut mismatches = Vec::new();
    for (field, expected) in requested {
        // These inputs are intentionally absent from the workers' typed config echoes.
        if matches!(
            field.as_str(),
            "database_url" | "crash_marker_path" | "crash_fixture_address" | "crash_index"
        ) || (suite == Suite::Native && field == "workspace_path")
        {
            continue;
        }
        if reported.get(field) != Some(expected) {
            mismatches.push(field.as_str());
        }
    }
    if !mismatches.is_empty() {
        mismatches.sort_unstable();
        bail!(
            "workload report configuration differs from the request: {}",
            mismatches.join(", ")
        );
    }
    Ok(())
}

pub(super) fn validate_completion(expected: u64, result: &Value) -> Result<()> {
    let completed = result["completed"]
        .as_u64()
        .context("workload report is missing a valid completed count")?;
    ensure!(
        completed == expected,
        "workload report completed count differs from the request: expected {expected}, got {completed}"
    );
    Ok(())
}

pub(super) fn validate_preparation(scenario: &str, config: &Value, result: &Value) -> Result<()> {
    // Clean preparation does not echo Config. Check the dimensions it does report;
    // killed workers instead use the crash coordinator's marker and index checks.
    if scenario == "restart" {
        ensure!(
            result["prepared"]
                .as_u64()
                .is_some_and(|count| config["events"] == count),
            "workload preparation report configuration differs from the request: prepared (events)"
        );
    } else {
        ensure!(
            result["prepared"] == 1,
            "workload preparation report did not prepare one upload: prepared"
        );
        ensure!(
            result["fixture"]["verified_file_bytes"]
                .as_u64()
                .is_some_and(|bytes| config["payload_bytes"] == bytes),
            "workload preparation report configuration differs from the request: fixture.verified_file_bytes (payload_bytes)"
        );
    }
    Ok(())
}

pub(super) fn redact(result: &mut Value, backend: Backend) -> Result<()> {
    ensure!(
        result.get("config").is_some_and(Value::is_object),
        "workload report is missing its configuration"
    );
    redact_value(result);
    result["config"]["storage_path"] = if backend == Backend::Redb {
        json!("<temporary>")
    } else {
        Value::Null
    };
    Ok(())
}

fn redact_value(value: &mut Value) {
    match value {
        Value::Object(object) => {
            for key in ["database_url", "crash_marker_path", "crash_fixture_address"] {
                object.remove(key);
            }
            for (key, child) in object {
                if matches!(key.as_str(), "workspace_path" | "storage_path") && !child.is_null() {
                    *child = json!("<temporary>");
                } else {
                    redact_value(child);
                }
            }
        }
        Value::Array(list) => list.iter_mut().for_each(redact_value),
        _ => {}
    }
}

pub(super) fn initial(args: &Args) -> Value {
    let recorded = jiff::Timestamp::now().to_string();
    let recorded_at_utc = match recorded.strip_suffix('Z') {
        Some(time) => format!("{time}+00:00"),
        None => recorded,
    };
    json!({
        "suite": args.suite.name(), "recorded_at_utc": recorded_at_utc,
        "profile": if args.debug { "debug" } else { "release" },
        "notes": notes::for_suite(args.suite),
    })
}

pub(super) fn record_build(
    report: &mut Value,
    executable: &Path,
    command: Vec<String>,
    ctl: &Control,
) -> Result<()> {
    report["build_command"] = json!(command);
    let rustc = probe(ctl, "rustc", &["-Vv"])?;
    let (platform, machine) = host_platform(ctl)?;
    let cpu_model = read_proc("/proc/cpuinfo", ctl, |line| {
        Ok(line.split_once(':').and_then(|(name, value)| {
            matches!(name.trim(), "model name" | "Hardware").then(|| value.trim().to_owned())
        }))
    })?;
    let memory_total_kib = read_proc("/proc/meminfo", ctl, |line| {
        line.strip_prefix("MemTotal:")
            .map(|value| -> Result<u64> {
                Ok(value
                    .split_whitespace()
                    .next()
                    .context("missing MemTotal value")?
                    .parse()?)
            })
            .transpose()
    })?;
    let mut logical_cpus = 0_usize;
    read_proc::<()>("/proc/stat", ctl, |line| {
        if line
            .strip_prefix("cpu")
            .and_then(|rest| rest.as_bytes().first())
            .is_some_and(u8::is_ascii_digit)
        {
            logical_cpus += 1;
        }
        Ok(None)
    })?;
    let logical_cpus = if logical_cpus == 0 {
        std::thread::available_parallelism().ok().map(usize::from)
    } else {
        Some(logical_cpus)
    };
    report["platform"] = json!(platform);
    report["machine"] = json!(machine);
    report["logical_cpus"] = json!(logical_cpus);
    report["cpu_model"] = json!(cpu_model);
    report["memory_total_kib"] = json!(memory_total_kib);
    report["rustc"] = json!(rustc);
    let root = root();
    let mut buffer = [0; 64 * 1024];
    let lock = file_digest(&root.join("Cargo.lock"), &mut buffer, ctl)?;
    let source = source_digest(root, lock, &mut buffer, ctl)?;
    let executable = file_digest(executable, &mut buffer, ctl)?;
    report["source_sha256"] = json!(crate::sha256_hex(source));
    report["cargo_lock_sha256"] = json!(crate::sha256_hex(lock));
    report["executable_sha256"] = json!(crate::sha256_hex(executable));
    Ok(())
}

fn read_proc<T>(
    path: &str,
    ctl: &Control,
    mut select: impl FnMut(&str) -> Result<Option<T>>,
) -> Result<Option<T>> {
    ctl.check()?;
    let input = match open_regular(Path::new(path)) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).with_context(|| format!("opening {path}")),
    };
    let mut reader = BufReader::with_capacity(
        4096,
        CheckedIo {
            inner: input,
            ctl: Some(ctl),
        },
    );
    let mut line = String::new();
    loop {
        line.clear();
        if reader
            .read_line(&mut line)
            .with_context(|| format!("reading {path}"))?
            == 0
        {
            return Ok(None);
        }
        if let Some(value) = select(&line)? {
            return Ok(Some(value));
        }
    }
}

fn open_regular(path: &Path) -> io::Result<File> {
    // Check the opened inode, and do not wait for a writer if a path is a FIFO.
    #[cfg(unix)]
    let file = {
        use rustix::fs::{Mode, OFlags, open};
        File::from(open(
            path,
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )?)
    };
    #[cfg(not(unix))]
    let file = File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not a regular file",
        ));
    }
    Ok(file)
}

fn probe(ctl: &Control, executable: &str, args: &[&str]) -> Result<String> {
    let result = capture(
        ctl,
        Command::new(executable).args(args).current_dir(root()),
        Duration::from_secs(15),
    )?;
    ensure!(
        result.status.success(),
        "{executable} failed: {}",
        result.status
    );
    Ok(String::from_utf8(result.stdout)?.trim().to_owned())
}

#[cfg(unix)]
fn host_platform(ctl: &Control) -> Result<(String, String)> {
    let facts = probe(ctl, "uname", &["-srm"])?;
    let mut parts = facts.split_whitespace();
    let system = parts.next().context("uname omitted the operating system")?;
    let release = parts
        .next()
        .context("uname omitted the operating system release")?;
    let machine = parts
        .next()
        .context("uname omitted the machine architecture")?;
    Ok((format!("{system}-{release}-{machine}"), machine.to_owned()))
}

#[cfg(not(unix))]
fn host_platform(_: &Control) -> Result<(String, String)> {
    Ok((std::env::consts::OS.into(), std::env::consts::ARCH.into()))
}

fn file_digest(path: &Path, buffer: &mut [u8], ctl: &Control) -> Result<[u8; 32]> {
    ctl.check()?;
    let mut file =
        open_regular(path).with_context(|| format!("opening {} for SHA-256", path.display()))?;
    let mut digest = Sha256::new();
    loop {
        ctl.check()?;
        let len = file
            .read(buffer)
            .with_context(|| format!("reading {} for SHA-256", path.display()))?;
        ctl.check()?;
        if len == 0 {
            return Ok(digest.finalize().into());
        }
        digest.update(&buffer[..len]);
    }
}

fn rust_source(path: &Path) -> bool {
    path.extension().is_some_and(|ext| ext == "rs")
}

fn check_source_output(root: &Path, output: &Path, ctl: &Control) -> Result<()> {
    for input in FIXED_INPUTS.iter().chain(CARGO_CONFIGS) {
        ctl.check()?;
        match resolve_entry(root.join(input)) {
            Ok(input) => ensure!(input != output, SOURCE_OUTPUT_ERROR),
            // An absent parent cannot contain the resolved output.
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("resolving {}", root.join(input).display()));
            }
        }
    }
    visit_sources(root, Some(output), ctl, |_| {})
}

fn visit_sources(
    root: &Path,
    output: Option<&Path>,
    ctl: &Control,
    mut visit: impl FnMut(PathBuf),
) -> Result<()> {
    let mut ancestors = Vec::new();
    for name in SOURCE_TREES {
        ctl.check()?;
        let dir = root.join(name);
        let resolved = dir
            .canonicalize()
            .with_context(|| format!("resolving {}", dir.display()))?;
        walk_sources(&dir, resolved, &mut ancestors, output, ctl, &mut visit)?;
    }
    Ok(())
}

fn walk_sources(
    dir: &Path,
    resolved: PathBuf,
    ancestors: &mut Vec<PathBuf>,
    output: Option<&Path>,
    ctl: &Control,
    visit: &mut impl FnMut(PathBuf),
) -> Result<()> {
    ctl.check()?;
    if ancestors.contains(&resolved) {
        return Ok(());
    }
    ensure!(
        !output.is_some_and(|output| {
            rust_source(output) && output.parent() == Some(resolved.as_path())
        }),
        SOURCE_OUTPUT_ERROR
    );
    ancestors.push(resolved);
    for entry in dir
        .read_dir()
        .with_context(|| format!("listing {}", dir.display()))?
    {
        ctl.check()?;
        let entry = entry?;
        let path = entry.path();
        let kind = entry.file_type()?;
        if kind.is_dir() {
            let resolved = ancestors
                .last()
                .expect("current directory")
                .join(entry.file_name());
            walk_sources(&path, resolved, ancestors, output, ctl, visit)?;
        } else if kind.is_symlink() {
            let resolved = match path.canonicalize() {
                Ok(resolved) => resolved,
                Err(error) if error.kind() == io::ErrorKind::NotFound && !rust_source(&path) => {
                    continue;
                }
                Err(error) => {
                    return Err(error).with_context(|| format!("resolving {}", path.display()));
                }
            };
            let target = resolved.metadata()?;
            if target.is_dir() {
                // Use the logical alias in the digest and the resolved path
                // only for cycle detection and output conflict checks.
                walk_sources(&path, resolved, ancestors, output, ctl, visit)?;
            } else if rust_source(&path) {
                ensure!(target.is_file(), "{} is not a regular file", path.display());
                ensure!(Some(resolved.as_path()) != output, SOURCE_OUTPUT_ERROR);
                visit(path);
            }
        } else if rust_source(&path) {
            ensure!(kind.is_file(), "{} is not a regular file", path.display());
            visit(path);
        }
    }
    ancestors.pop();
    Ok(())
}

fn source_digest(
    root: &Path,
    lock: [u8; 32],
    buffer: &mut [u8],
    ctl: &Control,
) -> Result<[u8; 32]> {
    let mut files: Vec<_> = FIXED_INPUTS.iter().map(|path| root.join(path)).collect();
    // Cargo prefers the extensionless spelling if both files are present.
    for path in CARGO_CONFIGS {
        ctl.check()?;
        let path = root.join(path);
        match fs::metadata(&path) {
            Ok(metadata) => {
                ensure!(
                    metadata.is_file(),
                    "{} is not a regular file",
                    path.display()
                );
                files.push(path);
                break;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
        }
    }
    visit_sources(root, None, ctl, |path| files.push(path))?;
    files.sort_unstable();
    let mut digest = Sha256::new();
    digest.update(b"uigram.workloads.source.v1\0");
    for path in files {
        ctl.check()?;
        let relative = path.strip_prefix(root)?;
        let name = relative.as_os_str().as_encoded_bytes();
        digest.update((name.len() as u64).to_be_bytes());
        digest.update(name);
        // A fixed-size content digest makes each entry unambiguous even for
        // inputs with embedded NUL bytes. The report reuses the lock digest.
        digest.update(if relative == Path::new("Cargo.lock") {
            lock
        } else {
            file_digest(&path, buffer, ctl)?
        });
    }
    Ok(digest.finalize().into())
}
