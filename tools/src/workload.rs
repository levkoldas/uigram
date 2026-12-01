mod args;
mod report;

pub(super) use args::Args;

use anyhow::{Context, ensure};
use serde::{Deserialize, de::IgnoredAny};
use serde_json::{Value, json, value::RawValue};
use std::{
    borrow::Cow,
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

use crate::{
    Result,
    backend::{self, Backend, Database},
    crash::{self, Fixture},
    process::{Control, capture_bounded, capture_streams},
    root,
};
use args::{Suite, needs_persistence};

pub(super) const MAX_LOAD_RUNS: usize =
    args::MAX_REPETITIONS as usize * Suite::Load.scenarios().len() * (Backend::Redis as usize + 1);
// The worker also emits the initial and final samples.
pub(super) const MAX_LOAD_OBSERVATIONS: usize = args::MAX_LOAD_SAMPLE_INTERVALS as usize + 2;

const BUILD_TIMEOUT: Duration = Duration::from_secs(3600);
// Cargo emits one JSON message per line. Spool the build rather than keeping
// its full log resident, and bound the single record that the decoder sees.
const MAX_CARGO_STDOUT_BYTES: u64 = 128 * 1024 * 1024;
const MAX_CARGO_STDERR_BYTES: u64 = 32 * 1024 * 1024;
const MAX_CARGO_LINE_BYTES: u64 = 8 * 1024 * 1024;
// Workers emit one report of summary metrics, plus at most 1202 load samples.
const MAX_WORKER_REPORT_BYTES: u64 = 2 * 1024 * 1024;
const MAX_WORKER_STDERR_BYTES: u64 = 256 * 1024;

fn build(
    suite: Suite,
    features: &[&str],
    debug: bool,
    ctl: &Control,
) -> Result<(PathBuf, Vec<String>)> {
    let target = suite.target();
    let mut command: Vec<_> = [
        "cargo",
        "build",
        "--locked",
        "--no-default-features",
        "--package",
        "uigram",
        "--bench",
        target,
        "--message-format=json",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    if !features.is_empty() {
        command.extend(["--features".into(), features.join(",")]);
    }
    if !debug {
        command.push("--release".into());
    }
    let mut cargo = Command::new(&command[0]);
    cargo.args(&command[1..]).current_dir(root());
    eprintln!("Building {} workload benchmark", suite.name());
    let (status, stdout, mut stderr) = capture_streams(
        ctl,
        &mut cargo,
        BUILD_TIMEOUT,
        MAX_CARGO_STDOUT_BYTES,
        MAX_CARGO_STDERR_BYTES,
    )
    .context("building workload benchmark")?;
    let mut diagnostics = io::stderr().lock();
    io::copy(&mut stderr, &mut diagnostics).context("forwarding Cargo stderr")?;
    let manifest = root().join("Cargo.toml");
    let executable = cargo_benchmark(
        BufReader::new(stdout),
        &manifest,
        target,
        &mut diagnostics,
        ctl,
    )?;
    diagnostics.flush()?;
    ensure!(status.success(), "workload build failed: {status}");
    Ok((
        executable.with_context(|| {
            format!("Cargo did not report an executable for benchmark {target:?}")
        })?,
        command,
    ))
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum CargoReason {
    CompilerMessage,
    CompilerArtifact,
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(transparent)]
struct CargoText<'a>(#[serde(borrow)] Cow<'a, str>);

#[derive(Deserialize)]
struct CargoTarget<'a> {
    #[serde(borrow)]
    name: CargoText<'a>,
    #[serde(borrow)]
    kind: Vec<CargoText<'a>>,
}

#[derive(Deserialize)]
struct CargoDiagnostic<'a> {
    #[serde(borrow)]
    rendered: Option<CargoText<'a>>,
}

#[derive(Deserialize)]
struct CargoLine<'a> {
    reason: Option<CargoReason>,
    #[serde(borrow)]
    manifest_path: Option<&'a RawValue>,
    #[serde(borrow)]
    target: Option<&'a RawValue>,
    #[serde(borrow)]
    executable: Option<&'a RawValue>,
    #[serde(borrow)]
    message: Option<&'a RawValue>,
}

fn cargo_benchmark(
    mut stdout: impl BufRead,
    manifest: &Path,
    target: &str,
    mut diagnostics: impl Write,
    ctl: &Control,
) -> Result<Option<PathBuf>> {
    let mut executable = None;
    let mut line = Vec::new();
    loop {
        ctl.check()?;
        line.clear();
        let len = (&mut stdout)
            .take(MAX_CARGO_LINE_BYTES)
            .read_until(b'\n', &mut line)
            .context("reading Cargo stdout")? as u64;
        if len == 0 {
            break;
        }
        if len == MAX_CARGO_LINE_BYTES && !line.ends_with(b"\n") {
            ensure!(
                stdout
                    .fill_buf()
                    .context("reading Cargo stdout")?
                    .is_empty(),
                "Cargo stdout line exceeds the {MAX_CARGO_LINE_BYTES}-byte limit"
            );
        }
        let line = line.strip_suffix(b"\n").unwrap_or(&line);
        let trimmed = line.trim_ascii();
        if trimmed.is_empty() {
            continue;
        }
        // Cargo's JSON mode does not control stdout from tools it invokes.
        // A leading brace is only a hint; non-JSON output still goes to stderr.
        let message: Option<CargoLine<'_>> = if trimmed.starts_with(b"{") {
            match serde_json::from_slice(trimmed) {
                Ok(message) => Some(message),
                Err(error) if error.is_syntax() || error.is_eof() => None,
                Err(error) => {
                    // The typed projection can fail before reaching invalid
                    // syntax later in a helper's line. Check the complete JSON
                    // shape before treating it as a bad Cargo message.
                    if serde_json::from_slice::<IgnoredAny>(trimmed).is_ok() {
                        return Err(error).context("reading Cargo JSON build output");
                    }
                    None
                }
            }
        } else {
            None
        };
        let Some((message, reason)) =
            message.and_then(|message| message.reason.map(|reason| (message, reason)))
        else {
            diagnostics.write_all(line)?;
            diagnostics.write_all(b"\n")?;
            continue;
        };
        match reason {
            CargoReason::CompilerMessage => {
                if let Some(message) = message.message {
                    let diagnostic: CargoDiagnostic<'_> =
                        serde_json::from_str(message.get()).context("reading Cargo diagnostic")?;
                    if let Some(rendered) = diagnostic.rendered {
                        diagnostics.write_all(rendered.0.as_bytes())?;
                    }
                }
            }
            CargoReason::CompilerArtifact => {
                let CargoLine {
                    manifest_path: Some(owner),
                    executable: Some(path),
                    target: Some(artifact),
                    ..
                } = message
                else {
                    continue;
                };
                let owner: CargoText<'_> =
                    serde_json::from_str(owner.get()).context("reading Cargo artifact manifest")?;
                if Path::new(owner.0.as_ref()) != manifest {
                    continue;
                }
                let artifact: CargoTarget<'_> = serde_json::from_str(artifact.get())
                    .context("reading Cargo artifact target")?;
                if artifact.name.0 == target
                    && matches!(artifact.kind.as_slice(), [kind] if kind.0 == "bench")
                {
                    let path: CargoText<'_> = serde_json::from_str(path.get())
                        .context("reading Cargo benchmark executable path")?;
                    let path = Path::new(path.0.as_ref());
                    if let Some(expected) = &executable {
                        ensure!(
                            expected == path,
                            "Cargo reported conflicting executables for benchmark {target:?}: \
                             {expected:?} and {path:?}"
                        );
                    } else {
                        executable = Some(path.to_owned());
                    }
                }
            }
            CargoReason::Other => {}
        }
    }
    Ok(executable)
}

fn invoke(executable: &Path, config: &Value, prepare: bool, ctl: &Control) -> Result<Value> {
    let scenario = config["scenario"]
        .as_str()
        .context("missing workload scenario")?;
    let timeout = config["timeout_seconds"]
        .as_u64()
        .filter(|s| (1..=3600).contains(s))
        .context("invalid workload timeout")?;
    let mut command = Command::new(executable);
    command
        .current_dir(root())
        .arg(if prepare { "--prepare" } else { "--config" })
        .arg(serde_json::to_string(config)?);
    let start = Instant::now();
    let output = capture_bounded(
        ctl,
        &mut command,
        Duration::from_secs(timeout + 30),
        MAX_WORKER_REPORT_BYTES,
        MAX_WORKER_STDERR_BYTES,
    )
    .with_context(|| format!("running {scenario}"))?;
    let subprocess_wall_seconds = start.elapsed().as_secs_f64();
    ensure!(
        output.status.success(),
        "{scenario} failed ({}):\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr),
        String::from_utf8_lossy(&output.stdout)
    );
    let mut result: Value = serde_json::from_slice(&output.stdout)
        .with_context(|| format!("reading {scenario} benchmark report"))?;
    let fields = result
        .as_object_mut()
        .context("workload report must be an object")?;
    if !prepare {
        ensure!(
            fields
                .get("elapsed_us")
                .and_then(Value::as_f64)
                .is_some_and(|elapsed| elapsed.is_finite() && elapsed > 0.0),
            "{scenario} benchmark report must include a finite positive elapsed_us"
        );
    }
    fields.insert(
        "subprocess_wall_seconds".into(),
        json!(subprocess_wall_seconds),
    );
    Ok(result)
}

pub(crate) fn run(mut args: Args, ctl: &Control) -> Result<()> {
    let destination = args
        .output
        .as_deref()
        .filter(|_| !args.dry_run)
        .map(|path| report::destination(path, ctl))
        .transpose()
        .map_err(validation_error)?;
    args.validate().map_err(validation_error)?;
    if args.dry_run {
        return write_preview(&args, std::io::stdout().lock());
    }
    run_matrix(&mut args, destination.as_deref(), ctl, |args, evidence| {
        ctl.check()?;
        backend::require_backends(&args.backends)?;
        if let Some(directory) = args.temporary_root.as_mut() {
            fs::create_dir_all(&*directory)
                .with_context(|| format!("creating temporary root {}", directory.display()))?;
            *directory = directory
                .canonicalize()
                .with_context(|| format!("resolving temporary root {}", directory.display()))?;
        }
        let mut features: Vec<_> = [Backend::Redb, Backend::Postgres, Backend::Redis]
            .into_iter()
            .filter(|b| args.backends.contains(b))
            .map(Backend::name)
            .collect();
        match args.suite {
            Suite::Queues => {}
            Suite::Uploads => features.extend(["assets", "bot-api"]),
            Suite::Native | Suite::Domains | Suite::Load => features.push("telegram"),
        }
        let suite = args.suite;
        let (executable, command) = build(suite, &features, args.debug, ctl)?;
        if let Some(evidence) = evidence {
            report::record_build(&mut evidence.fields, &executable, command, ctl)?;
        }
        Ok(move |config: &Value| execute_case(suite, &executable, config, ctl))
    })?;
    if let Some(path) = destination
        .as_deref()
        .filter(|path| *path != report::null_device())
    {
        eprintln!("Wrote {}", path.display());
    }
    Ok(())
}

fn validation_error(error: anyhow::Error) -> clap::Error {
    clap::Error::raw(clap::error::ErrorKind::ValueValidation, error.to_string())
}

fn selected_cases(args: &Args) -> impl Iterator<Item = (Backend, &str, Option<&'static str>)> {
    args.backends.iter().copied().flat_map(move |backend| {
        args.scenarios.iter().map(move |scenario| {
            let skip = (backend == Backend::Memory && needs_persistence(scenario))
                .then_some("requires a persistent backend");
            (backend, scenario.as_str(), skip)
        })
    })
}

fn cases(args: &Args) -> impl Iterator<Item = (Backend, &str)> {
    selected_cases(args)
        .filter_map(|(backend, scenario, skip)| skip.is_none().then_some((backend, scenario)))
}

fn planned_runs(args: &Args) -> u64 {
    args.repetitions * cases(args).count() as u64
}

fn write_preview(args: &Args, mut out: impl std::io::Write) -> Result<()> {
    let suite = args.suite.name();
    let profile = if args.debug { "debug" } else { "release" };
    writeln!(
        out,
        "Suite: {suite}; profile: {profile}; repetitions: {}; planned runs: {}",
        args.repetitions,
        planned_runs(args)
    )?;
    for (backend, scenario, skip) in selected_cases(args) {
        match skip {
            Some(reason) => writeln!(out, "{backend}/{scenario} (skipped: {reason})")?,
            None if args.suite == Suite::Load => {
                let (rate, events) = args.load_schedule(scenario);
                writeln!(
                    out,
                    "{backend}/{scenario} (load: {rate} events/s; total: {events} events)"
                )?;
            }
            None if args.suite == Suite::Queues && args.arrival_interval_us != 0 => {
                let interval = args.arrival_interval_for(scenario);
                if interval == 0 {
                    writeln!(out, "{backend}/{scenario} (preloaded; interval not used)")?;
                } else {
                    writeln!(
                        out,
                        "{backend}/{scenario} (interval: {interval} µs; last arrival: {} µs)",
                        args.last_arrival_us(scenario)
                    )?;
                }
            }
            None => writeln!(out, "{backend}/{scenario}")?,
        }
    }
    Ok(out.flush()?)
}

fn run_matrix<F>(
    args: &mut Args,
    destination: Option<&Path>,
    ctl: &Control,
    prepare: impl FnOnce(&mut Args, Option<&mut report::Evidence<'_>>) -> Result<F>,
) -> Result<()>
where
    F: FnMut(&Value) -> Result<Value>,
{
    let planned_cases = planned_runs(args);
    let mut evidence = report::initial(args);
    if destination != Some(report::null_device()) {
        evidence["planned_runs"] = json!(planned_cases);
        evidence["plan"]["repetitions"] = json!(args.repetitions);
        evidence["plan"]["cases"] = Value::Array(
            cases(args)
                .map(|(backend, scenario)| case_configuration(args, scenario, backend))
                .collect(),
        );
    }
    report::checkpointed(destination, evidence, ctl, |mut evidence| {
        let mut execute = prepare(args, evidence.as_deref_mut())?;
        if args.suite == Suite::Uploads
            && args.response_delay_ms != 0
            && cases(args).any(|(_, scenario)| args::is_crash(scenario))
        {
            eprintln!("Upload crash cases ignore --response-delay-ms: responses are withheld");
        }
        let mut ordinal = 0_u64;
        for repetition in 1..=args.repetitions {
            for (backend, scenario) in cases(args) {
                ctl.check()?;
                if let Some(evidence) = evidence.as_deref_mut() {
                    // Publish the completed prefix with the next run (or the
                    // terminal status), rather than checkpointing it twice.
                    evidence.fields["current_run"] =
                        json!({"repetition": repetition, "backend": backend, "scenario": scenario});
                    evidence.checkpoint()?;
                }
                ordinal += 1;
                eprintln!(
                    "RUN {ordinal}/{planned_cases} {backend}/{scenario} repetition {repetition}/{}",
                    args.repetitions
                );
                let result = {
                    let mut workspace = tempfile::Builder::new();
                    workspace.prefix("uigram-workload-");
                    let directory = match &args.temporary_root {
                        Some(root) => workspace.tempdir_in(root)?,
                        None => workspace.tempdir()?,
                    };
                    let directory_path = directory.path().canonicalize()?;
                    let mut database = Database::start(backend, &directory_path, ctl)?;
                    let config =
                        configuration(args, scenario, backend, &directory_path, database.url())?;
                    let mut result = execute(&config)
                        .and_then(|result| {
                            database.check()?;
                            Ok(result)
                        })
                        .map_err(|error| database.diagnose(error))?;
                    report::validate_configuration(args.suite, &config, &result)?;
                    let expected = if args.suite == Suite::Load {
                        args.load_schedule(scenario).1
                    } else {
                        args.events()
                    };
                    report::validate_completion(expected, &result)?;
                    if evidence.is_some() {
                        report::redact(&mut result, backend)?;
                        result["repetition"] = json!(repetition);
                        result["database"] = database.metadata().clone();
                        result["filesystem"] = backend::filesystem_info(&directory_path)?;
                    }
                    result
                };
                if let Some(evidence) = evidence.as_deref_mut() {
                    evidence.append(result)?;
                    evidence
                        .fields
                        .as_object_mut()
                        .context("invalid report")?
                        .remove("current_run");
                }
            }
        }
        Ok(())
    })
}

fn execute_case(suite: Suite, executable: &Path, config: &Value, ctl: &Control) -> Result<Value> {
    let scenario = config["scenario"]
        .as_str()
        .context("missing workload scenario")?;
    let fixture = match scenario {
        "upload-crash-cold" | "upload-crash-reuse" => Some(Fixture::Upload),
        "native-crash-receipt" | "native-crash-duplicate" | "native-crash-refresh" => {
            Some(Fixture::Native)
        }
        _ => None,
    };
    if let Some(fixture) = fixture {
        return crash::run_fixture(fixture, executable, config, ctl, |exe, cfg, ctl| {
            // Check every worker before the coordinator reduces its reports to one config.
            let result = invoke(exe, cfg, false, ctl)?;
            report::validate_configuration(suite, cfg, &result)?;
            Ok(result)
        });
    }
    let preparation = match scenario {
        "crash-restart" => Some(crash::prepare(executable, config, ctl)?),
        "restart" | "upload-reopen" => {
            let result = invoke(executable, config, true, ctl)?;
            report::validate_preparation(scenario, config, &result)?;
            Some(result)
        }
        _ => None,
    };
    let mut result = invoke(executable, config, false, ctl)?;
    if let Some(preparation) = preparation {
        result["preparation"] = preparation;
    }
    Ok(result)
}

// The plan uses the same effective configuration as the worker, before adding
// fixture paths and credentials that must not appear in a checkpoint.
fn case_configuration(args: &Args, scenario: &str, backend: Backend) -> Value {
    let mut config = match args.suite {
        Suite::Queues => json!({
            "events": args.events(), "scopes": args.scopes, "workers": args.workers,
            "idle_scopes": args.idle_scopes, "record_payload_bytes": args.record_payload_bytes,
            "capacity_per_scope": args.capacity, "query_burst": 4,
            "arrival_interval_us": args.arrival_interval_for(scenario),
            "handler_delay_us": args.handler_delay_us,
            "store_delay_us": if scenario == "slow-store" { args.slow_store_delay_us } else { 0 },
        }),
        Suite::Uploads => json!({
            "events": args.events(), "payload_bytes": args.payload_bytes, "concurrency": args.concurrency,
            "asset_concurrency": args.asset_concurrency,
            "response_delay_ms": if args::is_crash(scenario) { 0 } else { args.response_delay_ms },
        }),
        Suite::Native => json!({
            "events": args.events(), "concurrency": args.concurrency, "refresh_concurrency": args.refresh_concurrency,
            "refresh_delay_us": args.refresh_delay_us,
        }),
        Suite::Domains => json!({
            "events": args.events(), "album_items": args.album_items, "concurrency": args.concurrency,
            "campaigns": args.campaigns, "batch_size": args.broadcast_batch_size, "workers": args.workers,
            "refresh_concurrency": args.refresh_concurrency, "refresh_delay_us": args.refresh_delay_us,
        }),
        Suite::Load => json!({
            "warmup_seconds": args.warmup_seconds, "load_seconds": args.load_seconds,
            "recovery_seconds": args.recovery_seconds, "base_rate": args.base_rate,
            "load_multiplier": args.load_multiplier, "scopes": args.scopes, "workers": args.workers,
            "capacity_per_scope": args.capacity, "receipt_capacity": args.receipt_capacity,
            "query_burst": 4, "handler_delay_us": args.handler_delay_us,
            "sample_interval_ms": args.sample_interval_ms,
        }),
    };
    config["scenario"] = json!(scenario);
    config["backend"] = json!(backend);
    config["timeout_seconds"] = json!(args.timeout);
    config["database_pool_size"] = json!(args.database_pool_size);
    if matches!(args.suite, Suite::Queues | Suite::Uploads | Suite::Native) {
        // Explicitly request the worker's ordinary default, so its echo is checked too.
        config["crash_lease_ms"] = json!(if args::is_crash(scenario) {
            args.crash_lease_ms
        } else {
            2000
        });
    }
    config
}

fn configuration(
    args: &Args,
    scenario: &str,
    backend: Backend,
    directory: &Path,
    url: Option<&str>,
) -> Result<Value> {
    let mut config = case_configuration(args, scenario, backend);
    config["storage_path"] = if backend == Backend::Redb {
        let filename = match args.suite {
            Suite::Queues => "queue.redb",
            Suite::Uploads => "renders.redb",
            Suite::Native => "native.redb",
            Suite::Domains => "domains.redb",
            Suite::Load => "load.redb",
        };
        serde_json::to_value(directory.join(filename)).context("encoding workload storage path")?
    } else {
        Value::Null
    };
    config["database_url"] = json!(url);
    if args.suite == Suite::Uploads || scenario.starts_with("native-crash-") {
        config["workspace_path"] =
            serde_json::to_value(directory).context("encoding workload workspace path")?;
    } else if scenario == "crash-restart" {
        config["crash_marker_path"] = serde_json::to_value(directory.join("crash-ready.json"))
            .context("encoding workload crash marker path")?;
    }
    Ok(config)
}
