use std::{path::Path, process::ExitCode};

use clap::{Parser, Subcommand};

mod backend;
mod crash;
mod matrix;
mod plot;
mod process;
mod schema;
mod workload;

pub(crate) type Result<T, E = anyhow::Error> = std::result::Result<T, E>;

pub(crate) fn root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("tools must live in the workspace root")
}

fn sha256_hex(bytes: [u8; 32]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    encoded.extend(bytes.iter().flat_map(|byte| {
        [
            char::from(DIGITS[usize::from(byte >> 4)]),
            char::from(DIGITS[usize::from(byte & 15)]),
        ]
    }));
    encoded
}

#[derive(Parser)]
#[command(about = "Uigram contributor checks and benchmark tools")]
struct Cli {
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Check all targets across the feature matrix or rerun one axis.
    FeatureMatrix(matrix::Options),
    /// Compare Grammers and the native receiver with Telegram's current schema.
    CheckSchema(schema::Args),
    /// Compare Frankenstein's methods and parameters with the current Bot API.
    CheckBotApi(schema::Args),
    /// Run offline workloads and collect a JSON benchmark report.
    Workloads(Box<workload::Args>),
    /// List recorded groups or draw charts from a completed sustained-load report.
    PlotLoad(plot::Args),
}

fn run(action: Action, control: &process::Control) -> Result<()> {
    match action {
        Action::FeatureMatrix(options) => matrix::run(options, control),
        Action::CheckSchema(args) => schema::run(schema::Kind::Native, args, control),
        Action::CheckBotApi(args) => schema::run(schema::Kind::Http, args, control),
        Action::Workloads(args) => workload::run(*args, control),
        Action::PlotLoad(args) => plot::run(args, control),
    }
}

/// Run the contributor CLI with signal-aware cleanup.
pub fn cli() -> ExitCode {
    let args = Cli::parse();
    let control = match process::Control::with_signals() {
        Ok(control) => control,
        Err(error) => {
            eprintln!("error: {error:#}");
            return ExitCode::FAILURE;
        }
    };
    let result = run(args.command, &control);
    if let Some(signal) = control.signal() {
        return ExitCode::from(u8::try_from(128 + signal).unwrap_or(1));
    }
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => match error.downcast::<clap::Error>() {
            Ok(error) => error.exit(),
            Err(error) => {
                eprintln!("error: {error:#}");
                ExitCode::FAILURE
            }
        },
    }
}
