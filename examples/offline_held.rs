use std::{
    io::{self, Write},
    path::Path,
    process::ExitCode,
};

use uigram::diagnostics::{HeldInspectError, write_held_redb};

const USAGE: &str = "Usage: offline_held <database> [scope-fingerprint]";

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let database = args.next().ok_or(USAGE)?;
    let filter = args.next();
    if args.next().is_some() {
        return Err(USAGE.into());
    }
    let mut output = io::stdout().lock();
    if database == "--help" {
        if filter.is_some() {
            return Err(USAGE.into());
        }
        writeln!(
            output,
            "{USAGE}\nUse a stopped database or an already-consistent backup."
        )?;
    } else {
        let filter = filter
            .as_deref()
            .map(|filter| filter.to_str().ok_or(HeldInspectError::InvalidFingerprint))
            .transpose()?;
        write_held_redb(Path::new(&database), filter, &mut output)?;
    }
    output.flush()?;
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("offline_held: {error}");
            ExitCode::FAILURE
        }
    }
}
