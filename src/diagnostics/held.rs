use std::{io::Write, path::Path};

use serde::Serialize;

use super::{RecordReport, Report, WriteError, inspect_record, report, write_report};
use crate::{
    codec::{matches_hex, prefixed_hex},
    store::{self, StoreError},
    time::Clock,
};

/// A held-record inspection failure without database paths, keys or payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HeldInspectError {
    #[error("invalid scope fingerprint; expected 16 lowercase hexadecimal digits")]
    InvalidFingerprint,
    #[error("could not inspect the existing redb record database")]
    Storage,
    #[error(transparent)]
    Output(#[from] WriteError),
}

impl From<StoreError> for HeldInspectError {
    fn from(_: StoreError) -> Self {
        Self::Storage
    }
}

#[derive(Serialize)]
struct HeldReport {
    scope: String,
    #[serde(flatten)]
    record: RecordReport,
}

impl report::Sealed for HeldReport {}
impl Report for HeldReport {}

/// Write one redacted JSON line for each stored held queue head in an existing
/// database. Use a stopped application or a consistent backup. An optional
/// fingerprint filters output, but every stored row is still checked. A held
/// head is reported even if another claim gate takes precedence. On error,
/// earlier complete lines and a partial current line may already be written.
pub fn write_held_redb(
    path: &Path,
    scope: Option<&str>,
    output: &mut impl Write,
) -> Result<usize, HeldInspectError> {
    if scope.is_some_and(|scope| {
        scope.len() != 16
            || !scope
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    }) {
        return Err(HeldInspectError::InvalidFingerprint);
    }
    let now = Clock::new().now();
    let mut count = 0;
    const LINE_LIMIT: usize = 32 * 1024;
    store::visit_existing_records(path, |key, record| {
        if record.inbox.held_head().is_none() {
            return Ok::<(), HeldInspectError>(());
        }
        let fingerprint = store::key_fingerprint(key);
        if scope.is_some_and(|scope| !matches_hex(scope, &fingerprint)) {
            return Ok(());
        }
        let report = HeldReport {
            scope: prefixed_hex("", &fingerprint),
            record: inspect_record(record, now, 16).map_err(|_| HeldInspectError::Storage)?,
        };
        write_report(&report, output, LINE_LIMIT - 1)?;
        output.write_all(b"\n").map_err(WriteError::from_io)?;
        count += 1;
        Ok(())
    })?;
    Ok(count)
}
