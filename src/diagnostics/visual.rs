use std::io::{self, Write};

use super::{
    Error, EventOutcome, InboxHeadReport, InboxHeadState, RecordReport, ReplayReport, WriteError,
};
use crate::{
    codec::{BoundedBuffer, BoundedWriter},
    inbox::EntryStatus,
};

const SHELL: &[u8] = br##"<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<title>Uigram replay</title>
<style>
:root { color-scheme: light dark; font: 100% system-ui, sans-serif }
body { max-width: 64rem; margin: 2rem auto; padding: 0 1rem; line-height: 1.5 }
h1, p { margin-block: 0 .75rem }
p, summary { overflow-wrap: anywhere }
section { margin-block: 2rem }
.table-scroll { overflow-x: auto }
table { width: 100%; border-collapse: collapse; font-variant-numeric: tabular-nums }
h2, h3 { margin-block: .75rem .25rem }
th, td { text-align: left; padding: .35rem .75rem; border-bottom: 1px solid GrayText }
summary { cursor: pointer }
:focus { outline: 2px solid Highlight; outline-offset: -.125rem }
[id^="scope-"]:target, [id^="input-"]:target, [id^="queue-"]:target, [id^="review-"]:target,
h3:target { scroll-margin-block-start: 2.5rem }
</style></head><body><main><h1>Uigram replay</h1>
"##;

/// Encode a static browser-readable view of the redacted replay report.
/// Returns no partial document when the byte limit is exceeded.
pub fn encode_replay_html(report: &ReplayReport, max_bytes: usize) -> Result<Vec<u8>, Error> {
    let mut output = Vec::new();
    render(&mut BoundedBuffer::new(&mut output, max_bytes), report).map_err(|_| Error::Capacity)?;
    Ok(output)
}

/// Write the same standalone HTML as [`encode_replay_html`] directly to a
/// destination. The budget counts bytes written by this call.
///
/// An error may leave a prefix in `output`. This does not flush.
pub fn write_replay_html(
    report: &ReplayReport,
    output: &mut (impl Write + ?Sized),
    max_bytes: usize,
) -> Result<(), WriteError> {
    render(&mut BoundedWriter::new(output, max_bytes), report).map_err(WriteError::from_io)
}

fn render(out: &mut impl Write, report: &ReplayReport) -> io::Result<()> {
    out.write_all(SHELL)?;
    writeln!(
        out,
        "<p id=\"overview\" tabindex=\"-1\">Last run: <strong>{}</strong> · {} completed · {} retried · {} held · {} panicked · {} storage errors · {} interrupted.</p>",
        if report.ready_work_drained {
            "runnable work drained"
        } else {
            "runnable work not drained"
        },
        report.completed,
        report.retried,
        report.held,
        report.panicked,
        report.storage_errors,
        report.interrupted
    )?;
    out.write_all(b"<p>Deadlines evaluated at ")?;
    deadline(out, u128::from(report.snapshot.captured_at_ms))?;
    out.write_all(b".</p>\n")?;
    out.write_all(b"<nav aria-label=\"Report sections\"><a href=\"#review\">Needs review</a> &middot; <a href=\"#admissions\">Admissions</a> &middot; <a href=\"#attempts\">Simulated calls</a> &middot; <a href=\"#scopes\">Scopes</a></nav>\n")?;
    review_index(out, report)?;
    out.write_all(b"<section><h2 id=\"admissions\" tabindex=\"-1\">Admissions (all submissions, in input order)</h2><div class=\"table-scroll\" tabindex=\"0\" role=\"region\" aria-labelledby=\"admissions\"><table aria-labelledby=\"admissions\"><thead><tr><th scope=\"col\">Input</th><th scope=\"col\">Scope</th><th scope=\"col\">Submitted kind</th><th scope=\"col\">Outcome</th><th scope=\"col\">Duplicate</th></tr></thead><tbody>\n")?;
    if report.snapshot.admissions.is_empty() {
        out.write_all(b"<tr><td colspan=\"5\">No inputs submitted.</td></tr>\n")?;
    }
    for row in &report.snapshot.admissions {
        write!(
            out,
            "<tr><th id=\"input-{0}\" tabindex=\"-1\" scope=\"row\">{0}</th><td>",
            row.input_index
        )?;
        scope_index(out, row.scope_index)?;
        write!(out, "</td><td>{:?}</td><td>{:?}", row.kind, row.outcome)?;
        if let Some(index) = row.readmitted_at_input_index {
            write!(
                out,
                " (re-admitted at <a href=\"#input-{index}\">input {index}</a>)"
            )?;
        }
        if let (Some(scope), Some(sequence)) = (row.scope_index, row.queued_sequence) {
            write!(
                out,
                " (<a href=\"#queue-{scope}-{sequence}\" aria-label=\"Queued event #{sequence} in scope {scope}\">queue #{sequence}</a>)"
            )?;
        } else if matches!(row.outcome, EventOutcome::Ready | EventOutcome::Held) {
            out.write_all(b" (queue row not shown)")?;
        }
        writeln!(out, "</td><td>{}</td></tr>", yes_no(row.duplicate))?;
    }
    out.write_all(b"</tbody></table></div><p>Ready is a queue status, not a guarantee that the event can run now. See the inbox head in scope details. Unknown means no outcome is visible for that admission. A duplicate refers to the occurrence it matched, not to the submitted payload.</p></section><section><h2 id=\"attempts\" tabindex=\"-1\">Simulated calls (all attempts, in recorded order)</h2><p>This table can include attempts from earlier runs or fixture setup.</p><div class=\"table-scroll\" tabindex=\"0\" role=\"region\" aria-labelledby=\"attempts\"><table aria-labelledby=\"attempts\"><thead><tr><th scope=\"col\">Attempt</th><th scope=\"col\">Scope</th><th scope=\"col\">Operation</th></tr></thead><tbody>\n")?;
    if report.snapshot.calls.is_empty() {
        out.write_all(b"<tr><td colspan=\"3\">No simulated calls attempted.</td></tr>\n")?;
    }
    for (index, call) in report.snapshot.calls.iter().enumerate() {
        write!(out, "<tr><th scope=\"row\">{index}</th><td>")?;
        scope_index(out, call.scope_index)?;
        writeln!(out, "</td><td>{:?}</td></tr>", call.kind)?;
    }
    out.write_all(b"</tbody></table></div><p>Attempts are not evidence of confirmed delivery.</p></section><section><h2 id=\"scopes\" tabindex=\"-1\">Scopes</h2>\n")?;
    if report.snapshot.scopes.is_empty() {
        out.write_all(b"<p>No scope records to show.</p>\n")?;
    }
    if report.snapshot.scopes_truncated {
        out.write_all(b"<p>Scope list truncated by the report budget.</p>\n")?;
    }
    for scope in &report.snapshot.scopes {
        let record = &scope.record;
        let unconfirmed_send = record.first_unconfirmed_send_position;
        let held_head = held_inbox_head(record);
        let handoff = if record.handoff_frozen && record.inbox_head.is_none() {
            " · handoff frozen"
        } else {
            ""
        };
        write!(
            out,
            "<details><summary id=\"scope-summary-{0}\">Scope {0} · {1} queued · {2} pending{handoff}",
            scope.index, record.queued_total, record.pending_total,
        )?;
        if let Some(head) = record.inbox_head {
            write!(out, " · inbox head #{}: ", head.sequence)?;
            inbox_head_state(out, head.state)?;
            if held_head.is_some() && head.state != InboxHeadState::Held {
                out.write_all(b" (stored status: held)")?;
            }
        }
        if unconfirmed_send.is_some() {
            out.write_all(" · warning: unconfirmed send".as_bytes())?;
        }
        out.write_all(b"</summary>\n")?;
        writeln!(
            out,
            "<p id=\"scope-{0}\" tabindex=\"-1\">Scope {0} · Revision {1} · generation {2} · {3} desired / {4} observed · {5} jobs · {6} receipts · reconcile: {7}</p>",
            scope.index,
            record.revision,
            record.generation,
            record.desired_messages,
            record.observed_messages,
            record.jobs,
            record.receipts,
            if record.needs_reconcile {
                "needed"
            } else {
                "not needed"
            }
        )?;
        out.write_all(b"<p>Active leases: render ")?;
        if let Some(expires_at_ms) = record.render_lease_expires_at_ms {
            out.write_all(b"Yes (expires at ")?;
            deadline(out, u128::from(expires_at_ms))?;
            out.write_all(b")")?;
        } else {
            out.write_all(b"No")?;
        }
        writeln!(out, " · inbox {}.</p>", yes_no(record.inbox_lease_active))?;
        if record.handoff_frozen {
            out.write_all(
                b"<p>This handoff source cannot process queued events or pending deliveries.</p>\n",
            )?;
        }
        writeln!(
            out,
            "<p><a href=\"#queued-{0}\">Jump to queued events</a> &middot; <a href=\"#pending-{0}\">Jump to pending deliveries</a></p>",
            scope.index
        )?;
        writeln!(
            out,
            "<h3 id=\"queued-{0}\" tabindex=\"-1\">Queued events · Scope {0}</h3>",
            scope.index
        )?;
        if let Some(head) = record.inbox_head {
            write!(
                out,
                "<p id=\"queued-head-{}\">Inbox head #{}: ",
                scope.index, head.sequence,
            )?;
            inbox_head_state(out, head.state)?;
            if held_head.is_some() && head.state != InboxHeadState::Held {
                out.write_all(b" (stored status: held)")?;
            }
            out.write_all(b".</p>\n")?;
        }
        if record.events.len() < record.queued_total {
            writeln!(
                out,
                "<p>Showing {} of {} queued events.</p>",
                record.events.len(),
                record.queued_total
            )?;
        }
        write!(
            out,
            "<div class=\"table-scroll\" tabindex=\"0\" role=\"region\" aria-labelledby=\"queued-{}\"",
            scope.index
        )?;
        if record.inbox_head.is_some() {
            write!(out, " aria-describedby=\"queued-head-{}\"", scope.index)?;
        }
        writeln!(
            out,
            "><table aria-labelledby=\"queued-{0}\"><thead><tr><th scope=\"col\">Sequence</th><th scope=\"col\">Event kind</th><th scope=\"col\">Stored status</th><th scope=\"col\">Attempts</th><th scope=\"col\">Own retry deadline</th><th scope=\"col\">FIFO position</th><th scope=\"col\">Error recorded</th></tr></thead><tbody>",
            scope.index
        )?;
        if record.events.is_empty() {
            out.write_all(b"<tr><td colspan=\"7\">No queued events shown.</td></tr>\n")?;
        }
        for event in &record.events {
            let sequence = event.sequence;
            write!(
                out,
                "<tr><th id=\"queue-{}-{sequence}\" tabindex=\"-1\" scope=\"row\">{sequence}</th><td>{:?}</td><td>{:?}</td><td>{}</td><td>",
                scope.index, event.kind, event.status, event.attempts,
            )?;
            if let Some(not_before_ms) = event.not_before_ms {
                deadline(out, u128::from(not_before_ms))?;
            } else {
                out.write_all(b"None")?;
            }
            out.write_all(b"</td><td>")?;
            match event.waiting_for_head {
                Some(sequence) => write!(out, "Waiting for head #{sequence}")?,
                None => out.write_all(b"Head")?,
            }
            writeln!(out, "</td><td>{}</td></tr>", yes_no(event.has_error))?;
        }
        out.write_all(b"</tbody></table></div>")?;
        if held_head.is_some() {
            writeln!(
                out,
                "<p><a href=\"#review-held-{0}\" aria-label=\"Back to Needs review: held inbox head in scope {0}\">Back to Needs review</a></p>",
                scope.index
            )?;
        }
        writeln!(
            out,
            "<h3 id=\"pending-{0}\" tabindex=\"-1\">Pending deliveries · Scope {0}</h3>",
            scope.index
        )?;
        if let Some(position) = unconfirmed_send {
            out.write_all(b"<p><strong>Do not blindly resend.</strong> A pending send marked InFlight or Uncertain has no confirmed result but may already have been accepted. Check actual delivery evidence. If explicit resolution is needed, use the engine's fenced <code>resolve_send</code> operation. This report is a snapshot, not live evidence.</p>\n")?;
            if position > record.pending.len() {
                writeln!(
                    out,
                    "<p>The first unconfirmed send is at journal position {position}, outside the displayed rows.</p>"
                )?;
            }
        }
        if record.pending.len() < record.pending_total {
            writeln!(
                out,
                "<p>Showing {} of {} pending deliveries.</p>",
                record.pending.len(),
                record.pending_total
            )?;
        }
        if let Some(cooldown) = record.recorded_render_cooldown_until_ms {
            out.write_all(b"<p>Recorded bot-request cooldown until ")?;
            deadline(out, cooldown.as_millis())?;
            out.write_all(b". This scope's journal does not show the live shared cooldown.</p>\n")?;
        }
        writeln!(
            out,
            "<p id=\"pending-order-{0}\">Positions show journal order at capture time, not a dispatch schedule. A stored Ready state, even with no retry deadline, does not mean an operation can run now: earlier operations, leases or a cooldown can still delay it.</p><div class=\"table-scroll\" tabindex=\"0\" role=\"region\" aria-labelledby=\"pending-{0}\"><table aria-labelledby=\"pending-{0}\" aria-describedby=\"pending-order-{0}\"><thead><tr><th scope=\"col\">Journal position</th><th scope=\"col\">Operation</th><th scope=\"col\">Stored delivery state</th><th scope=\"col\">Attempts</th><th scope=\"col\">Own retry deadline</th><th scope=\"col\">Error recorded</th></tr></thead><tbody>",
            scope.index
        )?;
        if record.pending.is_empty() {
            out.write_all(b"<tr><td colspan=\"6\">No pending deliveries shown.</td></tr>\n")?;
        }
        for (index, pending) in record.pending.iter().enumerate() {
            write!(
                out,
                "<tr><th scope=\"row\">{}</th><td>{:?}</td><td>{:?}</td><td>{}</td><td>",
                index + 1,
                pending.kind,
                pending.delivery,
                pending.attempts,
            )?;
            if let Some(not_before_ms) = pending.not_before_ms {
                out.write_all(b"deferred until ")?;
                deadline(out, not_before_ms.as_millis())?;
            } else {
                out.write_all(b"None")?;
            }
            writeln!(out, "</td><td>{}</td></tr>", yes_no(pending.has_error))?;
        }
        out.write_all(b"</tbody></table></div>")?;
        if unconfirmed_send.is_some() {
            writeln!(
                out,
                "<p><a href=\"#review-send-{0}\" aria-label=\"Back to Needs review: unconfirmed send in scope {0}\">Back to Needs review</a></p>",
                scope.index
            )?;
        }
        writeln!(
            out,
            "<p><a href=\"#scope-summary-{}\">Back to scope summary</a></p></details>",
            scope.index
        )?;
    }
    out.write_all(
        b"</section><p><a href=\"#overview\">Back to overview</a></p></main></body></html>\n",
    )
}

fn held_inbox_head(record: &RecordReport) -> Option<InboxHeadReport> {
    record.inbox_head.filter(|head| {
        // The claim gate can be a handoff, lease or inactive job even when
        // the stored head is held. The first detail row is always the head.
        head.state == InboxHeadState::Held
            || record.events.first().is_some_and(|entry| {
                entry.sequence == head.sequence && entry.status == EntryStatus::Held
            })
    })
}

fn review_index(out: &mut impl Write, report: &ReplayReport) -> io::Result<()> {
    out.write_all(b"<section aria-labelledby=\"review\"><h2 id=\"review\" tabindex=\"-1\">Needs review</h2>\n")?;
    let mut listed = false;
    for scope in &report.snapshot.scopes {
        let held = held_inbox_head(&scope.record);
        let unconfirmed = scope.record.first_unconfirmed_send_position.is_some();
        if held.is_none() && !unconfirmed {
            continue;
        }
        if !listed {
            out.write_all(b"<ul>\n")?;
            listed = true;
        }
        write!(out, "<li>Scope {}: ", scope.index)?;
        if let Some(head) = held {
            write!(
                out,
                "<a id=\"review-held-{0}\" href=\"#queued-{0}\" aria-label=\"held inbox head #{1} in scope {0}\">held inbox head #{1}</a>",
                scope.index, head.sequence,
            )?;
        }
        if unconfirmed {
            if held.is_some() {
                out.write_all(b"; ")?;
            }
            write!(
                out,
                "<a id=\"review-send-{0}\" href=\"#pending-{0}\" aria-label=\"unconfirmed send in scope {0}\">unconfirmed send</a>",
                scope.index,
            )?;
        }
        out.write_all(b"</li>\n")?;
    }
    if listed {
        out.write_all(b"</ul>\n")?;
    } else {
        out.write_all(b"<p>No held inbox heads or unconfirmed sends in the shown scopes.</p>\n")?;
    }
    if report.snapshot.scopes_truncated {
        out.write_all(
            b"<p>Review is incomplete: <a href=\"#scopes\">some scopes are not shown</a>.</p>\n",
        )?;
    }
    out.write_all(b"</section>\n")
}

fn inbox_head_state(out: &mut impl Write, state: InboxHeadState) -> io::Result<()> {
    match state {
        InboxHeadState::Eligible => out.write_all(b"eligible"),
        InboxHeadState::Held => out.write_all(b"held"),
        InboxHeadState::Deferred { not_before_ms } => {
            out.write_all(b"deferred until ")?;
            deadline(out, u128::from(not_before_ms))
        }
        InboxHeadState::Leased { expires_at_ms } => {
            out.write_all(b"leased (expires at ")?;
            deadline(out, u128::from(expires_at_ms))?;
            out.write_all(b")")
        }
        InboxHeadState::HandoffFrozen => out.write_all(b"handoff frozen"),
        InboxHeadState::InactiveJob => out.write_all(b"inactive scheduled job; awaiting cleanup"),
    }
}

fn deadline(out: &mut impl Write, unix_ms: u128) -> io::Result<()> {
    let Some(timestamp) = crate::time::unix_timestamp_at_ms(unix_ms) else {
        return write!(out, "Unix ms {unix_ms}");
    };
    let datetime = jiff::tz::Offset::UTC.to_datetime(timestamp);
    let date = datetime.date();
    let time = datetime.time();
    write!(
        out,
        "<time datetime=\"{date}T{time:.3}Z\" title=\"Unix ms {unix_ms}\">{date} {time:.3} UTC</time>",
    )
}

fn scope_index(out: &mut impl Write, index: Option<usize>) -> io::Result<()> {
    match index {
        Some(index) => write!(out, "<a href=\"#scope-{index}\">Scope {index}</a>"),
        None => out.write_all(b"Not shown"),
    }
}

fn yes_no(value: bool) -> &'static str {
    if value { "Yes" } else { "No" }
}
