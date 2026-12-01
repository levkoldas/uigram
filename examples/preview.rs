//! Compare offline reconciliation previews with the simulator's actual calls.

use std::{
    ffi::OsString,
    io::{self, BufWriter, Write},
    sync::Arc,
};

use tokio_util::sync::CancellationToken;
use uigram::{
    diagnostics::{Error as PreviewError, PreviewLimits, explain_plan},
    engine::{Engine, EngineError, Transition},
    model::*,
    plan::PlanError,
    simulation::{CallKind, SimulatedTransport},
    store::MemoryStore,
};

const USAGE: &str = "Usage: preview [--help]\n\nCompare edits, local retention changes, a rejected reorder, and explicit detachment with the simulator's actual calls. No credentials or network connection required.";

fn help_requested(mut args: impl Iterator<Item = OsString>) -> Result<bool, &'static str> {
    match (args.next(), args.next()) {
        (None, None) => Ok(false),
        (Some(arg), None) if arg == "--help" || arg == "-h" => Ok(true),
        _ => Err("unexpected arguments; run preview --help for usage"),
    }
}

fn orders_screen(details: &str, retention: Option<Retention>) -> Screen {
    Screen::new(
        "home",
        std::iter::once(Message::text("heading", "Your orders"))
            .chain(
                retention
                    .map(|retention| Message::text("details", details).with_retention(retention)),
            )
            .chain(std::iter::once(Message::text("footer", "Check back soon."))),
    )
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if help_requested(std::env::args_os().skip(1))? {
        writeln!(io::stdout().lock(), "{USAGE}")?;
        return Ok(());
    }
    let mut output = BufWriter::new(io::stdout());
    demo(&mut output).await?;
    output.flush()?;
    Ok(())
}

async fn demo(output: &mut impl Write) -> Result<(), Box<dyn std::error::Error>> {
    let transport = Arc::new(SimulatedTransport::default());
    let engine = Engine::new(Arc::new(MemoryStore::default()), transport.clone());
    let scope = Scope::private(BotId(1), UserId(42));
    let cancel = CancellationToken::new();
    let mut current = engine
        .render(
            &scope,
            orders_screen("Nothing here yet.", Some(Retention::Managed)),
            None,
            &cancel,
        )
        .await?;
    writeln!(
        output,
        "Plan positions are zero-based. Network counts exclude retries and batching; Adopt changes local state without a request."
    )?;
    for (label, retention) in [
        ("Change details", Some(Retention::Managed)),
        ("Change details retention", Some(Retention::Retain)),
        ("Render the same screen again", Some(Retention::Retain)),
        ("Omit the retained details", None),
    ] {
        let next = orders_screen("One order is ready.", retention);
        let plan = explain_plan(
            &scope,
            &current.observed,
            &next,
            transport.as_ref(),
            PreviewLimits::default(),
        )?;
        let calls = transport.call_count()?;
        current = engine
            .render(&scope, next, Some(current.generation), &cancel)
            .await?;
        let network = plan.network_operations;
        let local = plan.operations.len() - network;
        let simulated = transport.call_count()? - calls;
        writeln!(
            output,
            "{label}: planned {network} network / {local} local; simulated calls: {simulated}."
        )?;
        for operation in plan.operations {
            write!(output, "  {:?}: {}", operation.kind, operation.reason)?;
            if let Some(index) = operation.observed_index {
                write!(output, "; observed index {index}")?;
            }
            if let Some(index) = operation.desired_index {
                write!(output, "; desired index {index}")?;
            }
            writeln!(output)?;
        }
        writeln!(output, "  Unchanged desired indices: {:?}", plan.unchanged)?;
        if !plan.retained.is_empty() {
            writeln!(output, "  Retained observed indices: {:?}", plan.retained)?;
        }
    }

    // Moving the footer ahead of the retained details puts the details in the
    // suffix that would need rebuilding: a new delivery cannot be inserted there.
    let mut reordered = orders_screen("One order is ready.", Some(Retention::Retain));
    reordered.messages.swap(1, 2);
    let before = current.observed.as_slice();
    let calls = transport.call_count()?;
    let rejection = match explain_plan(
        &scope,
        &current.observed,
        &reordered,
        transport.as_ref(),
        PreviewLimits::default(),
    ) {
        Err(PreviewError::RetainedWouldMove) => PreviewError::RetainedWouldMove,
        _ => return Err("expected the preview to reject moving a retained message".into()),
    };
    if !matches!(
        engine
            .render(&scope, reordered.clone(), Some(current.generation), &cancel)
            .await,
        Err(EngineError::Plan(PlanError::RetainedWouldMove(_)))
    ) {
        return Err("expected the render to reject moving a retained message".into());
    }
    let (after_count, same_ids) = transport.inspect_messages(&scope, |messages| {
        (
            messages.len(),
            messages
                .iter()
                .map(|message| &message.remote)
                .eq(before.iter().map(|message| &message.remote)),
        )
    })?;
    let simulated = transport.call_count()? - calls;
    if !same_ids || simulated != 0 {
        return Err("the rejected reorder changed simulator messages or dispatched a call".into());
    }
    writeln!(
        output,
        "Reorder retained details: rejected before dispatch ({rejection})."
    )?;
    writeln!(
        output,
        "  Keep the retained message in its existing order, or explicitly detach it with Transition::release_retained to leave the original in place."
    )?;
    writeln!(
        output,
        "  Simulated messages: {} before, {after_count} after; same message identities in order; simulated calls: {simulated}.",
        before.len()
    )?;

    // A detach surrenders ownership of the original. Reusing its key after
    // the footer now sends a new message instead of moving the original.
    reordered.messages[2] = Message::text("details", "Two orders are ready.");
    let released = engine
        .transition(
            &scope,
            Transition::managed(reordered).release_retained(["details"]),
            Some(current.generation),
            &cancel,
        )
        .await?;
    let release_is_send_only = transport.inspect_calls(
        |history| matches!(&history[calls..], [call] if call.kind == CallKind::Send),
    )?;
    let released_original_is_intact = transport.inspect_messages(&scope, |messages| {
        let [heading, original, footer, replacement] = messages else {
            return false;
        };
        let originals_preserved = messages[..3].iter().zip(before).all(|(actual, old)| {
            actual.remote == old.remote && actual.message.same_wire_content(&old.message)
        });
        originals_preserved
            && replacement.message.key == original.message.key
            && messages[..3]
                .iter()
                .all(|old| old.remote != replacement.remote)
            && released.observed.iter().map(|m| &m.remote).eq([
                &heading.remote,
                &footer.remote,
                &replacement.remote,
            ])
    })?;
    if !release_is_send_only || !released_original_is_intact {
        return Err("detaching did not preserve the original and send one replacement".into());
    }
    writeln!(
        output,
        "Detach and replace details: 1 simulated send; 0 edits or deletes."
    )?;
    writeln!(
        output,
        "  The original stays in the chat unchanged; only the newly sent details are managed."
    )?;
    Ok(())
}
