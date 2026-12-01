//! Replay a synthetic inbox and inspect blocked work and unconfirmed sends in redacted JSON or HTML.

use std::{
    io::{self, BufWriter, Write},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use uigram::{
    diagnostics::{
        EventOutcome, InboxHeadState, Replay, ReplayConfig, write_replay_html, write_report,
    },
    engine::{Engine, EngineConfig, Transition},
    event::{Envelope, Event, EventId},
    inbox::RetrySchedule,
    model::{BotId, Message, Scope, Screen, UserId},
    rate::Deadline,
    runtime::{Context, Handler, HandlerError, Pipeline},
    simulation::{CallKind, Fault, SimulatedTransport},
    store::DeliveryState,
    transport::TransportError,
};

struct Counter(Engine, Arc<SimulatedTransport>);

#[async_trait]
impl Handler for Counter {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        if let Event::Internal { name, .. } = &context.envelope.event {
            match name.as_str() {
                "hold" => {
                    return Err(HandlerError::Rejected(
                        "fixture requires operator review".into(),
                    ));
                }
                "defer" if context.attempt == 1 => {
                    return Err(HandlerError::Retry {
                        message: "synthetic cooling period".into(),
                        schedule: RetrySchedule::After(Duration::from_secs(3600)),
                    });
                }
                _ => {}
            }
        }
        let (snapshot, count) = self
            .0
            .repository()
            .load_typed::<u64>(&context.envelope.scope, "count")
            .await
            .map_err(|e| HandlerError::Rejected(e.to_string()))?;
        let (transition, expected) = if snapshot
            .state()
            .applied_events
            .contains(&context.envelope.id)
        {
            (Transition::default(), None)
        } else {
            let count = count
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| HandlerError::Rejected("counter overflow".into()))?;
            let mut screen = Screen::text("counter", format!("Count: {count}"));
            if matches!(&context.envelope.event, Event::Internal { name, .. } if name == "lose-send-response")
            {
                screen.messages.extend([
                    Message::text("followup", "Waiting behind the first send"),
                    Message::text("last", "Beyond the report detail limit"),
                ]);
            }
            let transition = Transition::managed(screen)
                .with_data("count", count)
                .map_err(|e| HandlerError::Rejected(e.to_string()))?;
            (transition, Some(snapshot.state().generation))
        };
        if let Event::Internal { name, .. } = &context.envelope.event {
            let fault = match name.as_str() {
                "lose-send-response" => Some((
                    true,
                    TransportError::Uncertain("simulated lost send response".into()),
                )),
                "defer-send" if context.attempt == 1 => Some((
                    false,
                    TransportError::QuotaWait(Deadline::after(Duration::from_secs(3600))),
                )),
                "flood-send" if context.attempt == 1 => Some((
                    false,
                    TransportError::FloodWait(Deadline::after(Duration::from_secs(3600))),
                )),
                _ => None,
            };
            if let Some((after_apply, error)) = fault {
                // Replay runs one worker; the next send belongs to this fresh scope.
                self.1
                    .inject(Fault {
                        kind: CallKind::Send,
                        after_apply,
                        error,
                    })
                    .map_err(|e| HandlerError::Rejected(e.to_string()))?;
            }
        }
        self.0
            .transition_from(
                snapshot,
                context.bind(transition),
                expected,
                &context.cancel,
            )
            .await
            .map_err(|error| match error.retry_schedule() {
                Some(schedule) => HandlerError::Retry {
                    message: error.to_string(),
                    schedule,
                },
                None => HandlerError::Rejected(error.to_string()),
            })?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    const USAGE: &str = "Usage: offline_replay [--html]\n\nEmit a redacted replay report as JSON, or pass --html for a standalone browser report.";
    let mut args = std::env::args_os().skip(1);
    let html = match (args.next(), args.next()) {
        (None, None) => false,
        (Some(arg), None) if arg == "--html" => true,
        (Some(arg), None) if arg == "--help" || arg == "-h" => {
            writeln!(io::stdout().lock(), "{USAGE}")?;
            return Ok(());
        }
        _ => return Err(USAGE.into()),
    };
    let mut replay = Replay::new(ReplayConfig {
        replay_safe_sends: false,
        detail_limit: 2,
        ..Default::default()
    })?;
    let scope = Scope::private(BotId(1), UserId(42));
    let other = Scope::private(BotId(1), UserId(43));
    let deferred = Scope::private(BotId(1), UserId(44));
    let unconfirmed = Scope::private(BotId(1), UserId(45));
    let deferred_send = Scope::private(BotId(1), UserId(46));
    // Telegram's request cooldown is shared by bot. Keep the other fixtures independent.
    let flooded_send = Scope::private(BotId(2), UserId(46));
    for (scope, id, name) in [
        (&scope, "first", "increment"),
        (&scope, "first", "increment"),
        (&scope, "second", "increment"),
        (&scope, "needs-review", "hold"),
        (&scope, "behind-review", "increment"),
        (&other, "first", "increment"),
        (&deferred, "retry", "defer"),
        (&deferred, "behind-retry", "increment"),
        (&unconfirmed, "first", "lose-send-response"),
        (&deferred_send, "first", "defer-send"),
        (&flooded_send, "first", "flood-send"),
    ] {
        replay
            .submit(Envelope {
                id: EventId(id.into()),
                scope: scope.clone(),
                actor: scope.owner,
                actor_language_code: None,
                received_at_ms: 1,
                event: Event::Internal {
                    name: name.into(),
                    payload: serde_json::Value::Null.into(),
                },
                message_metadata: Default::default(),
                raw: None,
            })
            .await?;
    }
    // An independent renderer can hold a lease even when there is no runnable inbox work.
    let leased = Scope::private(BotId(1), UserId(47));
    let engine = replay.engine();
    let repository = engine.repository();
    repository
        .claim(&leased, uuid::Uuid::new_v4(), Duration::from_secs(60))
        .await?;
    let lease = repository
        .backend()
        .load_control(&leased)
        .await?
        .and_then(|record| record.lease)
        .expect("acknowledged render lease");
    let report = replay
        .run(Pipeline::new(Arc::new(Counter(
            engine.configured(EngineConfig {
                // Leave a definite rejection for the next inbox attempt to recover.
                max_attempts: 1,
                ..Default::default()
            })?,
            Arc::clone(replay.transport()),
        ))))
        .await?;
    assert_eq!(report.completed, 3);
    assert_eq!(report.held, 2);
    assert_eq!(report.retried, 3);
    assert!(report.ready_work_drained);
    assert!(report.snapshot.scopes.iter().any(|scope| {
        scope.record.render_lease_expires_at_ms == Some(lease.expires_at_ms)
            && !scope.record.inbox_lease_active
    }));
    assert!(report.snapshot.admissions[1].duplicate);
    assert_eq!(report.snapshot.admissions[4].outcome, EventOutcome::Ready);
    assert_eq!(
        report.snapshot.admissions[5].outcome,
        EventOutcome::Completed
    );
    let deferred_scope = report.snapshot.admissions[6].scope_index.unwrap();
    let deferred = &report.snapshot.scopes[deferred_scope].record;
    let head = deferred.inbox_head.unwrap();
    let InboxHeadState::Deferred { not_before_ms } = head.state else {
        panic!("expected deferred head, got {head:?}");
    };
    assert_eq!(deferred.events[0].not_before_ms, Some(not_before_ms));
    assert_eq!(deferred.events[1].not_before_ms, None);
    assert_eq!(deferred.events[1].waiting_for_head, Some(head.sequence));
    let unconfirmed_scope = report.snapshot.admissions[8].scope_index.unwrap();
    assert_eq!(report.snapshot.admissions[8].outcome, EventOutcome::Held);
    let record = &report.snapshot.scopes[unconfirmed_scope].record;
    assert_eq!(record.observed_messages, 0);
    assert_eq!(record.pending_total, 3);
    assert_eq!(record.pending.len(), 2);
    assert_eq!(record.first_unconfirmed_send_position, Some(1));
    assert_eq!(record.pending[0].delivery, DeliveryState::Uncertain);
    assert_eq!(record.pending[1].delivery, DeliveryState::Ready);
    assert_eq!(record.pending[1].attempts, 0);
    assert_eq!(replay.transport().messages(&unconfirmed)?.len(), 1);
    assert_eq!(
        report
            .snapshot
            .calls
            .iter()
            .filter(|call| call.scope_index == Some(unconfirmed_scope))
            .count(),
        1
    );
    let admission = &report.snapshot.admissions[9];
    assert_eq!(admission.outcome, EventOutcome::Ready);
    let record = &report.snapshot.scopes[admission.scope_index.unwrap()].record;
    assert_eq!(record.observed_messages, 0);
    assert_eq!(record.pending.len(), 1);
    assert_eq!(record.pending[0].delivery, DeliveryState::Ready);
    let (_, state) = replay.engine().repository().load(&deferred_send).await?;
    assert_eq!(
        record.pending[0].not_before_ms,
        Some(state.pending[0].not_before_ms)
    );
    assert_eq!(
        record.inbox_head.unwrap().state,
        InboxHeadState::Deferred {
            not_before_ms: u64::try_from(state.pending[0].not_before_ms.as_millis())?
        },
    );
    assert!(replay.transport().messages(&deferred_send)?.is_empty());
    assert_eq!(record.recorded_render_cooldown_until_ms, None);
    let admission = &report.snapshot.admissions[10];
    assert_eq!(admission.outcome, EventOutcome::Ready);
    let record = &report.snapshot.scopes[admission.scope_index.unwrap()].record;
    let (_, state) = replay.engine().repository().load(&flooded_send).await?;
    assert_eq!(
        record.recorded_render_cooldown_until_ms,
        Some(state.cooldown_until)
    );
    assert_eq!(
        record.inbox_head.unwrap().state,
        InboxHeadState::Deferred {
            not_before_ms: u64::try_from(state.cooldown_until.as_millis())?
        },
    );
    assert_eq!(record.pending[0].delivery, DeliveryState::Ready);
    assert!(replay.transport().messages(&flooded_send)?.is_empty());
    let (_, state) = replay.engine().repository().load(&scope).await?;
    assert_eq!(state.data["count"], 2);
    const OUTPUT_LIMIT: usize = 64 * 1024;
    let mut output = BufWriter::with_capacity(1024, io::stdout().lock());
    if html {
        write_replay_html(&report, &mut output, OUTPUT_LIMIT)?;
    } else {
        write_report(&report, &mut output, OUTPUT_LIMIT - 1)?;
        writeln!(output)?;
    }
    output.flush()?;
    Ok(())
}
