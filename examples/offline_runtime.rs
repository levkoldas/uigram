//! Exercise runtime admission and rendering with in-memory state and simulated Telegram.
use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;
use uigram::{
    engine::{Engine, EngineError, Transition},
    event::{Envelope, Event, EventId},
    inbox::{
        Admission, EntryStatus, HeldResolution, Inbox, InboxConfig, ReceiptOutcome, RetrySchedule,
    },
    model::{BotId, Message, Scope, Screen, UserId},
    runtime::{Context, Handler, HandlerError, Pipeline, Runtime, RuntimeConfig},
    simulation::{CallKind, SimulatedTransport},
    store::{DataError, MemoryStore, StoreError},
};

struct Counter(Engine);
#[async_trait]
impl Handler for Counter {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        if matches!(&context.envelope.event, Event::Internal { name, .. } if name == "reject") {
            return Err(HandlerError::Rejected("synthetic invalid input".into()));
        }
        let (snapshot, count) = self
            .0
            .repository()
            .load_typed::<u64>(&context.envelope.scope, "count")
            .await
            .map_err(|error| match error {
                DataError::Store(StoreError::Unavailable(_)) => HandlerError::Retry {
                    message: error.to_string(),
                    schedule: RetrySchedule::After(Duration::from_secs(1)),
                },
                _ => HandlerError::Rejected(error.to_string()),
            })?;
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
            let transition =
                Transition::managed(Screen::text("counter", format!("Count: {count}")))
                    .with_data("count", count)
                    .map_err(|e| HandlerError::Rejected(e.to_string()))?;
            (transition, Some(snapshot.state().generation))
        };
        self.0
            .transition_from(
                snapshot,
                context.bind(transition),
                expected,
                &context.cancel,
            )
            .await
            .map(|_| ())
            .map_err(|error| match error {
                EngineError::Store(
                    StoreError::Conflict | StoreError::Busy { .. } | StoreError::Unavailable(_),
                ) => HandlerError::Retry {
                    message: error.to_string(),
                    schedule: RetrySchedule::After(Duration::from_secs(1)),
                },
                _ => match error.retry_schedule() {
                    Some(schedule) => HandlerError::Retry {
                        message: error.to_string(),
                        schedule,
                    },
                    None => HandlerError::Rejected(error.to_string()),
                },
            })
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(MemoryStore::default());
    let transport = Arc::new(SimulatedTransport::default());
    let engine = Engine::new(store.clone(), transport.clone());
    let inbox = Inbox::new(store, InboxConfig::default())?;
    let new_runtime = || {
        Runtime::new(
            inbox.clone(),
            Pipeline::new(Arc::new(Counter(engine.clone()))),
            RuntimeConfig::default(),
        )
    };
    let runtime = new_runtime()?;
    let ingress = runtime.ingress();
    let scope = Scope::private(BotId(1), UserId(42));
    for (id, name, expected) in [
        ("first", "increment", Admission::Accepted),
        ("first", "increment", Admission::Duplicate),
        ("invalid", "reject", Admission::Accepted),
        ("second", "increment", Admission::Accepted),
    ] {
        let admission = ingress
            .submit(Envelope {
                message_metadata: None,
                id: EventId(id.into()),
                scope: scope.clone(),
                actor: None,
                actor_language_code: None,
                received_at_ms: 0,
                event: Event::Internal {
                    name: name.into(),
                    payload: serde_json::Value::Null.into(),
                },
                raw: None,
            })
            .await?;
        assert_eq!(admission, expected, "submission {id}");
        println!("Submission {id}: {admission:?}");
    }
    let stop = CancellationToken::new();
    stop.cancel(); // Close admission and drain only immediately runnable work.
    let report = runtime.run(stop.clone()).await?;
    assert!(
        report.ready_work_drained,
        "runtime failed to drain: {report:?}"
    );
    let health = ingress.health();
    assert_eq!((health.completed, health.held), (1, 1));
    let (_, state) = engine.repository().load(&scope).await?;
    assert_eq!(state.data["count"], 1);

    let partition = inbox.inspect(&scope).await?;
    let reviewed = partition.held_head().expect("expected a held FIFO head");
    assert_eq!(partition.queue.len(), 2);
    let head = &partition.queue[0];
    assert_eq!(head.envelope.id.0, "invalid");
    let reason = head
        .last_error
        .as_deref()
        .expect("expected rejection reason");
    assert_eq!(reason, "handler rejected event: synthetic invalid input");
    let follower = &partition.queue[1];
    assert_eq!(follower.envelope.id.0, "second");
    assert_eq!(follower.status, EntryStatus::Ready);
    assert_eq!(partition.head_attempts, 1);
    println!(
        "Ready work drained: {}; held head {} ({reason}) still blocks {}",
        report.ready_work_drained, head.envelope.id.0, follower.envelope.id.0
    );

    // This input is deliberately invalid and was rejected before any effects.
    // For real input, review the failure and choose Retry or Discard accordingly.
    let calls_before_resolution = transport.call_count()?;
    assert_eq!(calls_before_resolution, 1);
    inbox
        .resolve_held(&scope, reviewed, HeldResolution::Discard)
        .await?;
    assert_eq!(transport.call_count()?, calls_before_resolution);
    println!("Discarded the reviewed invalid head without a Telegram call");

    let runtime = new_runtime()?;
    let ingress = runtime.ingress();
    let report = runtime.run(stop).await?;
    assert!(
        report.ready_work_drained,
        "fresh runtime failed to drain: {report:?}"
    );
    assert_eq!(ingress.health().completed, 1);
    let partition = inbox.inspect(&scope).await?;
    assert!(partition.queue.is_empty());
    assert!(
        partition
            .receipts
            .iter()
            .map(|receipt| (receipt.id.0.as_str(), receipt.outcome))
            .eq([
                ("first", ReceiptOutcome::Completed),
                ("invalid", ReceiptOutcome::Discarded),
                ("second", ReceiptOutcome::Completed),
            ])
    );
    let (_, state) = engine.repository().load(&scope).await?;
    assert_eq!(state.data["count"], 2);
    assert!(
        state
            .applied_events
            .iter()
            .map(|id| id.0.as_str())
            .eq(["first", "second"]),
        "events were not applied exactly once in order"
    );

    let text = "Count: 2";
    let expected = Message::text("body", text);
    let screen_matches = transport.inspect_messages(&scope, |messages| match messages {
        [observed] => observed.message == expected,
        _ => false,
    })?;
    assert!(screen_matches, "expected one message displaying {text}");
    let calls_match = transport.inspect_calls(|calls| {
        calls
            .iter()
            .map(|call| call.kind)
            .eq([CallKind::Send, CallKind::Edit])
    })?;
    assert!(calls_match, "expected one send followed by one edit");
    println!("Fresh runtime completed the unblocked increment");
    println!("One simulated Telegram message after Send -> Edit: {text}");
    Ok(())
}
