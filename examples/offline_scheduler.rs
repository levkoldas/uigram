use async_trait::async_trait;
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
use uigram::{
    engine::{Engine, Transition},
    event::Event,
    inbox::{Inbox, InboxConfig, RetrySchedule},
    model::{BotId, Scope, Screen, UserId},
    runtime::{Context, Handler, HandlerError, Pipeline, Runtime, RuntimeConfig},
    scheduler::{Calendar, JobId, Limits, Schedule, Scheduler, Status},
    simulation::SimulatedTransport,
    store::MemoryStore,
};

struct Reminder(Engine);
#[async_trait]
impl Handler for Reminder {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        let Event::Internal { name, payload } = &context.envelope.event else {
            return Err(HandlerError::Rejected(
                "expected an internal reminder".into(),
            ));
        };
        let text = payload
            .get("text")
            .and_then(serde_json::Value::as_str)
            .filter(|_| name == "reminder")
            .ok_or_else(|| HandlerError::Rejected("invalid reminder payload".into()))?;
        if payload
            .get("retry_once")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
            && context.attempt == 1
        {
            return Err(HandlerError::Retry {
                message: "simulated reminder service cooldown".into(),
                schedule: RetrySchedule::After(Duration::from_secs(3600)),
            });
        }
        let transition = context.bind(Transition::managed(Screen::text("reminder", text)));
        self.0
            .transition(&context.envelope.scope, transition, None, &context.cancel)
            .await
            .map(|_| ())
            .map_err(|error| HandlerError::Retry {
                message: error.to_string(),
                schedule: error
                    .retry_schedule()
                    .unwrap_or(RetrySchedule::After(Duration::from_secs(1))),
            })
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(MemoryStore::default());
    let transport = Arc::new(SimulatedTransport::default());
    let engine = Engine::new(store.clone(), transport.clone());
    let inbox = Inbox::new(store, InboxConfig::default())?;
    let scheduler = Scheduler::new(inbox.clone(), Limits::default())?;
    let scope = Scope::private(BotId(1), UserId(42));
    let id = JobId("reminder".into());
    scheduler
        .schedule(
            &scope,
            Schedule::once(
                id.clone(),
                "reminder".into(),
                serde_json::json!({"text":"Time for a break."}),
                0,
            ),
        )
        .await?;
    let retry_scope = Scope::private(BotId(1), UserId(43));
    scheduler
        .schedule(
            &retry_scope,
            Schedule::once(
                id.clone(),
                "reminder".into(),
                serde_json::json!({"text":"Try again later.", "retry_once":true}),
                0,
            ),
        )
        .await?;
    let follower_id = JobId("follower".into());
    scheduler
        .schedule(
            &retry_scope,
            Schedule::once(
                follower_id.clone(),
                "reminder".into(),
                serde_json::json!({"text":"Next in line."}),
                1,
            ),
        )
        .await?;
    let runtime = Runtime::new(
        inbox,
        Pipeline::new(Arc::new(Reminder(engine))),
        RuntimeConfig::default(),
    )?;
    let stop = CancellationToken::new();
    stop.cancel();
    runtime.run(stop).await?;
    let status = scheduler.status(&scope, &id).await?;
    assert_eq!(status, Some(Status::Complete { completed: 1 }));
    println!(
        "First reminder: completed; visible messages: {}",
        transport.inspect_messages(&scope, |messages| messages.len())?
    );
    let deferred = scheduler.status(&retry_scope, &id).await?;
    let Some(Status::Deferred {
        attempts,
        not_before_ms,
    }) = deferred
    else {
        return Err(format!("expected a deferred reminder, got {deferred:?}").into());
    };
    let deadline = jiff::Timestamp::from_millisecond(i64::try_from(not_before_ms)?)?;
    println!("Second reminder: own retry deadline {deadline:.3} (attempts: {attempts})");
    let follower = scheduler.status(&retry_scope, &follower_id).await?;
    assert_eq!(follower, Some(Status::Queued));
    println!(
        "Third reminder: queued behind the second reminder, with no retry deadline of its own"
    );

    println!("Calendar first occurrences (America/New_York daily rules; UTC timestamps):");
    for (case, local_time, floor, expected) in [
        (
            "Spring gap: March 10 is skipped",
            "02:30:00",
            "2024-03-10T00:00:00Z",
            "2024-03-11T06:30:00Z",
        ),
        (
            "Autumn fold: the earlier 01:30 wins",
            "01:30:00",
            "2024-11-03T00:00:00Z",
            "2024-11-03T05:30:00Z",
        ),
        (
            "Autumn fold: the later 01:30 is not a second occurrence",
            "01:30:00",
            "2024-11-03T06:00:00Z",
            "2024-11-04T06:30:00Z",
        ),
    ] {
        let floor: jiff::Timestamp = floor.parse()?;
        let rule = Calendar::daily("America/New_York", local_time.parse()?)?;
        let schedule = Schedule::calendar(
            id.clone(),
            "reminder".into(),
            serde_json::Value::Null,
            rule,
            u64::try_from(floor.as_millisecond())?,
        )?;
        let first = jiff::Timestamp::from_millisecond(i64::try_from(schedule.due_at_ms)?)?;
        assert_eq!(first, expected.parse::<jiff::Timestamp>()?, "{case}");
        println!("  {case}: daily {local_time}, at or after {floor} -> {first}");
    }
    Ok(())
}
