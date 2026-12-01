//! Authenticated callback actions through the production pipeline, without Telegram.
//! Run: cargo run --no-default-features --features security --example offline_callbacks
#[cfg(feature = "security")]
mod demo {
    use async_trait::async_trait;
    use std::{
        sync::Arc,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };
    use tokio_util::sync::CancellationToken;
    use uigram::{
        callback_query::Answer,
        engine::{Engine, EngineError, Transition},
        event::{Envelope, Event, EventId, QueryId},
        inbox::{Admission, Inbox, InboxConfig, ReceiptOutcome, RetrySchedule},
        model::{
            BotId, Button, ButtonAction, Keyboard, Message, ObservedMessage, Scope, Screen, UserId,
        },
        routing::{CallbackRouteError, CallbackTransitionError, Callbacks},
        runtime::{Context, Handler, HandlerError, Pipeline, Runtime, RuntimeConfig},
        security::{CallbackClaims, CallbackCodec, VerificationError},
        simulation::{CallbackAcknowledgement, SimulatedTransport},
        store::{MemoryStore, StoreError},
    };

    const REFRESH_TOAST: &str = "This button is out of date. Use the latest counter button.";

    enum Action {
        Increment,
    }
    struct Counter {
        engine: Engine,
        routes: Callbacks<Action>,
        codec: CallbackCodec,
        acknowledger: Arc<SimulatedTransport>,
    }

    fn engine_error(error: EngineError) -> HandlerError {
        match error {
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
        }
    }

    #[async_trait]
    impl Handler for Counter {
        async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
            let result = self
                .routes
                .transition(&self.codec, &self.engine, context, |snapshot, matched| {
                    let Action::Increment = matched.target();
                    if !snapshot.state().observed.iter().any(|message| {
                        message.message.key == "body" && &message.remote == matched.message()
                    }) {
                        return Err(EngineError::Transition(
                            "callback did not come from the active counter".into(),
                        ));
                    }
                    let count = snapshot
                        .get::<u64>("count")?
                        .unwrap_or(0)
                        .checked_add(1)
                        .ok_or_else(|| EngineError::Transition("counter exhausted".into()))?;
                    let generation =
                        snapshot.state().generation.checked_add(1).ok_or_else(|| {
                            EngineError::Transition("generation exhausted".into())
                        })?;
                    let now_secs = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map_err(|error| EngineError::Transition(error.to_string()))?
                        .as_secs();
                    let token =
                        button_token(&self.codec, &context.envelope.scope, generation, now_secs)?;
                    Ok(Transition::managed(counter_screen(count, token))
                        .with_data("count", count)?)
                })
                .await;
            match result {
                Ok(_) => Ok(()),
                Err(CallbackTransitionError::Route(CallbackRouteError::Verification(
                    VerificationError::Stale | VerificationError::Expired,
                ))) => {
                    // This event cannot change state. Do not hold the FIFO if
                    // Telegram can no longer show the transient notice.
                    if let Err(error) = context
                        .acknowledge_callback(
                            self.acknowledger.as_ref(),
                            Answer::Toast(REFRESH_TOAST),
                        )
                        .await
                    {
                        eprintln!("Could not show the stale-button notice: {error}");
                    }
                    Ok(())
                }
                Err(CallbackTransitionError::Route(error)) => {
                    Err(HandlerError::Rejected(error.to_string()))
                }
                Err(CallbackTransitionError::Engine(error)) => Err(engine_error(error)),
            }
        }
    }

    fn button_token(
        codec: &CallbackCodec,
        scope: &Scope,
        generation: u64,
        now_secs: u64,
    ) -> Result<String, EngineError> {
        let expires_at = u32::try_from(now_secs)
            .ok()
            .and_then(|now| now.checked_add(600))
            .ok_or_else(|| EngineError::Transition("callback expiry exceeds range".into()))?;
        codec
            .encode(
                scope,
                CallbackClaims {
                    route: 7,
                    argument: 0,
                    generation,
                    expires_at,
                },
            )
            .map_err(|error| EngineError::Transition(error.to_string()))
    }

    fn counter_screen(count: u64, token: String) -> Screen {
        Screen::new(
            "counter",
            [
                Message::text("body", format!("Count: {count}")).keyboard(Keyboard::inline(vec![
                    vec![Button::callback("Increment", token)],
                ])),
            ],
        )
    }

    fn press(
        scope: &Scope,
        id: &str,
        query: i64,
        source: &ObservedMessage,
    ) -> Result<Envelope, Box<dyn std::error::Error>> {
        let button = source
            .message
            .keyboard
            .inline_buttons()
            .next()
            .ok_or("simulator did not show an inline button")?;
        let ButtonAction::Callback(data) = &button.action else {
            return Err("expected a callback button".into());
        };
        let received_at_ms =
            u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
        Ok(Envelope {
            id: EventId(id.into()),
            scope: scope.clone(),
            actor: Some(UserId(42)),
            actor_language_code: None,
            received_at_ms,
            message_metadata: None,
            raw: None,
            event: Event::Callback {
                query_id: query.into(),
                message: Some(source.remote.clone()),
                data: data.clone(),
                game: None,
            },
        })
    }

    pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
        let store = Arc::new(MemoryStore::default());
        let transport = Arc::new(SimulatedTransport::default());
        let engine = Engine::new(store.clone(), transport.clone());
        let scope = Scope::private(BotId(1), UserId(42));
        // Fixture key only; persist a securely generated signing key in production.
        let codec = CallbackCodec::new(1, [42; 32]);
        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let token = button_token(&codec, &scope, 1, now_secs)?;
        let state = engine
            .transition(
                &scope,
                Transition::managed(counter_screen(0, token)),
                Some(0),
                &CancellationToken::new(),
            )
            .await?;
        assert_eq!(state.generation, 1);
        let initial = transport.messages(&scope)?;
        let initial = initial.first().ok_or("missing initial counter message")?;
        let mut routes = Callbacks::default();
        routes.register(7, Action::Increment)?;
        let inbox = Inbox::new(store, InboxConfig::default())?;
        let counter = Arc::new(Counter {
            engine: engine.clone(),
            routes,
            codec,
            acknowledger: transport.clone(),
        });
        let new_runtime = || {
            Runtime::new(
                inbox.clone(),
                Pipeline::new(counter.clone()),
                RuntimeConfig::default(),
            )
        };
        let runtime = new_runtime()?;
        let ingress = runtime.ingress();
        let first = press(&scope, "press:1", 12, initial)?;
        assert_eq!(ingress.submit(first.clone()).await?, Admission::Accepted);
        assert_eq!(ingress.submit(first).await?, Admission::Duplicate);
        let stop = CancellationToken::new();
        stop.cancel();
        let report = runtime.run(stop.clone()).await?;
        assert!(report.ready_work_drained);
        assert_eq!((ingress.health().completed, ingress.health().held), (1, 0));
        let (_, state) = engine.repository().load(&scope).await?;
        assert_eq!(state.get::<u64>("count")?, Some(1));
        assert_eq!(state.generation, 2);
        assert_eq!(transport.call_count()?, 2); // Initial send and first edit.

        // Read the actual rendered replacement button, then admit both presses
        // before starting the next drain so the stale press is at the FIFO head.
        let replacement = transport.messages(&scope)?;
        let replacement = replacement
            .first()
            .ok_or("missing refreshed counter message")?;
        let runtime = new_runtime()?;
        let ingress = runtime.ingress();
        assert_eq!(
            ingress
                .submit(press(&scope, "press:stale", 13, initial)?)
                .await?,
            Admission::Accepted
        );
        assert_eq!(
            ingress
                .submit(press(&scope, "press:2", 14, replacement)?)
                .await?,
            Admission::Accepted
        );
        let report = runtime.run(stop).await?;
        assert!(report.ready_work_drained);
        assert_eq!((ingress.health().completed, ingress.health().held), (2, 0));
        let partition = inbox.inspect(&scope).await?;
        assert!(partition.queue.is_empty());
        assert!(
            partition
                .receipts
                .iter()
                .map(|receipt| (receipt.id.0.as_str(), receipt.outcome))
                .eq([
                    ("press:1", ReceiptOutcome::Completed),
                    ("press:stale", ReceiptOutcome::Completed),
                    ("press:2", ReceiptOutcome::Completed),
                ])
        );
        let (_, count) = engine
            .repository()
            .load_typed::<u64>(&scope, "count")
            .await?;
        assert_eq!(count, Some(2));
        let render_calls = transport.call_count()?;
        assert_eq!(render_calls, 3); // Initial send and one edit per accepted increment.
        let acknowledgements = transport.inspect_acknowledgements(|answers| {
            assert_eq!(
                answers,
                &[CallbackAcknowledgement {
                    bot: BotId(1),
                    query: QueryId::Mtproto(13),
                    toast: Some(REFRESH_TOAST.to_owned()),
                }]
            );
            answers.len()
        })?;
        println!("Stale button toast: {REFRESH_TOAST}");
        println!(
            "Count: 2; duplicate ignored; stale button consumed; render calls: {render_calls}; callback acknowledgements: {}",
            acknowledgements
        );
        Ok(())
    }
}

#[cfg(feature = "security")]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    demo::run().await
}

#[cfg(not(feature = "security"))]
fn main() {
    eprintln!("Enable the security feature to run this example.");
}
