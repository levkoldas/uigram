//! Live HTTP polling example. /start renders a screen; /draft streams a stoppable
//! demonstration in private chats. No AI provider or model credentials required.
//! Run with `--features bot-api,redb`; set TELEGRAM_BOT_TOKEN. State persists in
//! uigram-http.redb. No webhook is removed or registered automatically.
//! Ctrl+C or SIGTERM (Unix) stops polling before draining ready work.
use async_trait::async_trait;
use std::{error::Error, fmt::Write as _, future::Future, sync::Arc, time::Duration};
use tokio::task::JoinError;
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use uigram::{
    bot_api::{
        Client, Config,
        ingestion::{PollConfig, Poller},
        updates::Normalizer,
    },
    draft::{self, Controller, Session},
    engine::{Engine, EngineError, Transition},
    event::Ownership,
    inbox::{Inbox, InboxConfig, RetrySchedule},
    model::{Peer, Screen, Target},
    rate::{self, RateController},
    routing::Commands,
    runtime::{Context, Handler, HandlerError, Pipeline, Runtime, RuntimeConfig},
    store::{DataError, RedbStore, StoreError},
    text::Text,
    transport::TransportError,
};

type AppResult<T> = Result<T, Box<dyn Error>>;

enum Route {
    Start,
    Draft,
}
struct Start {
    engine: Engine,
    client: Arc<Client>,
    drafts: Arc<Controller>,
    commands: Commands<Route>,
    username: String,
}
#[async_trait]
impl Handler for Start {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        let Some(command) = self
            .commands
            .resolve_event(&context.envelope.event, &self.username)
        else {
            return Ok(());
        };
        if !matches!(
            context.envelope.scope.target,
            Target::Chat {
                peer: Peer::User(_),
                ..
            }
        ) {
            return Ok(());
        }
        if matches!(command.target, Route::Draft) {
            return self.generate(context).await;
        }
        self.engine
            .transition(
                &context.envelope.scope,
                context.bind(Transition::managed(Screen::text(
                    "home",
                    "Hello from Uigram. This screen survives restarts.",
                ))),
                None,
                &context.cancel,
            )
            .await
            .map(|_| ())
            .map_err(handler_error)
    }
}

impl Start {
    async fn generate(&self, context: &Context) -> Result<(), HandlerError> {
        let session = match Session::for_event(&self.engine, context).await {
            Ok(session) => session,
            Err(draft::Error::IntentCommitted) => return self.resume_draft(context).await,
            Err(draft::Error::Store(StoreError::GenerationStopped))
            | Err(draft::Error::Engine(EngineError::Stale { .. })) => return Ok(()),
            Err(error) => return Err(draft_handler_error(error)),
        };
        let key = format!("answer:{}", session.id);
        let (publisher, worker) = draft::channel_for_event(
            self.engine.clone(),
            self.client.clone(),
            self.drafts.clone(),
            session,
            draft::Config::default(),
            context,
        )
        .map_err(draft_handler_error)?;
        let producer_cancel = publisher.cancellation();
        let producer = async move {
            publisher.update(0, Text::default())?;
            let mut answer = String::new();
            for (index, word) in
                "This temporary preview becomes one durable message when generation finishes."
                    .split_whitespace()
                    .enumerate()
            {
                tokio::select! {
                    _ = producer_cancel.cancelled() => return Ok::<(), draft::Error>(()),
                    _ = tokio::time::sleep(Duration::from_millis(600)) => {},
                }
                if !answer.is_empty() {
                    answer.push(' ');
                }
                answer.push_str(word);
                publisher.update(index as u64 + 1, Text::plain(&answer))?;
            }
            publisher.finish(100, Screen::text(key, answer))
        };
        let (result, produced) = tokio::join!(worker.run(), producer);
        match result {
            Ok(_)
            | Err(draft::Error::Store(StoreError::GenerationStopped))
            | Err(draft::Error::Engine(
                EngineError::Store(StoreError::GenerationStopped) | EngineError::Stale { .. },
            )) => Ok(()),
            Err(draft::Error::IntentCommitted) => self.resume_draft(context).await,
            Err(error @ draft::Error::Incomplete) => {
                // A producer failure drops its publisher. Report it without
                // mistaking a consequential channel closure for that failure.
                let cause = match produced {
                    Err(cause) if !matches!(cause, draft::Error::Closed) => cause,
                    _ => error,
                };
                Err(draft_handler_error(cause))
            }
            Err(error) => Err(draft_handler_error(error)),
        }
    }

    async fn resume_draft(&self, context: &Context) -> Result<(), HandlerError> {
        // Bind the same event and its current fence. No new screen is supplied:
        // the engine resumes the committed intent, including its delivery checks.
        self.engine
            .transition(
                &context.envelope.scope,
                context.bind(Transition::default()),
                None,
                &context.cancel,
            )
            .await
            .map(|_| ())
            .map_err(handler_error)
    }
}

fn handler_error(error: EngineError) -> HandlerError {
    let schedule = match &error {
        EngineError::Transport(error) => transport_retry_schedule(error),
        EngineError::Store(error)
        | EngineError::Data(DataError::Store(error))
        | EngineError::Rate(rate::Error::Store(error)) => store_retry_schedule(error),
        _ => error.retry_schedule(),
    };
    retry_or_hold(error.to_string(), schedule)
}

fn draft_handler_error(error: draft::Error) -> HandlerError {
    if let draft::Error::Engine(error) = error {
        return handler_error(error);
    }
    let schedule = match &error {
        // These errors come from temporary previews, not the final engine send.
        // The preview worker can replace an uncertain preview within its own
        // retry budget; the handler only schedules definite transient failures.
        draft::Error::Transport(error) => transport_retry_schedule(error),
        draft::Error::Store(error) | draft::Error::Rate(rate::Error::Store(error)) => {
            store_retry_schedule(error)
        }
        _ => None,
    };
    retry_or_hold(error.to_string(), schedule)
}

fn transport_retry_schedule(error: &TransportError) -> Option<RetrySchedule> {
    match error {
        TransportError::FloodWait(at) | TransportError::QuotaWait(at) => {
            Some(RetrySchedule::At(*at))
        }
        TransportError::Retryable(_) => Some(RetrySchedule::After(Duration::from_secs(1))),
        _ => None,
    }
}

fn store_retry_schedule(error: &StoreError) -> Option<RetrySchedule> {
    match error {
        StoreError::Unavailable(_)
        | StoreError::Conflict
        | StoreError::Busy { .. }
        | StoreError::LeaseLost => Some(RetrySchedule::After(Duration::from_secs(1))),
        _ => None,
    }
}

fn retry_or_hold(message: String, schedule: Option<RetrySchedule>) -> HandlerError {
    match schedule {
        Some(schedule) => HandlerError::Retry { message, schedule },
        // An ambiguous final send is held for reconciliation, never retried blindly.
        None => HandlerError::Rejected(message),
    }
}

#[tokio::main]
async fn main() -> AppResult<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::builder()
                .with_default_directive("uigram=info".parse()?)
                .from_env_lossy(),
        )
        .init();
    let store = Arc::new(RedbStore::open("uigram-http.redb")?);
    let rate = Arc::new(RateController::persistent(store.clone()));
    let client = Client::with_rate_controller(
        std::env::var("TELEGRAM_BOT_TOKEN")?,
        Config::default(),
        rate.clone(),
    )?;
    let username = client.verified_bot_username().await?;
    let mut commands = Commands::default();
    commands.register("start", Route::Start)?;
    commands.register("draft", Route::Draft)?;
    let render_client = Arc::new(client.clone());
    let engine =
        Engine::new(store.clone(), render_client.clone()).with_rate_controller(rate.clone());
    let drafts = Arc::new(Controller::new(rate, 1024)?);
    let runtime = Runtime::new(
        Inbox::new(store, InboxConfig::default())?,
        Pipeline::new(Arc::new(Start {
            engine,
            client: render_client,
            drafts,
            commands,
            username,
        })),
        RuntimeConfig::default(),
    )?;
    let normalizer = Normalizer::for_client(&client, "main".into(), Ownership::Personal)?;
    let poller = Poller::new(
        client,
        runtime.ingress(),
        normalizer,
        PollConfig {
            allowed_updates: Some(vec!["message".into(), "stopped_message_generation".into()]),
            ..PollConfig::default()
        },
    )?;
    #[cfg(unix)]
    let shutdown = {
        use tokio::signal::unix::{SignalKind, signal};
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        async move {
            tokio::select! {
                _ = interrupt.recv() => {},
                _ = terminate.recv() => {},
            }
            Ok::<(), std::io::Error>(())
        }
    };
    #[cfg(not(unix))]
    let shutdown = tokio::signal::ctrl_c();

    supervise(runtime, poller, shutdown).await
}

async fn supervise(
    runtime: Runtime,
    poller: Poller,
    shutdown: impl Future<Output = std::io::Result<()>>,
) -> AppResult<()> {
    let stop_runtime = CancellationToken::new();
    let stop_polling = CancellationToken::new();
    let polling_stop = stop_polling.clone();
    let mut workers = AbortOnDropHandle::new(tokio::spawn(runtime.run(stop_runtime.clone())));
    let mut polling =
        AbortOnDropHandle::new(tokio::spawn(async move { poller.run(&polling_stop).await }));
    let (signal, polling_result, runtime_result) = tokio::select! {
        signal = shutdown => (signal, None, None),
        result = &mut polling => (Ok(()), Some(result), None),
        result = &mut workers => (Ok(()), None, Some(result)),
    };

    // Stop durable admission before asking the runtime to drain.
    stop_polling.cancel();
    let polling_result = match polling_result {
        Some(result) => result,
        None => polling.await,
    };
    stop_runtime.cancel();
    let runtime_result = match runtime_result {
        Some(result) => result,
        None => workers.await,
    };

    let drained = joined(runtime_result).and_then(|report| {
        if report.ready_work_drained {
            Ok(())
        } else {
            Err(format!(
                "shutdown grace elapsed before draining ready work ({} worker tasks interrupted)",
                report.interrupted
            )
            .into())
        }
    });
    let mut message = String::new();
    for (phase, result) in [
        ("shutdown signal", signal.map_err(Into::into)),
        ("polling", joined(polling_result)),
        ("runtime", drained),
    ] {
        if let Err(error) = result {
            if !message.is_empty() {
                message.push_str("; ");
            }
            write!(message, "{phase} failed: {error}").expect("writing to a String cannot fail");
        }
    }
    if message.is_empty() {
        Ok(())
    } else {
        Err(message.into())
    }
}

fn joined<T, E: Error + 'static>(result: Result<Result<T, E>, JoinError>) -> AppResult<T> {
    Ok(result??)
}
