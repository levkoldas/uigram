use std::{
    error::Error, ffi::OsString, fmt::Write as _, future::Future, net::SocketAddr, path::PathBuf,
    process::ExitCode, sync::Arc, time::Duration,
};

use async_trait::async_trait;
use serde::Serialize;
use tokio::task::JoinError;
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use uigram::{
    bot_api::{
        Client, Config,
        ingestion::{PollConfig, Poller},
        updates::Normalizer,
    },
    callback_query::Answer,
    engine::EngineConfig,
    event::{Ownership, QueryId, RawFormat},
    inbox::{Inbox, InboxConfig},
    keyboard::ButtonAction,
    model::{MessageId, Peer, RemoteMessage, Target},
    prelude::{
        Actions, Context, Engine, EngineError, Envelope, Event, Handler, HandlerError, Keyboard,
        Message, RetrySchedule, Screen, Transition,
    },
    rate::{self, RateController},
    routing::Commands,
    runtime::{Pipeline, Runtime, RuntimeConfig, ShutdownReport},
    store::{DataError, RedbStore, ScopeSnapshot, Store, StoreError},
    transport::{Transport, TransportError},
};

const USAGE: &str = "Usage: uigram-showcase-template --db PATH [--sim-addr IP:PORT]

  --db PATH             Open or create the counter's redb database.
  --sim-addr IP:PORT    Use a running loopback simulator instead of Telegram.
  --help                Show this help.

Without --sim-addr, set TELEGRAM_BOT_TOKEN in the environment.";
const STALE: Answer<'static> = Answer::Toast("This button is no longer active.");
const COUNT_KEY: &str = "count";
const BODY_KEY: &str = "body";

type AppResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

struct Args {
    db: PathBuf,
    sim_addr: Option<SocketAddr>,
}

impl Args {
    fn parse(args: impl Iterator<Item = OsString>) -> Result<Option<Self>, &'static str> {
        let mut args = args.peekable();
        if args.peek().is_some_and(|arg| arg == "--help") {
            args.next();
            return if args.next().is_none() {
                Ok(None)
            } else {
                Err("--help takes no arguments")
            };
        }
        let mut db = None;
        let mut sim_addr = None;
        while let Some(arg) = args.next() {
            match arg.to_str() {
                Some("--db") => {
                    if db.is_some() {
                        return Err("--db may only be specified once");
                    }
                    let path = args
                        .next()
                        .filter(|value| {
                            !value.is_empty()
                                && !value.to_str().is_some_and(|value| value.starts_with("--"))
                        })
                        .ok_or("--db requires a path")?;
                    db = Some(PathBuf::from(path));
                }
                Some("--sim-addr") => {
                    if sim_addr.is_some() {
                        return Err("--sim-addr may only be specified once");
                    }
                    let addr = args
                        .next()
                        .and_then(|value| value.to_str()?.parse::<SocketAddr>().ok())
                        .filter(|addr| addr.ip().is_loopback() && addr.port() != 0)
                        .ok_or("--sim-addr requires a numeric loopback IP and nonzero port")?;
                    sim_addr = Some(addr);
                }
                _ => return Err("unknown argument (expected --db or --sim-addr)"),
            }
        }
        Ok(Some(Self {
            db: db.ok_or("--db PATH is required")?,
            sim_addr,
        }))
    }
}

#[derive(Serialize)]
enum CounterAction {
    #[serde(rename = "i")]
    Increment(MessageId),
}

struct Counter {
    engine: Engine,
    client: Arc<Client>,
    commands: Commands<()>,
    username: String,
}

#[async_trait]
impl Handler for Counter {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        let envelope = &context.envelope;
        if envelope.scope.bot != Client::bot(self.client.as_ref())
            || !envelope
                .raw
                .as_ref()
                .is_some_and(|raw| raw.format == RawFormat::BotApi)
        {
            return Ok(());
        }
        match &envelope.event {
            Event::Message { id, .. }
                if owns_private_scope(envelope)
                    && self
                        .commands
                        .resolve_event(&envelope.event, &self.username)
                        .is_some() =>
            {
                self.start(context, *id).await
            }
            Event::Callback {
                query_id: QueryId::BotApi(id),
                message,
                data,
                game: None,
            } if !id.is_empty()
                && id.len() <= 4096
                && !id.contains('\0')
                && envelope.validate_scope().is_ok() =>
            {
                if !owns_private_scope(envelope) {
                    self.acknowledge(context, STALE).await;
                    return Ok(());
                }
                self.callback(context, message.as_ref(), data).await
            }
            _ => Ok(()),
        }
        .map_err(handler_error)
    }
}

impl Counter {
    async fn start(&self, context: &Context, command_id: MessageId) -> Result<(), EngineError> {
        let (snapshot, count) = self.load(context).await?;
        let transition = if already_applied(context, &snapshot) {
            Transition::default()
        } else {
            // Refresh the keyboard even if the count is unchanged. A missing edit
            // target lets the engine recreate a deleted counter at the same count.
            let keyboard = Keyboard::from_actions(
                &Actions::new(),
                [[("Increment", CounterAction::Increment(command_id))]],
                |_| true,
            )
            .map_err(|error| EngineError::Transition(error.to_string()))?;
            Transition::managed(screen(count, keyboard))
        };
        self.commit(context, snapshot, transition).await
    }

    async fn callback(
        &self,
        context: &Context,
        source: Option<&RemoteMessage>,
        data: &[u8],
    ) -> Result<(), EngineError> {
        let (snapshot, count) = self.load(context).await?;
        // A committed delivery is resumed even if its old keyboard is no longer active.
        if already_applied(context, &snapshot) {
            return self.commit(context, snapshot, Transition::default()).await;
        }
        let Some(keyboard) = current_increment_keyboard(&snapshot, source, data) else {
            self.acknowledge(context, STALE).await;
            return Ok(());
        };
        let count = count
            .checked_add(1)
            .ok_or_else(|| EngineError::Transition("counter is at its maximum".into()))?;
        let transition =
            Transition::managed(screen(count, keyboard.clone())).with_data(COUNT_KEY, count)?;
        let (_, result) = tokio::join!(
            self.acknowledge(context, Answer::Silent),
            self.commit(context, snapshot, transition),
        );
        result
    }

    async fn load(&self, context: &Context) -> Result<(ScopeSnapshot, u64), EngineError> {
        let (snapshot, count) = self
            .engine
            .repository()
            .load_typed::<u64>(&context.envelope.scope, COUNT_KEY)
            .await?;
        Ok((snapshot, count.unwrap_or(0)))
    }

    async fn commit(
        &self,
        context: &Context,
        snapshot: ScopeSnapshot,
        transition: Transition,
    ) -> Result<(), EngineError> {
        self.engine
            .transition_from(snapshot, context.bind(transition), None, &context.cancel)
            .await?;
        Ok(())
    }

    async fn acknowledge(&self, context: &Context, answer: Answer<'_>) {
        if context
            .acknowledge_callback(self.client.as_ref(), answer)
            .await
            .is_err()
        {
            // A lost acknowledgement must not cause a committed turn to be retried.
            tracing::warn!(target: "uigram::showcase_template", "callback acknowledgement failed");
        }
    }
}

fn screen(count: u64, keyboard: Keyboard) -> Screen {
    let body = Message::text(BODY_KEY, format!("Count: {count}")).keyboard(keyboard);
    Screen::new("counter", [body])
}

fn current_increment_keyboard<'a>(
    snapshot: &'a ScopeSnapshot,
    source: Option<&RemoteMessage>,
    data: &[u8],
) -> Option<&'a Keyboard> {
    let source @ RemoteMessage::Chat(id) = source? else {
        return None;
    };
    if id.0 <= 0 {
        return None;
    }
    let body = snapshot
        .state()
        .observed
        .iter()
        .find(|observed| observed.message.key == BODY_KEY && observed.remote == *source)?;
    let keyboard = &body.message.keyboard;
    // Only the one button on the current observed body can increment the count.
    let Keyboard::Inline { rows, .. } = keyboard else {
        return None;
    };
    let [row] = rows.as_slice() else {
        return None;
    };
    let [button] = row.as_slice() else {
        return None;
    };
    matches!(&button.action, ButtonAction::Callback(active) if active.as_ref() == data)
        .then_some(keyboard)
}

fn owns_private_scope(envelope: &Envelope) -> bool {
    envelope.actor.is_some_and(|actor| {
        envelope.scope.owner == Some(actor)
            && matches!(
                envelope.scope.target,
                Target::Chat {
                    peer: Peer::User(user),
                    thread: None,
                    business_connection: None,
                    direct_topic: None,
                    native_topic: None,
                } if actor.0 == user
            )
    })
}

fn already_applied(context: &Context, snapshot: &ScopeSnapshot) -> bool {
    snapshot
        .state()
        .applied_events
        .contains(&context.envelope.id)
}

fn handler_error(error: EngineError) -> HandlerError {
    let schedule = match &error {
        EngineError::Transport(TransportError::Retryable(_)) => {
            Some(RetrySchedule::After(Duration::from_secs(1)))
        }
        EngineError::Store(store)
        | EngineError::Data(DataError::Store(store))
        | EngineError::Rate(rate::Error::Store(store))
            if matches!(
                store,
                StoreError::Conflict
                    | StoreError::Busy { .. }
                    | StoreError::Unavailable(_)
                    | StoreError::LeaseLost
            ) =>
        {
            Some(RetrySchedule::After(Duration::from_secs(1)))
        }
        _ => error.retry_schedule(),
    };
    let message = error.to_string();
    match schedule {
        Some(schedule) => HandlerError::Retry { message, schedule },
        None => HandlerError::Rejected(message),
    }
}

fn counter_engine(
    store: Arc<dyn Store>,
    transport: Arc<dyn Transport>,
    rate: Arc<RateController>,
) -> Result<Engine, EngineError> {
    // Let the durable inbox schedule another attempt rather than sleeping in
    // the renderer until the runtime's handler deadline or drain grace expires.
    Engine::new(store, transport)
        .with_rate_controller(rate)
        .configured(EngineConfig {
            max_attempts: 1,
            ..EngineConfig::default()
        })
}

async fn run(args: Args) -> AppResult<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::builder()
                .with_default_directive("uigram=info".parse()?)
                .from_env_lossy(),
        )
        .init();
    let mut config = Config::default();
    let token = match args.sim_addr {
        Some(addr) => {
            config.api_base = format!("http://{addr}");
            "424242:LOCAL".into()
        }
        None => std::env::var("TELEGRAM_BOT_TOKEN").map_err(|_| "set TELEGRAM_BOT_TOKEN")?,
    };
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
    tokio::pin!(shutdown);

    let store = RedbStore::open(args.db)
        .map_err(|error| format!("could not open the redb database specified by --db: {error}"))?;
    let store = Arc::new(store);
    let rate = Arc::new(RateController::persistent(store.clone()));
    let client = Client::with_rate_controller(token, config, rate.clone())?;
    let username = tokio::select! {
        biased;
        signal = &mut shutdown => return signal.map_err(Into::into),
        result = client.verified_bot_username() => result?,
    };
    let normalizer = Normalizer::for_client(&client, "main".into(), Ownership::Personal)?;
    let mut commands = Commands::default();
    commands.register("start", ())?;
    let render_client = Arc::new(client.clone());
    let engine = counter_engine(store.clone(), render_client.clone(), rate)?;
    let runtime = Runtime::new(
        Inbox::new(store, InboxConfig::default())?,
        Pipeline::new(Arc::new(Counter {
            engine,
            client: render_client,
            commands,
            username,
        })),
        RuntimeConfig::default(),
    )?;
    let poller = Poller::new(
        client,
        runtime.ingress(),
        normalizer,
        PollConfig {
            allowed_updates: Some(vec!["message".into(), "callback_query".into()]),
            ..PollConfig::default()
        },
    )?;
    tracing::info!(target: "uigram::showcase_template", "Bot identity verified; starting polling");
    supervise(runtime, poller, shutdown).await?;
    tracing::info!(target: "uigram::showcase_template", "Polling stopped; ready work drained");
    Ok(())
}

fn joined<T, E: Error + Send + Sync + 'static>(
    result: Result<Result<T, E>, JoinError>,
) -> AppResult<T> {
    Ok(result??)
}

fn runtime_drained(result: Result<Result<ShutdownReport, StoreError>, JoinError>) -> AppResult<()> {
    let report = joined(result)?;
    if !report.ready_work_drained {
        return Err(format!(
            "shutdown grace elapsed before draining ready work ({} worker tasks interrupted)",
            report.interrupted
        )
        .into());
    }
    Ok(())
}

fn shutdown_result(
    signal: std::io::Result<()>,
    polling: AppResult<()>,
    runtime: AppResult<()>,
) -> AppResult<()> {
    let mut failures = [
        ("shutdown signal", signal.map_err(Into::into)),
        ("polling", polling),
        ("runtime", runtime),
    ]
    .into_iter()
    .filter_map(|(phase, result)| result.err().map(|error| (phase, error)));
    let Some((phase, error)) = failures.next() else {
        return Ok(());
    };
    let mut message = format!("{phase} failed: {error}");
    for (phase, error) in failures {
        write!(message, "; {phase} failed: {error}").expect("writing to a String cannot fail");
    }
    Err(message.into())
}

async fn supervise(
    runtime: Runtime,
    poller: Poller,
    shutdown: impl Future<Output = std::io::Result<()>>,
) -> AppResult<()> {
    let stop_polling = CancellationToken::new();
    let stop_runtime = CancellationToken::new();
    let polling_stop = stop_polling.clone();
    let mut polling =
        AbortOnDropHandle::new(tokio::spawn(async move { poller.run(&polling_stop).await }));
    let mut workers = AbortOnDropHandle::new(tokio::spawn(runtime.run(stop_runtime.clone())));
    let (signal, polling_result, runtime_result) = tokio::select! {
        signal = shutdown => (signal, None, None),
        result = &mut polling => (Ok(()), Some(result), None),
        result = &mut workers => (Ok(()), None, Some(result)),
    };

    // Drain only after polling has stopped submitting durable ingress.
    stop_polling.cancel();
    let polling_result = match polling_result {
        Some(result) => joined(result),
        None => joined(polling.await),
    };
    stop_runtime.cancel();
    let runtime_result = match runtime_result {
        Some(result) => runtime_drained(result),
        None => runtime_drained(workers.await),
    };
    shutdown_result(signal, polling_result, runtime_result)
}

#[tokio::main]
async fn main() -> ExitCode {
    match Args::parse(std::env::args_os().skip(1)) {
        Ok(Some(args)) => match run(args).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("error: {error}");
                ExitCode::FAILURE
            }
        },
        Ok(None) => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}\n{USAGE}");
            ExitCode::from(2)
        }
    }
}
