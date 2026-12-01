use std::{
    convert::Infallible,
    env,
    ffi::OsString,
    future::Future,
    io::{self, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use http_body_util::{BodyExt, Either, Full, LengthLimitError, Limited};
use hyper::{
    Request, Response, StatusCode,
    body::{Body, Bytes, Incoming},
    header,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::Serialize;
use tokio::{net::TcpListener, task::JoinSet, time::timeout};

mod api;

const USAGE: &str = "Usage: uigram-bot-api-sim --listen IP:PORT [--ready-file PATH]

  --listen IP:PORT     Bind a numeric loopback address; port 0 chooses a free port.
  --ready-file PATH    Publish a complete line with the bound numeric address.
                       Fail if PATH already exists, including a symlink.
  --help               Show this help.";
const BOT_PATH: &str = "/bot424242:LOCAL/";
const MAX_CONNECTIONS: usize = 32;
const MAX_BODY: usize = 256 * 1024;
const HEADER_TIMEOUT: Duration = Duration::from_secs(5);
const BODY_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(45);

type ReplyBody = Either<Full<Bytes>, api::Page>;
type Reply = Response<ReplyBody>;
type Result<T, E = Error> = std::result::Result<T, E>;

struct Error(StatusCode, &'static str);

const BODY_TOO_LARGE: Error = Error(
    StatusCode::PAYLOAD_TOO_LARGE,
    "request body exceeds 256 KiB",
);

impl Error {
    fn bad(description: &'static str) -> Self {
        Self(StatusCode::BAD_REQUEST, description)
    }

    fn capacity(description: &'static str) -> Self {
        Self(StatusCode::TOO_MANY_REQUESTS, description)
    }

    fn response(self) -> Reply {
        #[derive(Serialize)]
        struct Failure {
            ok: bool,
            error_code: u16,
            description: &'static str,
        }
        response(
            self.0,
            &Failure {
                ok: false,
                error_code: self.0.as_u16(),
                description: self.1,
            },
        )
    }
}

fn response(status: StatusCode, body: &impl Serialize) -> Reply {
    let bytes = serde_json::to_vec(body).expect("simulator responses are JSON-serializable");
    json_reply(status, Either::Left(Full::new(Bytes::from(bytes))))
}

fn json_reply(status: StatusCode, body: ReplyBody) -> Reply {
    let mut reply = Response::new(body);
    *reply.status_mut() = status;
    reply.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    reply
}

fn success<T: Serialize>(result: T) -> Reply {
    #[derive(Serialize)]
    struct Success<T> {
        ok: bool,
        result: T,
    }
    response(StatusCode::OK, &Success { ok: true, result })
}

async fn json_body(request: Request<Incoming>) -> Result<Bytes> {
    let mut content_types = request.headers().get_all(header::CONTENT_TYPE).iter();
    if !content_types
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"))
        || content_types.next().is_some()
    {
        return Err(Error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "expected one Content-Type: application/json header",
        ));
    }
    let body = request.into_body();
    if body.size_hint().lower() > MAX_BODY as u64 {
        return Err(BODY_TOO_LARGE);
    }
    let result = timeout(BODY_TIMEOUT, Limited::new(body, MAX_BODY).collect())
        .await
        .map_err(|_| Error(StatusCode::REQUEST_TIMEOUT, "request body timed out"))?;
    match result {
        Ok(body) => Ok(body.to_bytes()),
        Err(error) if error.is::<LengthLimitError>() => Err(BODY_TOO_LARGE),
        Err(_) => Err(Error::bad("invalid request body")),
    }
}

async fn route(api: &api::Api, request: Request<Incoming>) -> Result<Reply> {
    let path = request.uri().path();
    let (allowed, action) = match path {
        "/__sim/state" => ("GET", None),
        "/__sim/updates" => ("POST", None),
        _ => {
            let method = path
                .strip_prefix(BOT_PATH)
                .and_then(api::BotMethod::parse)
                .ok_or(Error(StatusCode::NOT_FOUND, "unknown Bot API route"))?;
            ("POST", Some(method))
        }
    };
    if request.method().as_str() != allowed {
        let mut reply = Error(
            StatusCode::METHOD_NOT_ALLOWED,
            "HTTP method is not supported",
        )
        .response();
        reply
            .headers_mut()
            .insert(header::ALLOW, header::HeaderValue::from_static(allowed));
        return Ok(reply);
    }
    if request.uri().query().is_some() {
        return Err(Error::bad(if allowed == "POST" {
            "query parameters are not supported; use a JSON body"
        } else {
            "query parameters are not supported"
        }));
    }
    if allowed == "GET" {
        return Ok(api.inspect());
    }
    let body = json_body(request).await?;
    if let Some(method) = action {
        api.call(method, &body).await
    } else {
        api.enqueue(body)
    }
}

async fn serve(
    listener: TcpListener,
    shutdown: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    // The CLI checks this before binding; keep the serving boundary local too.
    if !listener.local_addr()?.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "listener must use loopback",
        ));
    }
    let api = Arc::new(api::Api::default());
    let mut tasks = JoinSet::new();
    tokio::pin!(shutdown);
    let result = loop {
        tokio::select! {
            biased;
            shutdown = &mut shutdown => break shutdown,
            Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(error) = result {
                    break Err(io::Error::other(error));
                }
            }
            accept = listener.accept(), if tasks.len() < MAX_CONNECTIONS => {
                let (stream, _) = match accept {
                    Ok(accepted) => accepted,
                    Err(error) => break Err(error),
                };
                let api = Arc::clone(&api);
                tasks.spawn(async move {
                    let api = api.as_ref();
                    let service = service_fn(move |request| async move {
                        let reply = route(api, request).await.unwrap_or_else(Error::response);
                        Ok::<_, Infallible>(reply)
                    });
                    let mut builder = http1::Builder::new();
                    builder
                        .timer(TokioTimer::new())
                        .header_read_timeout(HEADER_TIMEOUT)
                        .max_headers(32)
                        .max_buf_size(16 * 1024)
                        .keep_alive(false);
                    let connection = builder.serve_connection(TokioIo::new(stream), service);
                    // Connection errors (including disconnects and header timeouts) are
                    // local to the client. Never log errors that might include its path.
                    let _ = timeout(CONNECTION_TIMEOUT, connection).await;
                });
            }
        }
    };
    drop(listener);
    // Dropping a connection interrupts header/body reads, long polls, and writes.
    tasks.shutdown().await;
    result
}

struct Args {
    listen: SocketAddr,
    ready_file: Option<PathBuf>,
}

impl Args {
    fn parse(args: impl Iterator<Item = OsString>) -> Result<Option<Self>, &'static str> {
        let mut args = args.peekable();
        if args.peek().is_some_and(|value| value == "--help") {
            args.next();
            return if args.next().is_none() {
                Ok(None)
            } else {
                Err("--help takes no arguments")
            };
        }
        let mut listen = None;
        let mut ready_file = None;
        while let Some(flag) = args.next() {
            match flag.to_str() {
                Some("--listen") => {
                    if listen.is_some() {
                        return Err("--listen may only be specified once");
                    }
                    let address: SocketAddr = args
                        .next()
                        .and_then(|value| value.to_str()?.parse().ok())
                        .filter(|address: &SocketAddr| address.ip().is_loopback())
                        .ok_or("--listen requires a numeric loopback IP:PORT")?;
                    listen = Some(address);
                }
                Some("--ready-file") => {
                    if ready_file.is_some() {
                        return Err("--ready-file may only be specified once");
                    }
                    let path = args.next().ok_or("--ready-file requires a path")?;
                    if path.is_empty() || path.to_str().is_some_and(|path| path.starts_with("--")) {
                        return Err("--ready-file requires a path");
                    }
                    ready_file = Some(path.into());
                }
                _ => return Err("unknown argument (expected --listen or --ready-file)"),
            }
        }
        let listen = listen.ok_or("--listen is required")?;
        Ok(Some(Self { listen, ready_file }))
    }
}

fn publish_ready_file(path: &Path, address: SocketAddr) -> io::Result<()> {
    let parent = path.parent().unwrap_or(path);
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    // Keep even a randomly generated staging name distinct from the final name.
    let prefix = if path
        .file_name()
        .is_some_and(|name| name.as_encoded_bytes().starts_with(b"."))
    {
        "uigram-ready-"
    } else {
        ".uigram-ready-"
    };
    let mut staged = tempfile::Builder::new()
        .prefix(prefix)
        .tempfile_in(parent)?;
    writeln!(staged, "{address}")?;
    staged
        .persist_noclobber(path)
        .map_err(|error| error.error)?;
    Ok(())
}

async fn run(args: Args) -> io::Result<()> {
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
            Ok(())
        }
    };
    #[cfg(not(unix))]
    let shutdown = tokio::signal::ctrl_c();
    let listener = TcpListener::bind(args.listen).await.map_err(|error| {
        io::Error::new(error.kind(), format!("binding {}: {error}", args.listen))
    })?;
    let address = listener.local_addr()?;
    if let Some(path) = args.ready_file {
        publish_ready_file(&path, address).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("publishing readiness to {}: {error}", path.display()),
            )
        })?;
    } else {
        writeln!(io::stdout().lock(), "Listening on http://{address}")?;
    }
    serve(listener, shutdown).await
}

#[tokio::main]
async fn main() -> ExitCode {
    match Args::parse(env::args_os().skip(1)) {
        Ok(Some(args)) => match run(args).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("simulator failed: {error}");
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
