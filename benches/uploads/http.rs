//! A deliberately narrow, bounded HTTP/1.1 fixture for sendDocument workloads.
//! It streams the known single-file multipart shape and verifies every payload byte.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use uigram::bot_api::{Client, Config};

type Error = Box<dyn std::error::Error + Send + Sync>;
pub(crate) const HEADER_LIMIT: usize = 16 * 1024;
const BUFFER: usize = 32 * 1024;
pub const FILE_ID: &str = "fixture-reusable-document";

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Success,
    RejectReuse,
    LoseResponse,
    HoldResponse,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct Counts {
    pub connections: u64,
    pub requests: u64,
    pub multipart_requests: u64,
    pub json_requests: u64,
    pub request_body_bytes: u64,
    pub verified_file_bytes: u64,
    pub rejected: u64,
    pub accepted: u64,
    pub lost_responses: u64,
    pub withheld_responses: u64,
    /// Peak responses simultaneously held by the configured delay, excluding setup.
    pub peak_delayed_responses: u64,
}

impl Counts {
    pub fn since(self, before: Self) -> Self {
        Self {
            connections: self.connections - before.connections,
            requests: self.requests - before.requests,
            multipart_requests: self.multipart_requests - before.multipart_requests,
            json_requests: self.json_requests - before.json_requests,
            request_body_bytes: self.request_body_bytes - before.request_body_bytes,
            verified_file_bytes: self.verified_file_bytes - before.verified_file_bytes,
            rejected: self.rejected - before.rejected,
            accepted: self.accepted - before.accepted,
            lost_responses: self.lost_responses - before.lost_responses,
            withheld_responses: self.withheld_responses - before.withheld_responses,
            // A peak is not additive. Setup has no injected delay and contributes zero.
            peak_delayed_responses: self.peak_delayed_responses,
        }
    }
}

struct State {
    counts: Counts,
    mode: Mode,
    next_id: i32,
    file_id: String,
    delivered: BTreeMap<i64, i32>,
    failure: Option<String>,
    response_delay: Duration,
    delayed_responses: u64,
}

struct DelayedResponse(Arc<Mutex<State>>);
impl DelayedResponse {
    fn new(state: Arc<Mutex<State>>) -> Self {
        {
            let mut current = state.lock().expect("fixture lock");
            current.delayed_responses += 1;
            current.counts.peak_delayed_responses = current
                .counts
                .peak_delayed_responses
                .max(current.delayed_responses);
        }
        Self(state)
    }
}
impl Drop for DelayedResponse {
    fn drop(&mut self) {
        self.0.lock().expect("fixture lock").delayed_responses -= 1;
    }
}

pub struct Server {
    pub client: Client,
    pub address: std::net::SocketAddr,
    state: Arc<Mutex<State>>,
    stop: CancellationToken,
    tasks: JoinSet<Result<(), Error>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.cancel();
        // JoinSet aborts the listener; its own JoinSet aborts every accepted connection.
    }
}

impl Server {
    pub async fn start(size: u64, sha256: [u8; 32]) -> Result<Self, Error> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let client = Client::new(
            "123:OFFLINE_FIXTURE".into(),
            Config {
                api_base: format!("http://{}", listener.local_addr()?),
                request_timeout: Duration::from_secs(30),
                concurrency: 64,
                max_upload_bytes: size,
                ..Default::default()
            },
        )?;
        let state = Arc::new(Mutex::new(State {
            counts: Counts::default(),
            mode: Mode::Success,
            next_id: 1,
            // A reopen fixture recognizes the one receipt produced by preparation.
            file_id: format!("{FILE_ID}-1"),
            delivered: BTreeMap::new(),
            failure: None,
            response_delay: Duration::ZERO,
            delayed_responses: 0,
        }));
        let stop = CancellationToken::new();
        let mut tasks = JoinSet::new();
        let stopping = stop.clone();
        let observed = state.clone();
        tasks.spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    _ = stopping.cancelled() => {
                        connections.shutdown().await;
                        return Ok(());
                    },
                    accepted = listener.accept(), if connections.len() < 64 => {
                        let (socket, _) = accepted?;
                        socket.set_nodelay(true)?;
                        observed.lock().expect("fixture lock").counts.connections += 1;
                        let state = observed.clone();
                        connections.spawn(async move { serve(socket, state, size, sha256).await });
                    },
                    joined = connections.join_next(), if !connections.is_empty() => {
                        let result = joined.expect("connection exists")?;
                        if let Err(error) = result {
                            observed.lock().expect("fixture lock").failure = Some(error.to_string());
                        }
                    },
                }
            }
        });
        Ok(Self {
            client,
            address,
            state,
            stop,
            tasks,
        })
    }

    pub fn mode(&self, mode: Mode) {
        self.state.lock().expect("fixture lock").mode = mode;
    }

    pub fn response_delay(&self, delay: Duration) {
        self.state.lock().expect("fixture lock").response_delay = delay;
    }

    pub fn counts(&self) -> Result<Counts, Error> {
        let state = self.state.lock().expect("fixture lock");
        if let Some(error) = &state.failure {
            return Err(format!("HTTP fixture failed: {error}").into());
        }
        Ok(state.counts)
    }

    pub fn delivered(&self, chat: i64) -> Option<i32> {
        self.state
            .lock()
            .expect("fixture lock")
            .delivered
            .get(&chat)
            .copied()
    }

    pub fn snapshot(&self) -> Result<(Counts, BTreeMap<i64, i32>), Error> {
        let state = self.state.lock().expect("fixture lock");
        if let Some(error) = &state.failure {
            return Err(format!("HTTP fixture failed: {error}").into());
        }
        Ok((state.counts, state.delivered.clone()))
    }

    pub async fn shutdown(&mut self) -> Result<(), Error> {
        self.stop.cancel();
        self.tasks
            .join_next()
            .await
            .ok_or("fixture task missing")???;
        self.counts()?;
        Ok(())
    }
}

async fn line(reader: &mut (impl AsyncBufRead + Unpin), limit: usize) -> Result<Vec<u8>, Error> {
    let mut result = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return if result.is_empty() {
                Ok(result)
            } else {
                Err("truncated fixture line".into())
            };
        }
        let length = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |i| i + 1);
        if result.len() + length > limit {
            return Err("fixture line exceeds bound".into());
        }
        result.extend_from_slice(&available[..length]);
        reader.consume(length);
        if result.ends_with(b"\n") {
            return Ok(result);
        }
    }
}

pub(crate) async fn headers(reader: &mut (impl AsyncBufRead + Unpin)) -> Result<Vec<u8>, Error> {
    let mut result = Vec::new();
    loop {
        let next = line(reader, HEADER_LIMIT - result.len()).await?;
        if next.is_empty() {
            return if result.is_empty() {
                Ok(result)
            } else {
                Err("truncated fixture headers".into())
            };
        }
        result.extend_from_slice(&next);
        if next == b"\r\n" {
            return Ok(result);
        }
    }
}

pub(crate) async fn multipart(
    reader: &mut (impl AsyncBufRead + Unpin),
    boundary: &str,
    size: u64,
    sha256: [u8; 32],
) -> Result<i64, Error> {
    let separator = format!("--{boundary}\r\n").into_bytes();
    if line(reader, HEADER_LIMIT).await? != separator {
        return Err("wrong multipart boundary".into());
    }
    let mut chat = None;
    for _ in 0..32 {
        let head = String::from_utf8(headers(reader).await?)?;
        if head.contains("filename=") {
            if !head.contains("name=\"document\"") {
                return Err("unexpected upload field".into());
            }
            let mut hash = Sha256::new();
            let mut left = size;
            while left > 0 {
                let available = reader.fill_buf().await?;
                if available.is_empty() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "early eof",
                    )
                    .into());
                }
                let length = left.min(available.len() as u64) as usize;
                hash.update(&available[..length]);
                reader.consume(length);
                left -= length as u64;
            }
            if <[u8; 32]>::from(hash.finalize()) != sha256 {
                return Err("uploaded payload hash differs".into());
            }
            if line(reader, HEADER_LIMIT).await? != b"\r\n"
                || line(reader, HEADER_LIMIT).await? != format!("--{boundary}--\r\n").as_bytes()
            {
                return Err("unexpected multipart suffix or file length".into());
            }
            return chat.ok_or_else(|| "missing chat_id before file".into());
        }
        let value = line(reader, HEADER_LIMIT).await?;
        if head.contains("name=\"chat_id\"") {
            if chat.is_some() {
                return Err("duplicate chat_id".into());
            }
            chat = Some(std::str::from_utf8(&value)?.trim().parse()?);
        }
        if line(reader, HEADER_LIMIT).await? != separator {
            return Err("unexpected field suffix".into());
        }
    }
    Err("multipart field count exceeds bound".into())
}

async fn serve(
    socket: TcpStream,
    state: Arc<Mutex<State>>,
    size: u64,
    sha256: [u8; 32],
) -> Result<(), Error> {
    let mut reader = BufReader::with_capacity(BUFFER, socket);
    loop {
        let head = headers(&mut reader).await?;
        if head.is_empty() {
            return Ok(());
        }
        let head = String::from_utf8(head)?;
        if !head.starts_with("POST /bot123:OFFLINE_FIXTURE/sendDocument HTTP/1.1\r\n") {
            return Err("unexpected fixture request method/path".into());
        }
        let mut length = None;
        let mut content_type = None;
        for line in head.lines().skip(1) {
            if let Some((name, value)) = line.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    if length.is_some() {
                        return Err("duplicate content-length".into());
                    }
                    length = Some(value.trim().parse::<u64>()?);
                } else if name.eq_ignore_ascii_case("content-type") {
                    content_type = Some(value.trim());
                } else if name.eq_ignore_ascii_case("transfer-encoding") {
                    return Err("fixture requires known-length bodies".into());
                }
            }
        }
        let length = length.ok_or("missing content-length")?;
        if length > size + HEADER_LIMIT as u64 {
            return Err("fixture body exceeds bound".into());
        }
        let mut body = (&mut reader).take(length);
        let content_type = content_type.ok_or("missing content-type")?;
        let upload = content_type.starts_with("multipart/form-data; boundary=");
        let chat = if upload {
            let boundary = content_type
                .strip_prefix("multipart/form-data; boundary=")
                .expect("prefix");
            if boundary.is_empty() || boundary.len() > 128 {
                return Err("invalid boundary".into());
            }
            multipart(&mut body, boundary, size, sha256).await?
        } else {
            if content_type != "application/json" || length > HEADER_LIMIT as u64 {
                return Err("unexpected JSON body".into());
            }
            let mut bytes = Vec::with_capacity(length as usize);
            body.read_to_end(&mut bytes).await?;
            let value: serde_json::Value = serde_json::from_slice(&bytes)?;
            if value["document"] != state.lock().expect("fixture lock").file_id {
                return Err("unexpected cached file ID".into());
            }
            value["chat_id"].as_i64().ok_or("missing JSON chat_id")?
        };
        if body.limit() != 0 {
            return Err("unconsumed or truncated request body".into());
        }
        let (response, lose, hold) = {
            let mut state = state.lock().expect("fixture lock");
            state.counts.requests += 1;
            state.counts.request_body_bytes += length;
            if upload {
                state.counts.multipart_requests += 1;
                state.counts.verified_file_bytes += size;
                // Renewal must publish the replacement ID before the next reuse.
                state.file_id = format!("{FILE_ID}-{}", state.counts.multipart_requests);
            } else {
                state.counts.json_requests += 1;
            }
            if state.mode == Mode::RejectReuse && !upload {
                state.counts.rejected += 1;
                (
                    json!({"ok": false, "error_code": 400, "description": "Bad Request: wrong file identifier/HTTP URL specified"}),
                    false,
                    false,
                )
            } else {
                if state.delivered.contains_key(&chat) {
                    return Err("duplicate delivery in a benchmark scope".into());
                }
                let id = state.next_id;
                state.next_id += 1;
                state.delivered.insert(chat, id);
                state.counts.accepted += 1;
                let lose = state.mode == Mode::LoseResponse;
                if lose {
                    state.counts.lost_responses += 1;
                }
                // Seed uploads use chat 1 and return normally; workload chats start at 1000.
                let hold = state.mode == Mode::HoldResponse && chat >= 1000;
                if hold {
                    state.counts.withheld_responses += 1;
                }
                (
                    json!({"ok": true, "result": {"chat": {"id": chat}, "message_id": id,
                    "document": {"file_id": state.file_id, "file_unique_id": "unique-not-reusable"}}}),
                    lose,
                    hold,
                )
            }
        };
        if hold {
            // Keep delivery evidence outside the worker, with no response bytes sent.
            // EOF after its death frees the bounded connection slot for the next worker.
            if reader.read_u8().await.is_ok() {
                return Err("unexpected request while response is withheld".into());
            }
            return Ok(());
        }
        let delay = state.lock().expect("fixture lock").response_delay;
        if !delay.is_zero() {
            let _waiting = DelayedResponse::new(state.clone());
            tokio::time::sleep(delay).await;
        }
        if lose {
            return Ok(());
        }
        let status = if response["ok"] == false {
            "400 Bad Request"
        } else {
            "200 OK"
        };
        let body = response.to_string();
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{}",
            body.len(),
            body
        );
        reader.get_mut().write_all(response.as_bytes()).await?;
    }
}
