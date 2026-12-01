//! Bounded loopback IPC for the independent TL fixture; this is not MTProto.
use super::{
    Config, Error,
    fixture::{Counts, Delivery, Fixture, Source},
};
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use uigram::{
    model::MediaReference,
    telegram::{references::Refresher, render_rpc::RenderRpc},
    transport::TransportError,
};

const MAX_FRAME: usize = 64 * 1024;

pub fn publish(path: &Path, value: &impl Serialize) -> Result<(), Error> {
    let temporary = path.with_extension("pending");
    let mut file = std::fs::File::create_new(&temporary)?;
    serde_json::to_writer(&mut file, value)?;
    file.sync_all()?;
    std::fs::rename(temporary, path)?;
    Ok(())
}
pub fn read<T: DeserializeOwned>(path: &Path, limit: u64) -> Result<T, Error> {
    if std::fs::metadata(path)?.len() > limit {
        return Err("native crash evidence exceeds bound".into());
    }
    Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub process_id: u32,
    pub counts: Counts,
    pub delivered: BTreeMap<i64, Delivery>,
    pub source_refreshes: usize,
    pub peak_active_refreshes: usize,
}
pub fn snapshot(config: &Config) -> Result<Snapshot, Error> {
    let value: Snapshot = read(
        &config
            .workspace_path
            .as_ref()
            .ok_or("missing workspace")?
            .join("fixture-state.json"),
        2 * 1024 * 1024,
    )?;
    if value.process_id == 0 {
        return Err("invalid native fixture identity".into());
    }
    Ok(value)
}

#[derive(Serialize, Deserialize)]
enum Request {
    Rpc { dc: Option<i32>, bytes: Bytes },
    Refresh(MediaReference),
}
#[derive(Serialize, Deserialize)]
enum Response {
    Rpc(Result<Bytes, TransportError>),
    Refresh(Result<MediaReference, TransportError>),
}
async fn receive<T: DeserializeOwned>(stream: &mut TcpStream) -> Result<T, Error> {
    let size = stream.read_u32().await? as usize;
    if size == 0 || size > MAX_FRAME {
        return Err("native fixture frame exceeds bound".into());
    }
    let mut bytes = vec![0; size];
    stream.read_exact(&mut bytes).await?;
    Ok(serde_json::from_slice(&bytes)?)
}
async fn transmit(stream: &mut TcpStream, response: &impl Serialize) -> Result<(), Error> {
    let bytes = serde_json::to_vec(response)?;
    if bytes.len() > MAX_FRAME {
        return Err("native fixture frame exceeds bound".into());
    }
    stream.write_u32(bytes.len().try_into()?).await?;
    stream.write_all(&bytes).await?;
    Ok(())
}

pub struct Client {
    address: SocketAddr,
    timeout: Duration,
}
impl Client {
    pub fn new(config: &Config) -> Result<Arc<Self>, Error> {
        let address: SocketAddr = config
            .crash_fixture_address
            .as_deref()
            .ok_or("missing native fixture address")?
            .parse()?;
        if !address.ip().is_loopback() || address.port() == 0 {
            return Err("native fixture must use loopback".into());
        }
        Ok(Arc::new(Self {
            address,
            timeout: Duration::from_secs(config.timeout_seconds),
        }))
    }
    async fn call(&self, request: Request) -> Result<Response, TransportError> {
        tokio::time::timeout(self.timeout, async {
            let mut stream = TcpStream::connect(self.address).await?;
            stream.set_nodelay(true)?;
            transmit(&mut stream, &request).await?;
            receive(&mut stream).await
        })
        .await
        .map_err(|_| TransportError::Uncertain("native fixture IO timed out".into()))?
        .map_err(|_| TransportError::Uncertain("native fixture IO failed".into()))
    }
}
#[async_trait]
impl RenderRpc for Client {
    fn replay_safe_sends(&self) -> bool {
        true
    }
    async fn invoke(&self, dc: Option<i32>, bytes: Bytes) -> Result<Bytes, TransportError> {
        match self.call(Request::Rpc { dc, bytes }).await? {
            Response::Rpc(result) => result,
            _ => Err(TransportError::Uncertain(
                "native fixture returned the wrong response kind".into(),
            )),
        }
    }
}
#[async_trait]
impl Refresher for Client {
    async fn refresh(&self, old: &MediaReference) -> Result<MediaReference, TransportError> {
        match self.call(Request::Refresh(old.clone())).await? {
            Response::Refresh(result) => result,
            _ => Err(TransportError::Uncertain(
                "native fixture returned the wrong response kind".into(),
            )),
        }
    }
}

pub async fn serve(config: &Config) -> Result<(), Error> {
    let root = config.workspace_path.as_ref().ok_or("missing workspace")?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let fixture = Fixture::new(config.clone());
    let source = Source {
        delay: Duration::from_micros(config.refresh_delay_us),
        ..Default::default()
    };
    let evidence = || {
        let (counts, delivered) = fixture.evidence();
        Snapshot {
            process_id: std::process::id(),
            counts,
            delivered,
            source_refreshes: source.calls.load(Ordering::Relaxed),
            peak_active_refreshes: source.peak.load(Ordering::Relaxed),
        }
    };
    publish(&root.join("fixture-state.json"), &evidence())?;
    publish(
        &root.join("fixture-ready.json"),
        &serde_json::json!({
            "process_id":std::process::id(), "address":listener.local_addr()?.to_string(),
        }),
    )?;
    let mut held = Vec::<TcpStream>::new();
    let mut tick = tokio::time::interval(Duration::from_millis(5));
    loop {
        tokio::select! {
            connection = listener.accept() => {
                let (mut stream, _) = connection?;
                stream.set_nodelay(true)?;
                let request: Request = tokio::time::timeout(Duration::from_secs(5), receive(&mut stream)).await??;
                let before = fixture.counts();
                let response = match request {
                    Request::Rpc { dc, bytes } => Response::Rpc(fixture.invoke(dc, bytes).await),
                    Request::Refresh(old) => Response::Refresh(source.refresh(&old).await),
                };
                // Publish independent acceptance before withholding the response.
                let current = evidence();
                publish(&root.join("fixture-state.json"), &current)?;
                if current.counts.lost_responses != before.lost_responses {
                    if current.counts.lost_responses != before.lost_responses + 1 || held.len() >= 64 {
                        return Err("invalid withheld native response count".into());
                    }
                    held.push(stream);
                } else {
                    tokio::time::timeout(Duration::from_secs(5), transmit(&mut stream, &response)).await??;
                }
            }
            _ = tick.tick() => {
                // A killed worker closes its connection. Never answer its accepted send.
                let mut unexpected = false;
                held.retain(|stream| match stream.try_read(&mut [0; 1]) {
                    Ok(0) => false,
                    Ok(_) => { unexpected = true; false },
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => true,
                    Err(_) => false,
                });
                if unexpected { return Err("extra bytes after native fixture request".into()); }
                if root.join("fixture-stop").exists() {
                    if !held.is_empty() { return Err("native fixture still has a live withheld request".into()); }
                    publish(&root.join("fixture-final.json"), &evidence())?;
                    return Ok(());
                }
            }
        }
    }
}
