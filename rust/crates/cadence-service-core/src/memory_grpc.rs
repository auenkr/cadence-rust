//! Experimental plaintext gRPC connections between roles supervised in one process.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex, OnceLock,
};
use std::task::{Context, Poll};

use anyhow::{ensure, Context as _};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf},
    sync::mpsc,
};
use tokio_stream::{wrappers::ReceiverStream, StreamExt};
use tonic::{
    codegen::http::{Extensions, Uri},
    transport::{server::Connected, Channel, Endpoint},
};

type Links = BTreeMap<(&'static str, &'static str), Arc<Link>>;
pub type Incoming = Pin<Box<dyn tokio_stream::Stream<Item = io::Result<MemoryStream>> + Send>>;
static PEERS: OnceLock<Peers> = OnceLock::new();

struct Peers {
    listeners: BTreeMap<SocketAddr, Listener>,
    links: Mutex<Links>,
}

struct Listener {
    role: &'static str,
    send: mpsc::Sender<MemoryStream>,
    receive: Mutex<Option<mpsc::Receiver<MemoryStream>>>,
}

#[derive(Default)]
pub struct Link {
    connections: AtomicU64,
    requests: AtomicU64,
}

/// Called once by the experimental same-process supervisor, before starting roles.
pub fn provision(history: SocketAddr, matching: SocketAddr) -> anyhow::Result<()> {
    ensure!(
        history != matching
            && [history, matching]
                .iter()
                .all(|addr| { addr.ip().is_loopback() && addr.port() != 0 }),
        "memory gRPC requires distinct, fixed loopback History and Matching addresses"
    );
    let listeners = [(history, "history"), (matching, "matching")]
        .into_iter()
        .map(|(addr, role)| {
            let (send, receive) = mpsc::channel(32);
            (
                addr,
                Listener {
                    role,
                    send,
                    receive: Mutex::new(Some(receive)),
                },
            )
        })
        .collect();
    PEERS
        .set(Peers {
            listeners,
            links: Mutex::default(),
        })
        .map_err(|_| anyhow::anyhow!("memory gRPC already provisioned"))
}

/// Keep the TCP listener and attach its matching memory incoming stream.
pub fn incoming(addr: SocketAddr, tls_enabled: bool) -> anyhow::Result<Option<Incoming>> {
    let Some(listener) = PEERS.get().and_then(|peers| peers.listeners.get(&addr)) else {
        return Ok(None);
    };
    ensure!(!tls_enabled, "memory gRPC requires plaintext at {addr}");
    let receive = listener
        .receive
        .lock()
        .unwrap()
        .take()
        .with_context(|| format!("memory gRPC listener already started at {addr}"))?;
    Ok(Some(Box::pin(ReceiverStream::new(receive).map(Ok))))
}

pub fn connector(endpoint: &Endpoint, source: &'static str) -> Option<Channel> {
    if endpoint.uri().scheme_str() != Some("http") {
        return None;
    }
    let addr: SocketAddr = endpoint.uri().authority()?.as_str().parse().ok()?;
    let peers = PEERS.get()?;
    let listener = peers.listeners.get(&addr)?;
    let link = peers
        .links
        .lock()
        .unwrap()
        .entry((source, listener.role))
        .or_default()
        .clone();
    Some(
        endpoint.connect_with_connector_lazy(tower::service_fn(move |_: Uri| {
            let sender = listener.send.clone();
            let link = link.clone();
            async move {
                let (client, server) = tokio::io::duplex(64 * 1024);
                sender
                    .send(MemoryStream {
                        io: server,
                        link: link.clone(),
                    })
                    .await
                    .map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::ConnectionRefused,
                            "memory gRPC listener stopped",
                        )
                    })?;
                link.connections.fetch_add(1, Ordering::Relaxed);
                Ok::<_, io::Error>(TokioIo::new(client))
            }
        })),
    )
}

pub fn record_request(extensions: &Extensions) {
    if let Some(link) = extensions.get::<Arc<Link>>() {
        link.requests.fetch_add(1, Ordering::Relaxed);
    }
}

/// Rows are source, destination, connections and HTTP/2 requests.
pub fn snapshot() -> String {
    let mut rows = String::new();
    if let Some(peers) = PEERS.get() {
        use std::fmt::Write as _;
        for ((source, destination), link) in peers.links.lock().unwrap().iter() {
            writeln!(
                rows,
                "{source}\t{destination}\t{}\t{}",
                link.connections.load(Ordering::Relaxed),
                link.requests.load(Ordering::Relaxed),
            )
            .expect("writing to String");
        }
    }
    rows
}

pub struct MemoryStream {
    io: DuplexStream,
    link: Arc<Link>,
}

impl Connected for MemoryStream {
    type ConnectInfo = Arc<Link>;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.link.clone()
    }
}

impl AsyncRead for MemoryStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for MemoryStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}
