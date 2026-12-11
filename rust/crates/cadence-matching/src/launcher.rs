use crate::{config, handlers, service};
use cadence_service_core::cli::{Cli, Command};

fn rpc_http_listen_addr(rpc: &config::RpcConfig) -> anyhow::Result<Option<std::net::SocketAddr>> {
    let Some(http) = rpc.http.as_ref() else {
        return Ok(None);
    };
    if rpc.bind_on_local_host && !rpc.bind_on_ip.is_empty() {
        anyhow::bail!("bindOnLocalHost and bindOnIP are mutually exclusive");
    }
    if http.port == 0 {
        anyhow::bail!("HTTP port is not set");
    }
    let ip = if rpc.bind_on_local_host {
        std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
    } else if !rpc.bind_on_ip.is_empty() {
        rpc.bind_on_ip.parse().map_err(|_| {
            anyhow::anyhow!(
                "unable to parse bindOnIP value or it is not an IPv4 or IPv6 address: {}",
                rpc.bind_on_ip
            )
        })?
    } else {
        // Match Go common/rpc/localip.go's address score and first-highest tie rule.
        let interfaces = if_addrs::get_if_addrs()?;
        let mut best: Option<(i32, std::net::IpAddr)> = None;
        for iface in interfaces {
            let ip = iface.ip();
            let mut score = if ip.is_ipv4() { 300 } else { 0 };
            if !iface.is_loopback() && !ip.is_loopback() {
                // getifaddrs omits interface flags; active addresses are treated as UP.
                score += 200;
            }
            if best.as_ref().is_none_or(|(previous, _)| score > *previous) {
                best = Some((score, ip));
            }
        }
        best.map(|(_, ip)| ip)
            .ok_or_else(|| anyhow::anyhow!("no addresses to listen on"))?
    };
    Ok(Some(std::net::SocketAddr::new(ip, http.port)))
}

fn dynamic_bool_property(
    overlay: std::sync::Arc<std::sync::Mutex<crate::admin::DynamicConfigOverlay>>,
    name: &str,
    default: bool,
) -> bool {
    let Ok(overlay) = overlay.lock() else {
        return default;
    };
    let values = overlay.property_values(name);
    if let Some(result) = values.evaluate(
        cadence_persistence::dynamic_config::RuntimePropertyType::Boolean,
        serde_json::Value::Bool(default),
        &std::collections::BTreeMap::new(),
    ) {
        return result
            .ok()
            .and_then(|value| value.as_bool())
            .unwrap_or(default);
    }
    values
        .snapshot_values()
        .iter()
        .filter(|value| value.filters.is_empty())
        .filter_map(|value| value.value.as_ref())
        .filter(|blob| blob.encoding_type == Some(cadence_api::enums::EncodingType::JSON))
        .filter_map(|blob| serde_json::from_slice::<bool>(&blob.data).ok())
        .next_back()
        .unwrap_or(default)
}

fn history_named_port(grpc_outbound: bool) -> crate::matching_history_peer_resolver::NamedPort {
    if grpc_outbound {
        crate::matching_history_peer_resolver::NamedPort::Grpc
    } else {
        crate::matching_history_peer_resolver::NamedPort::Tchannel
    }
}

/// Owns the process-wide OpenFeature registration for this Matching process.
/// Go installs it from an fx lifecycle hook and deregisters it on shutdown.
struct OpenFeatureLifecycle;

impl Drop for OpenFeatureLifecycle {
    fn drop(&mut self) {
        cadence_service_core::openfeature::client::deregister_provider();
    }
}

/// Listener defaults stay IPv4; an explicit bindOnIP may select either family.
fn rpc_bind_ip(rpc: Option<&config::RpcConfig>) -> anyhow::Result<std::net::IpAddr> {
    match rpc {
        Some(r) if r.bind_on_local_host && !r.bind_on_ip.is_empty() => {
            anyhow::bail!("bindOnLocalHost and bindOnIP are mutually exclusive")
        }
        Some(r) if r.bind_on_local_host => Ok(std::net::Ipv4Addr::LOCALHOST.into()),
        Some(r) if !r.bind_on_ip.is_empty() => matching_listen_ip(Some(r)),
        _ => Ok(std::net::Ipv4Addr::UNSPECIFIED.into()),
    }
}

fn matching_listen_ip(rpc: Option<&config::RpcConfig>) -> anyhow::Result<std::net::IpAddr> {
    if let Some(rpc) = rpc {
        if rpc.bind_on_local_host && !rpc.bind_on_ip.is_empty() {
            anyhow::bail!("bindOnLocalHost and bindOnIP are mutually exclusive");
        }
        if rpc.bind_on_local_host {
            return Ok(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
        }
        if !rpc.bind_on_ip.is_empty() {
            return rpc.bind_on_ip.parse().map_err(|_| {
                anyhow::anyhow!(
                    "unable to parse bindOnIP value or it is not an IPv4 or IPv6 address: {}",
                    rpc.bind_on_ip
                )
            });
        }
    }
    let interfaces = if_addrs::get_if_addrs()?;
    let mut best: Option<(i32, std::net::IpAddr)> = None;
    for iface in interfaces {
        let ip = iface.ip();
        let mut score = if ip.is_ipv4() { 300 } else { 0 };
        if !iface.is_loopback() && !ip.is_loopback() {
            score += 200;
        }
        if best.as_ref().is_none_or(|(previous, _)| score > *previous) {
            best = Some((score, ip));
        }
    }
    best.map(|(_, ip)| ip)
        .ok_or_else(|| anyhow::anyhow!("no addresses to listen on"))
}

/// Opt-in (CADENCE_MATCHING_SHUTDOWN_TRACE set) timestamped shutdown stage
/// marker. Fixed stage names only; no identifiers or payloads.
pub(crate) fn shutdown_trace(stage: &str) {
    if std::env::var_os("CADENCE_MATCHING_SHUTDOWN_TRACE").is_some() {
        let unix_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        eprintln!("Matching shutdown trace unix_ns={unix_ns}: {stage}");
    }
}

async fn shutdown_signal() -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result.map_err(anyhow::Error::from),
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await.map_err(anyhow::Error::from)
    }
}

async fn persist_frontend_snapshot(
    domains: cadence_persistence::InMemoryDomainStore,
    executions: cadence_persistence::InMemoryExecutionStore,
    domains_path: std::path::PathBuf,
    executions_path: std::path::PathBuf,
) {
    if let Err(error) = tokio::task::spawn_blocking(move || {
        if let Err(error) = domains.save_to_file(domains_path) {
            eprintln!("warning: snapshot domains failed: {error}");
        }
        if let Err(error) = executions.save_to_file(executions_path) {
            eprintln!("warning: snapshot executions failed: {error}");
        }
    })
    .await
    {
        eprintln!("warning: snapshot task failed: {error}");
    }
}

async fn stop_background_workers(
    state: &handlers::AppState,
    snapshot_task: Option<tokio::task::JoinHandle<()>>,
    timer_task: tokio::task::JoinHandle<()>,
) {
    state.stop_background_workers();
    for task in [snapshot_task, Some(timer_task)].into_iter().flatten() {
        if let Err(error) = task.await {
            eprintln!("stopping Frontend background worker failed: {error}");
        }
    }
}

async fn matching_http_tls(
    http: &config::HttpConfig,
) -> anyhow::Result<Option<axum_server::tls_rustls::RustlsConfig>> {
    crate::grpc_tls::install_tls_crypto_provider();
    let mode = http.tls_mode.as_deref().unwrap_or("disabled");
    if !matches!(mode, "disabled" | "permissive" | "enforced") {
        anyhow::bail!("unknown TLSMode {mode:?}; expected disabled, permissive, or enforced");
    }
    let tls = http.tls.as_ref();
    let Some(tls) = tls.filter(|tls| tls.enabled) else {
        return Ok(None);
    };
    // Go ToTLSConfig reads CA files even when TLSMode disables the transport.
    // sslmode is a database option; host verification and serverName only
    // affect outbound connections, so none changes this inbound listener.
    let mut roots = rustls::RootCertStore::empty();
    let mut files = tls.ca_files.clone();
    if !tls.ca_file.is_empty() {
        files.push(tls.ca_file.clone());
    }
    if files.is_empty() && tls.require_client_auth {
        for cert in rustls_native_certs::load_native_certs().certs {
            let _ = roots.add(cert);
        }
    }
    for file in files {
        let pem = std::fs::read(&file)
            .map_err(|error| anyhow::anyhow!("reading HTTP TLS CA file {file}: {error}"))?;
        for cert in rustls_pemfile::certs(&mut pem.as_slice()).filter_map(Result::ok) {
            let _ = roots.add(cert);
        }
    }
    let builder = rustls::ServerConfig::builder();
    let builder = if tls.require_client_auth {
        let verifier: std::sync::Arc<dyn rustls::server::danger::ClientCertVerifier> = if roots
            .is_empty()
        {
            // Go permits an empty CA pool at startup but rejects every client.
            std::sync::Arc::new(EmptyClientCaPool)
        } else {
            rustls::server::WebPkiClientVerifier::builder(std::sync::Arc::new(roots))
                .build()
                .map_err(|error| anyhow::anyhow!("creating HTTP TLS client CA verifier: {error}"))?
        };
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };
    let mut server = if !tls.cert_file.is_empty() && !tls.key_file.is_empty() {
        let cert = std::fs::read(&tls.cert_file);
        let key = std::fs::read(&tls.key_file);
        let identity = (|| -> anyhow::Result<_> {
            let cert = cert?;
            let key = key?;
            let certs =
                rustls_pemfile::certs(&mut cert.as_slice()).collect::<Result<Vec<_>, _>>()?;
            let key = rustls_pemfile::private_key(&mut key.as_slice())?
                .ok_or_else(|| anyhow::anyhow!("no private key"))?;
            Ok(builder.with_single_cert(certs, key)?)
        })();
        identity.map_err(|error| {
            anyhow::anyhow!("loading Matching HTTP TLS certificate/key: {error}")
        })?
    } else {
        builder.with_cert_resolver(std::sync::Arc::new(NoServerCertificate))
    };
    if mode == "disabled" {
        return Ok(None);
    }
    server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let config = axum_server::tls_rustls::RustlsConfig::from_config(std::sync::Arc::new(server));
    Ok(Some(config))
}

// AppendCertsFromPEM may leave Go's explicit CA pool empty. Keep startup
// successful while requiring and rejecting client certificates in that case.
#[derive(Debug)]
struct EmptyClientCaPool;
impl rustls::server::danger::ClientCertVerifier for EmptyClientCaPool {
    fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] {
        &[]
    }
    fn verify_client_cert(
        &self,
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::server::danger::ClientCertVerified, rustls::Error> {
        Err(rustls::Error::InvalidCertificate(
            rustls::CertificateError::UnknownIssuer,
        ))
    }
    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _signature: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::InvalidCertificate(
            rustls::CertificateError::UnknownIssuer,
        ))
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        signature: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.verify_tls12_signature(message, cert, signature)
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[derive(Debug)]
struct NoServerCertificate;
impl rustls::server::ResolvesServerCert for NoServerCertificate {
    fn resolve(
        &self,
        _client_hello: rustls::server::ClientHello<'_>,
    ) -> Option<std::sync::Arc<rustls::sign::CertifiedKey>> {
        None
    }
}

async fn accept_matching_tls<S>(
    acceptor: tokio_rustls::TlsAcceptor,
    stream: S,
    timeout: std::time::Duration,
) -> std::io::Result<tokio_rustls::server::TlsStream<S>>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    match tokio::time::timeout(timeout, acceptor.accept(stream)).await {
        Ok(Ok(tls)) => Ok(tls),
        Ok(Err(error)) => Err(std::io::Error::other(error)),
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "TLS handshake timed out",
        )),
    }
}

async fn serve_matching_http_permissive(
    addr: std::net::SocketAddr,
    app: axum::Router,
    config: axum_server::tls_rustls::RustlsConfig,
) -> anyhow::Result<()> {
    use axum::serve::Listener;
    use std::io;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::time::Duration;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
    use tokio::sync::mpsc;
    use tokio::task::JoinSet;

    trait Io: AsyncRead + AsyncWrite {}
    impl<T: AsyncRead + AsyncWrite> Io for T {}
    type BoxIo = Box<dyn Io + Unpin + Send>;

    struct PrefixedStream {
        prefix: std::io::Cursor<Vec<u8>>,
        stream: tokio::net::TcpStream,
    }
    impl AsyncRead for PrefixedStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if self.prefix.position() < self.prefix.get_ref().len() as u64 {
                let remaining = &self.prefix.get_ref()[self.prefix.position() as usize..];
                let n = remaining.len().min(buf.remaining());
                buf.put_slice(&remaining[..n]);
                let position = self.prefix.position();
                self.prefix.set_position(position + n as u64);
                return Poll::Ready(Ok(()));
            }
            Pin::new(&mut self.stream).poll_read(cx, buf)
        }
    }
    impl AsyncWrite for PrefixedStream {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.stream).poll_write(cx, buf)
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.stream).poll_flush(cx)
        }
        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.stream).poll_shutdown(cx)
        }
    }
    enum Stream {
        Plain(PrefixedStream),
        Tls(Box<tokio_rustls::server::TlsStream<PrefixedStream>>),
    }
    impl AsyncRead for Stream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            match &mut *self {
                Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
                Self::Tls(s) => Pin::new(s).poll_read(cx, buf),
            }
        }
    }
    impl AsyncWrite for Stream {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            match &mut *self {
                Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
                Self::Tls(s) => Pin::new(s).poll_write(cx, buf),
            }
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            match &mut *self {
                Self::Plain(s) => Pin::new(s).poll_flush(cx),
                Self::Tls(s) => Pin::new(s).poll_flush(cx),
            }
        }
        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            match &mut *self {
                Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
                Self::Tls(s) => Pin::new(s).poll_shutdown(cx),
            }
        }
    }
    const SNIFF_TIMEOUT: Duration = Duration::from_secs(15);
    const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);
    type ConnectionResult = (io::Result<Stream>, std::net::SocketAddr);
    struct MixedListener {
        listener: tokio::net::TcpListener,
        acceptor: tokio_rustls::TlsAcceptor,
        addr: std::net::SocketAddr,
        completed: mpsc::UnboundedReceiver<ConnectionResult>,
        sender: mpsc::UnboundedSender<ConnectionResult>,
        tasks: JoinSet<()>,
    }
    async fn classify_and_handshake(
        stream: tokio::net::TcpStream,
        acceptor: tokio_rustls::TlsAcceptor,
        peer: std::net::SocketAddr,
        sniff_timeout: Duration,
        handshake_timeout: Duration,
    ) -> ConnectionResult {
        let mut stream = stream;
        let mut header = [0; 5];
        let n = match tokio::time::timeout(sniff_timeout, stream.read(&mut header)).await {
            Ok(Ok(n)) if n > 0 => n,
            Ok(Ok(_)) => return (Err(io::Error::from(io::ErrorKind::UnexpectedEof)), peer),
            Ok(Err(error)) => return (Err(error), peer),
            Err(_) => {
                return (
                    Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "TLS sniff timed out",
                    )),
                    peer,
                );
            }
        };
        let stream = PrefixedStream {
            prefix: std::io::Cursor::new(header[..n].to_vec()),
            stream,
        };
        // YARPC's isTLSClientHelloRecord performs one Read. A short read is
        // deliberately classified as plaintext, even when it is fragmented TLS.
        let is_tls = n == 5 && header[0] == 0x16 && header[1] == 0x03 && header[2] >= 1;
        let connection = if is_tls {
            match accept_matching_tls(acceptor, stream, handshake_timeout).await {
                Ok(tls) => Stream::Tls(Box::new(tls)),
                Err(error) => return (Err(error), peer),
            }
        } else {
            Stream::Plain(stream)
        };
        (Ok(connection), peer)
    }
    impl Listener for MixedListener {
        type Io = BoxIo;
        type Addr = std::net::SocketAddr;
        async fn accept(&mut self) -> (Self::Io, Self::Addr) {
            loop {
                tokio::select! {
                    accepted = self.listener.accept() => {
                        let (stream, peer) = match accepted { Ok(v) => v, Err(_) => continue };
                        let tx = self.sender.clone();
                        let acceptor = self.acceptor.clone();
                        self.tasks.spawn(async move {
                            let result = classify_and_handshake(stream, acceptor, peer, SNIFF_TIMEOUT, HANDSHAKE_TIMEOUT).await;
                            let _ = tx.send(result);
                        });
                    }
                    result = self.completed.recv() => {
                        let Some((Ok(io), peer)) = result else { continue; };
                        return (Box::new(io), peer);
                    }
                    _ = self.tasks.join_next(), if !self.tasks.is_empty() => {}
                }
            }
        }
        fn local_addr(&self) -> io::Result<Self::Addr> {
            Ok(self.addr)
        }
    }
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let addr = listener.local_addr()?;
    // Go's muxlistener starts one goroutine per accepted connection and has no
    // application-level pending-connection cap.
    let (sender, completed) = mpsc::unbounded_channel();
    let listener = MixedListener {
        listener,
        acceptor: tokio_rustls::TlsAcceptor::from(config.get_inner()),
        addr,
        completed,
        sender,
        tasks: JoinSet::new(),
    };
    axum::serve(listener, app).await?;
    Ok(())
}

/// Shared launcher for every binary that hosts Rust-ported services.
/// `only` restricts the services the binary may run (None = any); an empty
/// `--services` list then means exactly that set.
pub async fn run(
    bin_name: &'static str,
    only: Option<&'static [service::ServiceName]>,
) -> anyhow::Result<()> {
    run_with_lifecycle(bin_name, Cli::parse_as(bin_name), only, false, None, None).await
}

/// Run the shared launcher with Go Frontend's readiness and request-drain
/// sequence enabled. Other service binaries keep their own shutdown contract.
pub async fn run_frontend(
    bin_name: &'static str,
    only: Option<&'static [service::ServiceName]>,
) -> anyhow::Result<()> {
    run_with_lifecycle(bin_name, Cli::parse_as(bin_name), only, true, None, None).await
}

/// Inputs the Frontend gets when it builds its production WorkflowService.
pub struct FrontendHookContext {
    pub state: handlers::AppState,
    pub config: cadence_service_core::config::Config,
}

pub type FrontendHookFactory = Box<
    dyn FnOnce(
            FrontendHookContext,
        ) -> anyhow::Result<cadence_service_core::workflow_api::SharedWorkflowApi>
        + Send,
>;

/// Like `run_frontend`, installing the production WorkflowService built by
/// `factory` into the gRPC and TChannel transports.
pub async fn run_frontend_with_hook(
    bin_name: &'static str,
    only: Option<&'static [service::ServiceName]>,
    factory: FrontendHookFactory,
) -> anyhow::Result<()> {
    run_with_lifecycle(
        bin_name,
        Cli::parse_as(bin_name),
        only,
        true,
        Some(factory),
        None,
    )
    .await
}

pub async fn run_supervised(
    cli: Cli,
    frontend: Option<FrontendHookFactory>,
    stop: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    run_with_lifecycle(
        "cadence-server",
        cli,
        None,
        frontend.is_some(),
        frontend,
        Some(stop),
    )
    .await
}

async fn launcher_stop(
    stop: &mut Option<tokio::sync::watch::Receiver<bool>>,
) -> anyhow::Result<()> {
    match stop {
        Some(stop) => {
            let _ = stop.wait_for(|stop| *stop).await;
            Ok(())
        }
        None => shutdown_signal().await,
    }
}

async fn abort_and_join_frontend_tchannel(
    task: &mut Option<tokio::task::JoinHandle<()>>,
) -> anyhow::Result<()> {
    let Some(task) = task.take() else {
        return Ok(());
    };
    task.abort();
    match task.await {
        Ok(()) => Ok(()),
        Err(error) if error.is_cancelled() => Ok(()),
        Err(error) => {
            Err(anyhow::Error::new(error).context("joining Frontend TChannel listener task"))
        }
    }
}

fn spawn_frontend_tchannel_listener(
    listener: tokio::net::TcpListener,
    state: handlers::AppState,
    ringpop: crate::ringpop_tchannel::RingpopHandler,
) -> (
    tokio::task::JoinHandle<()>,
    tokio::sync::oneshot::Receiver<anyhow::Result<()>>,
) {
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let result =
            crate::tchannel::serve_frontend_with_ringpop_listener(listener, state, ringpop).await;
        let _ = done_tx.send(result);
    });
    (task, done_rx)
}

/// Go `--auto-setup`: run the schema helper script named by `CADENCE_SCHEMA_HELPER`
/// (default `/usr/local/bin/cadence-auto-setup.sh`), which drives the schema tools
/// shipped in the image and registers the default domain; no Go server binary.
fn run_schema_helper(_setup_option: &[String]) -> anyhow::Result<()> {
    let helper = std::env::var("CADENCE_SCHEMA_HELPER")
        .unwrap_or_else(|_| "/usr/local/bin/cadence-auto-setup.sh".into());
    let status = std::process::Command::new(&helper)
        .status()
        .map_err(|e| anyhow::anyhow!("auto-setup: cannot run schema helper {helper}: {e}"))?;
    anyhow::ensure!(
        status.success(),
        "auto-setup: schema helper {helper} failed: {status}"
    );
    Ok(())
}

async fn run_with_lifecycle(
    bin_name: &'static str,
    cli: Cli,
    only: Option<&'static [service::ServiceName]>,
    frontend_lifecycle: bool,
    mut frontend_hook: Option<FrontendHookFactory>,
    mut stop: Option<tokio::sync::watch::Receiver<bool>>,
) -> anyhow::Result<()> {
    crate::grpc_tls::install_tls_crypto_provider();
    let (config, env, zone, root) = (cli.config, cli.env, cli.zone, cli.root);
    match cli.command {
        Command::Start {
            services,
            port,
            grpc_port,
            history_grpc_port,
            matching_grpc_port,
            tchannel_port,
            matching_tchannel_port,
            data_dir,
            auto_setup,
            setup_option,
        } => {
            if auto_setup {
                run_schema_helper(&setup_option)?;
            }
            // The no-config CLI is an explicit embedded development mode. It
            // keeps the in-memory domain view used by standalone compatibility
            // tests; an explicit YAML config must provide Matching's real
            // supported persistence backend.
            let process_root = root
                .map(std::path::PathBuf::from)
                .unwrap_or(std::env::current_dir()?);
            // Go resolves a relative config dir under root and defaults it to
            // `<root>/config`; embedded development settings remain the fallback
            // when no config was named and that directory does not exist.
            let config = match config {
                Some(path) if std::path::Path::new(&path).is_relative() => {
                    let joined = process_root.join(&path);
                    Some(if joined.exists() {
                        joined.to_string_lossy().into_owned()
                    } else {
                        path
                    })
                }
                Some(path) => Some(path),
                None => {
                    let default_dir = process_root.join("config");
                    default_dir
                        .is_dir()
                        .then(|| default_dir.to_string_lossy().into_owned())
                }
            };
            let embedded_development = config.is_none();
            let cfg = match config {
                Some(path) if std::path::Path::new(&path).is_dir() => {
                    // Go `--config <dir> --env --zone` layered loader.
                    let var =
                        |names: &[&str]| names.iter().find_map(|name| std::env::var(name).ok());
                    let env = env
                        .or_else(|| var(&["CADENCE_ENVIRONMENT"]))
                        .unwrap_or_default();
                    let zone = zone
                        .or_else(|| var(&["CADENCE_AVAILABILITY_ZONE", "CADENCE_AVAILABILTY_ZONE"]))
                        .unwrap_or_default();
                    config::Config::from_layers(&path, &env, &zone)?
                }
                Some(path) => config::Config::from_file(path)?,
                None => config::Config::development()?,
            };
            cfg.validate()?;
            cfg.persistence.validate_go().map_err(anyhow::Error::msg)?;
            let dynamic_config_provider = cfg.dynamic_config_provider()?;
            if stop.is_some() {
                anyhow::ensure!(
                    !matches!(
                        dynamic_config_provider,
                        config::DynamicConfigProvider::OpenFeature(_)
                    ),
                    "supervised roles cannot share the OpenFeature provider"
                );
            }
            let mut openfeature_lifecycle: Option<OpenFeatureLifecycle> = None;
            let mut runtime_property_provider: Option<
                std::sync::Arc<dyn cadence_persistence::dynamic_config::RuntimePropertyProvider>,
            > = None;
            let dynamic_config_poll = match &dynamic_config_provider {
                config::DynamicConfigProvider::FileBased(provider)
                    if !provider.poll_interval.is_empty() =>
                {
                    let nanos = crate::config::parse_go_duration(&provider.poll_interval)
                        .map_err(anyhow::Error::msg)?;
                    std::time::Duration::from_nanos(nanos.max(5_000_000_000) as u64)
                }
                _ => std::time::Duration::from_secs(5),
            };
            let mut config_store_client: Option<
                std::sync::Arc<cadence_persistence::config_store::ConfigStoreClient>,
            > = None;
            // Durable Admin write path (Go configStoreClient.UpdateValue).
            let mut config_store_binding: Option<crate::admin::StoreBinding> = None;
            let update_retry_attempts_cfg;
            let dynamic_config_path = match dynamic_config_provider {
                config::DynamicConfigProvider::FileBased(provider) => {
                    let path = std::path::PathBuf::from(&provider.filepath);
                    let path = if path.is_absolute() {
                        path
                    } else {
                        process_root.join(path)
                    };
                    Some(path)
                }
                config::DynamicConfigProvider::Nop => {
                    eprintln!("initialising NOP dynamic config client");
                    None
                }
                config::DynamicConfigProvider::ConfigStore(store) => {
                    // Go configstore.NewConfigStoreClient opens a raw store and
                    // creates an unwrapped manager, independently of the resource
                    // persistence factory and its datastore rate limiters.
                    eprintln!("initialising ConfigStore dynamic config client");
                    let client_config = cadence_persistence::config_store::ClientConfig {
                        poll_interval: std::time::Duration::from_nanos(
                            store.poll_interval_nanos as u64,
                        ),
                        update_retry_attempts: store.update_retry_attempts,
                        fetch_timeout: std::time::Duration::from_nanos(
                            store.fetch_timeout_nanos as u64,
                        ),
                        update_timeout: std::time::Duration::from_nanos(
                            store.update_timeout_nanos as u64,
                        ),
                    };
                    update_retry_attempts_cfg = store.update_retry_attempts;
                    let persistence = cfg.persistence.clone();
                    let created = tokio::task::spawn_blocking(move || {
                        let (fetch, write) =
                            crate::matching_task_store::open_config_store(&persistence, &store)
                                .map_err(|e| e.to_string())?;
                        let client = cadence_persistence::config_store::ConfigStoreClient::new(
                            &client_config,
                            fetch.clone(),
                        )?;
                        Ok::<_, String>((client, fetch, write))
                    })
                    .await
                    .map_err(|error| anyhow::anyhow!("joining config store startup: {error}"))?;
                    match created {
                        Ok((client, fetch, write)) => {
                            config_store_client = Some(std::sync::Arc::new(client));
                            config_store_binding = Some(crate::admin::StoreBinding {
                                fetch,
                                write,
                                update_retry_attempts: update_retry_attempts_cfg,
                                version: 0,
                                schema_version: 0,
                            });
                        }
                        Err(error) => {
                            anyhow::bail!("initialising ConfigStore dynamic config client: {error}")
                        }
                    }
                    None
                }
                config::DynamicConfigProvider::OpenFeature(feature) => {
                    use cadence_service_core::openfeature::{
                        client::register_provider, provider, unleash,
                    };
                    // Go's server binary blank-imports this plugin, whose init
                    // function registers the constructor before fx startup.
                    if provider::get(unleash::PROVIDER_NAME).is_none() {
                        provider::register(unleash::PROVIDER_NAME, unleash::constructor())?;
                    }
                    eprintln!("initialising OpenFeature dynamic config client");
                    register_provider(&feature.provider_name, feature.provider.as_ref())?;
                    openfeature_lifecycle = Some(OpenFeatureLifecycle);
                    runtime_property_provider = Some(
                        cadence_service_core::openfeature::runtime::OpenFeatureRuntimeProvider::with_cluster_name(
                            cfg.cluster_metadata
                                .as_ref()
                                .map(|metadata| metadata.current_cluster_name.clone())
                                .unwrap_or_default(),
                        ),
                    );
                    None
                }
            };
            let wanted: Vec<service::ServiceName> = if services.is_empty() {
                only.map_or_else(|| service::ServiceName::all().to_vec(), <[_]>::to_vec)
            } else {
                services
                    .iter()
                    .map(|s| {
                        service::ServiceName::parse(s)
                            .ok_or_else(|| anyhow::anyhow!("unknown service {s:?}"))
                    })
                    .collect::<Result<_, _>>()?
            };
            if let Some(allowed) = only {
                if let Some(other) = wanted.iter().find(|s| !allowed.contains(s)) {
                    anyhow::bail!(
                        "{bin_name} runs only {}; service {other} is not part of this binary",
                        allowed
                            .iter()
                            .map(|s| s.as_str())
                            .collect::<Vec<_>>()
                            .join(",")
                    );
                }
            }
            let mut registry = service::ServiceRegistry::new();
            for s in &wanted {
                println!("starting {s} (api {})", cadence_api::API_COMPAT_VERSION);
                registry.mark_healthy(*s);
            }
            // Go reads only dynamic config `worker.enableScheduler` (default
            // false, go/common/dynamicconfig/dynamicproperties/constants.go:5120);
            // there is no static flag or env equivalent. The gate is resolved per
            // request through `AppState::scheduler_enabled_for_domain`.
            let semaphore_enabled = cfg.enable_distributed_semaphore
                || std::env::var("CADENCE_ENABLE_SEMAPHORE")
                    .is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
            let num_history_shards = if cfg.persistence.num_history_shards > 0 {
                cfg.persistence.num_history_shards
            } else {
                4
            };
            let mut state = handlers::AppState {
                scheduler_enabled: false,
                semaphore_enabled,
                num_history_shards,
                ..Default::default()
            };
            // Frontend Admin queue operations delegate to the History service,
            // as the Go handler does. Keep the channel lazy so startup does not
            // require History to be reachable yet.
            if let Some(history) = cfg.services.get("history") {
                let host = if history.rpc.host.is_empty() {
                    "127.0.0.1"
                } else {
                    history.rpc.host.as_str()
                };
                let port = if history.rpc.grpc_port == 0 {
                    7834
                } else {
                    history.rpc.grpc_port
                };
                let peer = format!("http://{host}:{port}");
                let tls = crate::grpc_tls::client_tls(&history.rpc.tls)?;
                state.history_admin_channel =
                    Some(crate::grpc_tls::endpoint_channel(&peer, tls.as_ref())?);
                state.history_admin_tls = tls;
            }
            // Keep the registration alive through listener and Matching
            // shutdown. Drop runs on every normal/error return from this
            // command arm, mirroring the Go fx OnStop hook.
            let _openfeature_lifecycle = openfeature_lifecycle;
            let mut dynamic_config_loaded_at = None;
            if let Some(client) = config_store_client.as_ref() {
                if let Some(snapshot) = client.snapshot() {
                    let mut overlay = state
                        .admin
                        .dynamic_config
                        .lock()
                        .expect("dynamic config lock");
                    match config_store_binding.take() {
                        Some(binding) => overlay.attach_store(binding, &snapshot),
                        None => {
                            *overlay =
                                crate::admin::DynamicConfigOverlay::from_config_store(&snapshot)
                        }
                    }
                } else if let Some(binding) = config_store_binding.take() {
                    state
                        .admin
                        .dynamic_config
                        .lock()
                        .expect("dynamic config lock")
                        .attach_store(
                            binding,
                            &cadence_persistence::config_store::Snapshot::default(),
                        );
                }
            }
            let dynamic_config_loaded = if let Some(path) = dynamic_config_path.as_ref() {
                match crate::admin::DynamicConfigOverlay::from_file(path) {
                    Ok(snapshot) => {
                        *state
                            .admin
                            .dynamic_config
                            .lock()
                            .expect("dynamic config lock") = snapshot;
                        dynamic_config_loaded_at = Some(std::time::SystemTime::now());
                        true
                    }
                    Err(error) => {
                        anyhow::bail!("loading dynamic config {path:?}: {error}");
                    }
                }
            } else {
                false
            };
            if let Some(provider) = runtime_property_provider {
                state
                    .admin
                    .dynamic_config
                    .lock()
                    .expect("dynamic config lock")
                    .set_runtime_provider(Some(provider));
            }
            {
                // Go rpc.NewParams: dynamic admin.HeaderForwardingRules, static fallback.
                cadence_service_core::header_forwarding::set_static_rules(
                    cfg.header_forwarding_rules.clone(),
                );
                let dynamic = {
                    let overlay = state.admin.dynamic_config.lock().expect("admin lock");
                    cadence_persistence::dynamic_config::json_list(
                        overlay.property_values("admin.HeaderForwardingRules"),
                    )
                };
                cadence_service_core::header_forwarding::install_from_dynamic(dynamic.as_deref())
                    .map_err(anyhow::Error::msg)?;
            }
            // Go reads these once while constructing the clients
            // (persistence/client/factory.go:195-199, client/clientfactory.go:183-185,
            // handler/engine.go:1593 for EnableDebugMode at config build).
            let (persistence_error_rate, debug_mode) = {
                let overlay = state.admin.dynamic_config.lock().expect("admin lock");
                let rate = |key: &str| {
                    cadence_persistence::dynamic_config::float(overlay.property_values(key), 0.0)
                };
                crate::matching_fault_injection::install_client_error_rate(rate(
                    "matching.errorInjectionRate",
                ));
                (
                    rate("system.persistenceErrorInjectionRate"),
                    cadence_persistence::dynamic_config::boolean(
                        overlay.property_values("system.enableDebugMode"),
                        None,
                        false,
                    ),
                )
            };
            crate::matching_task_info_log::install(
                crate::matching_task_info_log::TaskInfoLog::new(
                    state.admin.dynamic_config.clone(),
                    debug_mode,
                ),
            );
            // The Go resolver owns an initially empty ring before its provider
            // starts. Later samples read the refreshed ring, not raw Ringpop.
            let matching_rate_membership: std::sync::Arc<
                std::sync::RwLock<Option<crate::matching_membership::Membership>>,
            > = std::sync::Arc::new(std::sync::RwLock::new(None));
            let matching_persistence_limiters =
                if wanted.contains(&service::ServiceName::Matching) && !embedded_development {
                    let membership = matching_rate_membership.clone();
                    crate::matching_persistence_limiter::build_datastore_limiters(
                        cfg.persistence.datastores.keys(),
                        state.admin.dynamic_config.clone(),
                        std::sync::Arc::new(move || {
                            match membership.read().map_err(|_| ())?.as_ref() {
                                Some(ring) => ring.member_count(),
                                None => Ok(0),
                            }
                        }),
                    )
                } else {
                    std::collections::HashMap::new()
                };
            let matching_persistence_limiter = matching_persistence_limiters
                .get(&cfg.persistence.default_store)
                .cloned();
            let mut native_semaphore_store = None;
            let mut semaphore_waiter_store = None;
            if let Some(limiter) = matching_persistence_limiter.as_ref() {
                // Go constructs semaphore persistence from the configured
                // default datastore and shares that datastore's limiter with
                // task and domain persistence.
                let stores =
                    crate::matching_task_store::open_configured_semaphore_stores(&cfg.persistence)
                        .await?;
                state.semaphore_persistence =
                    Some(crate::matching_persistence::limit_semaphore_store(
                        stores.legacy,
                        limiter.clone(),
                    ));
                native_semaphore_store =
                    Some(crate::matching_persistence::limit_semaphore_store_bytes(
                        stores.native,
                        limiter.clone(),
                    ));
                semaphore_waiter_store = stores.waiters;
            } else if wanted.contains(&service::ServiceName::Frontend) && !embedded_development {
                state.semaphore_persistence = Some(
                    crate::matching_task_store::open_configured_semaphore_store(&cfg.persistence)
                        .await?,
                );
            }
            state.matching_http_isolated = wanted.contains(&service::ServiceName::Matching)
                && cfg
                    .services
                    .get("matching")
                    .is_some_and(|matching| matching.rpc.http.is_some());
            let metadata = cfg
                .cluster_metadata
                .as_ref()
                .expect("validated cluster metadata");
            state
                .current_cluster_name
                .clone_from(&metadata.current_cluster_name);
            state.cluster_metadata = std::sync::Arc::new(metadata.metadata());
            let frontend_rpc = cfg.services.get("frontend").map(|s| &s.rpc);
            if let Some(limit) = frontend_rpc
                .map(|r| r.grpc_max_msg_size)
                .filter(|size| *size > 0)
            {
                state.grpc_max_message_size = limit;
            }
            if wanted.contains(&service::ServiceName::Frontend) {
                // Go starts all Frontend global quota collections before
                // starting the workflow and admin handlers.
                state.start_frontend_limiters().await?;
            }
            // Optional file durability: load snapshots, then persist every
            // 5 seconds. Crash losses are bounded by the interval.
            let snapshot_paths: Option<(std::path::PathBuf, std::path::PathBuf)> =
                data_dir.as_ref().map(|dir| {
                    let dir = std::path::PathBuf::from(dir);
                    (dir.join("domains.json"), dir.join("executions.json"))
                });
            if let Some((ref domains_path, ref executions_path)) = snapshot_paths {
                if let Some(parent) = domains_path.parent() {
                    if !parent.as_os_str().is_empty() {
                        std::fs::create_dir_all(parent)?;
                    }
                }
                if domains_path.exists() {
                    match cadence_persistence::InMemoryDomainStore::load_from_file(domains_path) {
                        Ok(loaded) => {
                            state.domains = loaded.clone();
                            // AppState's persistence-facing manager normally
                            // shares the same in-memory store. Rebind it when
                            // replacing that store from the durable snapshot,
                            // or Frontend RPCs would keep reading the empty
                            // pre-load instance while the snapshot loop writes
                            // the loaded state back to disk.
                            state.domain_manager = std::sync::Arc::new(loaded);
                        }
                        Err(e) => eprintln!("warning: ignoring {domains_path:?}: {e}"),
                    }
                }
                if executions_path.exists() {
                    match cadence_persistence::InMemoryExecutionStore::load_from_file(
                        executions_path,
                    ) {
                        Ok(loaded) => {
                            state.executions = loaded;
                        }
                        Err(e) => eprintln!("warning: ignoring {executions_path:?}: {e}"),
                    }
                }
            }
            // UUID namespace registration also upgrades older name-keyed snapshots.
            state.executions.sync_domains(
                &state
                    .domains
                    .list()
                    .domains
                    .into_iter()
                    .filter_map(|desc| desc.domain_info.map(|info| (info.name, info.uuid)))
                    .collect::<Vec<_>>(),
            );
            // Go's timer queue must keep advancing while development snapshots
            // serialize or write large histories. Never block an async RPC worker
            // with snapshot CPU or filesystem work.
            let snapshot_task =
                if let Some((domains_path, executions_path)) = snapshot_paths.clone() {
                    let snapshot_store = state.executions.clone();
                    let snapshot_domains = state.domains.clone();
                    let mut shutdown = state.background_shutdown.subscribe();
                    Some(tokio::spawn(async move {
                        let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
                        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                        loop {
                            tokio::select! {
                                biased;
                                changed = shutdown.changed() => {
                                    if changed.is_err() || *shutdown.borrow() {
                                        // Go Resource.Stop runs after the drain;
                                        // flush development snapshots at that boundary.
                                        persist_frontend_snapshot(
                                            snapshot_domains,
                                            snapshot_store,
                                            domains_path,
                                            executions_path,
                                        ).await;
                                        break;
                                    }
                                }
                                _ = interval.tick() => {
                                    // Await one write so snapshots cannot overlap
                                    // or race their atomic temporary-file rename.
                                    persist_frontend_snapshot(
                                        snapshot_domains.clone(),
                                        snapshot_store.clone(),
                                        domains_path.clone(),
                                        executions_path.clone(),
                                    ).await;
                                }
                            }
                        }
                    }))
                } else {
                    None
                };
            let timer_store = state.executions.clone();
            let mut shutdown = state.background_shutdown.subscribe();
            let timer_task = tokio::spawn(async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_millis(500));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        biased;
                        changed = shutdown.changed() => {
                            if changed.is_err() || *shutdown.borrow() {
                                break;
                            }
                        }
                        _ = interval.tick() => {}
                    }
                    let now = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as i64)
                        .unwrap_or(0);
                    timer_store.expire_due_workflows(now);
                    timer_store.expire_due_decisions(now);
                    timer_store.fire_due_timers(now);
                    timer_store.expire_due_activities(now);
                    timer_store.requeue_due_activities(now);
                    timer_store.fire_due_backoffs(now);
                    // Scheduler worker: fire due schedule actions into target
                    // workflows, mirroring Go's scheduler workflow ticks.
                    timer_store.fire_due_schedules(now.saturating_mul(1_000_000));
                    // Worker-role async-request consumer, mirroring Go's
                    // async-queue consumer draining into frontend Start calls.
                    for request in timer_store.drain_async_requests() {
                        if !timer_store.consume_async_request(&request) {
                            timer_store.requeue_async_request(request);
                        }
                    }
                }
            });
            let run_frontend = wanted.contains(&service::ServiceName::Frontend);
            if run_frontend {
                state
                    .frontend_ready
                    .store(false, std::sync::atomic::Ordering::Release);
                let warmup_duration = {
                    let overlay = state.admin.dynamic_config.lock().expect("admin lock");
                    std::time::Duration::from_nanos(
                        cadence_persistence::dynamic_config::duration(
                            overlay.property_values("frontend.warmupDuration"),
                            None,
                            std::time::Duration::from_secs(30).as_nanos() as i64,
                        )
                        .max(0) as u64,
                    )
                };
                let ready = state.frontend_ready.clone();
                let shutting_down = state.frontend_shutting_down.clone();
                let shutdown = state.background_shutdown.subscribe();
                tokio::spawn(cadence_service_core::frontend_lifecycle::warmup(
                    warmup_duration,
                    ready,
                    shutting_down,
                    shutdown,
                ));
            }
            // Go creates an HTTP transport only when `rpc.http` is configured, so a
            // Matching-only process binds the legacy JSON API port only on request.
            let http_port = port.or_else(|| {
                (!wanted.iter().all(|s| *s == service::ServiceName::Matching)).then_some(8080)
            });
            let listener = match http_port {
                Some(http_port) => {
                    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], http_port));
                    println!(
                        "cadence-server running on {addr}: {}",
                        wanted
                            .iter()
                            .map(|s| s.as_str())
                            .collect::<Vec<_>>()
                            .join(",")
                    );
                    Some(tokio::net::TcpListener::bind(addr).await?)
                }
                None => None,
            };
            let grpc_port = grpc_port
                .or_else(|| frontend_rpc.map(|r| r.grpc_port).filter(|p| *p > 0))
                .unwrap_or(7833);
            let grpc_bind = rpc_bind_ip(frontend_rpc)?;
            let grpc_addr = std::net::SocketAddr::from((grpc_bind, grpc_port));
            let tchannel_port = tchannel_port
                .or_else(|| frontend_rpc.map(|r| r.port).filter(|p| *p > 0))
                .unwrap_or(7933);
            let tchannel_addr = std::net::SocketAddr::from((grpc_bind, tchannel_port));
            // Reserve the Frontend TChannel endpoint before publishing its
            // address through Ringpop, and keep the actual bound port for the
            // provider's named-port labels.
            let mut frontend_tchannel_listener = if run_frontend {
                Some(tokio::net::TcpListener::bind(tchannel_addr).await?)
            } else {
                None
            };
            let tchannel_addr = frontend_tchannel_listener
                .as_ref()
                .map(tokio::net::TcpListener::local_addr)
                .transpose()?
                .unwrap_or(tchannel_addr);
            if run_frontend {
                println!("Cadence gRPC frontend listening on {grpc_addr}");
                println!("Cadence TChannel frontend listening on {tchannel_addr}");
            }
            let history_rpc = cfg.services.get("history").map(|s| &s.rpc);
            let history_addr = std::net::SocketAddr::from((
                if history_rpc.is_some_and(|r| r.bind_on_local_host) {
                    [127, 0, 0, 1]
                } else {
                    [0, 0, 0, 0]
                },
                history_grpc_port
                    .or_else(|| history_rpc.map(|r| r.grpc_port).filter(|p| *p > 0))
                    .unwrap_or(7834),
            ));
            let run_history = wanted.contains(&service::ServiceName::History);
            if run_history {
                anyhow::ensure!(
                    cfg.persistence.dynamodb_default_config()?.is_none(),
                    "DynamoDB History requires standalone cadence-history"
                );
                anyhow::ensure!(
                    cfg.persistence.history_execution_dynamodb.is_none(),
                    "persistence.historyExecutionDynamoDB requires standalone cadence-history"
                );
                println!("Cadence internal history gRPC listening on {history_addr}");
            }
            let history_tchannel_addr = std::net::SocketAddr::from((
                if history_rpc.is_some_and(|r| r.bind_on_local_host) {
                    [127, 0, 0, 1]
                } else {
                    [0, 0, 0, 0]
                },
                history_rpc
                    .map(|r| r.port)
                    .filter(|p| *p > 0)
                    .unwrap_or(7934),
            ));
            let history_tchannel_listener = if run_history {
                Some(tokio::net::TcpListener::bind(history_tchannel_addr).await?)
            } else {
                None
            };
            if let Some(listener) = history_tchannel_listener {
                let history_tchannel_addr = listener.local_addr()?;
                println!(
                    "Cadence internal history Thrift/TChannel listening on {history_tchannel_addr}"
                );
                let history_state = state.clone();
                tokio::spawn(async move {
                    if let Err(error) =
                        crate::tchannel::serve_history_listener(listener, history_state).await
                    {
                        tracing::error!(%error, "History TChannel listener stopped");
                    }
                });
            }
            // The listener task is spawned and must own its configuration.
            let matching_rpc = cfg.services.get("matching").map(|s| s.rpc.clone());
            // Go binds gRPC and TChannel to `rpc.bindOnIP` when set; the wildcard
            // fallback keeps unconfigured deployments reachable on every interface.
            let matching_bind_ip = rpc_bind_ip(matching_rpc.as_ref())?;
            let matching_addr = std::net::SocketAddr::from((
                matching_bind_ip,
                matching_grpc_port
                    .or_else(|| {
                        matching_rpc
                            .as_ref()
                            .map(|r| r.grpc_port)
                            .filter(|p| *p > 0)
                    })
                    .unwrap_or(7835),
            ));
            let matching_tchannel_addr = std::net::SocketAddr::new(
                matching_addr.ip(),
                matching_tchannel_port
                    .or_else(|| matching_rpc.as_ref().map(|r| r.port).filter(|p| *p > 0))
                    .unwrap_or(7935),
            );
            let run_matching = wanted.contains(&service::ServiceName::Matching);
            if let Some(queue) = &cfg.persistence.matching_queue_dynamodb {
                anyhow::ensure!(
                    run_matching && wanted.len() == 1,
                    "persistence.matchingQueueDynamoDB requires the standalone Matching service"
                );
                anyhow::ensure!(
                    !queue.table.trim().is_empty(),
                    "DynamoDB Matching table is empty"
                );
                anyhow::ensure!(
                    cfg!(feature = "dynamodb"),
                    "DynamoDB Matching requires the dynamodb build feature"
                );
            }
            let default_matching_metrics = config::MetricsConfig::default();
            let matching_service_config = cfg.services.get("matching");
            // Go's rpc.NewParams: the listener uses Matching's own rpc.tls, and
            // Matching-to-Matching peers use the same block as their target.
            let matching_server_tls_custom_incoming = matching_rpc
                .as_ref()
                .map(|rpc| crate::grpc_tls::server_tls_custom_incoming(&rpc.tls))
                .transpose()?
                .flatten();
            let matching_server_tls = if matching_server_tls_custom_incoming.is_some() {
                None
            } else {
                matching_rpc
                    .as_ref()
                    .map(|rpc| crate::grpc_tls::server_tls(&rpc.tls))
                    .transpose()?
                    .flatten()
            };
            let matching_peer_tls = matching_rpc
                .as_ref()
                .map(|rpc| crate::grpc_tls::client_tls(&rpc.tls))
                .transpose()?
                .flatten();
            let matching_metrics_config = matching_service_config
                .map(|service| &service.metrics)
                .unwrap_or(&default_matching_metrics);
            let mut matching_metrics_runtime = if run_matching {
                let mut runtime = crate::matching_metrics_runtime::MatchingMetricsRuntime::new(
                    matching_metrics_config,
                    matching_service_config.map(|service| &service.pprof),
                    cadence_service_core::matching_metrics_migration::MigrationPolicy {
                        histograms: cfg.histograms.clone(),
                        gauges: cfg.gauge_migration.clone(),
                        counters: cfg.counter_migration.clone(),
                    },
                )?;
                runtime.start().await?;
                Some(runtime)
            } else {
                None
            };
            let matching_metric_sink = matching_metrics_runtime
                .as_ref()
                .map(|runtime| runtime.sink());
            if let (Some(limiter), Some(sink)) = (
                matching_persistence_limiter.as_ref(),
                matching_metric_sink.as_ref(),
            ) {
                limiter.with_metric_sink(sink.clone());
            }
            if let Some(limiter) = matching_persistence_limiter.as_ref() {
                limiter.with_host_name(crate::grpc_matching::matching_host_name());
                limiter.with_manual_latency_histogram(
                    cfg.persistence.enable_persistence_latency_histogram_metrics,
                );
            }
            // Reserve production endpoints before Ringpop publishes them.
            let mut matching_grpc_listener = if run_matching && !embedded_development {
                Some(tokio::net::TcpListener::bind(matching_addr).await?)
            } else {
                None
            };
            let matching_addr = matching_grpc_listener
                .as_ref()
                .map(tokio::net::TcpListener::local_addr)
                .transpose()?
                .unwrap_or(matching_addr);
            let mut matching_tchannel_listener = if run_matching && !embedded_development {
                Some(tokio::net::TcpListener::bind(matching_tchannel_addr).await?)
            } else {
                None
            };
            let matching_ringpop_provider = if let Some(listener) = &matching_tchannel_listener {
                Some(std::sync::Arc::new(
                    crate::matching_ringpop_provider::MatchingRingpopProvider::new(
                        cfg.ringpop.clone(),
                        "cadence-matching",
                        listener.local_addr()?,
                        matching_addr.port(),
                    )?,
                ))
            } else {
                None
            };
            let frontend_ringpop_provider = if let Some(listener) = &frontend_tchannel_listener {
                Some(std::sync::Arc::new(
                    crate::matching_ringpop_provider::MatchingRingpopProvider::new(
                        cfg.ringpop.clone(),
                        "cadence-frontend",
                        listener.local_addr()?,
                        grpc_addr.port(),
                    )?,
                ))
            } else {
                None
            };
            {
                let plugin = |store: &str| {
                    cfg.persistence.datastores.get(store).and_then(|ds| {
                        ds.sql
                            .as_ref()
                            .map(|sql| sql.plugin_name.clone())
                            .or_else(|| ds.nosql.as_ref().map(|nosql| nosql.plugin_name.clone()))
                    })
                };
                let history = plugin(&cfg.persistence.default_store);
                let visibility =
                    plugin(&cfg.persistence.visibility_store).or_else(|| history.clone());
                if let Some(history) = history {
                    state.admin.persistence_description.history_backend = history.clone();
                    state.admin.persistence_description.visibility_backend =
                        visibility.unwrap_or(history);
                }
                state.admin.persistence_description.advanced_visibility =
                    !cfg.persistence.advanced_visibility_store.is_empty();
                // Go setupVisibilityClients: a missing/invalid ES store is fatal at startup.
                state.admin.es =
                    cadence_service_core::es_mapping::from_persistence(&cfg.persistence)
                        .map_err(|e| anyhow::anyhow!(e))?;
            }
            if let Some(provider) = &frontend_ringpop_provider {
                state.admin.membership.set(Some(std::sync::Arc::new(
                    crate::matching_ringpop_provider::RingpopClusterMembership(
                        provider.clone(),
                        Default::default(),
                    ),
                )));
            }
            let matching_membership = matching_ringpop_provider.as_ref().map(|provider| {
                crate::matching_membership::Membership::new(
                    provider.local_identity().to_owned(),
                    Vec::new(),
                )
                .with_peer_tls(matching_peer_tls.clone())
                .with_metrics(matching_metric_sink.clone().unwrap_or_else(|| {
                    std::sync::Arc::new(crate::matching_metrics::NoopMetricSink)
                }))
            });
            *matching_rate_membership
                .write()
                .expect("Matching rate membership lock") = matching_membership.clone();
            let mut matching_membership_lifecycle = matching_ringpop_provider
                .as_ref()
                .zip(matching_membership.clone())
                .map(|(provider, membership)| {
                    crate::matching_membership_lifecycle::MatchingMembershipLifecycle::new(
                        "cadence-matching",
                        provider.clone(),
                        membership,
                    )
                });
            let matching_http_addr = if run_matching {
                matching_rpc
                    .as_ref()
                    .map(rpc_http_listen_addr)
                    .transpose()?
                    .flatten()
            } else {
                None
            };
            let matching_http_tls_config = if run_matching {
                match matching_rpc.as_ref().and_then(|rpc| rpc.http.as_ref()) {
                    Some(http) => matching_http_tls(http).await?,
                    None => None,
                }
            } else {
                None
            };
            // Go builds an HTTP inbound for every service whose `rpc.http` is set.
            let frontend_http_addr = if run_frontend {
                frontend_rpc
                    .map(rpc_http_listen_addr)
                    .transpose()?
                    .flatten()
            } else {
                None
            };
            let frontend_http_tls_config = if run_frontend {
                match frontend_rpc.and_then(|rpc| rpc.http.as_ref()) {
                    Some(http) => matching_http_tls(http).await?,
                    None => None,
                }
            } else {
                None
            };
            if let Some(addr) = frontend_http_addr {
                println!("Cadence Frontend HTTP listening on {addr}");
            }
            if run_matching {
                if let Some(addr) = matching_http_addr {
                    println!("Cadence internal Matching HTTP listening on {addr}");
                }
            }
            if run_matching {
                println!("Cadence internal matching gRPC listening on {matching_addr}");
                println!(
                    "Cadence internal matching Thrift/TChannel listening on {matching_tchannel_addr}"
                );
            }
            let matching_history = if run_matching {
                let grpc_outbound = dynamic_bool_property(
                    state.admin.dynamic_config.clone(),
                    "system.enableGRPCOutbound",
                    true,
                );
                // Go dials History with History's rpc.tls block.
                let history_tls = cfg
                    .services
                    .get("history")
                    .map(|service| crate::grpc_tls::client_tls(&service.rpc.tls))
                    .transpose()?
                    .flatten();
                let history_peer = format!("http://127.0.0.1:{}", history_addr.port());
                let history_channel = crate::grpc_tls::local_peer_channel(
                    &history_peer,
                    history_tls.as_ref(),
                    "matching",
                )?;
                let history = crate::matching_history::MatchingHistoryClient::new(
                    history_channel,
                    std::time::Duration::from_secs(1),
                    32 * 1024 * 1024,
                )
                .with_tls(history_tls);
                // Matching's outbound History client shares the service
                // exporter and root tags with the inbound Matching handlers.
                let history = matching_metric_sink
                    .as_ref()
                    .map_or(history.clone(), |sink| history.with_metrics(sink.clone()));
                if let Some(provider) = matching_ringpop_provider.as_ref() {
                    let named_port = history_named_port(grpc_outbound);
                    let history_membership = std::sync::Arc::new(
                        crate::matching_history_membership::RingpopHistoryMembership::new(
                            std::sync::Arc::new(provider.node().clone()),
                        ),
                    );
                    let history_resolver = std::sync::Arc::new(
                        crate::matching_history_peer_resolver::MatchingHistoryPeerResolver::new(
                            num_history_shards as u32,
                            named_port,
                            history_membership,
                        )?,
                    );
                    Some(if grpc_outbound {
                        history.with_peer_resolver(history_resolver)
                    } else {
                        history.with_tchannel_outbound(history_resolver)
                    })
                } else if !grpc_outbound {
                    anyhow::bail!(
                        "system.enableGRPCOutbound=false requires live Ringpop membership for Matching History TChannel routing"
                    );
                } else {
                    Some(history)
                }
            } else {
                None
            };
            // Frontend opens the same configured default datastore as Go's
            // persistence factory. The shared Matching adapters provide the
            // native SQL/Cassandra pools and read-compatible domain metadata
            // source; keep the handles alive for the process lifetime.
            let serialization_encoding_config = state.admin.dynamic_config.clone();
            let serialization_encoding: std::sync::Arc<dyn Fn() -> String + Send + Sync> =
                std::sync::Arc::new(move || {
                    let overlay = serialization_encoding_config.lock().expect("admin lock");
                    cadence_persistence::dynamic_config::string(
                        overlay.property_values("history.serializationEncoding"),
                        "thriftrw",
                    )
                });
            let mut isolation_task_store = None;
            let configured_matching_stores = if (run_matching || run_frontend)
                && !embedded_development
            {
                let persistence = cfg.persistence.clone();
                let cluster_name = state.current_cluster_name.clone();
                let dynamic_config = state.admin.dynamic_config.clone();
                let all_consistency_delete: std::sync::Arc<dyn Fn() -> bool + Send + Sync> =
                    std::sync::Arc::new(move || {
                        let overlay = dynamic_config.lock().expect("admin lock");
                        cadence_persistence::dynamic_config::boolean(
                            overlay
                                .property_values("system.enableCassandraAllConsistencyLevelDelete"),
                            None,
                            false,
                        )
                    });
                let task_store_serialization_encoding = serialization_encoding.clone();
                // Go (frontend/service.go + persistence/client/factory.go): evaluated once at store
                // construction; only the Frontend reads DB visibility.
                let read_closed_v2 = run_frontend && {
                    let overlay = state.admin.dynamic_config.lock().expect("admin lock");
                    cadence_persistence::dynamic_config::boolean(
                        overlay.property_values("system.enableReadFromClosedExecutionV2"),
                        None,
                        false,
                    )
                };
                eprintln!("Matching startup: opening configured stores");
                let mut stores = tokio::task::spawn_blocking(move || {
                    crate::matching_task_store::open_configured_default_store(
                        &persistence,
                        &cluster_name,
                        all_consistency_delete,
                        task_store_serialization_encoding,
                        read_closed_v2,
                    )
                })
                .await
                .map_err(|error| anyhow::anyhow!("joining Matching store startup: {error}"))??;
                eprintln!("Matching startup: configured stores opened");
                isolation_task_store = Some(stores.task_store.clone());
                #[cfg(feature = "dynamodb")]
                if let Some(queue) = cfg.persistence.matching_queue_dynamodb.clone() {
                    let adapter = tokio::task::spawn_blocking(move || {
                        cadence_persistence::dynamodb::DynamoMatchingTaskStore::connect(
                            &queue.table,
                            queue.bootstrap,
                        )
                    })
                    .await??;
                    let adapter = std::sync::Arc::new(adapter);
                    stores.task_store = adapter.clone();
                    stores.native_task_store = adapter;
                    eprintln!("Matching startup: DynamoDB queue store opened");
                }
                // Go wraps the raw TaskManager with the error injector before
                // the rate limiter (persistence/client/factory.go:195-203).
                stores.task_store = crate::matching_fault_injection::inject_task_store_errors(
                    stores.task_store,
                    persistence_error_rate,
                );
                stores.native_task_store =
                    crate::matching_fault_injection::inject_task_store_bytes_errors(
                        stores.native_task_store,
                        persistence_error_rate,
                    );
                if let Some(limiter) = matching_persistence_limiter.as_ref() {
                    stores.task_store = crate::matching_persistence::limit_task_store(
                        stores.task_store,
                        limiter.clone(),
                    );
                    stores.native_task_store = crate::matching_persistence::limit_task_store_bytes(
                        stores.native_task_store,
                        limiter.clone(),
                    );
                    stores.domain_metadata_source = stores.domain_metadata_source.map(|source| {
                        crate::matching_persistence::limit_domain_source(source, limiter.clone())
                    });
                }
                if run_frontend {
                    // Go frontend/service.go: the Frontend persistence factory
                    // limits every manager by frontend.persistenceMaxQPS and
                    // frontend.persistenceGlobalMaxQPS (per-member averaged).
                    let overlay = |key: &'static str, default: i64| {
                        let overlay = state.admin.dynamic_config.clone();
                        std::sync::Arc::new(move || {
                            let overlay = overlay.lock().expect("admin lock");
                            cadence_persistence::dynamic_config::integer(
                                overlay.property_values(key),
                                None,
                                default,
                            )
                        }) as std::sync::Arc<dyn Fn() -> i64 + Send + Sync>
                    };
                    let slot = state.admin.membership.clone();
                    let bypass_overlay = state.admin.dynamic_config.clone();
                    let limiter =
                        cadence_persistence::rate_limited::PersistenceLimiter::build_with_bypass(
                            overlay("frontend.persistenceMaxQPS", 2000),
                            overlay("frontend.persistenceGlobalMaxQPS", 0),
                            std::sync::Arc::new(move || {
                                let membership = slot.get().ok_or(())?;
                                membership
                                    .members("cadence-frontend")
                                    .map(|members| members.len())
                                    .map_err(|_| ())
                            }),
                            Some(std::sync::Arc::new(move || {
                                bypass_overlay.lock().map_or_else(
                                    |_| Vec::new(),
                                    |o| {
                                        cadence_persistence::dynamic_config::string_list_lenient(
                                            o.property_values(
                                                "system.rateLimiterBypassCallerTypes",
                                            ),
                                        )
                                    },
                                )
                            })),
                        );
                    stores.history_node_store = stores.history_node_store.map(|store| {
                        cadence_persistence::rate_limited::RateLimitedNodeStore::wrap(
                            store,
                            limiter.clone(),
                        )
                    });
                    stores.domain_metadata_persistence =
                        stores.domain_metadata_persistence.map(|store| {
                            cadence_persistence::rate_limited::RateLimitedDomainMetadata::wrap(
                                store,
                                limiter.clone(),
                            )
                        });
                    stores.visibility_store = stores.visibility_store.map(|store| {
                        cadence_persistence::rate_limited::RateLimitedVisibilityStore::wrap(
                            store, limiter,
                        )
                    });
                }
                Some(stores)
            } else {
                None
            };
            state.history_node_store = configured_matching_stores
                .as_ref()
                .and_then(|stores| stores.history_node_store.clone());
            state.visibility_store = configured_matching_stores
                .as_ref()
                .and_then(|stores| stores.visibility_store.clone());
            state.domain_metadata_persistence = configured_matching_stores
                .as_ref()
                .and_then(|stores| stores.domain_metadata_persistence.clone());
            if run_frontend {
                use cadence_persistence::sqlblobs::Encoding;
                use cadence_service_core::admin::WorkflowDeletionStores;

                state.admin.workflow_deletion =
                    configured_matching_stores.as_ref().and_then(|stores| {
                        if let Some(dynamo) = stores.history_dynamodb.as_ref() {
                            return Some(WorkflowDeletionStores {
                                executions: dynamo.executions.clone(),
                                history: dynamo.history_v2.clone(),
                            });
                        }
                        if let Some(mongodb) = stores.history_mongodb.as_ref() {
                            return Some(WorkflowDeletionStores {
                                executions: mongodb.executions.clone(),
                                history: mongodb.history_v2.clone(),
                            });
                        }
                        if let Some(cassandra) = stores.history_cassandra.as_ref() {
                            return Some(WorkflowDeletionStores {
                                executions: cassandra.executions.clone(),
                                history: cassandra.history_v2.clone(),
                            });
                        }
                        let backend = stores.history_sql_backend.clone()?;
                        Some(WorkflowDeletionStores {
                            executions: std::sync::Arc::new(
                                cadence_persistence::sql_workflow_store::SqlWorkflowStore::new(
                                    backend.clone(),
                                    Encoding::ThriftRW,
                                    0,
                                    0,
                                ),
                            ),
                            history: std::sync::Arc::new(
                                cadence_persistence::sql_history_store::SqlHistoryV2Store::new(
                                    backend,
                                    Encoding::ThriftRW,
                                ),
                            ),
                        })
                    });
            }
            if run_frontend {
                if let Some(source) = configured_matching_stores
                    .as_ref()
                    .and_then(|stores| stores.domain_metadata_source.as_ref())
                {
                    let mut token: Option<Vec<u8>> = None;
                    let mut domains = Vec::new();
                    loop {
                        match source.list_domains(
                            crate::matching_domain_cache::DOMAIN_CACHE_REFRESH_PAGE_SIZE,
                            token.as_deref(),
                            crate::matching_domain_cache::DOMAIN_CACHE_PERSISTENCE_TIMEOUT,
                        ) {
                            Ok(page) => {
                                domains.extend(page.domains);
                                token = page.next_page_token;
                                if token.is_none() {
                                    break;
                                }
                            }
                            Err(error) => {
                                eprintln!(
                                    "warning: loading configured Go domain metadata: {}",
                                    error.message
                                );
                                break;
                            }
                        }
                    }
                    state.domains.sync_matching_metadata(&domains);
                    state.executions.sync_domains(
                        &state
                            .domains
                            .list()
                            .domains
                            .into_iter()
                            .filter_map(|desc| desc.domain_info.map(|info| (info.name, info.uuid)))
                            .collect::<Vec<_>>(),
                    );
                    // Go Frontend owns a DefaultDomainCache (resource_impl.go)
                    // whose refreshLoop rescans domains every
                    // DomainCacheRefreshInterval (10s). Without Matching in this
                    // process nothing else refreshes the store, so domain
                    // updates/failovers made elsewhere would stay invisible.
                    if !run_matching {
                        start_frontend_domain_refresh(source.clone(), state.domains.clone());
                    }
                }
            }
            // Go creates this resource even in services that only need to poll it.
            // Reuse the raw default datastore before the Matching wrappers.
            let _operational_config_watch = if !embedded_development
                && (run_matching || run_frontend || run_history)
            {
                let (client_config, operational_config) = {
                    let o = state.admin.dynamic_config.lock().expect("admin lock");
                    let duration = |key: &str, default: std::time::Duration| {
                        std::time::Duration::from_nanos(
                            cadence_persistence::dynamic_config::duration(
                                o.property_values(key),
                                None,
                                default.as_nanos() as i64,
                            )
                            .max(0) as u64,
                        )
                    };
                    let integer = |key: &str, default| {
                        cadence_persistence::dynamic_config::integer(
                            o.property_values(key),
                            None,
                            default,
                        )
                    };
                    (
                        cadence_persistence::isolation_group_store::isolation_client_config(
                            duration, integer,
                        ),
                        (run_frontend || run_matching)
                            .then(|| operational_config_settings(duration, integer)),
                    )
                };
                let persistence = cfg.persistence.clone();
                let task_store = tokio::task::spawn_blocking(move || match isolation_task_store {
                    Some(store) => Ok(store),
                    None => crate::matching_task_store::open_configured_default_store(
                        &persistence,
                        "",
                        std::sync::Arc::new(|| false),
                        std::sync::Arc::new(|| "thriftrw".to_string()),
                        false,
                    )
                    .map(|stores| stores.task_store)
                    .map_err(|error| error.to_string()),
                })
                .await
                .map_err(|error| anyhow::anyhow!("joining config store startup: {error}"))?;
                let operational_watch = if let (Some(config), Ok(task_store)) =
                    (operational_config, task_store.as_ref())
                {
                    let overlay = state.admin.dynamic_config.clone();
                    Some(start_operational_config_store(overlay, task_store.clone(), config).await?)
                } else {
                    None
                };
                let created = tokio::task::spawn_blocking(move || {
                    let store =
                        cadence_persistence::isolation_group_store::GlobalIsolationGroupStore::from_task_store(
                            client_config,
                            task_store?,
                        )?;
                    // Go's resource Start performs a second fetch and starts
                    // a second ticker after the constructor starts the first.
                    if run_frontend || run_matching {
                        store.update()?;
                    }
                    Ok::<_, String>(store)
                })
                .await
                .map_err(|error| anyhow::anyhow!("joining isolation group store startup: {error}"))?;
                match created {
                    Ok(store) => {
                        let store = std::sync::Arc::new(store);
                        if run_frontend || run_matching {
                            store.start_polling();
                        }
                        store.start_polling();
                        state.domains.attach_global_isolation_store(Some(store));
                    }
                    Err(error) => {
                        eprintln!(
                            "warning: not instantiating Isolation group config store, this feature will not be enabled: {error}"
                        );
                        state.domains.attach_global_isolation_store(None);
                    }
                }
                operational_watch
            } else {
                None
            };
            if let Some(persistence) = state.domain_metadata_persistence.clone() {
                state.domain_manager = std::sync::Arc::new(
                    cadence_persistence::PersistedFrontendDomainManager::new(
                        state.domains.clone(),
                        persistence,
                        serialization_encoding,
                    )
                    .with_audit_logging({
                        let overlay = state.admin.dynamic_config.clone();
                        std::sync::Arc::new(move || {
                            let overlay = overlay.lock().expect("admin lock");
                            cadence_persistence::dynamic_config::boolean(
                                overlay.property_values("system.enableDomainAuditLogging"),
                                None,
                                false,
                            )
                        })
                    })
                    .with_audit_ttl_seconds({
                        let overlay = state.admin.dynamic_config.clone();
                        std::sync::Arc::new(move |domain_id| {
                            let values = overlay
                                .lock()
                                .expect("admin lock")
                                .property_values("system.domainAuditLogTTL");
                            let nanos = cadence_persistence::dynamic_config::duration_domain_id(
                                values,
                                domain_id,
                                365 * 24 * 60 * 60 * 1_000_000_000,
                            );
                            (nanos / 1_000_000_000) as i32
                        })
                    }),
                );
            }
            // Go adminHandler.Start: the domain failover watcher runs only
            // when system.enableGracefulFailover (default true) is set.
            if run_frontend {
                let overlay = state.admin.dynamic_config.clone();
                let enabled = {
                    let o = overlay.lock().expect("admin lock");
                    cadence_persistence::dynamic_config::boolean(
                        o.property_values("system.enableGracefulFailover"),
                        None,
                        true,
                    )
                };
                if enabled {
                    let interval_overlay = overlay.clone();
                    cadence_service_core::domain_failover_watcher::spawn(
                        state.domain_manager.clone(),
                        (*state.cluster_metadata).clone(),
                        matching_metric_sink.clone(),
                        state.history_admin_channel.clone().map(|channel| {
                            let handle = tokio::runtime::Handle::current();
                            std::sync::Arc::new(move |domain_id: &str| {
                                let mut client =
                                    cadence_proto::history::history_api_client::HistoryApiClient::new(
                                        channel.clone(),
                                    );
                                let mut request = cadence_service_core::admin::history_admin_request(
                                    cadence_proto::history::GetFailoverInfoRequest {
                                        domain_id: domain_id.to_owned(),
                                    },
                                );
                                request.set_timeout(std::time::Duration::from_secs(1));
                                handle
                                    .block_on(async move {
                                        tokio::time::timeout(
                                            std::time::Duration::from_secs(1),
                                            client.get_failover_info(request),
                                        )
                                        .await
                                    })
                                    .map_err(|_| "context deadline exceeded".to_owned())?
                                    .map(|response| {
                                        let response = response.into_inner();
                                        cadence_service_core::domain_failover_watcher::FailoverInfo {
                                            pending_shards: response.pending_shards,
                                            completed_shard_count: response.completed_shard_count,
                                        }
                                    })
                                    .map_err(|status| status.message().to_owned())
                            })
                                as cadence_service_core::domain_failover_watcher::FailoverInfoFn
                        }),
                        std::sync::Arc::new(move || {
                            let o = interval_overlay.lock().expect("admin lock");
                            let interval = cadence_persistence::dynamic_config::duration(
                                o.property_values("frontend.domainFailoverRefreshInterval"),
                                None,
                                10_000_000_000,
                            )
                            .max(1_000_000) as u64;
                            let jitter = cadence_persistence::dynamic_config::float(
                                o.property_values(
                                    "frontend.domainFailoverRefreshTimerJitterCoefficient",
                                ),
                                0.1,
                            );
                            (
                                std::time::Duration::from_nanos(interval),
                                jitter.clamp(0.0, 0.999),
                            )
                        }),
                        state.background_shutdown.subscribe(),
                    );
                }
            }
            // The transport states and legacy router above were cloned before the
            // configured stores and the persisted domain manager were installed
            // on `state`; refresh them so Frontend RPCs write Go's tables.
            let grpc_state = state.clone();
            let history_state = state.clone();
            let tchannel_state = state.clone();
            let app = if run_frontend {
                handlers::router(state.clone())
            } else {
                handlers::health_router()
            };
            let matching_domain_cache = if run_matching && !embedded_development {
                let stores = configured_matching_stores
                    .as_ref()
                    .expect("configured Matching stores are opened for production");
                Some(match stores.domain_metadata_source.clone() {
                    Some(source) => std::sync::Arc::new(
                        crate::matching_domain_cache::MatchingDomainCache::new(source)
                            .with_domain_id_parse(stores.domain_id_parse),
                    ),
                    None => crate::matching_domain_cache::MatchingDomainCache::from_default_store_with_limiter(
                        &cfg.persistence,
                        &state.current_cluster_name,
                        matching_persistence_limiter
                            .as_ref()
                            .expect("production Matching persistence limiter is initialized")
                            .clone(),
                    )?,
                })
            } else {
                None
            };
            if let (Some(limiter), Some(cache)) = (
                matching_persistence_limiter.as_ref(),
                matching_domain_cache.as_ref(),
            ) {
                limiter.with_domain_cache(cache);
            }
            // Explicit production config starts the shared metadata cache and
            // opens Matching queues on the configured defaultStore. The
            // private data-dir database is only an embedded-development path.
            let (fatal_writer_tx, mut fatal_writer_rx) = tokio::sync::mpsc::unbounded_channel();
            let mut matching_runtime = if run_matching {
                // Keep this as a provider: Go reads the global drain property
                // at shutdown, after membership withdrawal, rather than when
                // the Matching runtime is constructed.
                let live_drain = crate::matching_runtime::live_shutdown_drain_duration(
                    state.admin.dynamic_config.clone(),
                );
                let drain: crate::matching_runtime::DrainDuration =
                    std::sync::Arc::new(move || {
                        let resolved = live_drain();
                        shutdown_trace(&format!(
                            "resolved shutdownDrainDuration_ms={}",
                            resolved.as_millis()
                        ));
                        resolved
                    });
                let source = crate::matching_task_store::select_source(
                    embedded_development,
                    data_dir.as_deref(),
                );
                Some(match source {
                    crate::matching_task_store::MatchingTaskStoreSource::ConfiguredDefaultStore => {
                        let stores = configured_matching_stores.as_ref().expect("configured Matching stores are opened for production");
                        let history = matching_history.clone().expect("Matching history client is constructed when Matching runs");
                        let cache = matching_domain_cache.clone().ok_or_else(|| {
                            anyhow::anyhow!("configured Matching persistence requires its production domain cache")
                        })?;
                        let membership = matching_membership.clone().ok_or_else(|| {
                            anyhow::anyhow!("configured Matching requires Ringpop membership")
                        })?;
                        let sink = matching_metric_sink.clone().unwrap_or_else(|| {
                            std::sync::Arc::new(crate::matching_metrics::NoopMetricSink)
                        });
                        let metrics = crate::matching_metrics::MatchingMetrics::new(sink);
                        let quota_metrics = metrics.clone();
                        let quota = std::sync::Arc::new(crate::matching_quota::MatchingRpcQuota::with_metric_sink(
                            state.admin.dynamic_config.clone(),
                            std::sync::Arc::new(move |rejection| quota_metrics.quota_rejection(rejection)),
                        ));
                        let poll_observer = crate::matching_engine_context_native::metrics_poll_observer_factory(
                            metrics.clone(), cache.clone(),
                        );
                        eprintln!("Matching startup: assembling native runtime");
                        let runtime = crate::matching_launch_native::assemble_configured(
                            state.clone(),
                            crate::matching_launch_native::ConfiguredNativeAssembly {
                                task_store: stores.native_task_store.clone(),
                                semaphore_store: native_semaphore_store.clone().ok_or_else(|| anyhow::anyhow!("configured Matching requires its native semaphore store"))?,
                                semaphore_waiter_store: semaphore_waiter_store.clone(),
                                history,
                                cache,
                                membership,
                                quota,
                                domain_parse: stores.domain_id_parse,
                                drain,
                                fatal: fatal_writer_tx.clone(),
                                metrics,
                                poll_observer,
                            },
                        ).await?;
                        eprintln!("Matching startup: native runtime assembled");
                        runtime
                    }
                    crate::matching_task_store::MatchingTaskStoreSource::EmbeddedDataDir(dir) => {
                        let path = std::path::PathBuf::from(dir).join("matching.db");
                        let store = if path.exists() {
                            cadence_persistence::matching_sqlite::SqliteTaskStore::open(
                                &path,
                                cadence_persistence::matching_blob::BlobEncoding::ThriftRWSnappy,
                            )
                        } else {
                            cadence_persistence::matching_sqlite::SqliteTaskStore::create(
                                &path,
                                cadence_persistence::matching_blob::BlobEncoding::ThriftRWSnappy,
                            )
                        }?;
                        // Embedded development uses the prepared local History adapter.
                        let history = matching_history.clone().expect("Matching history client is constructed when Matching runs");
                        match matching_domain_cache.clone() {
                            Some(cache) => crate::matching_runtime::MatchingRuntime::with_durable_queues_and_domain_cache(
                                state.clone(),
                                std::sync::Arc::new(store),
                                history,
                                std::num::NonZeroU32::new(100000).expect("task id range"),
                                std::time::Duration::from_secs(60),
                                drain,
                                cache,
                            ).await?,
                            None => crate::matching_runtime::MatchingRuntime::with_durable_queues(
                                state.clone(),
                                std::sync::Arc::new(store),
                                history,
                                std::num::NonZeroU32::new(100000).expect("task id range"),
                                std::time::Duration::from_secs(60),
                                drain,
                            ),
                        }
                    }
                    crate::matching_task_store::MatchingTaskStoreSource::InMemory => match matching_domain_cache.clone() {
                        Some(cache) => crate::matching_runtime::MatchingRuntime::in_memory_with_domain_cache(
                            state.clone(), drain, cache,
                        ).await?,
                        None => crate::matching_runtime::MatchingRuntime::in_memory(
                            state.clone(), drain,
                        ),
                    },
                })
            } else {
                None
            };
            if let Some(runtime) = matching_runtime.take() {
                matching_runtime = Some(runtime.with_fatal_writer(fatal_writer_tx));
            }
            if let Some(sink) = matching_metric_sink.as_ref() {
                matching_runtime = matching_runtime
                    .take()
                    .map(|runtime| runtime.with_metrics(sink.clone()));
            }
            if dynamic_config_loaded {
                if let (Some(runtime), Some(path)) =
                    (matching_runtime.take(), dynamic_config_path.clone())
                {
                    matching_runtime = Some(
                        runtime.with_dynamic_config_file(
                            path,
                            dynamic_config_poll,
                            dynamic_config_loaded_at
                                .expect("successful initial dynamic-config load has timestamp"),
                        ),
                    );
                }
            }
            if let Some(client) = config_store_client.clone() {
                if let Some(runtime) = matching_runtime.take() {
                    matching_runtime = Some(runtime.with_dynamic_config_store(client));
                }
            }
            if let Some(membership) = matching_membership.clone() {
                if let Some(runtime) = matching_runtime.take() {
                    matching_runtime = Some(runtime.with_membership(membership));
                }
            }
            let overlay = state.admin.dynamic_config.clone();
            let percentage = std::sync::Arc::new(move || {
                let overlay = overlay.lock().expect("Matching dynamic config lock");
                cadence_persistence::dynamic_config::integer(
                    overlay
                        .operational_property_values("matching.percentageOnboardedToShardManager"),
                    None,
                    0,
                )
            }) as std::sync::Arc<dyn Fn() -> i64 + Send + Sync>;
            let overlay = state.admin.dynamic_config.clone();
            let exclude_short_lived = std::sync::Arc::new(move || {
                let overlay = overlay.lock().expect("Matching dynamic config lock");
                cadence_persistence::dynamic_config::boolean(
                    overlay.operational_property_values(
                        "matching.excludeShortLivedTaskListsFromShardManager",
                    ),
                    None,
                    true,
                )
            })
                as std::sync::Arc<dyn Fn() -> bool + Send + Sync>;
            let overlay = state.admin.dynamic_config.clone();
            let count = cfg.matching_shard_count();
            let shard_controls = crate::matching_runtime::MatchingShardControls {
                count,
                mode: std::sync::Arc::new(move || {
                    use cadence_common::matching_shards::TaskListShardMode;
                    use cadence_persistence::dynamic_config::boolean;

                    let overlay = overlay.lock().expect("Matching dynamic config lock");
                    if boolean(
                        overlay.operational_property_values(
                            "matching.shardTaskListsByHashForShardManager",
                        ),
                        None,
                        true,
                    ) {
                        TaskListShardMode::Fixed {
                            count,
                            hash_domain_id: boolean(
                                overlay.operational_property_values(
                                    "matching.hashDomainIDForShardManager",
                                ),
                                None,
                                true,
                            ),
                        }
                    } else {
                        TaskListShardMode::TaskListName
                    }
                }),
                percentage,
                exclude_short_lived,
            };
            // Embedded development deliberately has no production listeners or
            // Ringpop membership, so its copied development shard-manager
            // settings cannot be activated in this mode.
            if run_matching
                && !embedded_development
                && cfg
                    .shard_distributor_matching
                    .active(&cfg.shard_distributor_client)
            {
                let membership = matching_membership.clone().ok_or_else(|| {
                    anyhow::anyhow!(
                        "Matching shard-distributor configuration requires Ringpop membership"
                    )
                })?;
                let runtime = matching_runtime.take().ok_or_else(|| {
                    anyhow::anyhow!("Matching runtime is unavailable for shard-distributor setup")
                })?;
                let overlay = state.admin.dynamic_config.clone();
                let hedge_share = std::sync::Arc::new(move || {
                    use crate::matching_shard_distributor::DEFAULT_HEDGE_SHARE;
                    let Ok(config) = overlay.lock() else {
                        return DEFAULT_HEDGE_SHARE;
                    };
                    cadence_persistence::dynamic_config::float(
                        config
                            .operational_property_values("system.shardDistributorClientHedgeShare"),
                        DEFAULT_HEDGE_SHARE,
                    )
                });
                let rpc = crate::matching_shard_distributor::TonicExecutorRpc::connect_lazy(
                    &cfg.shard_distributor_client.host_port,
                )?
                .with_hedging(
                    hedge_share,
                    matching_metric_sink
                        .clone()
                        .map(crate::matching_metrics::MatchingMetrics::new),
                );
                let mut metadata = std::collections::HashMap::new();
                metadata.insert(
                    "tchannel".to_string(),
                    matching_tchannel_addr.port().to_string(),
                );
                metadata.insert("grpc".to_string(), matching_addr.port().to_string());
                metadata.insert(
                    "hostIP".to_string(),
                    matching_listen_ip(matching_rpc.as_ref())?.to_string(),
                );
                matching_runtime = Some(
                    runtime
                        .with_shard_distributor(
                            &cfg.shard_distributor_matching,
                            rpc,
                            membership,
                            metadata,
                            shard_controls.clone(),
                        )
                        .await?,
                );
            }
            // Go `setupExecutor` with no namespaces installs the no-op executor.
            if run_matching
                && !cfg
                    .shard_distributor_matching
                    .active(&cfg.shard_distributor_client)
            {
                if let Some(membership) = matching_membership.clone() {
                    if let Some(runtime) = matching_runtime.take() {
                        matching_runtime =
                            Some(runtime.with_noop_shard_distributor(membership, shard_controls));
                    }
                }
            }
            let matching_service = matching_runtime
                .as_ref()
                .map(|runtime| runtime.matching().clone())
                .unwrap_or_else(|| crate::grpc_matching::Matching::new(state.clone()));
            let matching_service = matching_metric_sink
                .as_ref()
                .map_or(matching_service.clone(), |sink| {
                    matching_service.with_metrics(sink.clone())
                });
            let matching_service = matching_service.with_start_pending();
            let matching_tchannel_service = matching_service.clone();
            // Start the shared listener before provider bootstrap so JOIN is reachable.
            let (mut matching_tchannel_task, mut matching_tchannel_done) = if run_matching {
                if let Some(listener) = matching_tchannel_listener.take() {
                    let provider = matching_ringpop_provider
                        .as_ref()
                        .expect("prebound production listener has a Ringpop provider");
                    let ringpop_handler = provider.handler();
                    let matching = matching_tchannel_service.clone();
                    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
                    let task = tokio::spawn(async move {
                        let result = crate::tchannel::serve_matching_with_ringpop_listener(
                            listener,
                            matching,
                            ringpop_handler,
                        )
                        .await;
                        let _ = done_tx.send(result);
                    });
                    (Some(task), Some(done_rx))
                } else {
                    (None, None)
                }
            } else {
                (None, None)
            };
            let mut shutdown_during_start = false;
            if let Some(lifecycle) = matching_membership_lifecycle.as_mut() {
                eprintln!("Matching startup: starting Ringpop membership");
                let start_result = tokio::select! {
                    result = lifecycle.start() => result.map_err(anyhow::Error::new),
                    signal = launcher_stop(&mut stop) => { shutdown_during_start = signal.is_ok(); Err(signal.err().unwrap_or_else(|| anyhow::anyhow!("shutdown requested during Matching Ringpop bootstrap"))) },
                    result = async { match matching_tchannel_done.as_mut() { Some(listener_done) => listener_done.await, None => std::future::pending().await } } => Err(anyhow::anyhow!("shared Matching TChannel/Ringpop listener stopped during Ringpop bootstrap: {result:?}")),
                };
                if let Err(start_error) = start_result {
                    let mut cleanup_errors = Vec::new();
                    if let Some(lifecycle) = matching_membership_lifecycle.as_mut() {
                        eprintln!("Matching startup cleanup stage: membership withdrawal begin");
                        let result = lifecycle.withdraw().await;
                        eprintln!(
                            "Matching startup cleanup stage: membership withdrawal complete ok={}",
                            result.is_ok()
                        );
                        if let Err(error) = result {
                            cleanup_errors.push(format!("withdrawing membership: {error}"));
                        }
                    }
                    if let Some(runtime) = matching_runtime.as_mut() {
                        eprintln!(
                            "Matching startup cleanup stage: Matching runtime shutdown begin"
                        );
                        let result = runtime.shutdown().await;
                        eprintln!(
                            "Matching startup cleanup stage: Matching runtime shutdown complete ok={}",
                            result.is_ok()
                        );
                        if let Err(error) = result {
                            cleanup_errors.push(format!("stopping Matching runtime: {error:#}"));
                        }
                    }
                    if let Some(lifecycle) = matching_membership_lifecycle.as_mut() {
                        eprintln!("Matching startup cleanup stage: membership teardown begin");
                        let result = lifecycle.stop_after_drain().await;
                        eprintln!(
                            "Matching startup cleanup stage: membership teardown complete ok={}",
                            result.is_ok()
                        );
                        if let Err(error) = result {
                            cleanup_errors.push(format!("stopping membership: {error}"));
                        }
                    }
                    if let Some(task) = matching_tchannel_task.take() {
                        task.abort();
                        if let Err(error) = task.await {
                            if !error.is_cancelled() {
                                cleanup_errors
                                    .push(format!("joining shared TChannel listener: {error}"));
                            }
                        }
                    }
                    if cleanup_errors.is_empty() {
                        if shutdown_during_start {
                            println!("shutting down");
                            return Ok(());
                        }
                        return Err(start_error.context("starting Matching Ringpop membership"));
                    }
                    anyhow::bail!(
                        "starting Matching Ringpop membership failed: {start_error:#}; cleanup also failed: {}",
                        cleanup_errors.join("; ")
                    );
                }
            }
            eprintln!("Matching startup: opening admission");
            matching_service.mark_started();
            if let Some(runtime) = matching_runtime.as_ref() {
                runtime.mark_started();
            }
            eprintln!("Matching startup stage: admission opened");
            let app = if run_matching {
                if matching_http_addr.is_some() {
                    app
                } else {
                    let app = app.merge(crate::thrift_matching::combined_router(
                        matching_service.clone(),
                    ));
                    if run_frontend {
                        app
                    } else {
                        app.merge(crate::thrift_matching::router(matching_service.clone()))
                    }
                }
            } else {
                app
            };
            let mut serving = tokio::task::JoinSet::new();
            if let Some(listener) = listener {
                serving.spawn(async move {
                    (
                        "HTTP API",
                        axum::serve(listener, app)
                            .await
                            .map_err(anyhow::Error::from),
                    )
                });
            }
            let (mut grpc_state, mut tchannel_state) = (grpc_state, tchannel_state);
            if run_frontend {
                if let Some(factory) = frontend_hook.take() {
                    let api = factory(FrontendHookContext {
                        state: state.clone(),
                        config: cfg.clone(),
                    })?;
                    grpc_state.workflow_api = Some(api.clone());
                    tchannel_state.workflow_api = Some(api);
                }
            }
            let frontend_workflow_api = tchannel_state.workflow_api.clone();
            let frontend_http_state = tchannel_state.clone();
            // The listener accepts Ringpop JOIN before provider bootstrap
            // starts. Use the final Frontend state, including its workflow
            // API hook, and deliberately omit the Matching handler.
            let (mut frontend_tchannel_task, mut frontend_tchannel_done) =
                if let (Some(listener), Some(provider)) = (
                    frontend_tchannel_listener.take(),
                    frontend_ringpop_provider.as_ref(),
                ) {
                    let handler = provider.handler();
                    let ringpop_state = tchannel_state.clone();
                    let (task, done) =
                        spawn_frontend_tchannel_listener(listener, ringpop_state, handler);
                    (Some(task), Some(done))
                } else {
                    (None, None)
                };
            if let Some(provider) = frontend_ringpop_provider.as_ref() {
                let start =
                    crate::matching_peer_provider::MatchingPeerProvider::start(provider.as_ref())
                        .await;
                if let Err(start_error) = start {
                    let cleanup = crate::matching_peer_provider::MatchingPeerProvider::stop(
                        provider.as_ref(),
                    )
                    .await;
                    let mut cleanup_errors = Vec::new();
                    if let Err(error) =
                        abort_and_join_frontend_tchannel(&mut frontend_tchannel_task).await
                    {
                        cleanup_errors.push(format!("stopping Frontend TChannel: {error:#}"));
                    }
                    if let Err(error) = cleanup {
                        cleanup_errors.push(format!("stopping Frontend membership: {error}"));
                    }
                    if let Some(lifecycle) = matching_membership_lifecycle.as_mut() {
                        if let Err(error) = lifecycle.withdraw().await {
                            cleanup_errors
                                .push(format!("withdrawing Matching membership: {error}"));
                        }
                    }
                    if let Some(runtime) = matching_runtime.as_mut() {
                        if let Err(error) = runtime.shutdown().await {
                            cleanup_errors.push(format!("stopping Matching runtime: {error:#}"));
                        }
                    }
                    if let Some(lifecycle) = matching_membership_lifecycle.as_mut() {
                        if let Err(error) = lifecycle.stop_after_drain().await {
                            cleanup_errors.push(format!("stopping Matching membership: {error}"));
                        }
                    }
                    if let Some(task) = matching_tchannel_task.take() {
                        task.abort();
                        if let Err(error) = task.await {
                            if !error.is_cancelled() {
                                cleanup_errors
                                    .push(format!("joining Matching TChannel listener: {error}"));
                            }
                        }
                    }
                    if let Some(metrics) = matching_metrics_runtime.as_mut() {
                        if let Err(error) = metrics.shutdown().await {
                            cleanup_errors.push(format!("stopping Matching metrics: {error:#}"));
                        }
                    }
                    if cleanup_errors.is_empty() {
                        return Err(anyhow::Error::new(start_error)
                            .context("starting Frontend Ringpop membership"));
                    }
                    anyhow::bail!(
                        "starting Frontend Ringpop failed: {start_error}; cleanup also failed: {}",
                        cleanup_errors.join("; ")
                    );
                }
            }
            if run_frontend {
                serving.spawn(async move {
                    (
                        "Frontend gRPC",
                        crate::grpc::serve(grpc_addr, grpc_state).await,
                    )
                });
                serving.spawn(async move {
                    (
                        "Frontend TChannel",
                        if let Some(done) = frontend_tchannel_done.take() {
                            done.await
                                .map_err(|error| {
                                    anyhow::anyhow!(
                                        "Frontend TChannel task ended without result: {error}"
                                    )
                                })
                                .and_then(|result| result)
                        } else {
                            crate::tchannel::serve(tchannel_addr, tchannel_state).await
                        },
                    )
                });
            }
            if let Some(addr) = frontend_http_addr {
                let http = frontend_rpc
                    .and_then(|rpc| rpc.http.as_ref())
                    .expect("configured Frontend HTTP address");
                let procedures = http.procedures.clone();
                let tls_mode = http.tls_mode.clone();
                let tls_enabled = http.tls.as_ref().is_some_and(|tls| tls.enabled);
                let tls_config = frontend_http_tls_config.clone();
                let http_state = frontend_http_state.clone();
                serving.spawn(async move {
                    let app = handlers::yarpc_http_router(http_state, procedures);
                    let result = if tls_mode.as_deref() == Some("enforced") && tls_enabled {
                        axum_server::bind_rustls(
                            addr,
                            tls_config.expect("validated enforced TLS configuration"),
                        )
                        .serve(app.into_make_service())
                        .await
                        .map_err(anyhow::Error::from)
                    } else if tls_mode.as_deref() == Some("permissive") && tls_enabled {
                        serve_matching_http_permissive(
                            addr,
                            app,
                            tls_config.expect("validated permissive TLS configuration"),
                        )
                        .await
                    } else {
                        match tokio::net::TcpListener::bind(addr).await {
                            Ok(listener) => axum::serve(listener, app)
                                .await
                                .map_err(anyhow::Error::from),
                            Err(error) => Err(anyhow::Error::from(error)),
                        }
                    };
                    ("Frontend HTTP", result)
                });
            }
            if run_history {
                serving.spawn(async move {
                    (
                        "History gRPC",
                        crate::grpc_internal::serve(history_addr, history_state).await,
                    )
                });
            }
            if run_matching {
                let matching_tchannel_done = matching_tchannel_done.take();
                serving.spawn(async move {
                    let result = if let Some(done) = matching_tchannel_done {
                        match done.await {
                            Ok(result) => result,
                            Err(error) => Err(anyhow::Error::new(error)),
                        }
                    } else {
                        crate::tchannel::serve_matching(
                            matching_tchannel_addr,
                            matching_tchannel_service,
                        )
                        .await
                    };
                    ("Matching TChannel/Ringpop", result)
                });
                let matching_grpc_service = matching_service.clone();
                serving.spawn(async move {
                    let result = if let Some(listener) = matching_grpc_listener.take() {
                        crate::grpc_matching::serve_with_listener_tls_or_no_identity(
                            listener,
                            matching_grpc_service,
                            matching_server_tls,
                            matching_server_tls_custom_incoming,
                        )
                        .await
                    } else {
                        crate::grpc_matching::serve_with_tls_or_no_identity(
                            matching_addr,
                            matching_grpc_service,
                            matching_server_tls,
                            matching_server_tls_custom_incoming,
                        )
                        .await
                    };
                    ("Matching gRPC", result)
                });
                if let Some(addr) = matching_http_addr {
                    let http = matching_rpc
                        .as_ref()
                        .and_then(|rpc| rpc.http.as_ref())
                        .expect("configured Matching HTTP address");
                    let procedures = http.procedures.clone();
                    let tls_mode = http.tls_mode.clone();
                    let tls_enabled = http.tls.as_ref().is_some_and(|tls| tls.enabled);
                    let tls_config = matching_http_tls_config.clone();
                    let http_service = matching_service.clone();
                    serving.spawn(async move {
                        let app = crate::thrift_matching::router_with_procedures(
                            http_service,
                            procedures,
                        );
                        let result = if tls_mode.as_deref() == Some("enforced") && tls_enabled {
                            axum_server::bind_rustls(
                                addr,
                                tls_config.expect("validated enforced TLS configuration"),
                            )
                            .serve(app.into_make_service())
                            .await
                            .map_err(anyhow::Error::from)
                        } else if tls_mode.as_deref() == Some("permissive") && tls_enabled {
                            serve_matching_http_permissive(
                                addr,
                                app,
                                tls_config.expect("validated permissive TLS configuration"),
                            )
                            .await
                        } else {
                            match tokio::net::TcpListener::bind(addr).await {
                                Ok(listener) => axum::serve(listener, app)
                                    .await
                                    .map_err(anyhow::Error::from),
                                Err(error) => Err(anyhow::Error::from(error)),
                            }
                        };
                        ("Matching HTTP", result)
                    });
                }
            }
            let (serving_result, signal_result) = tokio::select! {
                result = serving.join_next() => {
                    let result: anyhow::Result<()> = match result {
                        Some(Ok((name, Ok(())))) => Err(anyhow::anyhow!("{name} listener stopped unexpectedly")),
                        Some(Ok((name, Err(error)))) => Err(anyhow::anyhow!("{name} listener failed: {error:#}")),
                        Some(Err(error)) => Err(anyhow::anyhow!("listener task failed: {error}")),
                        None => Err(anyhow::anyhow!("all service listeners stopped")),
                    };
                    (Some(result), None)
                },
                signal = launcher_stop(&mut stop) => (None, Some(signal)),
                fatal = fatal_writer_rx.recv() => {
                    let fatal = fatal
                        .map(|cause| FatalExit::from_cause(&cause))
                        .unwrap_or_else(|| FatalExit::Sql("Matching writer fatal channel closed".into()));
                    (Some(Err(fatal.into_error())), None)
                },
            };
            let mut serving_shutdown_errors = Vec::new();
            let mut frontend_resources_stopped = false;
            shutdown_trace(&format!(
                "stop trigger received signal={} listener_or_fatal={}",
                signal_result.is_some(),
                serving_result.is_some()
            ));
            if frontend_lifecycle && run_frontend && state.begin_frontend_shutdown() {
                // Go Frontend changes RPC health before waiting for Ringpop/YARPC
                // failure detection, then rejects new calls and leaves the
                // final (at most one second) window for in-flight requests.
                let shutdown_drain = {
                    let overlay = state.admin.dynamic_config.lock().expect("admin lock");
                    let nanos = cadence_persistence::dynamic_config::duration(
                        overlay.property_values("frontend.shutdownDrainDuration"),
                        None,
                        0,
                    );
                    std::time::Duration::from_nanos(nanos.max(0) as u64)
                };
                let health_state = state.clone();
                let handler_state = state.clone();
                let limiter_state = state.clone();
                let resource_state = state.clone();
                cadence_service_core::frontend_lifecycle::shutdown(
                    shutdown_drain,
                    move || async move {
                        health_state
                            .frontend_shutting_down
                            .store(true, std::sync::atomic::Ordering::Release);
                        health_state
                            .frontend_ready
                            .store(false, std::sync::atomic::Ordering::Release);
                    },
                    move || async move {
                        handler_state.stop_frontend_handler();
                        if let Some(api) = frontend_workflow_api {
                            api.cancel_outstanding_polls().await;
                        }
                        handler_state.stop_frontend_admin_handler();
                    },
                    move || async move {
                        limiter_state.stop_frontend_limiters().await;
                    },
                    move || async move {
                        // Go closes the Frontend stop channel and stops its
                        // resource-owned timer/admin workers after the final
                        // request-drain window.
                        stop_background_workers(&resource_state, snapshot_task, timer_task).await;
                    },
                )
                .await;
                if let Some(provider) = frontend_ringpop_provider.as_ref() {
                    // Keep the shared listener serving while peers learn the
                    // Frontend's departure, then stop Ringpop before closing
                    // its JOIN endpoint.
                    if let Err(error) =
                        crate::matching_peer_provider::MatchingPeerProvider::self_evict(
                            provider.as_ref(),
                        )
                        .await
                    {
                        serving_shutdown_errors
                            .push(format!("withdrawing Frontend membership: {error}"));
                    }
                    if let Err(error) =
                        crate::matching_peer_provider::MatchingPeerProvider::stop(provider.as_ref())
                            .await
                    {
                        serving_shutdown_errors
                            .push(format!("stopping Frontend membership: {error}"));
                    }
                }
                // `cadence-frontend` is a dedicated Frontend process. Go
                // calls Resource.Stop immediately after the Frontend drain;
                // tear down its listener and TChannel resources here, before
                // any remaining shared-runtime membership cleanup.
                if !run_matching {
                    shutdown_trace("Frontend resource stop begin");
                    serving.abort_all();
                    while let Some(result) = serving.join_next().await {
                        match result {
                            Ok((name, Ok(()))) => serving_shutdown_errors.push(format!(
                                "{name} listener stopped unexpectedly during Frontend shutdown"
                            )),
                            Ok((name, Err(error))) => serving_shutdown_errors.push(format!(
                                "{name} listener failed during Frontend shutdown: {error:#}"
                            )),
                            Err(error) if error.is_cancelled() => {}
                            Err(error) => serving_shutdown_errors
                                .push(format!("joining Frontend listener task: {error}")),
                        }
                    }
                    if let Err(error) =
                        abort_and_join_frontend_tchannel(&mut frontend_tchannel_task).await
                    {
                        serving_shutdown_errors
                            .push(format!("stopping Frontend TChannel: {error:#}"));
                    }
                    if let Some(task) = matching_tchannel_task.take() {
                        task.abort();
                        let _ = task.await;
                    }
                    shutdown_trace("Frontend resource stop complete");
                    frontend_resources_stopped = true;
                }
            } else {
                stop_background_workers(&state, snapshot_task, timer_task).await;
                if let Some(provider) = frontend_ringpop_provider.as_ref() {
                    let _ = crate::matching_peer_provider::MatchingPeerProvider::self_evict(
                        provider.as_ref(),
                    )
                    .await;
                    if let Err(error) =
                        crate::matching_peer_provider::MatchingPeerProvider::stop(provider.as_ref())
                            .await
                    {
                        serving_shutdown_errors
                            .push(format!("stopping Frontend membership: {error}"));
                    }
                }
            }
            let mut fatal_writer = serving_result
                .as_ref()
                .and_then(|result| result.as_ref().err())
                .and_then(FatalExit::from_error);
            // On a signal, or after one listener exits, the remaining listener
            // tasks stay active while membership withdraws and Matching drains.
            let withdrawal = if let Some(lifecycle) = matching_membership_lifecycle.as_mut() {
                eprintln!("Matching shutdown stage: membership withdrawal begin");
                let result = lifecycle.withdraw().await.map_err(anyhow::Error::new);
                eprintln!(
                    "Matching shutdown stage: membership withdrawal complete ok={}",
                    result.is_ok()
                );
                result
            } else {
                Ok(())
            };
            let shutdown = if let Some(runtime) = matching_runtime.as_mut() {
                eprintln!("Matching shutdown stage: Matching runtime shutdown begin");
                let result = runtime.shutdown().await;
                eprintln!(
                    "Matching shutdown stage: Matching runtime shutdown complete ok={}",
                    result.is_ok()
                );
                result
            } else {
                Ok(())
            };
            // Runtime shutdown evicts before draining and stops Matching's
            // handler/store after the drain. Only then remove the membership
            // watcher and destroy the shared Ringpop node.
            let membership_shutdown =
                if let Some(lifecycle) = matching_membership_lifecycle.as_mut() {
                    eprintln!("Matching shutdown stage: membership teardown begin");
                    let result = lifecycle
                        .stop_after_drain()
                        .await
                        .map_err(anyhow::Error::new);
                    eprintln!(
                        "Matching shutdown stage: membership teardown complete ok={}",
                        result.is_ok()
                    );
                    result
                } else {
                    Ok(())
                };
            if !frontend_resources_stopped {
                shutdown_trace("listener abort begin");
                serving.abort_all();
                while let Some(result) = serving.join_next().await {
                    match result {
                        Ok((name, Ok(()))) => serving_shutdown_errors
                            .push(format!("{name} listener stopped unexpectedly during drain")),
                        Ok((name, Err(error))) => {
                            serving_shutdown_errors
                                .push(format!("{name} listener failed during drain: {error:#}"));
                        }
                        Err(error) if error.is_cancelled() => {}
                        Err(error) => {
                            serving_shutdown_errors.push(format!("joining listener task: {error}"))
                        }
                    }
                }
                shutdown_trace("listener join complete");
                if let Err(error) =
                    abort_and_join_frontend_tchannel(&mut frontend_tchannel_task).await
                {
                    serving_shutdown_errors.push(format!("stopping Frontend TChannel: {error:#}"));
                }
                if let Some(task) = matching_tchannel_task.take() {
                    task.abort();
                    let _ = task.await;
                }
                shutdown_trace("tchannel abort complete");
            }
            // Runtime shutdown joins every writer actor after stopping its
            // owners, so no SQL fatal notification can arrive after this
            // final sample. Keep the sample after listener teardown to catch
            // a notification that was queued while drain was in progress.
            if fatal_writer.is_none() {
                fatal_writer = fatal_writer_rx
                    .try_recv()
                    .ok()
                    .map(|cause| FatalExit::from_cause(&cause));
            }
            let mut shutdown_errors = Vec::new();
            if let Some(Err(error)) = serving_result {
                shutdown_errors.push(format!("serving Matching cluster: {error:#}"));
            }
            shutdown_errors.extend(serving_shutdown_errors);
            if let Some(Err(error)) = signal_result {
                shutdown_errors.push(format!("waiting for shutdown signal: {error:#}"));
            }
            if let Err(error) = withdrawal {
                // Go's Service.Stop discards EvictSelf's error.
                eprintln!("withdrawing Matching membership failed: {error:#}");
            }
            if let Err(error) = shutdown {
                shutdown_errors.push(format!("stopping Matching runtime: {error:#}"));
            }
            if let Err(error) = membership_shutdown {
                shutdown_errors.push(format!("stopping Matching membership: {error:#}"));
            }
            if let Some(metrics) = matching_metrics_runtime.as_mut() {
                // Go's tally reporters swallow sink write errors, so an
                // unreachable metrics sink must not fail the shutdown.
                shutdown_trace("metrics flush begin");
                let flushed = metrics.shutdown().await;
                shutdown_trace("metrics flush complete");
                if let Err(error) = flushed {
                    eprintln!("flushing Matching metrics failed: {error:#}");
                }
            }
            if !shutdown_errors.is_empty() {
                if let Some(fatal) = fatal_writer {
                    return Err(fatal.into_error());
                }
                anyhow::bail!("Matching shutdown failed: {}", shutdown_errors.join("; "));
            }
            if let Some(fatal) = fatal_writer {
                return Err(fatal.into_error());
            }
            println!("shutting down");
        }
        Command::Version => {
            println!("cadence-server (rust) {}", cadence_api::API_COMPAT_VERSION);
        }
        Command::CheckConfig => {
            let config = config.ok_or_else(|| anyhow::anyhow!("--config is required"))?;
            let cfg = config::Config::from_file(&config)?;
            cfg.validate()?;
            cfg.persistence.validate_go().map_err(anyhow::Error::msg)?;
            println!("config OK: {}", config);
        }
    }
    Ok(())
}

#[derive(Debug, Clone, thiserror::Error)]
#[error("fatal SQL Matching writer persistence error: {0}")]
pub struct SqlMatchingWriterFatal(pub String);

/// Go `task_reader.go` `logger.Fatal` on an ackManager invariant violation.
#[derive(Debug, Clone, thiserror::Error)]
#[error("fatal Matching task reader invariant error: {0}")]
pub struct MatchingReaderFatal(pub String);

/// Rendered fatal cause the launcher re-emits after graceful shutdown.
enum FatalExit {
    Sql(String),
    Reader(String),
}

impl FatalExit {
    fn from_cause(cause: &crate::matching_fatal::MatchingFatal) -> Self {
        match cause {
            crate::matching_fatal::MatchingFatal::SqlRunId(_)
            | crate::matching_fatal::MatchingFatal::SqlRunIdBytes(_) => {
                Self::Sql(cause.to_string())
            }
            crate::matching_fatal::MatchingFatal::ReaderInvariant(detail) => {
                Self::Reader(detail.clone())
            }
        }
    }
    fn from_error(error: &anyhow::Error) -> Option<Self> {
        if let Some(fatal) = error.downcast_ref::<MatchingReaderFatal>() {
            return Some(Self::Reader(fatal.0.clone()));
        }
        error
            .downcast_ref::<SqlMatchingWriterFatal>()
            .map(|fatal| Self::Sql(fatal.0.clone()))
    }
    fn into_error(self) -> anyhow::Error {
        match self {
            Self::Sql(detail) => anyhow::Error::new(SqlMatchingWriterFatal(detail)),
            Self::Reader(detail) => anyhow::Error::new(MatchingReaderFatal(detail)),
        }
    }
}

#[cfg(test)]
mod native_fatal_exit_tests {
    use super::*;

    #[test]
    fn native_writer_and_reader_share_the_launcher_fatal_path() {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let sinks = crate::matching_fatal::native_fatal_sinks(sender);
        let raw = cadence_common::go_string::GoString::from(&b"run\xff"[..]);
        (sinks.writer.unwrap())(cadence_persistence::matching_blob::SqlRunIdBytesError {
            raw: raw.clone(),
            message: "invalid UUID".into(),
        });
        let cause = receiver.try_recv().unwrap();
        assert!(
            matches!(&cause, crate::matching_fatal::MatchingFatal::SqlRunIdBytes(error) if error.raw == raw)
        );
        assert!(FatalExit::from_cause(&cause)
            .into_error()
            .downcast_ref::<SqlMatchingWriterFatal>()
            .is_some());

        (sinks.reader.unwrap())("duplicate task ID".into());
        let cause = receiver.try_recv().unwrap();
        let error = FatalExit::from_cause(&cause).into_error();
        assert_eq!(
            error.downcast_ref::<MatchingReaderFatal>().unwrap().0,
            "duplicate task ID"
        );
    }
}

#[cfg(test)]
mod frontend_tchannel_task_tests {
    use super::*;

    #[tokio::test]
    async fn aborting_serving_wrapper_then_joining_listener_releases_bound_port() {
        use crate::ringpop_tchannel::{RingpopHandler, RingpopResponse};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let handler = RingpopHandler::new(|_, _, _| async {
            Ok(RingpopResponse {
                headers: None,
                body: b"{}".to_vec(),
            })
        });
        let (listener_task, done) =
            spawn_frontend_tchannel_listener(listener, handlers::AppState::default(), handler);

        // This wrapper mirrors the serving JoinSet waiter. Cancelling it drops
        // only the result receiver; the separately owned listener remains
        // bound until the lifecycle owner explicitly aborts and joins it.
        let wrapper = tokio::spawn(async move {
            let _ = done.await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        wrapper.abort();
        let _ = wrapper.await;
        assert!(tokio::net::TcpListener::bind(address).await.is_err());

        let mut listener_task = Some(listener_task);
        abort_and_join_frontend_tchannel(&mut listener_task)
            .await
            .unwrap();
        assert!(listener_task.is_none());
        let rebound = tokio::net::TcpListener::bind(address).await.unwrap();
        drop(rebound);
    }
}

#[cfg(test)]
mod matching_http_listener_tests {
    use super::*;
    #[tokio::test]
    async fn http_mutual_tls_and_permissive_round_trips() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let mut params = rcgen::CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let ca = params.self_signed(&ca_key).unwrap();
        let issue = || {
            let key = rcgen::KeyPair::generate().unwrap();
            let cert = rcgen::CertificateParams::new(vec!["localhost".into()])
                .unwrap()
                .signed_by(&key, &ca, &ca_key)
                .unwrap();
            (cert, key)
        };
        let (cert, key) = issue();
        let write = |name: &str, data: String| {
            let path = dir.path().join(name);
            std::fs::write(&path, data).unwrap();
            path.to_string_lossy().into_owned()
        };
        let mut http = config::HttpConfig {
            tls_mode: Some("permissive".into()),
            tls: Some(config::TlsConfig {
                enabled: true,
                cert_file: write("cert", cert.pem()),
                key_file: write("key", key.serialize_pem()),
                ca_files: vec![write("ca", ca.pem())],
                require_client_auth: true,
                enable_host_verification: true,
                server_name: "ignored-on-server".into(),
                ssl_mode: "ignored-for-rpc".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        for mode in ["permissive", "enforced"] {
            http.tls_mode = Some(mode.into());
            let tls = matching_http_tls(&http).await.unwrap().unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            drop(listener);
            let app = axum::Router::new().route("/", axum::routing::get(|| async { "ok" }));
            let task = tokio::spawn(async move {
                if mode == "permissive" {
                    serve_matching_http_permissive(addr, app, tls).await
                } else {
                    axum_server::bind_rustls(addr, tls)
                        .serve(app.into_make_service())
                        .await
                        .map_err(anyhow::Error::from)
                }
            });
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            let tcp = loop {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "HTTP listener did not start"
                );
                match tokio::net::TcpStream::connect(addr).await {
                    Ok(tcp) => break tcp,
                    Err(_) => tokio::task::yield_now().await,
                }
            };
            async fn request<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
                mut stream: S,
            ) -> bool {
                if stream
                    .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .await
                    .is_err()
                {
                    return false;
                }
                let mut response = Vec::new();
                matches!(
                    tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        stream.read_to_end(&mut response)
                    )
                    .await,
                    Ok(Ok(_))
                ) && response.starts_with(b"HTTP/1.1 200")
            }
            assert_eq!(request(tcp).await, mode == "permissive");
            let mut roots = rustls::RootCertStore::empty();
            roots.add(ca.der().clone()).unwrap();
            for identity in ["trusted", "absent", "untrusted"] {
                let builder = rustls::ClientConfig::builder().with_root_certificates(roots.clone());
                let client = if identity != "absent" {
                    let (cert, key) = if identity == "trusted" {
                        issue()
                    } else {
                        let key = rcgen::KeyPair::generate().unwrap();
                        let cert = rcgen::CertificateParams::new(vec!["rogue".into()])
                            .unwrap()
                            .self_signed(&key)
                            .unwrap();
                        (cert, key)
                    };
                    builder
                        .with_client_auth_cert(
                            vec![cert.der().clone()],
                            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
                        )
                        .unwrap()
                } else {
                    builder.with_no_client_auth()
                };
                let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
                let connection = tokio_rustls::TlsConnector::from(std::sync::Arc::new(client))
                    .connect("localhost".try_into().unwrap(), tcp)
                    .await;
                let success = match connection {
                    Ok(stream) => request(stream).await,
                    Err(_) => false,
                };
                assert_eq!(success, identity == "trusted", "{identity}");
            }
            task.abort();
            let _ = task.await;
        }
        http.tls_mode = Some("disabled".into());
        assert!(matching_http_tls(&http).await.unwrap().is_none());
        http.tls.as_mut().unwrap().ca_files = vec![write("empty-ca", "not a certificate".into())];
        assert!(matching_http_tls(&http).await.unwrap().is_none());
        http.tls.as_mut().unwrap().ca_file = "/missing-http-ca".into();
        assert!(matching_http_tls(&http)
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("CA file"));
    }

    #[test]
    fn history_outbound_selector_uses_last_unfiltered_global_value() {
        use cadence_api::{
            admin::{DynamicConfigFilter, DynamicConfigValue},
            enums::EncodingType,
            types::DataBlob,
        };

        let overlay = std::sync::Arc::new(std::sync::Mutex::new(
            crate::admin::DynamicConfigOverlay::default(),
        ));
        let selected = || dynamic_bool_property(overlay.clone(), "system.enableGRPCOutbound", true);
        assert!(selected(), "Go defaults outbound RPCs to gRPC");
        assert_eq!(
            history_named_port(selected()),
            crate::matching_history_peer_resolver::NamedPort::Grpc
        );

        let json = |value: &[u8]| Some(DataBlob::new(EncodingType::JSON, value.to_vec()));
        let constrained = |value: &[u8]| DynamicConfigValue {
            value: json(value),
            filters: vec![DynamicConfigFilter {
                name: "domainName".into(),
                value: json(b"\"filtered-domain\""),
            }],
        };
        overlay.lock().unwrap().update(
            false,
            "system.enableGRPCOutbound",
            vec![
                DynamicConfigValue {
                    value: json(b"false"),
                    filters: vec![],
                },
                constrained(b"true"),
            ],
        );
        assert!(
            !selected(),
            "a domain-filtered value is not the startup selector"
        );
        assert_eq!(
            history_named_port(selected()),
            crate::matching_history_peer_resolver::NamedPort::Tchannel
        );

        overlay.lock().unwrap().update(
            false,
            "system.enableGRPCOutbound",
            vec![
                DynamicConfigValue {
                    value: json(b"true"),
                    filters: vec![],
                },
                DynamicConfigValue {
                    value: json(b"false"),
                    filters: vec![],
                },
                constrained(b"true"),
            ],
        );
        assert!(
            !selected(),
            "the last unfiltered global value selects TChannel"
        );
        assert_eq!(
            history_named_port(selected()),
            crate::matching_history_peer_resolver::NamedPort::Tchannel
        );
    }

    #[tokio::test(start_paused = true)]
    async fn tls_handshake_timeout_is_injectable() {
        use tokio::io::AsyncWriteExt;

        crate::grpc_tls::install_tls_crypto_provider();
        let config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_cert_resolver(std::sync::Arc::new(NoServerCertificate));
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepting = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            accept_matching_tls(acceptor, stream, std::time::Duration::from_millis(10))
                .await
                .unwrap_err()
                .kind()
        });
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        client
            .write_all(&[0x16, 0x03, 0x03, 0x00, 0x01])
            .await
            .unwrap();
        assert_eq!(accepting.await.unwrap(), std::io::ErrorKind::TimedOut);
    }

    #[test]
    fn rpc_listener_parses_both_address_families_and_preserves_defaults() {
        for (yaml, expected) in [
            ("{}", "0.0.0.0:7833"),
            ("bindOnLocalHost: true", "127.0.0.1:7833"),
            ("bindOnIP: 127.0.0.2", "127.0.0.2:7833"),
            ("bindOnIP: '::1'", "[::1]:7833"),
            ("bindOnIP: '::'", "[::]:7833"),
        ] {
            let rpc: config::RpcConfig = serde_yaml::from_str(yaml).unwrap();
            let addr = std::net::SocketAddr::new(rpc_bind_ip(Some(&rpc)).unwrap(), 7833);
            assert_eq!(addr.to_string(), expected);
        }
        assert_eq!(rpc_bind_ip(None).unwrap(), std::net::Ipv4Addr::UNSPECIFIED);
        for yaml in [
            "bindOnIP: invalid",
            "bindOnIP: '::1'\nbindOnLocalHost: true",
        ] {
            let rpc: config::RpcConfig = serde_yaml::from_str(yaml).unwrap();
            assert!(rpc_bind_ip(Some(&rpc)).is_err());
        }
    }

    #[tokio::test]
    async fn rpc_listener_binds_ipv4_and_ipv6_loopback() {
        for ip in ["127.0.0.1", "::1"] {
            let rpc: config::RpcConfig =
                serde_yaml::from_str(&format!("bindOnIP: '{ip}'")).unwrap();
            let addr = std::net::SocketAddr::new(rpc_bind_ip(Some(&rpc)).unwrap(), 0);
            let listener = match tokio::net::TcpListener::bind(addr).await {
                Ok(listener) => listener,
                Err(err)
                    if addr.is_ipv6()
                        && matches!(
                            err.kind(),
                            std::io::ErrorKind::AddrNotAvailable | std::io::ErrorKind::Unsupported
                        ) =>
                {
                    eprintln!("IPv6 unavailable: {err}");
                    continue;
                }
                Err(err) => panic!("bind {addr}: {err}"),
            };
            let bound = listener.local_addr().unwrap();
            assert_eq!(bound.ip(), addr.ip());
            let client = tokio::net::TcpStream::connect(bound).await.unwrap();
            let (_, peer) = listener.accept().await.unwrap();
            assert_eq!(peer, client.local_addr().unwrap());
        }
    }

    #[test]
    fn configured_listener_uses_bind_policy() {
        let rpc: config::RpcConfig =
            serde_yaml::from_str("bindOnLocalHost: true\nhttp: {port: 8801}").unwrap();
        assert_eq!(
            rpc_http_listen_addr(&rpc).unwrap().unwrap().to_string(),
            "127.0.0.1:8801"
        );
    }
    #[tokio::test]
    async fn rejects_invalid_configuration_and_detects_enabled_tls() {
        let rpc: config::RpcConfig = serde_yaml::from_str("http: {port: 0}").unwrap();
        assert!(rpc_http_listen_addr(&rpc)
            .unwrap_err()
            .to_string()
            .contains("HTTP port is not set"));
        let tls: config::HttpConfig = serde_yaml::from_str("tls: {enabled: true}").unwrap();
        assert!(matching_http_tls(&tls).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn validates_tls_mode_and_certificate_configuration() {
        let enforced_without_tls: config::HttpConfig =
            serde_yaml::from_str("TLSMode: enforced").unwrap();
        assert!(matching_http_tls(&enforced_without_tls)
            .await
            .unwrap()
            .is_none());
        let enforced_with_tls_disabled: config::HttpConfig =
            serde_yaml::from_str("TLSMode: enforced\ntls: {enabled: false}").unwrap();
        assert!(matching_http_tls(&enforced_with_tls_disabled)
            .await
            .unwrap()
            .is_none());
        let permissive_without_tls: config::HttpConfig =
            serde_yaml::from_str("TLSMode: permissive").unwrap();
        assert!(matching_http_tls(&permissive_without_tls)
            .await
            .unwrap()
            .is_none());

        let uppercase: config::HttpConfig = serde_yaml::from_str(
            "TLSMode: Enforced\ntls: {enabled: true, certFile: cert, keyFile: key}",
        )
        .unwrap();
        assert!(matching_http_tls(&uppercase)
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("unknown TLSMode"));
        let empty: config::HttpConfig = serde_yaml::from_str("TLSMode: ''").unwrap();
        assert!(matching_http_tls(&empty)
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("unknown TLSMode"));

        let permissive: config::HttpConfig = serde_yaml::from_str(
            "TLSMode: permissive\ntls: {enabled: true, certFile: cert, keyFile: key}",
        )
        .unwrap();
        assert!(matching_http_tls(&permissive)
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("loading Matching HTTP TLS certificate/key"));

        let missing_cert: config::HttpConfig =
            serde_yaml::from_str("TLSMode: enforced\ntls: {enabled: true, keyFile: key}").unwrap();
        assert!(matching_http_tls(&missing_cert).await.unwrap().is_some());

        let invalid_cert = tempfile::NamedTempFile::new().unwrap();
        let invalid_key = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(invalid_cert.path(), b"not a certificate").unwrap();
        std::fs::write(invalid_key.path(), b"not a key").unwrap();
        let invalid_pair: config::HttpConfig = serde_yaml::from_str(&format!(
            "TLSMode: enforced\ntls: {{enabled: true, certFile: {:?}, keyFile: {:?}}}",
            invalid_cert.path().to_string_lossy(),
            invalid_key.path().to_string_lossy(),
        ))
        .unwrap();
        assert!(matching_http_tls(&invalid_pair)
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("loading Matching HTTP TLS certificate/key"));
    }
}

/// Keeps the Frontend-only domain cache alive for the process lifetime (its
/// refresh worker holds only a `Weak`).
static FRONTEND_DOMAIN_CACHE: std::sync::OnceLock<
    std::sync::Arc<crate::matching_domain_cache::MatchingDomainCache>,
> = std::sync::OnceLock::new();

pub fn operational_config_settings(
    duration: impl Fn(&str, std::time::Duration) -> std::time::Duration,
    integer: impl Fn(&str, i64) -> i64,
) -> cadence_persistence::config_store::ClientConfig {
    use std::time::Duration;

    let default = Duration::from_secs(2);
    cadence_persistence::isolation_group_store::validated(
        cadence_persistence::config_store::ClientConfig {
            poll_interval: duration("system.operationalConfigStorePollInterval", default),
            update_retry_attempts: integer("system.operationalConfigStoreUpdateRetryAttempts", 1)
                as i32,
            fetch_timeout: duration("system.operationalConfigStoreFetchTimeout", default),
            update_timeout: duration("system.operationalConfigStoreUpdateTimeout", default),
        },
    )
}

async fn start_operational_config_store(
    overlay: std::sync::Arc<std::sync::Mutex<crate::admin::DynamicConfigOverlay>>,
    task_store: std::sync::Arc<dyn cadence_persistence::matching_task_store::MatchingTaskStore>,
    config: cadence_persistence::config_store::ClientConfig,
) -> anyhow::Result<tokio::task::JoinSet<()>> {
    use cadence_persistence::config_store as store;
    use std::sync::Arc;

    let fetch: store::ConfigRowFetcher = {
        let task_store = task_store.clone();
        Arc::new(move |row_type| task_store.fetch_latest_config(row_type))
    };
    let write: store::ConfigRowWriter =
        Arc::new(move |row_type, row| task_store.insert_config(row_type, row));
    let mut tasks = tokio::task::JoinSet::new();
    // Go calls startUpdate from NewConfigStoreClient and again from resource.Start.
    // Both tickers remain active until resource shutdown.
    for _ in 0..2 {
        let client = {
            let fetch = fetch.clone();
            let config = config.clone();
            tokio::task::spawn_blocking(move || {
                store::ConfigStoreClient::for_row_type(
                    &config,
                    fetch,
                    store::CONFIG_TYPE_OPERATIONAL_DYNAMIC_CONFIG,
                )
            })
            .await?
            .map_err(|error| {
                anyhow::anyhow!("creating operational dynamic config store: {error}")
            })?
        };
        let snapshot = client.snapshot().unwrap_or_default();
        {
            let mut current = overlay.lock().expect("admin lock");
            if tasks.is_empty() {
                current.attach_operational_store(
                    crate::admin::StoreBinding {
                        fetch: fetch.clone(),
                        write: write.clone(),
                        update_retry_attempts: config.update_retry_attempts,
                        version: 0,
                        schema_version: 0,
                    },
                    &snapshot,
                    config.fetch_timeout,
                    config.update_timeout,
                );
            } else {
                current.refresh_operational_store(&snapshot);
            }
        }
        let client = Arc::new(client);
        let overlay = overlay.clone();
        tasks.spawn(async move {
            let period = client.poll_interval();
            let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let client = client.clone();
                match tokio::task::spawn_blocking(move || {
                    client.update().map(|()| client.snapshot())
                })
                .await
                {
                    Ok(Ok(Some(snapshot))) => overlay
                        .lock()
                        .expect("admin lock")
                        .refresh_operational_store(&snapshot),
                    Ok(Ok(None)) => {}
                    Ok(Err(error)) => {
                        eprintln!("Failed to update operational dynamic config: {error}")
                    }
                    Err(error) => eprintln!("operational dynamic config update task: {error}"),
                }
            }
        });
    }
    Ok(tasks)
}

/// Go `DefaultDomainCache.Start` + `refreshLoop` for a Frontend-only process:
/// periodic (10s) metadata-first domain refresh feeding the Frontend store.
fn start_frontend_domain_refresh(
    source: std::sync::Arc<dyn crate::matching_domain_cache::DomainMetadataSource>,
    domains: cadence_persistence::InMemoryDomainStore,
) {
    use crate::matching_domain_cache as dc;
    if FRONTEND_DOMAIN_CACHE.get().is_some() {
        return;
    }
    let cache = std::sync::Arc::new(dc::MatchingDomainCache::new(source));
    let changed: dc::DomainChangeCallback =
        std::sync::Arc::new(move |entries| domains.sync_matching_metadata(entries));
    let prepare: dc::PrepareCallback = std::sync::Arc::new(|| {});
    let catch_up: dc::CatchUpCallback = std::sync::Arc::new(|entries, _prepare, changed| {
        if !entries.is_empty() {
            changed(entries);
        }
    });
    cache.register_callback("frontend-domain-store", catch_up, prepare, changed);
    if let Err(error) = cache.start() {
        eprintln!("warning: starting Frontend domain cache refresh: {error}");
        return;
    }
    let _ = FRONTEND_DOMAIN_CACHE.set(cache);
}
