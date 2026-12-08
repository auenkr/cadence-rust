//! Go worker `membership.Resolver` for the `cadence-worker` ring: the worker
//! joins Ringpop on its TChannel port (Go `rpc.port`, default 7939) with the
//! `serviceName=cadence-worker` label, and `lookup_n` is Go `LookupN`.
//!
//! When Ringpop cannot start (no `ringpop` config, bind failure, bootstrap
//! failure) startup aborts, as Go `resource.Start` does.

use std::sync::Arc;

use cadence_common::membership::{Host, Ring};
use cadence_matching::matching_peer_provider::MatchingPeerProvider;
use cadence_matching::matching_ringpop_provider::MatchingRingpopProvider;

pub const WORKER_SERVICE: &str = "cadence-worker";

pub struct WorkerMembership {
    provider: MatchingRingpopProvider,
    listener: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl WorkerMembership {
    /// Go `HostInfo.Identity()` of this process.
    pub fn local_identity(&self) -> &str {
        self.provider.local_identity()
    }

    /// Go `Resolver.LookupN(service.Worker, key, n)`; an empty ring is Go
    /// `ErrInsufficientHosts`.
    pub fn lookup_n(&self, key: &str, n: usize) -> Result<Vec<Host>, String> {
        let snapshot = self.provider.snapshot();
        let ring = Ring::new(
            snapshot
                .members
                .iter()
                .filter_map(|m| m.matching_host(WORKER_SERVICE)),
        );
        let hosts: Vec<Host> = ring.lookup_n(key, n).into_iter().cloned().collect();
        if hosts.is_empty() {
            return Err("not enough hosts to serve the request".into());
        }
        Ok(hosts)
    }

    /// Go `Resolver.MemberCount(service.Worker)`.
    #[allow(clippy::result_unit_err)]
    pub fn member_count(&self) -> Result<usize, ()> {
        let snapshot = self.provider.snapshot();
        Ok(snapshot
            .members
            .iter()
            .filter(|m| m.matching_host(WORKER_SERVICE).is_some())
            .count())
    }

    /// Go `Resolver.Subscribe`: fires on every ring membership change.
    pub async fn subscribe(
        &self,
    ) -> Option<
        tokio::sync::broadcast::Receiver<cadence_matching::matching_peer_provider::PeerChange>,
    > {
        self.provider.subscribe(WORKER_SERVICE).await.ok()
    }
}

fn bind_ip(
    rpc: Option<&cadence_service_core::config::RpcConfig>,
) -> anyhow::Result<std::net::IpAddr> {
    match rpc {
        Some(r) if r.bind_on_local_host && !r.bind_on_ip.is_empty() => {
            anyhow::bail!("bindOnLocalHost and bindOnIP are mutually exclusive")
        }
        Some(r) if r.bind_on_local_host => Ok(std::net::Ipv4Addr::LOCALHOST.into()),
        Some(r) if !r.bind_on_ip.is_empty() => Ok(r.bind_on_ip.parse()?),
        _ => Ok(std::net::Ipv4Addr::UNSPECIFIED.into()),
    }
}

/// Join Ringpop before starting the worker modules; keep the listener alive
/// during bootstrap and release it after the provider has stopped.
pub async fn start(
    svc: &cadence_service_core::config::Config,
) -> anyhow::Result<Arc<WorkerMembership>> {
    let rpc = svc.services.get("worker").map(|s| &s.rpc);
    let ip = bind_ip(rpc)?;
    let port = rpc.map(|r| r.port).filter(|p| *p > 0).unwrap_or(7939);
    let grpc_port = rpc.map(|r| r.grpc_port).filter(|p| *p > 0).unwrap_or(7839);
    let listener = tokio::net::TcpListener::bind(std::net::SocketAddr::new(ip, port)).await?;
    let provider = MatchingRingpopProvider::new(
        svc.ringpop.clone(),
        WORKER_SERVICE,
        listener.local_addr()?,
        grpc_port,
    )
    .map_err(|e| anyhow::anyhow!("{}", e.0))?;
    let handler = provider.handler();
    let listener = tokio::spawn(async move {
        if let Err(e) = cadence_matching::tchannel::serve_ringpop_listener(listener, handler).await
        {
            eprintln!("worker ringpop listener stopped: {e}");
        }
    });
    let membership = Arc::new(WorkerMembership {
        provider,
        listener: tokio::sync::Mutex::new(Some(listener)),
    });
    if let Err(e) = membership.provider.start().await {
        membership.stop().await;
        anyhow::bail!("fail to start worker membership: {}", e.0);
    }
    eprintln!("worker joined ringpop as {}", membership.local_identity());
    Ok(membership)
}

impl WorkerMembership {
    pub async fn stop(&self) {
        if let Err(e) = self.provider.stop().await {
            eprintln!("fail to stop worker membership: {}", e.0);
        }
        if let Some(listener) = self.listener.lock().await.take() {
            listener.abort();
            let _ = listener.await;
        }
    }

    /// Go history client routing: workflow ID -> shard -> owning History host.
    pub fn history_resolver(
        &self,
        num_history_shards: i32,
    ) -> anyhow::Result<
        Arc<cadence_matching::matching_history_peer_resolver::MatchingHistoryPeerResolver>,
    > {
        let membership = Arc::new(
            cadence_matching::matching_history_membership::RingpopHistoryMembership::new(Arc::new(
                self.provider.node().clone(),
            )),
        );
        Ok(Arc::new(
            cadence_matching::matching_history_peer_resolver::MatchingHistoryPeerResolver::new(
                num_history_shards.max(1) as u32,
                cadence_matching::matching_history_peer_resolver::NamedPort::Grpc,
                membership,
            )?,
        ))
    }
}
