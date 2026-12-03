//! Worker Ringpop membership shared by the replicator and the scanners
//! (Go `resource.Resource` membership resolver; one per process).
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use cadence_matching::matching_peer_provider::MatchingPeerProvider;
use cadence_matching::matching_ringpop_provider::MatchingRingpopProvider;
use tokio::sync::OnceCell;

/// Ringpop service name of the worker role.
pub const WORKER_SERVICE: &str = "cadence-worker";

static PROVIDER: OnceCell<Arc<MatchingRingpopProvider>> = OnceCell::const_new();

/// Join Ringpop as `cadence-worker` once per process and return the provider.
pub async fn provider(svc: &cadence_service_core::config::Config) -> anyhow::Result<Arc<MatchingRingpopProvider>> {
    PROVIDER
        .get_or_try_init(|| async {
            let rpc = svc.services.get("worker").map(|s| s.rpc.clone()).unwrap_or_default();
            let ip: IpAddr = if rpc.bind_on_ip.is_empty() { "127.0.0.1".parse()? } else { rpc.bind_on_ip.parse()? };
            let port = if rpc.port > 0 { rpc.port } else { 7939 };
            let grpc_port = if rpc.grpc_port > 0 { rpc.grpc_port } else { 7839 };
            let addr = SocketAddr::new(ip, port);
            let provider =
                Arc::new(MatchingRingpopProvider::new(svc.ringpop.clone(), WORKER_SERVICE, addr, grpc_port)?);
            let handler = provider.handler();
            tokio::spawn(async move {
                if let Err(e) = cadence_matching::tchannel::serve_ringpop(addr, handler).await {
                    eprintln!("worker ringpop listener stopped: {e}");
                }
            });
            provider.start().await.map_err(|e| anyhow::anyhow!("starting worker Ringpop membership: {e}"))?;
            Ok(provider)
        })
        .await
        .cloned()
}

/// Go history client routing: workflow ID -> shard -> owning History host
/// (gRPC port), resolved over the worker's Ringpop view.
pub async fn history_resolver(
    svc: &cadence_service_core::config::Config,
) -> anyhow::Result<Arc<cadence_matching::matching_history_peer_resolver::MatchingHistoryPeerResolver>> {
    let provider = provider(svc).await?;
    let membership = Arc::new(cadence_matching::matching_history_membership::RingpopHistoryMembership::new(
        Arc::new(provider.node().clone()),
    ));
    Ok(Arc::new(cadence_matching::matching_history_peer_resolver::MatchingHistoryPeerResolver::new(
        svc.persistence.num_history_shards.max(1) as u32,
        cadence_matching::matching_history_peer_resolver::NamedPort::Grpc,
        membership,
    )?))
}
