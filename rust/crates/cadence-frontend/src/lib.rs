//! Rust Frontend service entry point and handler skeleton.
//!
//! The public transport/API registration currently reuses the shared server
//! runtime used by the Rust Matching binary. Frontend workflow behavior is
//! split by Go's original API domains so implementation can proceed module by
//! module without changing the wire surface.

pub mod archive_readers;
mod async_history;
#[cfg(feature = "kafka")]
pub mod async_kafka;
#[cfg(feature = "kafka")]
pub mod async_kafka_tls;
pub mod async_publisher;
pub mod async_queue;
pub mod hop_trace;
pub use cadence_service_core::cloud_store;
pub mod config;
pub mod domain_guard;
pub mod es_query;
pub mod es_visibility;
pub mod global_ratelimit;
pub mod grpc_outbound;
pub mod handler_admin;
pub mod handler_admin_history;
pub mod handler_batch;
pub mod handler_domain;
pub mod handler_schedule;
pub mod handler_workflow;
pub mod handler_workflow_async;
pub mod handler_workflow_history;
pub mod history_client;
pub mod lifecycle;
pub mod matching_client;
pub mod matching_task_list_backend;
pub mod oauth_authorizer;
pub mod pinot_visibility;
pub mod production_hooks;
pub mod request_validator;
pub mod search_attr_validator;
pub mod workflow_backend;
pub mod workflow_export;
pub mod workflow_matching;
pub mod workflow_visibility;
pub use cadence_service_core::scheduler_wire;
pub mod wrappers;

/// Service name as used by `--services` and the Go service registry.
pub const SERVICE_NAME: &str = "frontend";

/// Run the Frontend process with the shared Cadence CLI/config/listener
/// lifecycle. The shared runtime owns public gRPC, TChannel/Thrift, optional
/// HTTP and health endpoints on the addresses from the Go service config.
pub async fn run() -> anyhow::Result<()> {
    cadence_matching::launcher::run_frontend_with_hook(
        "cadence-frontend",
        Some(&[cadence_service_core::service::ServiceName::Frontend]),
        Box::new(workflow_backend::build_workflow_api),
    )
    .await
}
