//! SQL-backed adapters for History persistence traits (one file per group).
#![allow(clippy::result_large_err)]
pub mod domain_dlq;
pub mod engine_ndc;
pub mod es_visibility;
#[cfg(feature = "kafka")]
pub mod kafka_auth;
pub mod pinot_visibility;
pub mod queues;
pub mod replication;
pub mod shard_events;
pub mod task_dlq;
pub mod visibility;
