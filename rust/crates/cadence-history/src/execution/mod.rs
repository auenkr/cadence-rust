//! Workflow execution transitions ported from Go's `service/history/execution`.
//!
//! Each module follows the corresponding Go source file. The transaction state
//! itself remains in the parent `mutable_state` module.

pub mod cancellation;
pub mod child_workflow;
pub mod context;
pub mod history_builder;
pub mod markers;
pub mod mutable_state_bridge;
pub mod mutable_state_util;
pub mod retry;
pub mod signal;
pub mod state_builder;
pub mod timer;
pub mod workflow_close;
pub mod workflow_started;

pub mod cache;
pub mod checksum;
pub mod context_util;
pub mod generated_task_encoding;
pub mod integrity;
pub mod mutable_state_builder;
pub mod mutable_state_decision_task_manager;
pub mod mutable_state_failover;
pub mod mutable_state_methods_activity;
pub mod mutable_state_methods_cancellation;
pub mod mutable_state_methods_child_workflow;
pub mod mutable_state_methods_common;
pub mod mutable_state_methods_completed;
pub mod mutable_state_methods_decision;
pub mod mutable_state_methods_signal;
pub mod mutable_state_methods_started;
pub mod mutable_state_methods_timedout;
pub mod mutable_state_methods_timer;
pub mod mutable_state_task_generator;
pub mod mutable_state_task_refresher;
pub mod semaphore;
pub mod state_rebuilder;
pub mod timer_sequence;
pub mod workflow;
pub mod workflow_execution_util;
pub mod workflow_repairer;
