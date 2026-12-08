#![allow(clippy::unnecessary_min_or_max)]
//! History task processing, ported from go/service/history/task.
#![allow(clippy::absurd_extreme_comparisons)]
pub mod constants;
pub mod deps;
pub mod deps_exec;
pub mod event_logger;
pub mod executor_wrapper;
pub mod hierarchical_wrr;
pub mod history_task;
pub mod interface;
pub mod parallel_processor;
pub mod priority_assigner;
pub mod processor;
pub mod rate_limited_processor;
pub mod redispatcher;
pub mod rescheduler;
pub mod standby_task_util;
pub mod task_rate_limiter;
pub mod task_util;

pub mod timer_active_task_executor;
pub mod timer_standby_task_executor;
pub mod timer_task_executor_base;
pub mod transfer_active_task_executor;
pub mod transfer_standby_task_executor;
pub mod transfer_task_executor_base;
pub mod visibility_task_executor;

#[cfg(test)]
mod timer_active_task_executor_tests;

#[cfg(test)]
mod transfer_active_task_executor_tests;

#[cfg(test)]
mod standby_test_support;

#[cfg(test)]
mod transfer_standby_task_executor_tests;

#[cfg(test)]
mod timer_standby_task_executor_tests;
