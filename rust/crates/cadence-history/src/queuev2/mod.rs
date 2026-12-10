//! Port of Go `service/history/queuev2`.

pub mod alert;
pub mod convert;
pub mod deps;
pub mod interface;
pub mod mitigator;
pub mod monitor;
pub mod pause_controller;
pub mod pending_task_tracker;
pub mod predicate;
pub mod predicate_operation;
pub mod queue_base;
pub mod queue_cached;
pub mod queue_immediate;
pub mod queue_mem;
pub mod queue_reader;
pub mod queue_reader_cached_base;
pub mod queue_reader_cached_immediate;
pub mod queue_reader_cached_scheduled;
pub mod queue_scheduled;
pub mod queue_state;
pub mod range;
pub mod timer_queue_factory;
pub mod transfer_queue_factory;
pub mod virtual_queue;
pub mod virtual_queue_manager;
pub mod virtual_slice;
pub mod visibility_queue_factory;

pub(crate) fn transfer_offer_prep_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var("CADENCE_EXPERIMENT_TRANSFER_OFFER_PREP").as_deref() == Ok("1")
    })
}
