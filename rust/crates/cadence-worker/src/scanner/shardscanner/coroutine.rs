//! Go error strings for shardscanner workflows. Coroutines and signal
//! channels use the SDK dispatcher (`WorkflowContext::go`, `SignalChannel`).
use crate::sdk::converter;
use crate::sdk::core::{ActivityError, REASON_GENERIC};

/// Go `err.Error()` of an activity error returned by `Future.Get`.
pub fn go_error_string(e: &ActivityError) -> String {
    match e {
        ActivityError::Failed { reason, details } if reason == REASON_GENERIC => {
            // Go sends raw message bytes; accept a JSON-encoded string too.
            converter::decode::<String>(details)
                .unwrap_or_else(|_| String::from_utf8_lossy(details).into_owned())
        }
        ActivityError::Failed { reason, .. } => reason.clone(),
        ActivityError::Canceled => "CanceledError".to_owned(),
        ActivityError::TimedOut(t) => {
            let name = match t {
                1 => "START_TO_CLOSE",
                2 => "SCHEDULE_TO_START",
                3 => "SCHEDULE_TO_CLOSE",
                4 => "HEARTBEAT",
                _ => "INVALID",
            };
            format!("TimeoutType: {name}")
        }
        ActivityError::Invalid(m) => m.clone(),
    }
}
