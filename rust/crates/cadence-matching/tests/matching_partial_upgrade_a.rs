//! Parity tests for Go `service/matching` cases that were PARTIAL in
//! `memory/matching-go-test-map-20261023.md`. Public API only; the per-row
//! table lives in `memory/evidence/matching-partial-upgrade-a-20261024/notes.md`.

use cadence_api::admin::DynamicConfigValue;
use cadence_api::enums::EncodingType;
use cadence_api::types::DataBlob;
use cadence_matching::matching_config as cfg;
use cadence_matching::matching_handler::{EngineLifecycle, Handler};
use cadence_service_core::admin::DynamicConfigOverlay;
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn set(overlay: &mut DynamicConfigOverlay, key: &str, value: Value) {
    overlay.update(
        false,
        key,
        vec![DynamicConfigValue {
            value: Some(DataBlob::new(
                EncodingType::JSON,
                serde_json::to_vec(&value).unwrap(),
            )),
            filters: vec![],
        }],
    );
}

// Go config_test.go TestNewConfig (line 45): the same keys and values are set, then
// read back. Rust has no single Config struct, so every matching reader that exists is
// checked with the Go key name and the Go expected value.
#[test]
fn go_new_config_readers_return_go_test_values() {
    let mut overlay = DynamicConfigOverlay::default();
    set(&mut overlay, "matching.rps", json!(3));
    set(&mut overlay, "matching.workerrps", json!(4));
    set(&mut overlay, "matching.domainrps", json!(5));
    set(&mut overlay, "matching.domainworkerrps", json!(6));
    set(&mut overlay, "matching.enableSyncMatch", json!(true));
    set(&mut overlay, "matching.maxTasklistIdleTime", json!("10ns"));
    set(&mut overlay, "matching.semaphoreIdleTime", json!("44ns"));
    set(
        &mut overlay,
        "matching.activityTaskSyncMatchWaitTime",
        json!("24ns"),
    );

    assert_eq!(cfg::user_rps(overlay.property_values("matching.rps")), 3);
    assert_eq!(
        cfg::worker_rps(overlay.property_values("matching.workerrps")),
        4
    );
    assert_eq!(
        cfg::domain_user_rps(overlay.property_values("matching.domainrps"), "domain"),
        5
    );
    assert_eq!(
        cfg::domain_worker_rps(
            overlay.property_values("matching.domainworkerrps"),
            "domain"
        ),
        6
    );
    assert!(cfg::enable_sync_match(
        overlay.property_values("matching.enableSyncMatch"),
        "domain",
        "tasklist",
        0
    ));
    assert_eq!(
        cfg::max_tasklist_idle_time(
            overlay.property_values("matching.maxTasklistIdleTime"),
            "domain",
            "tasklist",
            0
        ),
        10
    );
    assert_eq!(
        cfg::semaphore_idle_time(
            overlay.property_values("matching.semaphoreIdleTime"),
            "domain"
        ),
        44
    );
    assert_eq!(
        cfg::activity_task_sync_match_wait_time(
            overlay.property_values("matching.activityTaskSyncMatchWaitTime"),
            "domain"
        ),
        24
    );
}

#[test]
#[ignore = "parity gap: Rust has no NewConfig equivalent. Go asserts all 66 Config fields (RangeSize, HostName, RPCConfig, TaskDispatchRPS, AllIsolationGroups, ...) against one key table; Rust reads each key inside its own module, so no single table covers them"]
fn go_new_config_every_field_has_a_rust_reader() {
    panic!("parity gap: no Rust Config struct to compare against");
}

// Go handler/context_test.go TestHandleErrKnowErrors. The shared inbound
// matching_request boundary classifies the error before returning it to the
// transport. Test the source chain as well as the encoded Cadence details.
#[tokio::test]
async fn go_handle_err_passes_typed_errors_through_unchanged() {
    use cadence_common::go_string::GoString;
    use cadence_matching::matching_native_status::raw_detailed_status;
    use cadence_service_core::matching_metrics::{MatchingMetrics, RAW_ERROR_DETAILS_MARKER};
    use std::error::Error;
    use tonic::{Code, Status};

    #[derive(Debug, thiserror::Error)]
    #[error("wrapped: {0}")]
    struct Wrapped(#[source] Status);

    let metrics = MatchingMetrics::default();
    for name in [
        "InternalServiceError",
        "BadRequestError",
        "EntityNotExistsError",
        "WorkflowExecutionAlreadyStartedError",
        "DomainAlreadyExistsError",
        "QueryFailedError",
        "LimitExceededError",
        "ServiceBusyError",
        "DomainNotActiveError",
        "RemoteSyncMatchedError",
        "StickyWorkerUnavailableError",
        "ReadOnlyPartitionError",
        "TaskListNotOwnedByHostError",
        "SemaphoreNotOwnedByHostError",
    ] {
        for wrapped in [false, true] {
            let status = raw_detailed_status(
                Code::Unknown,
                &GoString::from("original"),
                name,
                vec![0x0a, 1, b'x'],
            );
            let details = status.details().to_vec();
            let input = if wrapped {
                Status::from_error(Box::new(Wrapped(status)))
            } else {
                status
            };
            let output = metrics
                .matching_request("QueryWorkflow", Some("domain"), None, None, async {
                    Err::<(), _>(input)
                })
                .await
                .unwrap_err();
            assert_eq!(output.code(), Code::Unknown, "{name}");
            assert_eq!(output.message(), "original", "{name}");
            assert_eq!(output.details(), details, "{name}");
            let raw = output.metadata().get_bin(RAW_ERROR_DETAILS_MARKER).unwrap();
            assert_eq!(raw.to_bytes().unwrap().as_ref(), details, "{name}");
            if wrapped {
                let source = output.source().unwrap().downcast_ref::<Wrapped>().unwrap();
                assert_eq!(source.0.details(), details, "{name}");
            } else {
                assert!(output.source().is_none(), "{name}");
            }
        }
    }
}

// Go handler/handler_test.go TestStart (line 129) and TestStop (line 140): the engine's Start is called once,
// and Stop after Start calls the engine's Stop once, with goleak verifying no goroutines remain.
struct CountingEngine {
    starts: Arc<AtomicUsize>,
    stops: Arc<AtomicUsize>,
}

impl EngineLifecycle for CountingEngine {
    fn start(&self) {
        self.starts.fetch_add(1, Ordering::SeqCst);
    }
    fn stop(&self) {
        self.stops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn go_handler_start_calls_engine_start_once_and_stop_calls_engine_stop_once() {
    let starts = Arc::new(AtomicUsize::new(0));
    let stops = Arc::new(AtomicUsize::new(0));
    let handler = Handler::new(CountingEngine {
        starts: starts.clone(),
        stops: stops.clone(),
    });
    assert!(handler.start());
    assert!(!handler.start());
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert!(handler.stop());
    assert!(!handler.stop());
    assert_eq!(stops.load(Ordering::SeqCst), 1);
}
