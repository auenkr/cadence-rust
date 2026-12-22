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
// read back through the dedicated Matching readers.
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

// The pinned TestNewConfig contains 60 dynamic, two operational, and seven
// constructor fields. The dedicated readers above, matching_runtime_native
// (manager, writer, reader) and matching_scaler_runtime_native cover the
// remaining keys through live providers. Exercise the inline typed readers
// here with deliberately different fallback values.
#[test]
fn go_new_config_inline_readers_return_go_test_values() {
    use cadence_persistence::dynamic_config as dc;
    use std::sync::Mutex;
    use std::time::Duration;

    let mut overlay = DynamicConfigOverlay::default();
    let domain = Some("domain");
    for (key, expected) in [
        ("matching.persistenceMaxQPS", 1),
        ("matching.persistenceGlobalMaxQPS", 2),
        ("matching.throttledLogRPS", 16),
    ] {
        set(&mut overlay, key, json!(expected));
        assert_eq!(
            dc::integer(overlay.property_values(key), None, -1),
            expected
        );
    }
    for (key, expected) in [
        ("matching.maxTaskDeleteBatchSize", 13),
        ("matching.numTasklistWritePartitions", 17),
    ] {
        set(&mut overlay, key, json!(expected));
        assert_eq!(
            dc::task_list_integer(overlay.property_values(key), domain, "tl", 0, -1),
            expected
        );
    }
    for (key, nanos) in [
        ("matching.idleTasklistCheckInterval", 9),
        ("matching.longPollExpirationInterval", 11),
        ("matching.taskIsolationDuration", 35),
    ] {
        set(&mut overlay, key, json!(format!("{nanos}ns")));
        assert_eq!(
            dc::task_list_duration(overlay.property_values(key), domain, "tl", 0, -1),
            nanos
        );
    }
    for (key, nanos) in [
        ("matching.recordTaskStartedTimeout", 43),
        ("matching.semaphoreUpdateAckInterval", 45),
        ("matching.recordSemaphoreAcquiredTimeout", 46),
    ] {
        set(&mut overlay, key, json!(format!("{nanos}ns")));
        assert_eq!(
            dc::duration(overlay.property_values(key), domain, -1),
            nanos
        );
    }
    for key in [
        "system.enableTasklistIsolation",
        "system.enableDistributedSemaphore",
    ] {
        set(&mut overlay, key, json!(false));
        assert!(!dc::boolean(overlay.property_values(key), domain, true));
    }
    for key in [
        "matching.enableStandbyTaskCompletion",
        "matching.enableClientAutoConfig",
    ] {
        set(&mut overlay, key, json!(false));
        assert!(!dc::task_list_boolean(
            overlay.property_values(key),
            domain,
            "tl",
            0,
            true
        ));
    }
    for (key, expected) in [
        ("system.enableDebugMode", false),
        ("matching.matchingReturnAllTaskListKinds", true),
    ] {
        set(&mut overlay, key, json!(expected));
        assert_eq!(
            dc::boolean(overlay.property_values(key), None, !expected),
            expected
        );
    }
    let log_key = "matching.enableTaskInfoLogByDomainID";
    set(&mut overlay, log_key, json!(true));
    assert!(dc::boolean_domain_id(
        overlay.property_values(log_key),
        "id",
        false
    ));
    let rps = "matching.overrideTaskListRps";
    set(&mut overlay, rps, json!(1500.0));
    assert_eq!(
        dc::task_list_float(overlay.property_values(rps), domain, "tl", 0, -1.0),
        1500.0
    );

    // Go uses operationalDC for these two. Conflicting normal values must
    // never mask an operational override.
    let exclude = "matching.excludeShortLivedTaskListsFromShardManager";
    let hedge = "system.shardDistributorClientHedgeShare";
    set(&mut overlay, exclude, json!(true));
    set(&mut overlay, hedge, json!(0.25));
    for (key, json) in [(exclude, "false"), (hedge, "0.5")] {
        overlay.update(
            true,
            key,
            vec![DynamicConfigValue {
                value: Some(DataBlob::new(EncodingType::JSON, json.as_bytes().to_vec())),
                filters: vec![],
            }],
        );
    }
    assert!(!dc::boolean(
        overlay.operational_property_values(exclude),
        None,
        true
    ));
    assert_eq!(
        dc::float(overlay.operational_property_values(hedge), 0.0),
        0.5
    );
    set(
        &mut overlay,
        "matching.shutdownDrainDuration",
        json!("23ns"),
    );
    let drain = cadence_matching::matching_runtime::live_shutdown_drain_duration(Arc::new(
        Mutex::new(overlay),
    ));
    assert_eq!(drain(), Duration::from_nanos(23));
}

#[test]
fn go_new_config_constructor_values() {
    use cadence_matching::matching_limiter::{TASK_DISPATCH_RPS, TASK_DISPATCH_RPS_TTL_NANOS};
    use cadence_service_core::config::RpcConfig;

    assert_eq!(TASK_DISPATCH_RPS, 100_000.0);
    assert_eq!(TASK_DISPATCH_RPS_TTL_NANOS, 60_000_000_000);
    let rpc: RpcConfig = serde_json::from_value(json!({})).unwrap();
    assert_eq!((rpc.port, rpc.grpc_port), (0, 0));
    assert!(rpc.host.is_empty());
    assert!(!rpc.bind_on_local_host);
    assert!(!cadence_service_core::matching_metrics::persistence_host_name().is_empty());
    assert_eq!(
        cadence_persistence::matching_native_queue::TASK_ID_RANGE_SIZE.get(),
        100_000
    );
    assert_eq!(
        cadence_persistence::matching_gc::MAX_TIME_BETWEEN_TASK_DELETES,
        std::time::Duration::from_secs(1)
    );
    // AllIsolationGroups is checked through the live native scaler provider.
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
