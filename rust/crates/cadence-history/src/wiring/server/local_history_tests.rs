//! Differential transport checks against the actual History listener and handler.
use super::{grpc::GrpcHistory, test_support::MockHandler, HistoryServer, ServerConfig};
use cadence_proto::history::{
    history_api_client::HistoryApiClient, StartWorkflowExecutionRequest,
    StartWorkflowExecutionResponse,
};
use cadence_service_core::local_history::LocalHistory;
use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use tonic::{
    metadata::{MetadataKey, MetadataValue},
    Request, Response, Status,
};

const LIMIT: usize = 1024;
const HTTP2_LIMIT: usize = 16 * 1024;
const PATH: &str = "/uber.cadence.history.v1.HistoryAPI/StartWorkflowExecution";

fn field(name: &str, value: &str) -> usize {
    32 + name.len() + value.len()
}

fn defaults(domain: &str) -> Request<StartWorkflowExecutionRequest> {
    let mut request = Request::new(StartWorkflowExecutionRequest {
        domain_id: domain.into(),
        ..Default::default()
    });
    request
        .metadata_mut()
        .insert("rpc-service", "cadence-history".parse().unwrap());
    request
        .metadata_mut()
        .insert("rpc-caller", "cadence-frontend".parse().unwrap());
    request
        .metadata_mut()
        .insert("rpc-encoding", "proto".parse().unwrap());
    request.set_timeout(Duration::from_secs(2));
    request
}

fn at_request_size(authority: &str, bytes: usize) -> Request<StartWorkflowExecutionRequest> {
    let mut request = defaults("success");
    let wire_overhead = [
        (":method", "POST"),
        (":scheme", "http"),
        (":path", PATH),
        (":authority", authority),
        ("te", "trailers"),
        ("content-type", "application/grpc"),
        ("user-agent", "tonic/0.12.3"),
        ("rpc-service", "cadence-history"),
        ("rpc-caller", "cadence-frontend"),
        ("rpc-encoding", "proto"),
        (
            "grpc-timeout",
            request
                .metadata()
                .get("grpc-timeout")
                .unwrap()
                .to_str()
                .unwrap(),
        ),
        ("cadence-client-name", ""),
    ]
    .into_iter()
    .map(|(name, value)| field(name, value))
    .sum::<usize>();
    request.metadata_mut().insert(
        "cadence-client-name",
        "x".repeat(bytes - wire_overhead).parse().unwrap(),
    );
    request
}

fn at_status_size(bytes: usize) -> Request<StartWorkflowExecutionRequest> {
    let empty =
        super::errors::grpc_status(&crate::engine::deps::HistoryError::internal("x")).into_http();
    let overhead = field(":status", "200")
        + field("date", "Thu, 10 Dec 2026 19:00:00 GMT")
        + field("content-length", "0")
        + empty
            .headers()
            .iter()
            .map(|(name, value)| field(name.as_str(), value.to_str().unwrap()))
            .sum::<usize>()
        - 1;
    defaults(&format!("error:{}", bytes - overhead))
}

fn output(
    reply: Result<Response<StartWorkflowExecutionResponse>, Status>,
) -> Result<String, (tonic::Code, String, Vec<u8>)> {
    reply
        .map(|response| response.into_inner().run_id)
        .map_err(|status| {
            (
                status.code(),
                status.message().to_owned(),
                status.details().to_vec(),
            )
        })
}

#[tokio::test]
async fn local_history_metadata_wire_differential() {
    let address = "127.0.0.1:0".parse().unwrap();
    let mut cfg = ServerConfig::new(address, address);
    cfg.max_message_size = LIMIT;
    let handler = Arc::new(MockHandler {
        start_probe: Some(Default::default()),
        ..Default::default()
    });
    let server = HistoryServer::start(cfg, handler.clone()).await.unwrap();
    let authority = server.grpc_addr.to_string();
    let registration = LocalHistory::register(
        server.thrift_addr.to_string(),
        authority.clone(),
        Arc::new(GrpcHistory {
            state: server.state.clone(),
        }),
        LIMIT,
        |_| true,
    )
    .unwrap();
    assert!(LocalHistory::for_peer(&authority, Some("127.0.0.1:1")).is_none());
    assert!(LocalHistory::for_peer("127.0.0.1:1", None).is_none());
    let local = LocalHistory::for_peer(&authority, Some(&server.thrift_addr.to_string())).unwrap();
    let mut client = HistoryApiClient::connect(format!("http://{authority}"))
        .await
        .unwrap()
        .max_encoding_message_size(LIMIT)
        .max_decoding_message_size(LIMIT);
    let probe = handler.start_probe.as_ref().unwrap();
    let counts = || {
        (
            probe.admitted.load(Ordering::SeqCst),
            probe.committed.load(Ordering::SeqCst),
        )
    };

    let at = |bytes| at_request_size(&authority, bytes);
    for (name, request, typed, admitted, committed) in [
        ("defaults", defaults("success"), true, 1, 1),
        ("below", at(HTTP2_LIMIT - 1), false, 1, 1),
        ("equal", at(HTTP2_LIMIT), false, 0, 0),
        ("above", at(HTTP2_LIMIT + 1), false, 0, 0),
        (
            "binary",
            {
                let mut r = defaults("success");
                r.metadata_mut()
                    .insert_bin("probe-bin", MetadataValue::from_bytes(&[0xff, 0, 1]));
                r
            },
            false,
            1,
            1,
        ),
        (
            "repeated",
            {
                let mut r = defaults("success");
                r.metadata_mut()
                    .append("rpc-caller", "duplicate".parse().unwrap());
                r
            },
            false,
            1,
            1,
        ),
        (
            "binary-oversized-after-base64",
            {
                let mut r = defaults("success");
                r.metadata_mut()
                    .insert_bin("probe-bin", MetadataValue::from_bytes(&[0xff; 12_300]));
                r
            },
            false,
            0,
            0,
        ),
        (
            "repeated-oversized-in-aggregate",
            {
                let mut r = defaults("success");
                for _ in 0..2 {
                    r.metadata_mut()
                        .append("cadence-client-name", "x".repeat(8200).parse().unwrap());
                }
                r
            },
            false,
            0,
            0,
        ),
        (
            "malformed-deadline",
            {
                let mut r = defaults("success");
                r.metadata_mut()
                    .insert("grpc-timeout", "invalid".parse().unwrap());
                r
            },
            false,
            1,
            1,
        ),
        (
            "unknown-header",
            {
                let mut r = defaults("success");
                let key = MetadataKey::from_static("x-probe");
                r.metadata_mut().insert(key, "value".parse().unwrap());
                r
            },
            false,
            1,
            1,
        ),
        ("ownership-detail", defaults("redirect"), true, 1, 0),
        ("unknown-outcome", defaults("unknown"), true, 1, 0),
        ("body-limit", defaults("body"), true, 1, 1),
        ("status-below", at_status_size(HTTP2_LIMIT - 1), true, 1, 1),
        ("status-equal", at_status_size(HTTP2_LIMIT), true, 1, 1),
        ("status-above", at_status_size(HTTP2_LIMIT + 1), true, 1, 1),
        ("recovery", defaults("success"), true, 1, 1),
    ] {
        let copy = || {
            let mut copy = Request::new(request.get_ref().clone());
            *copy.metadata_mut() = request.metadata().clone();
            copy
        };
        let (admissions, commits) = counts();
        let wire = output(client.start_workflow_execution(copy()).await);
        assert_eq!(
            counts(),
            (admissions + admitted, commits + committed),
            "{name} wire: {wire:?}"
        );
        if name == "status-below" {
            assert_eq!(
                wire.as_ref().unwrap_err().1.len(),
                at_status_size(HTTP2_LIMIT - 1)
                    .get_ref()
                    .domain_id
                    .strip_prefix("error:")
                    .unwrap()
                    .parse::<usize>()
                    .unwrap()
            );
        }
        if matches!(name, "status-equal" | "status-above") {
            assert_eq!(
                wire.as_ref().unwrap_err().1,
                "h2 protocol error: http2 error"
            );
        }
        let timeout = local.eligible_timeout(request.metadata());
        assert_eq!(timeout.is_some(), typed, "{name}");
        let selected = output(match timeout {
            Some(timeout) => local.call(request, LIMIT, timeout).await,
            None => client.start_workflow_execution(request).await,
        });
        assert_eq!(selected, wire, "{name}");
        assert_eq!(
            counts(),
            (admissions + 2 * admitted, commits + 2 * committed),
            "{name} selected"
        );
        eprintln!("history-metadata case={name} typed={typed} admitted_per_arm={admitted} committed_per_arm={committed}");
    }
    for duration in [Duration::from_millis(80), Duration::from_millis(180)] {
        let request = || {
            let mut r = defaults("slow");
            r.set_timeout(duration);
            r
        };
        let (admissions, commits) = counts();
        let wire = output(client.start_workflow_execution(request()).await);
        assert!(wire
            .as_ref()
            .is_err_and(|status| status.0 == tonic::Code::Cancelled));
        assert_eq!(counts(), (admissions + 1, commits));
        let r = request();
        let timeout = local.eligible_timeout(r.metadata());
        assert_eq!(timeout.is_some(), duration >= Duration::from_millis(100));
        let selected = output(match timeout {
            Some(timeout) => local.call(r, LIMIT, timeout).await,
            None => client.start_workflow_execution(r).await,
        });
        assert_eq!(selected, wire);
        tokio::time::timeout(Duration::from_secs(3), async {
            while counts() != (admissions + 2, commits + 2) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        eprintln!("history-metadata deadline_ms={} typed={} admitted_per_arm=1 committed_per_arm=1 after cancellation", duration.as_millis(), timeout.is_some());
    }
    // A response far over the soft limit can make h2 close the entire
    // connection. An unrelated mutation then loses its response even though
    // its detached write continues. The typed call has no socket to close.
    for typed in [false, true] {
        let mut client = HistoryApiClient::connect(format!("http://{authority}"))
            .await
            .unwrap()
            .max_encoding_message_size(LIMIT)
            .max_decoding_message_size(LIMIT);
        let (admitted, committed) = counts();
        let mut sibling_client = client.clone();
        let sibling = tokio::spawn(async move {
            output(
                sibling_client
                    .start_workflow_execution(defaults("held"))
                    .await,
            )
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while counts().0 < admitted + 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let huge_status = defaults("error:70000");
        let failure = output(if typed {
            let timeout = local.eligible_timeout(huge_status.metadata()).unwrap();
            local.call(huge_status, LIMIT, timeout).await
        } else {
            client.start_workflow_execution(huge_status).await
        })
        .unwrap_err();

        if typed {
            probe.release.notify_one();
        }
        let sibling = tokio::time::timeout(Duration::from_secs(1), sibling)
            .await
            .expect("the sibling either loses the channel or completes normally")
            .unwrap();
        if !typed {
            probe.release.notify_one();
        }
        assert_eq!(sibling.is_ok(), typed, "{sibling:?}");
        tokio::time::timeout(Duration::from_secs(1), async {
            while counts() != (admitted + 2, committed + 2) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        eprintln!(
            "history-metadata connection-wide case typed={typed} primary={:?} primary_message={:?} sibling={:?} admitted=2 committed=2",
            failure.0, failure.1, sibling
        );
    }
    drop(registration);
    assert!(LocalHistory::for_peer(&authority, None).is_none());
    assert!(local
        .eligible_timeout(defaults("success").metadata())
        .is_none());
    server.shutdown().await;
}
