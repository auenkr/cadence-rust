//! Fixed Go SDK echo replay over the real engine and synchronous-ready fixture stores.

use std::hint::black_box;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Barrier};
use std::time::Instant;

use base64::{engine::general_purpose::STANDARD, Engine};
use cadence_api::enums::{DecisionType, EncodingType, EventType};
use cadence_api::service_types::HistoryEvent;
use cadence_api::tasks::*;
use cadence_api::tasktoken::{JsonTaskTokenSerializer, TaskToken};
use cadence_api::types::*;
use cadence_persistence::history_contract::{PersistenceError, WorkflowSnapshot};
use cadence_persistence::history_sql::{ExecutionRow, WorkflowKey};
use cadence_persistence::sql_execution_store::{decode_execution_info, snapshot_to_execution_row};
use cadence_persistence::sqlblobs::Encoding;
use cadence_thrift::history_blob;
use serde::Deserialize;
use serde_json::Value;

use super::real_engine_harness::{Harness, DOMAIN_ID, DOMAIN_NAME};
use crate::engine::deps::{HResult, HistoryError};
use crate::engine::types::*;

const GROUP: usize = 32;
const SAMPLES: usize = 8;
const CPU_BUDGET_NS: f64 = 2e9 / 3_899.0;
const STAGES: [&str; 7] = [
    "create",
    "decision_start_1",
    "schedule_activity",
    "matching_activity_start",
    "activity_complete",
    "decision_start_2",
    "workflow_complete",
];

#[derive(Deserialize)]
struct Blob {
    encoding: String,
    data: String,
}

impl Blob {
    fn history(&self) -> DataBlob {
        assert_eq!(self.encoding, "thriftrw");
        thrift_blob(STANDARD.decode(&self.data).unwrap())
    }
}

#[derive(Deserialize)]
struct Node {
    id: i64,
    #[serde(flatten)]
    blob: Blob,
}

#[derive(Deserialize)]
struct Capture {
    workflow_id: String,
    run_id: String,
    next_event_id: i64,
    last_write_version: i64,
    state: i32,
    close_status: i32,
    pending_activities: usize,
    execution_blob: Blob,
    nodes: Vec<Node>,
    sdk_history: Vec<Value>,
}

struct Echo {
    local: bool,
    capture: Capture,
    events: Vec<HistoryEvent>,
    start: HistoryStartWorkflowExecutionRequest,
    decisions: [Decision; 2],
}

fn thrift_blob(data: Vec<u8>) -> DataBlob {
    DataBlob {
        encoding_type: Some(EncodingType::ThriftRW),
        data,
        ..Default::default()
    }
}

fn token(workflow: &str, run: &str, schedule_id: i64, schedule_attempt: i64) -> Vec<u8> {
    JsonTaskTokenSerializer::serialize(&TaskToken {
        domain_id: DOMAIN_ID.into(),
        workflow_id: workflow.into(),
        run_id: run.into(),
        schedule_id,
        schedule_attempt,
        ..Default::default()
    })
    .unwrap()
}

impl Echo {
    fn new(capture: Capture, local: bool) -> Self {
        let events: Vec<_> = capture
            .nodes
            .iter()
            .flat_map(|node| {
                let blob = node.blob.history();
                let events = history_blob::decode(&blob).unwrap();
                assert_eq!(events[0].event_id, node.id);
                assert_eq!(history_blob::encode_slice(&events).data, blob.data);
                events
            })
            .collect();
        assert_eq!(events.len(), capture.sdk_history.len());
        for (event, sdk) in events.iter().zip(&capture.sdk_history) {
            assert_eq!(event.event_id, sdk["eventId"].as_i64().unwrap());
            assert_eq!(event.timestamp, sdk["timestamp"].as_i64());
            assert_eq!(event.task_id, sdk["taskId"].as_i64().unwrap());
            assert_eq!(
                format!("{:?}", event.event_type.unwrap()),
                sdk["eventType"].as_str().unwrap()
            );
        }
        let attrs = events[0]
            .workflow_execution_started_event_attributes
            .as_ref()
            .unwrap();
        let activity = events[4]
            .activity_task_scheduled_event_attributes
            .as_ref()
            .unwrap();
        let result = &events[10]
            .workflow_execution_completed_event_attributes
            .as_ref()
            .unwrap()
            .result;
        assert_eq!(
            result,
            &events[6]
                .activity_task_completed_event_attributes
                .as_ref()
                .unwrap()
                .result
        );
        assert_eq!(&attrs.input, &activity.input);
        assert_eq!(&attrs.input, result);
        assert_eq!(
            serde_json::from_slice::<String>(result).unwrap(),
            "x".repeat(1024)
        );
        let start = HistoryStartWorkflowExecutionRequest {
            domain_uuid: DOMAIN_ID.into(),
            start_request: Some(StartWorkflowExecutionRequest {
                domain: DOMAIN_NAME.into(),
                workflow_id: capture.workflow_id.clone(),
                workflow_type: attrs.workflow_type.clone(),
                task_list: attrs.task_list.clone(),
                input: attrs.input.clone(),
                execution_start_to_close_timeout_seconds: attrs
                    .execution_start_to_close_timeout_seconds,
                task_start_to_close_timeout_seconds: attrs.task_start_to_close_timeout_seconds,
                identity: attrs.identity.clone(),
                request_id: attrs.request_id.clone(),
                header: attrs.header.clone(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let decisions = [
            Decision {
                decision_type: Some(DecisionType::ScheduleActivityTask),
                schedule_activity_task_decision_attributes: Some(
                    ScheduleActivityTaskDecisionAttributes {
                        activity_id: activity.activity_id.clone(),
                        activity_type: activity.activity_type.clone(),
                        domain: activity.domain.clone().unwrap_or_default(),
                        task_list: activity.task_list.clone(),
                        input: activity.input.clone(),
                        schedule_to_close_timeout_seconds: activity
                            .schedule_to_close_timeout_seconds,
                        schedule_to_start_timeout_seconds: activity
                            .schedule_to_start_timeout_seconds,
                        start_to_close_timeout_seconds: activity.start_to_close_timeout_seconds,
                        heartbeat_timeout_seconds: activity.heartbeat_timeout_seconds,
                        retry_policy: activity.retry_policy.clone(),
                        header: activity.header.clone(),
                        request_local_dispatch: local,
                    },
                ),
                ..Default::default()
            },
            Decision {
                decision_type: Some(DecisionType::CompleteWorkflowExecution),
                complete_workflow_execution_decision_attributes: Some(
                    CompleteWorkflowExecutionDecisionAttributes {
                        result: result.clone(),
                    },
                ),
                ..Default::default()
            },
        ];
        Self {
            local,
            capture,
            events,
            start,
            decisions,
        }
    }

    fn harness(&self) -> Harness {
        Harness::build_with_events_cache(
            |engine| engine.history_event_notifier = Arc::new(crate::engine::test_support::Nop),
            |config| config.enable_activity_local_dispatch_by_domain = Arc::new(|_| true),
            std::env::var_os("HISTORY_REPLAY_CACHE_EVENTS").is_some(),
        )
    }

    fn clock(&self, h: &Harness, event: usize) {
        h.clock
            .0
            .store(self.events[event].timestamp.unwrap(), Ordering::Relaxed);
    }

    fn execution(&self, run: &str) -> WorkflowExecution {
        WorkflowExecution::new(&self.capture.workflow_id, run)
    }

    fn decision_start(&self, run: &str, at: usize) -> RecordDecisionTaskStartedRequest {
        let event = &self.events[at];
        let attrs = event
            .decision_task_started_event_attributes
            .as_ref()
            .unwrap();
        RecordDecisionTaskStartedRequest {
            domain_uuid: DOMAIN_ID.into(),
            workflow_execution: Some(self.execution(run)),
            schedule_id: attrs.scheduled_event_id,
            task_id: event.task_id,
            request_id: attrs.request_id.clone(),
            poll_request: Some(PollForDecisionTaskRequest {
                domain: DOMAIN_NAME.into(),
                identity: attrs.identity.clone(),
                task_list: self.start.start_request.as_ref().unwrap().task_list.clone(),
                ..Default::default()
            }),
        }
    }

    async fn decision_complete(
        &self,
        h: &Harness,
        run: &str,
        index: usize,
    ) -> HResult<HistoryRespondDecisionTaskCompletedResponse> {
        self.apply_decisions(h, run, index, vec![self.decisions[index].clone()])
            .await
    }

    async fn apply_decisions(
        &self,
        h: &Harness,
        run: &str,
        index: usize,
        decisions: Vec<Decision>,
    ) -> HResult<HistoryRespondDecisionTaskCompletedResponse> {
        let at = [3, 9][index];
        self.clock(h, at);
        let attrs = self.events[at]
            .decision_task_completed_event_attributes
            .as_ref()
            .unwrap();
        h.engine
            .respond_decision_task_completed(&HistoryRespondDecisionTaskCompletedRequest {
                domain_uuid: DOMAIN_ID.into(),
                complete_request: Some(RespondDecisionTaskCompletedRequest {
                    task_token: token(&self.capture.workflow_id, run, attrs.scheduled_event_id, 0),
                    decisions,
                    identity: attrs.identity.clone(),
                    binary_checksum: attrs.binary_checksum.clone(),
                    execution_context: attrs.execution_context.clone(),
                    ..Default::default()
                }),
            })
            .await
    }

    async fn activity_complete(&self, h: &Harness, run: &str, attempt: i64) -> HResult<()> {
        self.clock(h, 6);
        let attrs = self.events[6]
            .activity_task_completed_event_attributes
            .as_ref()
            .unwrap();
        h.engine
            .respond_activity_task_completed(&HistoryRespondActivityTaskCompletedRequest {
                domain_uuid: DOMAIN_ID.into(),
                complete_request: Some(RespondActivityTaskCompletedRequest {
                    task_token: token(
                        &self.capture.workflow_id,
                        run,
                        attrs.scheduled_event_id,
                        attempt,
                    ),
                    result: attrs.result.clone(),
                    identity: attrs.identity.clone(),
                }),
            })
            .await
    }

    async fn play(&self, h: &Harness, mut stage: impl FnMut(usize, &str), faults: bool) {
        self.clock(h, 0);
        let run = h
            .engine
            .start_workflow_execution(&self.start)
            .await
            .unwrap()
            .run_id;
        stage(0, &run);
        self.clock(h, 2);
        let mut req = self.decision_start(&run, 2);
        if faults {
            // Append succeeds, but the execution condition fails. History retries using persisted state.
            h.execs.inner.lock().unwrap().update_errors.push_back(
                PersistenceError::ConditionFailed("replay injected next-event conflict".into()),
            );
        }
        let started = h.engine.record_decision_task_started(&req).await.unwrap();
        assert_eq!(started.started_event_id, 3);
        if faults {
            assert_eq!(
                h.history
                    .nodes
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|node| node.node_id)
                    .collect::<Vec<_>>(),
                [1, 3, 3]
            );
            assert_eq!(h.execs.inner.lock().unwrap().updates, 1);
            let duplicate = h.engine.record_decision_task_started(&req).await.unwrap();
            assert_eq!(duplicate.started_event_id, started.started_event_id);
            req.request_id.push_str("-competing");
            assert!(matches!(
                h.engine.record_decision_task_started(&req).await,
                Err(HistoryError::EventAlreadyStarted(_))
            ));
            assert_eq!(h.history.nodes.lock().unwrap().len(), 3);
        }
        stage(1, &run);
        let dispatched = self.decision_complete(h, &run, 0).await.unwrap();
        assert!(dispatched.started_response.is_none());
        assert_eq!(
            dispatched.activities_to_dispatch_locally.len(),
            usize::from(self.local)
        );
        stage(2, &run);
        if !self.local {
            if faults {
                assert!(self
                    .activity_complete(h, &run, 0)
                    .await
                    .unwrap_err()
                    .is_entity_not_exists());
            }
            self.clock(h, 5);
            let event = &self.events[5];
            let attrs = event
                .activity_task_started_event_attributes
                .as_ref()
                .unwrap();
            let started = h
                .engine
                .record_activity_task_started(&RecordActivityTaskStartedRequest {
                    domain_uuid: DOMAIN_ID.into(),
                    workflow_execution: Some(self.execution(&run)),
                    schedule_id: attrs.scheduled_event_id,
                    task_id: event.task_id,
                    request_id: attrs.request_id.clone(),
                    poll_request: Some(PollForActivityTaskRequest {
                        domain: DOMAIN_NAME.into(),
                        task_list: self.start.start_request.as_ref().unwrap().task_list.clone(),
                        identity: attrs.identity.clone(),
                        ..Default::default()
                    }),
                })
                .await
                .unwrap();
            black_box(started);
            stage(3, &run);
        }
        if faults {
            let count = h.history.nodes.lock().unwrap().len();
            assert!(self
                .activity_complete(h, &run, 1)
                .await
                .unwrap_err()
                .is_entity_not_exists());
            assert_eq!(h.history.nodes.lock().unwrap().len(), count);
        }
        self.activity_complete(h, &run, 0).await.unwrap();
        stage(4, &run);
        self.clock(h, 8);
        let started = h
            .engine
            .record_decision_task_started(&self.decision_start(&run, 8))
            .await
            .unwrap();
        assert_eq!(started.started_event_id, 9);
        stage(5, &run);
        self.decision_complete(h, &run, 1).await.unwrap();
        stage(6, &run);
        if faults {
            assert!(self
                .decision_complete(h, &run, 1)
                .await
                .unwrap_err()
                .is_workflow_already_completed());
            assert!(self
                .activity_complete(h, &run, 0)
                .await
                .unwrap_err()
                .is_workflow_already_completed());
        }
    }
}

fn assert_event_semantics(actual: &[HistoryEvent], expected: &[HistoryEvent]) {
    assert_eq!(actual.len(), expected.len());
    for (a, b) in actual.iter().zip(expected) {
        assert_eq!(
            (a.event_id, a.event_type, a.version),
            (b.event_id, b.event_type, b.version)
        );
        assert!(a.timestamp.is_some());
        assert!(a.task_id > 0);
        assert_eq!(
            a.decision_task_scheduled_event_attributes,
            b.decision_task_scheduled_event_attributes
        );
        assert_eq!(
            a.decision_task_started_event_attributes,
            b.decision_task_started_event_attributes
        );
        assert_eq!(
            a.decision_task_completed_event_attributes,
            b.decision_task_completed_event_attributes
        );
        assert_eq!(
            a.activity_task_scheduled_event_attributes,
            b.activity_task_scheduled_event_attributes
        );
        assert_eq!(
            a.activity_task_completed_event_attributes,
            b.activity_task_completed_event_attributes
        );
        assert_eq!(
            a.workflow_execution_completed_event_attributes,
            b.workflow_execution_completed_event_attributes
        );
        if let (Some(a), Some(b)) = (
            &a.activity_task_started_event_attributes,
            &b.activity_task_started_event_attributes,
        ) {
            assert_eq!(
                (&a.identity, a.scheduled_event_id, a.attempt),
                (&b.identity, b.scheduled_event_id, b.attempt)
            );
        }
        if let (Some(a), Some(b)) = (
            &a.workflow_execution_started_event_attributes,
            &b.workflow_execution_started_event_attributes,
        ) {
            assert_eq!(
                (&a.workflow_type, &a.task_list, &a.input, &a.request_id),
                (&b.workflow_type, &b.task_list, &b.input, &b.request_id)
            );
        }
    }
}

fn state_projection(
    s: &cadence_persistence::history_contract::WorkflowExecutionInfo,
) -> (i32, i32, i64, i64, i64, i64, i64) {
    (
        s.state,
        s.close_status,
        s.next_event_id,
        s.last_write_version,
        s.last_first_event_id,
        s.last_processed_event,
        s.decision_schedule_id,
    )
}

fn verify(echo: &Echo) -> Vec<WorkflowSnapshot> {
    use EventType::*;
    assert_eq!(
        echo.events
            .iter()
            .map(|e| e.event_type.unwrap())
            .collect::<Vec<_>>(),
        [
            WorkflowExecutionStarted,
            DecisionTaskScheduled,
            DecisionTaskStarted,
            DecisionTaskCompleted,
            ActivityTaskScheduled,
            ActivityTaskStarted,
            ActivityTaskCompleted,
            DecisionTaskScheduled,
            DecisionTaskStarted,
            DecisionTaskCompleted,
            WorkflowExecutionCompleted,
        ]
    );
    let capture = &echo.capture;
    let encoding = Encoding::parse(&capture.execution_blob.encoding).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let h = echo.harness();
    let mut snapshots = Vec::new();
    rt.block_on(echo.play(
        &h,
        |_, run| snapshots.push(h.execs.snapshot(&capture.workflow_id, run).unwrap()),
        false,
    ));
    let expected_next_ids: Vec<_> = capture
        .nodes
        .iter()
        .skip(1)
        .map(|n| n.id)
        .chain(std::iter::once(capture.next_event_id))
        .collect();
    assert_eq!(
        snapshots
            .iter()
            .map(|s| s.execution_info.next_event_id)
            .collect::<Vec<_>>(),
        expected_next_ids
    );
    assert_eq!(snapshots[2].activity_infos[0].key, 5);
    assert_eq!(
        snapshots[snapshots.len() - 3]
            .execution_info
            .decision_schedule_id,
        8
    );
    let nodes = h.history.nodes.lock().unwrap();
    assert_eq!(
        nodes.iter().map(|n| n.node_id).collect::<Vec<_>>(),
        capture.nodes.iter().map(|n| n.id).collect::<Vec<_>>()
    );
    let events: Vec<_> = nodes
        .iter()
        .zip(&capture.nodes)
        .flat_map(|(node, expected)| {
            assert_eq!(node.data.encoding, expected.blob.encoding);
            let actual = thrift_blob(node.data.data.clone());
            let actual_events = history_blob::decode(&actual).unwrap();
            assert_eq!(
                actual_events.len(),
                history_blob::decode(&expected.blob.history())
                    .unwrap()
                    .len()
            );
            assert_eq!(history_blob::encode_slice(&actual_events).data, actual.data);
            actual_events
        })
        .collect();
    assert_event_semantics(&events, &echo.events);
    assert!(events
        .windows(2)
        .all(|pair| pair[0].task_id < pair[1].task_id));
    let row = ExecutionRow {
        key: WorkflowKey {
            shard_id: 0,
            domain_id: *uuid::Uuid::parse_str(DOMAIN_ID).unwrap().as_bytes(),
            workflow_id: capture.workflow_id.clone(),
            run_id: *uuid::Uuid::parse_str(&capture.run_id).unwrap().as_bytes(),
        },
        next_event_id: capture.next_event_id,
        last_write_version: capture.last_write_version,
        data: STANDARD.decode(&capture.execution_blob.data).unwrap(),
        data_encoding: capture.execution_blob.encoding.clone(),
    };
    let (captured, _, captured_versions, _) = decode_execution_info(&row).unwrap();
    assert!(captured_versions.is_some());
    let closed = snapshots.last().unwrap();
    let (decoded, _, versions, _) =
        decode_execution_info(&snapshot_to_execution_row(closed, 0, encoding).unwrap()).unwrap();
    assert!(versions.is_some());
    assert_eq!(
        state_projection(&closed.execution_info),
        state_projection(&decoded)
    );
    assert_eq!(state_projection(&decoded), state_projection(&captured));
    assert_eq!(
        (decoded.state, decoded.close_status),
        (capture.state, capture.close_status)
    );
    assert_eq!(
        decoded.history_size,
        nodes
            .iter()
            .map(|node| node.data.data.len() as i64)
            .sum::<i64>()
    );
    assert_eq!(
        captured.history_size,
        capture
            .nodes
            .iter()
            .map(|node| node.blob.history().data.len() as i64)
            .sum::<i64>()
    );
    assert_eq!(closed.activity_infos.len(), capture.pending_activities);
    assert!(closed.buffered_events.is_empty());
    assert_eq!(h.execs.inner.lock().unwrap().updates, nodes.len() - 1);
    assert_eq!(h.execs.transfer_types().iter().filter(|&&kind| kind == crate::task::deps::ptask_type::TRANSFER_TASK_TYPE_ACTIVITY_TASK).count(), usize::from(!echo.local));
    rt.block_on(async {
        echo.play(&echo.harness(), |_, _| {}, true).await;
        echo.verify_failed_decision().await;
        echo.verify_stale_owner().await;
    });
    println!(
        "verified route={} events={} nodes={} closed={:?} and fault guards",
        echo.route(),
        events.len(),
        nodes.len(),
        state_projection(&decoded)
    );
    snapshots
}

impl Echo {
    async fn verify_failed_decision(&self) {
        let h = self.harness();
        self.clock(&h, 0);
        let run = h
            .engine
            .start_workflow_execution(&self.start)
            .await
            .unwrap()
            .run_id;
        self.clock(&h, 2);
        h.engine
            .record_decision_task_started(&self.decision_start(&run, 2))
            .await
            .unwrap();
        let decisions = vec![
            self.decisions[0].clone(),
            Decision {
                decision_type: Some(DecisionType::CompleteWorkflowExecution),
                ..Default::default()
            },
        ];
        let response = self.apply_decisions(&h, &run, 0, decisions).await.unwrap();
        assert!(response.activities_to_dispatch_locally.is_empty());
        let snap = h.execs.snapshot(&self.capture.workflow_id, &run).unwrap();
        assert!(snap.activity_infos.is_empty());
        assert_ne!(snap.execution_info.state, self.capture.state);
        let nodes = h.history.nodes.lock().unwrap();
        let events: Vec<_> = nodes
            .iter()
            .flat_map(|n| history_blob::decode(&thrift_blob(n.data.data.clone())).unwrap())
            .collect();
        assert!(events
            .iter()
            .any(|e| e.event_type == Some(EventType::DecisionTaskFailed)));
        assert!(!events.iter().any(|e| matches!(
            e.event_type,
            Some(EventType::ActivityTaskScheduled | EventType::DecisionTaskCompleted)
        )));
    }

    async fn verify_stale_owner(&self) {
        let h = self.harness();
        self.clock(&h, 0);
        let run = h
            .engine
            .start_workflow_execution(&self.start)
            .await
            .unwrap()
            .run_id;
        self.clock(&h, 2);
        let range = h.core.shard.range_id();
        h.execs.inner.lock().unwrap().update_errors.push_back(
            PersistenceError::ShardOwnershipLost {
                shard_id: h.core.shard.shard_id(),
                expected_range_id: range,
                actual_range_id: range + 1,
            },
        );
        assert!(matches!(
            h.engine
                .record_decision_task_started(&self.decision_start(&run, 2))
                .await,
            Err(HistoryError::PersistenceShardOwnershipLost { .. })
        ));
        let snap = h.execs.snapshot(&self.capture.workflow_id, &run).unwrap();
        assert_eq!(snap.execution_info.next_event_id, 3);
        assert_eq!(snap.execution_info.decision_schedule_id, 2);
        assert_eq!(h.execs.inner.lock().unwrap().updates, 0);
        assert_eq!(
            h.history
                .nodes
                .lock()
                .unwrap()
                .iter()
                .map(|n| n.node_id)
                .collect::<Vec<_>>(),
            [1, 3]
        );
    }

    fn route(&self) -> &'static str {
        if self.local {
            "local"
        } else {
            "matching"
        }
    }
}

fn cpu_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: the pointer is writable for a timespec and the call does not retain it.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    assert_eq!(rc, 0);
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

fn pin(cpu: usize) {
    let tid = std::fs::read_link("/proc/thread-self").unwrap();
    assert!(std::process::Command::new("taskset")
        .args([
            "-pc",
            &cpu.to_string(),
            tid.file_name().unwrap().to_str().unwrap()
        ])
        .output()
        .unwrap()
        .status
        .success());
    // SAFETY: sched_getcpu takes no pointers and has no preconditions.
    assert_eq!(unsafe { libc::sched_getcpu() }, cpu as i32);
}

fn reset(h: &Harness) {
    h.cache.clear_all_for_test();
    *h.execs.inner.lock().unwrap() = Default::default();
    h.history.nodes.lock().unwrap().clear();
}

fn run_worker(
    echo: &Echo,
    snapshots: &[WorkflowSnapshot],
    cpu: usize,
    sample: usize,
    barrier: &Barrier,
) {
    pin(cpu);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let harnesses: Vec<_> = (0..GROUP).map(|_| echo.harness()).collect();
    let groups = if sample % 4 < 2 { 128 } else { 256 };
    let count = groups * GROUP;
    let route = echo.route();
    rt.block_on(async {
        for h in &harnesses {
            echo.play(h, |_, _| {}, false).await;
            reset(h);
        }
        let clocked_first = sample >= SAMPLES / 2;
        for stage_clock in [clocked_first, !clocked_first] {
            barrier.wait();
            let mut elapsed = 0;
            let mut wall = 0;
            let mut stages = [0; STAGES.len()];
            for _ in 0..groups {
                let wall_start = Instant::now();
                let begin = cpu_ns();
                for h in &harnesses {
                    let mut previous = if stage_clock { cpu_ns() } else { 0 };
                    echo.play(
                        h,
                        |stage, _| {
                            if stage_clock {
                                let next = cpu_ns();
                                stages[stage] += next - previous;
                                previous = next;
                            }
                        },
                        false,
                    )
                    .await;
                }
                elapsed += cpu_ns() - begin;
                wall += wall_start.elapsed().as_nanos() as u64;
                for h in &harnesses {
                    reset(h);
                }
            }
            println!("engine,{sample},{route},{cpu},{count},{stage_clock},{elapsed},{wall}");
            if stage_clock {
                for (stage, time) in STAGES.iter().zip(stages) {
                    println!("transition,{sample},{route},{cpu},{count},{stage},{time}");
                }
            }
        }
    });

    let blobs: Vec<_> = echo
        .capture
        .nodes
        .iter()
        .map(|node| node.blob.history())
        .collect();
    let batches: Vec<_> = blobs
        .iter()
        .map(|blob| history_blob::decode(blob).unwrap())
        .collect();
    barrier.wait();
    time_codec(sample, route, cpu, count, "history_encode", || {
        for batch in &batches {
            black_box(history_blob::encode_slice(black_box(batch)));
        }
    });
    barrier.wait();
    time_codec(sample, route, cpu, count, "history_decode", || {
        for blob in &blobs {
            black_box(history_blob::decode(black_box(blob)).unwrap());
        }
    });
    barrier.wait();
    time_codec(sample, route, cpu, count, "sql_execution_encode", || {
        for snapshot in snapshots {
            black_box(
                snapshot_to_execution_row(black_box(snapshot), 0, Encoding::ThriftRW).unwrap(),
            );
        }
    });
}

fn time_codec(
    sample: usize,
    route: &str,
    cpu: usize,
    count: usize,
    stage: &str,
    mut work: impl FnMut(),
) {
    for _ in 0..GROUP {
        work();
    }
    let wall = Instant::now();
    let start = cpu_ns();
    for _ in 0..count {
        work();
    }
    println!(
        "codec,{sample},{route},{cpu},{count},{stage},{},{}",
        cpu_ns() - start,
        wall.elapsed().as_nanos()
    );
}

fn fixtures() -> [Echo; 2] {
    let mut captures: std::collections::BTreeMap<String, Capture> =
        serde_json::from_str(include_str!("history_replay_echo.json")).unwrap();
    [
        Echo::new(captures.remove("local").unwrap(), true),
        Echo::new(captures.remove("matching").unwrap(), false),
    ]
}

#[test]
fn echo_replay_matches_captured_history() {
    for echo in &fixtures() {
        verify(echo);
    }
}

#[test]
#[ignore = "hosted CPU diagnostic; supply HISTORY_REPLAY_CPUS and run optimized"]
fn echo_replay_cpu() {
    let cpus: Vec<usize> = std::env::var("HISTORY_REPLAY_CPUS")
        .unwrap()
        .split(',')
        .map(|cpu| cpu.parse().unwrap())
        .collect();
    assert_eq!(cpus.len(), 2);
    assert_ne!(cpus[0], cpus[1]);
    let echoes = fixtures();
    let snapshots = [verify(&echoes[0]), verify(&echoes[1])];
    println!("target_budget_ns={CPU_BUDGET_NS:.3}");
    let barrier = Barrier::new(cpus.len());
    for sample in 0..SAMPLES {
        std::thread::scope(|scope| {
            for (index, (echo, snapshots)) in echoes.iter().zip(&snapshots).enumerate() {
                let cpu = cpus[(index + sample) % 2];
                let barrier = &barrier;
                scope.spawn(move || run_worker(echo, snapshots, cpu, sample, barrier));
            }
        });
    }
}
