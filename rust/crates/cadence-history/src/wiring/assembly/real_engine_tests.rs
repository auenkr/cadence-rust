//! Ports of history_engine_test.go / history_engine2_test.go / history_engine3_eventsv2_test.go flows that need
//! real mutable state + persistence. They drive the real `HistoryEngine` over the in-memory stores of
//! `real_engine_harness` (instead of gomock persistence): each test starts a workflow through the engine
//! and then performs the Go test's record/respond steps.
use cadence_api::enums::{DecisionType, ParentClosePolicy};
use cadence_api::service_types::{
    RequestCancelWorkflowExecutionRequest, SignalWithStartWorkflowExecutionRequest,
};
use cadence_api::tasks::*;
use cadence_api::tasktoken::{JsonTaskTokenSerializer, TaskToken};
use cadence_api::types::*;

use crate::engine::deps::*;
use crate::engine::types::*;
use crate::wiring::assembly::real_engine_harness::*;

const WF: &str = "wf-1";
const TL: &str = "tl-1";
const IDENTITY: &str = "identity-1";

fn tl() -> TaskList {
    TaskList {
        name: TL.into(),
        ..Default::default()
    }
}

fn start_req(request_id: &str) -> HistoryStartWorkflowExecutionRequest {
    HistoryStartWorkflowExecutionRequest {
        domain_uuid: DOMAIN_ID.into(),
        start_request: Some(StartWorkflowExecutionRequest {
            domain: DOMAIN_NAME.into(),
            workflow_id: WF.into(),
            workflow_type: Some(WorkflowType {
                name: "wf-type".into(),
            }),
            task_list: Some(tl()),
            execution_start_to_close_timeout_seconds: Some(100),
            task_start_to_close_timeout_seconds: Some(10),
            identity: IDENTITY.into(),
            request_id: request_id.into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn start(h: &Harness) -> String {
    h.engine
        .start_workflow_execution(&start_req("start-req"))
        .await
        .expect("start")
        .run_id
}

fn exec(run: &str) -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: WF.into(),
        run_id: run.into(),
    })
}

#[tokio::test]
async fn child_start_history_carries_the_active_cluster_selection_policy() {
    let h = Harness::new();
    let (scope, name) = crate::constants::TEST_ACTIVE_CLUSTER_ATTRIBUTE;
    let attribute = ClusterAttribute {
        scope: scope.into(),
        name: name.into(),
    };
    *h.domain_active_clusters.lock().unwrap() = vec![
        (None, CLUSTER.into()),
        (Some(attribute.clone()), CLUSTER.into()),
    ];
    let policy = ActiveClusterSelectionPolicy {
        cluster_attribute: Some(attribute),
    };
    let mut req = start_req("child-start-req");
    req.start_request
        .as_mut()
        .unwrap()
        .active_cluster_selection_policy = Some(policy.clone());
    req.parent_execution_info = Some(ParentExecutionInfo {
        domain_uuid: DOMAIN_ID.into(),
        domain: DOMAIN_NAME.into(),
        execution: Some(WorkflowExecution::new("parent", "parent-run")),
        initiated_id: 5,
    });

    let run = h
        .engine
        .start_workflow_execution(&req)
        .await
        .unwrap()
        .run_id;
    let (context, release) = h
        .cache
        .get_or_create(DOMAIN_ID, &exec(&run).unwrap())
        .await
        .unwrap();
    let state = context.load_state().await.unwrap();
    let events = state.read_events(1, 2).await.unwrap();
    let attrs = events[0]
        .workflow_execution_started_event_attributes
        .as_ref()
        .unwrap();
    assert_eq!(
        attrs.active_cluster_selection_policy.as_ref(),
        Some(&policy)
    );
    release(None);
}

async fn decision_started(
    h: &Harness,
    run: &str,
    schedule_id: i64,
    request_id: &str,
) -> HResult<RecordDecisionTaskStartedResponse> {
    h.engine
        .record_decision_task_started(&RecordDecisionTaskStartedRequest {
            domain_uuid: DOMAIN_ID.into(),
            workflow_execution: exec(run),
            schedule_id,
            task_id: 100,
            request_id: request_id.into(),
            poll_request: Some(PollForDecisionTaskRequest {
                domain: DOMAIN_NAME.into(),
                task_list: Some(tl()),
                identity: IDENTITY.into(),
                ..Default::default()
            }),
        })
        .await
}

async fn assert_last_append_is_readable(h: &Harness) {
    use cadence_persistence::history_contract::GoHistoryV2Store;

    let append = h.history.nodes.lock().unwrap().last().unwrap().clone();
    let page = h
        .history
        .read_history_branch(
            cadence_persistence::history_contract::HistoryBranchRequest {
                min_node_id: append.node_id,
                max_node_id: append.node_id + 1,
                ..append.clone()
            },
        )
        .await
        .expect("read separately appended history");
    assert_eq!(page.nodes.last(), Some(&append.data));
}

#[tokio::test]
async fn persisted_shard_checkpoint_survives_handoff_and_fences_stale_ack() {
    use crate::shard_context::{HistoryTaskCategory, HistoryTaskKey, ShardContextError};
    use crate::wiring::persistence::shard_events::SqlShardPersistence;

    let original = Harness::with_shared_shard_lease();
    let transfer = HistoryTaskCategory::Transfer;
    let ack = HistoryTaskKey::immediate(21);
    original
        .core
        .shard
        .update_queue_ack_level(transfer, ack)
        .unwrap();
    let persistence = SqlShardPersistence::new(original.execs.clone());
    let before = persistence.get_shard(0).unwrap();
    assert_eq!(before.owner, "original");
    assert_eq!(before.transfer_ack_level, ack.task_id);

    let successor = original.acquire_as("successor");
    assert_eq!(successor.core.shard.get_queue_ack_level(transfer), ack);
    assert_eq!(successor.core.shard.range_id(), before.range_id + 1);

    let stale_ack = HistoryTaskKey::immediate(90);
    assert!(matches!(
        original
            .core
            .shard
            .update_queue_ack_level(transfer, stale_ack),
        Err(ShardContextError::ShardOwnershipLost(_))
    ));
    assert!(original.core.shard.is_closed());
    let after = persistence.get_shard(0).unwrap();
    assert_eq!(after.owner, "successor");
    assert_eq!(after.range_id, successor.core.shard.range_id());
    assert_eq!(after.transfer_ack_level, ack.task_id);
    assert_eq!(after.queue_states, before.queue_states);

    let new_ack = HistoryTaskKey::immediate(25);
    successor
        .core
        .shard
        .update_queue_ack_level(transfer, new_ack)
        .unwrap();
    assert_eq!(
        persistence.get_shard(0).unwrap().transfer_ack_level,
        new_ack.task_id
    );
}

#[tokio::test]
async fn shared_shard_lease_fences_inflight_create() {
    let original = Harness::with_shared_shard_lease();
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let resume = std::sync::Arc::new(tokio::sync::Notify::new());
    *original.execs.create_pause.lock().unwrap() = Some((entered.clone(), resume.clone()));
    let engine = original.engine.clone();
    let pending = tokio::spawn(async move {
        engine
            .start_workflow_execution(&start_req("stale-start"))
            .await
    });
    entered.notified().await;

    let successor = original.acquire_as("successor");
    assert_eq!(
        successor.core.shard.range_id(),
        original.core.shard.range_id() + 1
    );
    *successor.execs.create_pause.lock().unwrap() = None;
    resume.notify_one();
    assert!(matches!(
        pending.await.unwrap(),
        Err(HistoryError::PersistenceShardOwnershipLost { .. })
    ));
    {
        let state = successor.execs.inner.lock().unwrap();
        assert!(state.current.is_empty());
        assert!(state.runs.is_empty());
    }
    assert!(successor.execs.transfer_types().is_empty());
    assert!(successor.execs.timer_types().is_empty());
    assert_last_append_is_readable(&successor).await;
    let run = start(&successor).await;
    assert_eq!(successor.execs.current_run(WF).unwrap().run_id, run);
    assert!(!successor.execs.transfer_types().is_empty());
}

#[tokio::test]
async fn shared_shard_lease_fences_inflight_update() {
    let original = Harness::with_shared_shard_lease();
    let run = start(&original).await;
    let before = original.execs.snapshot(WF, &run).unwrap();
    let transfer = original.execs.transfer_types();
    let timer = original.execs.timer_types();
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let resume = std::sync::Arc::new(tokio::sync::Notify::new());
    *original.execs.update_pause.lock().unwrap() = Some((entered.clone(), resume.clone()));
    let pending_run = run.clone();
    let (successor, result) = tokio::join!(
        async {
            entered.notified().await;
            let successor = original.acquire_as("successor");
            *successor.execs.update_pause.lock().unwrap() = None;
            resume.notify_one();
            successor
        },
        decision_started(&original, &pending_run, 2, "stale-decision")
    );

    assert!(matches!(
        result,
        Err(HistoryError::PersistenceShardOwnershipLost { .. })
    ));
    assert_eq!(successor.execs.snapshot(WF, &run).unwrap(), before);
    assert_eq!(successor.execs.transfer_types(), transfer);
    assert_eq!(successor.execs.timer_types(), timer);
    assert_eq!(successor.history.nodes.lock().unwrap().len(), 2);
    assert_last_append_is_readable(&successor).await;

    decision_started(&successor, &run, 2, "current-decision")
        .await
        .expect("new owner starts the decision");
    assert!(
        successor
            .execs
            .snapshot(WF, &run)
            .unwrap()
            .execution_info
            .next_event_id
            > before.execution_info.next_event_id
    );
}

#[tokio::test]
async fn successor_pages_and_completes_committed_transfer_tasks() {
    use crate::queuev2::deps::{
        ExecutionManager, GetHistoryTasksRequest, HistoryTaskCategory, HistoryTaskKey,
        RangeCompleteHistoryTaskRequest,
    };
    use crate::wiring::persistence::queues::SqlExecutionManager;

    let original = Harness::with_shared_shard_lease();
    let old_run = start(&original).await;
    let successor = original.acquire_as("successor");
    let mut request = start_req("new-workflow");
    request.start_request.as_mut().unwrap().workflow_id = "wf-2".into();
    let new_run = successor
        .engine
        .start_workflow_execution(&request)
        .await
        .unwrap()
        .run_id;

    let queue = SqlExecutionManager::new(successor.execs.clone(), successor.core.shard.shard_id());
    let query = GetHistoryTasksRequest {
        task_category: HistoryTaskCategory::TRANSFER,
        inclusive_min_task_key: HistoryTaskKey::new_immediate(0),
        exclusive_max_task_key: HistoryTaskKey::new_immediate(i64::MAX),
        page_size: 1,
        next_page_token: None,
        shard_id: None,
    };
    let category = cadence_persistence::history_contract::HistoryTaskCategory {
        category_type: 1,
        category_id: 1,
    };
    let mut expected = Vec::new();
    for (workflow, run) in [(WF, old_run.as_str()), ("wf-2", new_run.as_str())] {
        let snapshot = successor.execs.snapshot(workflow, run).unwrap();
        let rows = &snapshot.tasks_by_category[&category];
        assert!(!rows.is_empty());
        expected.extend(rows.iter().map(|row| (row.task_id, workflow, run)));
    }
    expected.sort_unstable();
    let mut next_page_token = None;
    for &(task_id, workflow, run) in &expected {
        let page = queue
            .get_history_tasks(GetHistoryTasksRequest {
                next_page_token,
                ..query.clone()
            })
            .await
            .unwrap();
        assert_eq!(page.tasks.len(), 1);
        assert_eq!(page.tasks[0].get_task_id(), task_id);
        assert_eq!(page.tasks[0].get_workflow_id(), workflow);
        assert_eq!(page.tasks[0].get_run_id(), run);
        assert!(page.next_page_token.is_some());
        next_page_token = page.next_page_token;
    }
    let tail = queue
        .get_history_tasks(GetHistoryTasksRequest {
            next_page_token,
            ..query.clone()
        })
        .await
        .unwrap();
    assert!(tail.tasks.is_empty());
    assert!(tail.next_page_token.is_none());

    let first_id = expected[0].0;
    // The max key is exclusive. Another shard cannot read or complete these tasks.
    for (shard_id, max_task_id) in [(None, first_id), (Some(1), i64::MAX)] {
        let page = queue
            .get_history_tasks(GetHistoryTasksRequest {
                exclusive_max_task_key: HistoryTaskKey::new_immediate(max_task_id),
                shard_id,
                ..query.clone()
            })
            .await
            .unwrap();
        assert!(page.tasks.is_empty());
        assert!(page.next_page_token.is_none());
    }
    let complete = RangeCompleteHistoryTaskRequest {
        task_category: HistoryTaskCategory::TRANSFER,
        inclusive_min_task_key: HistoryTaskKey::new_immediate(first_id),
        exclusive_max_task_key: HistoryTaskKey::new_immediate(first_id + 1),
        page_size: 1,
        shard_id: None,
    };
    let skipped = queue
        .range_complete_history_task(RangeCompleteHistoryTaskRequest {
            shard_id: Some(1),
            ..complete.clone()
        })
        .await
        .unwrap();
    assert_eq!(skipped.tasks_completed, 0);
    let completed = queue
        .range_complete_history_task(complete.clone())
        .await
        .unwrap();
    assert_eq!(completed.tasks_completed, 1);
    assert_eq!(
        queue
            .range_complete_history_task(complete)
            .await
            .unwrap()
            .tasks_completed,
        0
    );
    let remaining = queue.get_history_tasks(query).await.unwrap();
    assert_eq!(remaining.tasks.len(), 1);
    assert_eq!(remaining.tasks[0].get_task_id(), expected[1].0);
}

#[tokio::test]
async fn timer_queue_matches_sqlite_across_shard_handoff() {
    use cadence_persistence::history_contract;
    use cadence_persistence::history_sql_backend::SqlBackend;
    use cadence_persistence::history_sql_sqlite::SqlitePool;
    use cadence_persistence::history_task_sql::{HistoryTaskQuery, SqlHistoryTasks};
    use cadence_persistence::sqlblobs::Encoding;

    use crate::queuev2::deps::{
        unix_nano_time, ExecutionManager, GetHistoryTasksRequest, HistoryTaskCategory,
        HistoryTaskKey, RangeCompleteHistoryTaskRequest,
    };
    use crate::wiring::persistence::queues::SqlExecutionManager;

    let original = Harness::with_shared_shard_lease();
    let old_run = start(&original).await;
    let successor = original.acquire_as("successor");
    let mut request = start_req("new-workflow");
    request.start_request.as_mut().unwrap().workflow_id = "wf-2".into();
    let new_run = successor
        .engine
        .start_workflow_execution(&request)
        .await
        .unwrap()
        .run_id;

    let shard_id = successor.core.shard.shard_id();
    let backend = SqlBackend::sqlite(std::sync::Arc::new(
        SqlitePool::open("", "rwc", std::time::Duration::from_secs(1), "memory").unwrap(),
    ));
    let schema = include_str!("../../../../../../go/schema/sqlite/cadence/schema.sql");
    let timer_schema = schema
        .split(';')
        .find(|statement| statement.contains("CREATE TABLE timer_tasks"))
        .unwrap();
    backend
        .autocommit(|tx| tx.execute(timer_schema, &[]))
        .unwrap();
    let sql = SqlHistoryTasks {
        backend,
        shard_id,
        encoding: Encoding::ThriftRW,
        target_cluster: CLUSTER.into(),
    };
    let category = history_contract::HistoryTaskCategory {
        category_type: 2,
        category_id: 2,
    };
    let mut expected = Vec::new();
    for (workflow, run) in [(WF, old_run.as_str()), ("wf-2", new_run.as_str())] {
        let snapshot = successor.execs.snapshot(workflow, run).unwrap();
        let rows = &snapshot.tasks_by_category[&category];
        assert!(!rows.is_empty());
        sql.create(shard_id, category.clone(), rows).unwrap();
        expected.extend(rows.iter().map(|row| {
            (
                row.visibility_timestamp_unix_nanos,
                row.task_id,
                workflow,
                run,
            )
        }));
    }
    expected.sort_unstable();
    assert_eq!(
        expected[0].0, expected[1].0,
        "exercise a same-timestamp continuation"
    );

    let queue = SqlExecutionManager::new(successor.execs.clone(), shard_id);
    let query = GetHistoryTasksRequest {
        task_category: HistoryTaskCategory::TIMER,
        inclusive_min_task_key: HistoryTaskKey::new(unix_nano_time(expected[0].0), i64::MAX),
        exclusive_max_task_key: HistoryTaskKey::new(unix_nano_time(i64::MAX), 0),
        page_size: 1,
        next_page_token: None,
        shard_id: None,
    };
    let mut sql_query = HistoryTaskQuery {
        shard_id,
        category,
        min_timestamp_unix_nanos: expected[0].0,
        max_timestamp_unix_nanos: i64::MAX,
        page_size: 1,
        ..Default::default()
    };
    let mut next_page_token = None;
    for (position, &(timestamp, id, workflow, run)) in expected.iter().enumerate() {
        let persisted = sql.get_page(&sql_query).unwrap();
        let page = queue
            .get_history_tasks(GetHistoryTasksRequest {
                next_page_token,
                ..query.clone()
            })
            .await
            .unwrap();
        assert_eq!(persisted.tasks.len(), 1);
        assert_eq!(page.tasks.len(), 1);
        assert_eq!(
            page.tasks[0].get_task_key(),
            HistoryTaskKey::new(unix_nano_time(timestamp), id)
        );
        assert_eq!(persisted.tasks[0].task_id, id);
        assert_eq!(
            persisted.tasks[0].visibility_timestamp_unix_nanos,
            timestamp
        );
        assert_eq!(page.tasks[0].get_workflow_id(), workflow);
        assert_eq!(page.tasks[0].get_run_id(), run);
        assert_eq!(
            page.next_page_token.as_deref().unwrap_or_default(),
            persisted.next_page_token
        );
        assert_eq!(
            page.next_page_token.is_some(),
            position + 1 < expected.len()
        );
        sql_query.next_page_token = persisted.next_page_token;
        next_page_token = page.next_page_token;
    }

    let exclusive = queue
        .get_history_tasks(GetHistoryTasksRequest {
            exclusive_max_task_key: query.inclusive_min_task_key,
            ..query.clone()
        })
        .await
        .unwrap();
    assert!(exclusive.tasks.is_empty());

    let complete = RangeCompleteHistoryTaskRequest {
        task_category: HistoryTaskCategory::TIMER,
        inclusive_min_task_key: query.inclusive_min_task_key,
        exclusive_max_task_key: query.exclusive_max_task_key,
        page_size: 1,
        shard_id: None,
    };
    let wrong_shard = queue
        .range_complete_history_task(RangeCompleteHistoryTaskRequest {
            shard_id: Some(shard_id + 1),
            ..complete.clone()
        })
        .await
        .unwrap();
    assert_eq!(wrong_shard.tasks_completed, 0);
    assert_eq!(
        queue
            .range_complete_history_task(complete)
            .await
            .unwrap()
            .tasks_completed,
        1
    );
    sql_query.next_page_token.clear();
    assert_eq!(sql.range_complete(&sql_query).unwrap(), 1);
    let remaining = queue.get_history_tasks(query).await.unwrap();
    let persisted = sql.get_page(&sql_query).unwrap();
    assert_eq!(remaining.tasks[0].get_task_id(), expected[1].1);
    assert_eq!(remaining.tasks[0].get_task_id(), persisted.tasks[0].task_id);
}

fn token(run: &str, schedule_id: i64) -> Vec<u8> {
    JsonTaskTokenSerializer::serialize(&TaskToken {
        domain_id: DOMAIN_ID.into(),
        workflow_id: WF.into(),
        run_id: run.into(),
        schedule_id,
        ..Default::default()
    })
    .unwrap()
}

async fn decision_completed(
    h: &Harness,
    run: &str,
    schedule_id: i64,
    decisions: Vec<Decision>,
) -> HResult<HistoryRespondDecisionTaskCompletedResponse> {
    decision_completed_on(&h.engine, run, schedule_id, decisions).await
}

async fn decision_completed_on(
    engine: &crate::engine::runtime::HistoryEngine,
    run: &str,
    schedule_id: i64,
    decisions: Vec<Decision>,
) -> HResult<HistoryRespondDecisionTaskCompletedResponse> {
    engine
        .respond_decision_task_completed(&HistoryRespondDecisionTaskCompletedRequest {
            domain_uuid: DOMAIN_ID.into(),
            complete_request: Some(RespondDecisionTaskCompletedRequest {
                task_token: token(run, schedule_id),
                decisions,
                identity: IDENTITY.into(),
                ..Default::default()
            }),
        })
        .await
}

fn complete_decision() -> Decision {
    Decision {
        decision_type: Some(DecisionType::CompleteWorkflowExecution),
        complete_workflow_execution_decision_attributes: Some(
            CompleteWorkflowExecutionDecisionAttributes {
                result: b"done".to_vec(),
            },
        ),
        ..Default::default()
    }
}

fn schedule_activity_decision(id: &str) -> Decision {
    Decision {
        decision_type: Some(DecisionType::ScheduleActivityTask),
        schedule_activity_task_decision_attributes: Some(ScheduleActivityTaskDecisionAttributes {
            activity_id: id.into(),
            activity_type: Some(ActivityType {
                name: "act-type".into(),
            }),
            domain: DOMAIN_NAME.into(),
            task_list: Some(tl()),
            input: b"in".to_vec(),
            schedule_to_close_timeout_seconds: Some(100),
            schedule_to_start_timeout_seconds: Some(10),
            start_to_close_timeout_seconds: Some(50),
            heartbeat_timeout_seconds: Some(5),
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn activity_started(
    h: &Harness,
    run: &str,
    schedule_id: i64,
    request_id: &str,
) -> HResult<RecordActivityTaskStartedResponse> {
    h.engine
        .record_activity_task_started(&RecordActivityTaskStartedRequest {
            domain_uuid: DOMAIN_ID.into(),
            workflow_execution: exec(run),
            schedule_id,
            task_id: 101,
            request_id: request_id.into(),
            poll_request: Some(PollForActivityTaskRequest {
                domain: DOMAIN_NAME.into(),
                task_list: Some(tl()),
                identity: IDENTITY.into(),
                ..Default::default()
            }),
        })
        .await
}

/// Starts a workflow and runs the first decision to a ScheduleActivityTask; returns (run id, activity schedule id).
async fn with_scheduled_activity(h: &Harness) -> (String, i64) {
    let run = start(h).await;
    decision_started(h, &run, 2, "dec-req")
        .await
        .expect("decision started");
    decision_completed(h, &run, 2, vec![schedule_activity_decision("act-1")])
        .await
        .expect("decision completed");
    (run, 5)
}

// ---- start (TestStartWorkflowExecution / history_engine2 start tests)

#[tokio::test]
async fn start_creates_run_current_execution_and_first_decision() {
    let h = Harness::new();
    let run = start(&h).await;
    let snap = h.execs.snapshot(WF, &run).expect("persisted");
    assert_eq!(
        snap.execution_info.next_event_id, 3,
        "WorkflowExecutionStarted + DecisionTaskScheduled"
    );
    assert_eq!(snap.execution_info.decision_schedule_id, 2);
    assert_eq!(snap.execution_info.state, WORKFLOW_STATE_RUNNING);
    assert_eq!(h.execs.current_run(WF).unwrap().run_id, run);
    assert!(
        !h.history.nodes.lock().unwrap().is_empty(),
        "start events appended to history branch"
    );
    assert!(
        h.execs.transfer_types().contains(&0),
        "decision transfer task"
    );
    assert!(
        !h.execs.timer_types().is_empty(),
        "workflow timeout timer task"
    );
}

#[tokio::test]
async fn start_same_request_id_is_idempotent() {
    let h = Harness::new();
    let run = start(&h).await;
    let again = h
        .engine
        .start_workflow_execution(&start_req("start-req"))
        .await;
    match again {
        Ok(r) => assert_eq!(r.run_id, run),
        Err(e) => panic!("duplicate start with same request id must return the same run: {e}"),
    }
    assert_eq!(h.execs.inner.lock().unwrap().runs.len(), 1);
}

#[tokio::test]
async fn start_with_different_request_id_while_running_is_rejected() {
    let h = Harness::new();
    start(&h).await;
    let err = h
        .engine
        .start_workflow_execution(&start_req("other-req"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("already"), "{err}");
    assert_eq!(h.execs.inner.lock().unwrap().runs.len(), 1);
}

// ---- RecordDecisionTaskStarted (TestRecordDecisionTaskStarted*)

#[tokio::test]
async fn record_decision_started_marks_decision_started() {
    let h = Harness::new();
    let run = start(&h).await;
    let resp = decision_started(&h, &run, 2, "dec-req")
        .await
        .expect("started");
    assert_eq!(
        resp.workflow_type.as_ref().map(|t| t.name.as_str()),
        Some("wf-type")
    );
    let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert_eq!(info.decision_started_id, 3);
    assert_eq!(info.decision_request_id, "dec-req");
    assert_eq!(info.next_event_id, 4);
    assert_ne!(info.state, WORKFLOW_STATE_COMPLETED);
}

#[tokio::test]
async fn record_decision_started_same_request_id_is_idempotent() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req")
        .await
        .expect("first");
    decision_started(&h, &run, 2, "dec-req")
        .await
        .expect("duplicate request id returns the same started decision");
    assert_eq!(
        h.execs
            .snapshot(WF, &run)
            .unwrap()
            .execution_info
            .next_event_id,
        4
    );
}

#[tokio::test]
async fn record_decision_started_different_request_id_is_already_started() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req")
        .await
        .expect("first");
    let err = decision_started(&h, &run, 2, "dec-req-2")
        .await
        .unwrap_err();
    assert!(
        matches!(err, HistoryError::EventAlreadyStarted(_)),
        "{err:?}"
    );
}

#[tokio::test]
async fn record_decision_started_unknown_schedule_id_is_entity_not_exists() {
    let h = Harness::new();
    let run = start(&h).await;
    let err = decision_started(&h, &run, 1, "dec-req").await.unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("not exist")
            || err.to_string().to_lowercase().contains("not found"),
        "{err}"
    );
}

#[tokio::test]
async fn record_decision_started_unknown_workflow_is_not_found() {
    let h = Harness::new();
    let err = decision_started(&h, "00000000-0000-0000-0000-000000000009", 2, "dec-req")
        .await
        .unwrap_err();
    assert!(err.to_string().to_lowercase().contains("not"), "{err}");
}

// ---- RespondDecisionTaskCompleted (TestRespondDecisionTaskCompleted*)

#[tokio::test]
async fn respond_decision_completed_invalid_token() {
    let h = Harness::new();
    let err = h
        .engine
        .respond_decision_task_completed(&HistoryRespondDecisionTaskCompletedRequest {
            domain_uuid: DOMAIN_ID.into(),
            complete_request: Some(RespondDecisionTaskCompletedRequest {
                task_token: b"{not json".to_vec(),
                ..Default::default()
            }),
        })
        .await
        .unwrap_err();
    assert!(!err.to_string().is_empty());
}

#[tokio::test]
async fn respond_decision_completed_no_execution() {
    let h = Harness::new();
    let err = decision_completed(&h, "00000000-0000-0000-0000-000000000009", 2, vec![])
        .await
        .unwrap_err();
    assert!(err.to_string().to_lowercase().contains("not"), "{err}");
}

#[tokio::test]
async fn respond_decision_completed_task_not_started() {
    let h = Harness::new();
    let run = start(&h).await;
    let err = decision_completed(&h, &run, 2, vec![]).await.unwrap_err();
    assert!(err.to_string().to_lowercase().contains("not"), "{err}");
}

#[tokio::test]
async fn respond_decision_completed_task_already_completed() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    decision_completed(&h, &run, 2, vec![])
        .await
        .expect("first completion");
    let err = decision_completed(&h, &run, 2, vec![]).await.unwrap_err();
    assert!(err.to_string().to_lowercase().contains("not"), "{err}");
}

#[tokio::test]
async fn respond_decision_completed_complete_workflow_success() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    decision_completed(&h, &run, 2, vec![complete_decision()])
        .await
        .expect("completed");
    let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert_eq!(info.state, WORKFLOW_STATE_COMPLETED);
    assert_eq!(info.close_status, WORKFLOW_CLOSE_STATUS_COMPLETED);
    // Started, Scheduled, Started, DecisionCompleted, WorkflowCompleted
    assert_eq!(info.next_event_id, 6);
    assert!(
        h.execs.transfer_types().contains(&2),
        "close execution transfer task"
    );
}

#[tokio::test]
async fn respond_decision_completed_fail_workflow_success() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    let fail = Decision {
        decision_type: Some(DecisionType::FailWorkflowExecution),
        fail_workflow_execution_decision_attributes: Some(
            FailWorkflowExecutionDecisionAttributes {
                reason: Some("reason".into()),
                details: b"details".to_vec(),
            },
        ),
        ..Default::default()
    };
    decision_completed(&h, &run, 2, vec![fail])
        .await
        .expect("completed");
    let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert_eq!(info.state, WORKFLOW_STATE_COMPLETED);
    assert_eq!(info.close_status, WORKFLOW_CLOSE_STATUS_FAILED);
}

#[tokio::test]
async fn respond_decision_completed_single_activity_scheduled() {
    let h = Harness::new();
    let (run, _) = with_scheduled_activity(&h).await;
    let snap = h.execs.snapshot(WF, &run).unwrap();
    assert_eq!(snap.activity_infos.len(), 1);
    assert_eq!(snap.activity_infos[0].key, 5);
    // Started, Scheduled, Started, DecisionCompleted, ActivityScheduled
    assert_eq!(snap.execution_info.next_event_id, 6);
    assert_eq!(
        snap.execution_info.decision_schedule_id, -23,
        "no new decision pending (EmptyEventID)"
    );
    assert!(
        h.execs.transfer_types().contains(&1),
        "activity transfer task"
    );
}

#[tokio::test]
async fn respond_decision_completed_bad_decision_attributes_fails_decision_task() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    // CompleteWorkflowExecution without attributes is a bad decision.
    let bad = Decision {
        decision_type: Some(DecisionType::CompleteWorkflowExecution),
        ..Default::default()
    };
    decision_completed(&h, &run, 2, vec![bad])
        .await
        .expect("Go records DecisionTaskFailed and schedules a new decision");
    let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert_ne!(
        info.state, WORKFLOW_STATE_COMPLETED,
        "workflow stays open after a bad decision"
    );
}

#[tokio::test]
async fn respond_decision_failed_over_max_attempts_does_not_terminate() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    {
        let mut inner = h.execs.inner.lock().unwrap();
        let snap = inner
            .runs
            .get_mut(&(DOMAIN_ID.into(), WF.into(), run.clone()))
            .unwrap();
        snap.execution_info.decision_attempt = 100_000;
    }
    h.engine
        .respond_decision_task_failed(&HistoryRespondDecisionTaskFailedRequest {
            domain_uuid: DOMAIN_ID.into(),
            failed_request: Some(RespondDecisionTaskFailedRequest {
                task_token: token(&run, 2),
                identity: IDENTITY.into(),
                ..Default::default()
            }),
        })
        .await
        .expect("failed");
    let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert_ne!(
        info.state, WORKFLOW_STATE_COMPLETED,
        "Go only records DecisionTaskFailed; no termination"
    );
}

// ---- RespondActivityTask* / RecordActivityTaskStarted

#[tokio::test]
async fn record_activity_started_success() {
    let h = Harness::new();
    let (run, sched) = with_scheduled_activity(&h).await;
    let resp = activity_started(&h, &run, sched, "act-req")
        .await
        .expect("started");
    assert_eq!(
        resp.scheduled_event.as_ref().map(|e| e.event_id),
        Some(sched)
    );
    let snap = h.execs.snapshot(WF, &run).unwrap();
    assert_eq!(
        snap.execution_info.next_event_id, 7,
        "ActivityTaskStarted appended"
    );
}

#[tokio::test]
async fn record_activity_started_unknown_schedule_id() {
    let h = Harness::new();
    let (run, _) = with_scheduled_activity(&h).await;
    let err = activity_started(&h, &run, 3, "act-req").await.unwrap_err();
    assert!(err.to_string().to_lowercase().contains("not"), "{err}");
}

#[tokio::test]
async fn record_activity_started_different_request_id_is_already_started() {
    let h = Harness::new();
    let (run, sched) = with_scheduled_activity(&h).await;
    activity_started(&h, &run, sched, "act-req").await.unwrap();
    let err = activity_started(&h, &run, sched, "act-req-2")
        .await
        .unwrap_err();
    assert!(
        matches!(err, HistoryError::EventAlreadyStarted(_)),
        "{err:?}"
    );
}

fn activity_token(run: &str, sched: i64) -> Vec<u8> {
    JsonTaskTokenSerializer::serialize(&TaskToken {
        domain_id: DOMAIN_ID.into(),
        workflow_id: WF.into(),
        run_id: run.into(),
        schedule_id: sched,
        ..Default::default()
    })
    .unwrap()
}

#[tokio::test]
async fn respond_activity_completed_success_schedules_decision() {
    let h = Harness::new();
    let (run, sched) = with_scheduled_activity(&h).await;
    activity_started(&h, &run, sched, "act-req").await.unwrap();
    h.engine
        .respond_activity_task_completed(&HistoryRespondActivityTaskCompletedRequest {
            domain_uuid: DOMAIN_ID.into(),
            complete_request: Some(RespondActivityTaskCompletedRequest {
                task_token: activity_token(&run, sched),
                result: b"r".to_vec(),
                identity: IDENTITY.into(),
            }),
        })
        .await
        .expect("completed");
    let snap = h.execs.snapshot(WF, &run).unwrap();
    assert!(snap.activity_infos.is_empty());
    // + ActivityTaskCompleted + DecisionTaskScheduled
    assert_eq!(snap.execution_info.next_event_id, 9);
    assert_ne!(snap.execution_info.decision_schedule_id, 0);
}

#[tokio::test]
async fn respond_activity_completed_task_not_started() {
    let h = Harness::new();
    let (run, sched) = with_scheduled_activity(&h).await;
    let err = h
        .engine
        .respond_activity_task_completed(&HistoryRespondActivityTaskCompletedRequest {
            domain_uuid: DOMAIN_ID.into(),
            complete_request: Some(RespondActivityTaskCompletedRequest {
                task_token: activity_token(&run, sched),
                ..Default::default()
            }),
        })
        .await
        .unwrap_err();
    assert!(err.to_string().to_lowercase().contains("not"), "{err}");
}

#[tokio::test]
async fn respond_activity_failed_success_schedules_decision() {
    let h = Harness::new();
    let (run, sched) = with_scheduled_activity(&h).await;
    activity_started(&h, &run, sched, "act-req").await.unwrap();
    h.engine
        .respond_activity_task_failed(&HistoryRespondActivityTaskFailedRequest {
            domain_uuid: DOMAIN_ID.into(),
            failed_request: Some(RespondActivityTaskFailedRequest {
                task_token: activity_token(&run, sched),
                reason: Some("reason".into()),
                details: b"d".to_vec(),
                identity: IDENTITY.into(),
                ..Default::default()
            }),
        })
        .await
        .expect("failed");
    let snap = h.execs.snapshot(WF, &run).unwrap();
    assert!(snap.activity_infos.is_empty());
    assert_eq!(snap.execution_info.next_event_id, 9);
}

// ---- Signal / SignalWithStart / Terminate

#[tokio::test]
async fn signal_workflow_execution_appends_event() {
    let h = Harness::new();
    let run = start(&h).await;
    h.engine
        .signal_workflow_execution(&HistorySignalWorkflowExecutionRequest {
            domain_uuid: DOMAIN_ID.into(),
            signal_request: Some(SignalWorkflowExecutionRequest {
                domain: DOMAIN_NAME.into(),
                workflow_execution: exec(&run),
                signal_name: "sig".into(),
                input: b"in".to_vec(),
                identity: IDENTITY.into(),
                request_id: "sig-req".into(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect("signal");
    let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert_eq!(info.signal_count, 1);
    assert_eq!(info.next_event_id, 4);
}

#[tokio::test]
async fn signal_workflow_execution_unknown_workflow() {
    let h = Harness::new();
    let err = h
        .engine
        .signal_workflow_execution(&HistorySignalWorkflowExecutionRequest {
            domain_uuid: DOMAIN_ID.into(),
            signal_request: Some(SignalWorkflowExecutionRequest {
                domain: DOMAIN_NAME.into(),
                workflow_execution: exec("00000000-0000-0000-0000-000000000009"),
                signal_name: "sig".into(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(err.to_string().to_lowercase().contains("not"), "{err}");
}

fn sws_req(request_id: &str) -> HistorySignalWithStartWorkflowExecutionRequest {
    HistorySignalWithStartWorkflowExecutionRequest {
        domain_uuid: DOMAIN_ID.into(),
        signal_with_start_request: Some(SignalWithStartWorkflowExecutionRequest {
            domain: DOMAIN_NAME.into(),
            workflow_id: WF.into(),
            workflow_type: Some(WorkflowType {
                name: "wf-type".into(),
            }),
            task_list: Some(tl()),
            execution_start_to_close_timeout_seconds: Some(100),
            task_start_to_close_timeout_seconds: Some(10),
            identity: IDENTITY.into(),
            request_id: request_id.into(),
            signal_name: "sig".into(),
            signal_input: b"in".to_vec(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn signal_with_start_starts_new_workflow_with_signal() {
    let h = Harness::new();
    let resp = h
        .engine
        .signal_with_start_workflow_execution(&sws_req("sws-1"))
        .await
        .expect("sws");
    let snap = h.execs.snapshot(WF, &resp.run_id).expect("persisted");
    assert_eq!(snap.execution_info.signal_count, 1);
    // Started, Signaled, DecisionTaskScheduled
    assert_eq!(snap.execution_info.next_event_id, 4);
    assert_eq!(h.execs.current_run(WF).unwrap().run_id, resp.run_id);
}

#[tokio::test]
async fn signal_with_start_signals_running_workflow() {
    let h = Harness::new();
    let run = start(&h).await;
    let resp = h
        .engine
        .signal_with_start_workflow_execution(&sws_req("sws-2"))
        .await
        .expect("sws");
    assert_eq!(resp.run_id, run);
    let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert_eq!(info.signal_count, 1);
    assert_eq!(info.next_event_id, 4);
}

#[tokio::test]
async fn terminate_workflow_execution_closes_run() {
    let h = Harness::new();
    let run = start(&h).await;
    h.engine
        .terminate_workflow_execution(&HistoryTerminateWorkflowExecutionRequest {
            domain_uuid: DOMAIN_ID.into(),
            terminate_request: Some(TerminateWorkflowExecutionRequest {
                domain: DOMAIN_NAME.into(),
                workflow_execution: exec(&run),
                reason: "r".into(),
                identity: IDENTITY.into(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect("terminate");
    let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert_eq!(info.state, WORKFLOW_STATE_COMPLETED);
    assert_eq!(info.close_status, WORKFLOW_CLOSE_STATUS_TERMINATED);
}

// ---- batch 2: heartbeat, timers, markers, request cancel

#[tokio::test]
async fn record_activity_heartbeat_success() {
    let h = Harness::new();
    let (run, sched) = with_scheduled_activity(&h).await;
    activity_started(&h, &run, sched, "act-req").await.unwrap();
    let resp = h
        .engine
        .record_activity_task_heartbeat(&HistoryRecordActivityTaskHeartbeatRequest {
            domain_uuid: DOMAIN_ID.into(),
            heartbeat_request: Some(RecordActivityTaskHeartbeatRequest {
                task_token: activity_token(&run, sched),
                details: b"hb".to_vec(),
                identity: IDENTITY.into(),
            }),
        })
        .await
        .expect("heartbeat");
    assert!(!resp.cancel_requested);
    // Heartbeat writes no history event.
    assert_eq!(
        h.execs
            .snapshot(WF, &run)
            .unwrap()
            .execution_info
            .next_event_id,
        7
    );
}

#[tokio::test]
async fn respond_decision_completed_start_timer_creates_timer() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    let timer = Decision {
        decision_type: Some(DecisionType::StartTimer),
        start_timer_decision_attributes: Some(StartTimerDecisionAttributes {
            timer_id: "t1".into(),
            start_to_fire_timeout_seconds: Some(5),
        }),
        ..Default::default()
    };
    decision_completed(&h, &run, 2, vec![timer])
        .await
        .expect("completed");
    let snap = h.execs.snapshot(WF, &run).unwrap();
    assert_eq!(snap.timer_infos.len(), 1);
    // + DecisionCompleted + TimerStarted
    assert_eq!(snap.execution_info.next_event_id, 6);
}

#[tokio::test]
async fn respond_decision_completed_record_marker_appends_event() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    let marker = Decision {
        decision_type: Some(DecisionType::RecordMarker),
        record_marker_decision_attributes: Some(RecordMarkerDecisionAttributes {
            marker_name: "m".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    decision_completed(&h, &run, 2, vec![marker])
        .await
        .expect("completed");
    assert_eq!(
        h.execs
            .snapshot(WF, &run)
            .unwrap()
            .execution_info
            .next_event_id,
        6
    );
}

#[tokio::test]
async fn request_cancel_workflow_execution_appends_event() {
    let h = Harness::new();
    let run = start(&h).await;
    h.engine
        .request_cancel_workflow_execution(&HistoryRequestCancelWorkflowExecutionRequest {
            domain_uuid: DOMAIN_ID.into(),
            cancel_request: Some(RequestCancelWorkflowExecutionRequest {
                domain: DOMAIN_NAME.into(),
                workflow_execution: exec(&run),
                identity: IDENTITY.into(),
                request_id: "cancel-req".into(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect("cancel");
    let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert!(info.cancel_requested);
    assert_eq!(info.next_event_id, 4);
}

// ---- batch 3: activity canceled, continue-as-new, child, external signal/cancel, retry policy

/// Runs the first decision with one decision and returns the run id (decision completed at event 4).
async fn run_first_decision(h: &Harness, d: Decision) -> String {
    let run = start(h).await;
    decision_started(h, &run, 2, "dec-req")
        .await
        .expect("decision started");
    decision_completed(h, &run, 2, vec![d])
        .await
        .expect("decision completed");
    run
}

async fn signal(h: &Harness, run: &str) {
    h.engine
        .signal_workflow_execution(&HistorySignalWorkflowExecutionRequest {
            domain_uuid: DOMAIN_ID.into(),
            signal_request: Some(SignalWorkflowExecutionRequest {
                domain: DOMAIN_NAME.into(),
                workflow_execution: exec(run),
                signal_name: "sig".into(),
                identity: IDENTITY.into(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect("signal");
}

fn cancel_activity_decision() -> Decision {
    Decision {
        decision_type: Some(DecisionType::RequestCancelActivityTask),
        request_cancel_activity_task_decision_attributes: Some(
            RequestCancelActivityTaskDecisionAttributes {
                activity_id: "act-1".into(),
            },
        ),
        ..Default::default()
    }
}

fn canceled_req(run: &str, sched: i64) -> HistoryRespondActivityTaskCanceledRequest {
    HistoryRespondActivityTaskCanceledRequest {
        domain_uuid: DOMAIN_ID.into(),
        cancel_request: Some(RespondActivityTaskCanceledRequest {
            task_token: activity_token(run, sched),
            details: b"d".to_vec(),
            identity: IDENTITY.into(),
        }),
    }
}

#[tokio::test]
async fn respond_activity_canceled_after_cancel_requested_success() {
    let h = Harness::new();
    let (run, sched) = with_scheduled_activity(&h).await;
    activity_started(&h, &run, sched, "act-req").await.unwrap();
    signal(&h, &run).await;
    // events: 6 started, 7 signaled, 8 decision scheduled
    decision_started(&h, &run, 8, "dec-req-2")
        .await
        .expect("started");
    decision_completed(&h, &run, 8, vec![cancel_activity_decision()])
        .await
        .expect("completed");
    let ai = h.execs.snapshot(WF, &run).unwrap();
    assert_eq!(
        ai.activity_infos.len(),
        1,
        "started activity stays until the worker responds"
    );
    h.engine
        .respond_activity_task_canceled(&canceled_req(&run, sched))
        .await
        .expect("canceled");
    let snap = h.execs.snapshot(WF, &run).unwrap();
    assert!(snap.activity_infos.is_empty());
}

#[tokio::test]
async fn respond_activity_canceled_without_cancel_request_is_internal_error() {
    // Go AddActivityTaskCanceledEvent rejects an activity whose cancel was never requested.
    let h = Harness::new();
    let (run, sched) = with_scheduled_activity(&h).await;
    activity_started(&h, &run, sched, "act-req").await.unwrap();
    let res = h
        .engine
        .respond_activity_task_canceled(&canceled_req(&run, sched))
        .await;
    assert!(res.is_err());
}

#[tokio::test]
async fn respond_activity_canceled_not_started_is_error() {
    let h = Harness::new();
    let (run, sched) = with_scheduled_activity(&h).await;
    assert!(h
        .engine
        .respond_activity_task_canceled(&canceled_req(&run, sched))
        .await
        .is_err());
}

#[tokio::test]
async fn request_cancel_activity_decision_before_start_cancels_activity() {
    let h = Harness::new();
    let (run, _) = with_scheduled_activity(&h).await;
    signal(&h, &run).await; // 6 signaled, 7 decision scheduled
    decision_started(&h, &run, 7, "dec-req-2")
        .await
        .expect("started");
    decision_completed(&h, &run, 7, vec![cancel_activity_decision()])
        .await
        .expect("completed");
    let snap = h.execs.snapshot(WF, &run).unwrap();
    // Not-started activity is canceled immediately: no activity left.
    assert!(snap.activity_infos.is_empty());
}

#[tokio::test]
async fn respond_decision_continue_as_new_closes_run_and_starts_new() {
    use std::future::{poll_fn, Future};
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::{sync::Notify, time::timeout};

    let h = Harness::new();
    let d = Decision {
        decision_type: Some(DecisionType::ContinueAsNewWorkflowExecution),
        continue_as_new_workflow_execution_decision_attributes: Some(
            ContinueAsNewWorkflowExecutionDecisionAttributes {
                workflow_type: Some(WorkflowType {
                    name: "wf-type".into(),
                }),
                task_list: Some(tl()),
                input: b"next".to_vec(),
                execution_start_to_close_timeout_seconds: Some(100),
                task_start_to_close_timeout_seconds: Some(10),
                ..Default::default()
            },
        ),
        ..Default::default()
    };
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    let append_entered = Arc::new(Notify::new());
    let append_resume = Arc::new(Notify::new());
    let update_entered = Arc::new(Notify::new());
    let update_resume = Arc::new(Notify::new());
    *h.history.append_pause.lock().unwrap() = Some((append_entered.clone(), append_resume.clone()));
    *h.execs.update_pause.lock().unwrap() = Some((update_entered.clone(), update_resume.clone()));
    let core = h.cache.core();
    let check_gate = async {
        let wait = Duration::from_secs(5);
        timeout(wait, append_entered.notified())
            .await
            .expect("closing run history append");
        let mut gate = std::pin::pin!(core.shard.lock_task_writes());
        assert!(poll_fn(|cx| std::task::Poll::Ready(gate.as_mut().poll(cx).is_ready())).await);
        append_resume.notify_one();

        timeout(wait, update_entered.notified())
            .await
            .expect("combined execution write");
        let mut gate = std::pin::pin!(core.shard.lock_task_writes());
        assert!(poll_fn(|cx| std::task::Poll::Ready(gate.as_mut().poll(cx).is_pending())).await);
        update_resume.notify_one();
    };
    let (result, ()) = tokio::join!(decision_completed(&h, &run, 2, vec![d]), check_gate);
    result.unwrap();
    let old = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert_eq!(old.state, WORKFLOW_STATE_COMPLETED);
    assert_eq!(old.close_status, WORKFLOW_CLOSE_STATUS_CONTINUED_AS_NEW);
    let cur = h.execs.current_run(WF).unwrap();
    assert_ne!(cur.run_id, run);
    let new = h.execs.snapshot(WF, &cur.run_id).unwrap().execution_info;
    assert_ne!(new.state, WORKFLOW_STATE_COMPLETED);
    // WorkflowExecutionStarted + DecisionTaskScheduled
    assert_eq!(new.next_event_id, 3);
}

#[tokio::test]
async fn respond_decision_start_child_workflow_records_initiated() {
    let h = Harness::new();
    let d = Decision {
        decision_type: Some(DecisionType::StartChildWorkflowExecution),
        start_child_workflow_execution_decision_attributes: Some(
            StartChildWorkflowExecutionDecisionAttributes {
                domain: DOMAIN_NAME.into(),
                workflow_id: "child-1".into(),
                workflow_type: Some(WorkflowType {
                    name: "child-type".into(),
                }),
                task_list: Some(tl()),
                input: b"in".to_vec(),
                execution_start_to_close_timeout_seconds: Some(100),
                task_start_to_close_timeout_seconds: Some(10),
                ..Default::default()
            },
        ),
        ..Default::default()
    };
    let run = run_first_decision(&h, d).await;
    let snap = h.execs.snapshot(WF, &run).unwrap();
    assert_eq!(snap.child_execution_infos.len(), 1);
    // + DecisionCompleted + StartChildWorkflowExecutionInitiated
    assert_eq!(snap.execution_info.next_event_id, 6);

    // Modern Go and the replicated state omit the inline event from the child row.
    h.cache.clear_all_for_test();
    let (context, release) = h
        .cache
        .get_or_create(DOMAIN_ID, &exec(&run).unwrap())
        .await
        .unwrap();
    let state = context.load_state().await.unwrap();
    let legacy = state.child_initiated_event(5).await.unwrap();
    state
        .inner
        .lock()
        .unwrap()
        .pc_children
        .get_mut(&5)
        .unwrap()
        .initiated_event
        .clear();
    let from_history = state.child_initiated_event(5).await.unwrap();
    assert_eq!(legacy, from_history);
    assert_eq!(from_history.workflow_id, "child-1");
    assert_eq!(from_history.decision_task_completed_event_id, 4);
    release(None);
}

#[tokio::test]
async fn loading_failed_over_decision_commits_the_replacement_before_returning() {
    use cadence_api::enums::{DecisionTaskFailedCause, EventType};

    struct FailedOverCluster;
    impl ClusterMetadata for FailedOverCluster {
        fn get_current_cluster_name(&self) -> String {
            CLUSTER.into()
        }

        fn cluster_name_for_failover_version(&self, version: i64) -> HResult<String> {
            Ok(if version == 2 { CLUSTER } else { "previous" }.into())
        }
    }

    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    let execution = exec(&run).unwrap();
    let (context, release) = h.cache.get_or_create(DOMAIN_ID, &execution).await.unwrap();
    let snapshot = h.execs.snapshot(WF, &run).unwrap();
    let now = h.clock.now();
    let mut state = super::engine_state::EngineMutableState::from_snapshot(
        snapshot,
        DomainCacheEntry::default(),
        0,
        std::sync::Arc::new(move || now),
    )
    .unwrap();
    state.domain.is_global_domain = true;
    state.domain.clusters = vec![CLUSTER.into(), "previous".into()];
    state.params = (h.core.state_params)(DOMAIN_ID);
    state.params.close_policy = Some(super::engine_state::ClosePolicy {
        cluster: std::sync::Arc::new(FailedOverCluster),
        replication_enabled: std::sync::Arc::new(|_, _| true),
    });
    let state = std::sync::Arc::new(state);
    context.set_state(state.clone());

    for _ in 0..2 {
        context
            .start_transaction_at_version(&state, 2)
            .await
            .unwrap();
        let persisted = h.execs.snapshot(WF, &run).unwrap().execution_info;
        assert_eq!(persisted.next_event_id, 6);
        assert_eq!(persisted.decision_schedule_id, 5);
        assert_eq!(persisted.decision_started_id, EMPTY_EVENT_ID);
    }
    let ndc_snapshot = context.clean_snapshot_for_ndc().await.unwrap();
    assert_eq!(ndc_snapshot.execution_info.next_event_id, 6);
    let events = state.read_events(4, 6).await.unwrap();
    assert_eq!(events[0].version, 2);
    assert_eq!(
        events[0]
            .decision_task_failed_event_attributes
            .as_ref()
            .unwrap()
            .cause,
        Some(DecisionTaskFailedCause::FailoverCloseDecision)
    );
    assert_eq!(events[1].event_type, Some(EventType::DecisionTaskScheduled));
    release(None);
}

async fn start_child_with_policy(policy: Option<ParentClosePolicy>, expect: i32) {
    // TestRespondDecisionTaskCompletedStartChildWorkflowWithAbandonPolicy / WithTerminatePolicy.
    let h = Harness::new();
    let d = Decision {
        decision_type: Some(DecisionType::StartChildWorkflowExecution),
        start_child_workflow_execution_decision_attributes: Some(
            StartChildWorkflowExecutionDecisionAttributes {
                domain: DOMAIN_NAME.into(),
                workflow_id: "child-1".into(),
                workflow_type: Some(WorkflowType {
                    name: "child-type".into(),
                }),
                task_list: Some(tl()),
                execution_start_to_close_timeout_seconds: Some(100),
                task_start_to_close_timeout_seconds: Some(10),
                parent_close_policy: policy,
                ..Default::default()
            },
        ),
        ..Default::default()
    };
    let run = run_first_decision(&h, d).await;
    let infos = h.execs.child_infos(WF, &run);
    assert_eq!(infos.len(), 1);
    assert_eq!(infos[0].started_workflow_id, "child-1");
    assert_eq!(infos[0].parent_close_policy, expect);
}

#[tokio::test]
async fn respond_decision_start_child_abandon_policy() {
    start_child_with_policy(Some(ParentClosePolicy::Abandon), 0).await;
}

#[tokio::test]
async fn respond_decision_start_child_terminate_policy() {
    start_child_with_policy(Some(ParentClosePolicy::Terminate), 2).await;
}

#[tokio::test]
async fn respond_decision_signal_external_records_initiated() {
    let h = Harness::new();
    let d = Decision {
        decision_type: Some(DecisionType::SignalExternalWorkflowExecution),
        signal_external_workflow_execution_decision_attributes: Some(
            SignalExternalWorkflowExecutionDecisionAttributes {
                domain: DOMAIN_NAME.into(),
                execution: Some(WorkflowExecution {
                    workflow_id: "other".into(),
                    run_id: String::new(),
                }),
                signal_name: "sig".into(),
                input: b"in".to_vec(),
                ..Default::default()
            },
        ),
        ..Default::default()
    };
    let run = run_first_decision(&h, d).await;
    let snap = h.execs.snapshot(WF, &run).unwrap();
    assert_eq!(snap.signal_infos.len(), 1);
    assert_eq!(snap.execution_info.next_event_id, 6);
}

#[tokio::test]
async fn respond_decision_request_cancel_external_records_initiated() {
    let h = Harness::new();
    let d = Decision {
        decision_type: Some(DecisionType::RequestCancelExternalWorkflowExecution),
        request_cancel_external_workflow_execution_decision_attributes: Some(
            RequestCancelExternalWorkflowExecutionDecisionAttributes {
                domain: DOMAIN_NAME.into(),
                workflow_id: "other".into(),
                ..Default::default()
            },
        ),
        ..Default::default()
    };
    let run = run_first_decision(&h, d).await;
    let snap = h.execs.snapshot(WF, &run).unwrap();
    assert_eq!(snap.request_cancel_infos.len(), 1);
    assert_eq!(snap.execution_info.next_event_id, 6);
}

#[tokio::test]
async fn start_workflow_with_retry_policy_persists_policy() {
    let h = Harness::new();
    let mut req = start_req("retry-req");
    req.start_request.as_mut().unwrap().retry_policy = Some(RetryPolicy {
        initial_interval_in_seconds: 1,
        backoff_coefficient: 2.0,
        maximum_interval_in_seconds: 10,
        maximum_attempts: 3,
        expiration_interval_in_seconds: 100,
        ..Default::default()
    });
    let run = h
        .engine
        .start_workflow_execution(&req)
        .await
        .expect("start")
        .run_id;
    let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert!(info.has_retry_policy);
    assert_eq!(info.maximum_attempts, 3);
    assert_eq!(info.initial_interval_nanos, 1_000_000_000);
}

#[tokio::test]
async fn respond_activity_failed_with_retry_policy_retries_without_history_event() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    let mut d = schedule_activity_decision("act-1");
    d.schedule_activity_task_decision_attributes
        .as_mut()
        .unwrap()
        .retry_policy = Some(RetryPolicy {
        initial_interval_in_seconds: 1,
        backoff_coefficient: 2.0,
        maximum_interval_in_seconds: 10,
        maximum_attempts: 3,
        expiration_interval_in_seconds: 100,
        ..Default::default()
    });
    decision_completed(&h, &run, 2, vec![d]).await.unwrap();
    activity_started(&h, &run, 5, "act-req").await.unwrap();
    h.engine
        .respond_activity_task_failed(&HistoryRespondActivityTaskFailedRequest {
            domain_uuid: DOMAIN_ID.into(),
            failed_request: Some(RespondActivityTaskFailedRequest {
                task_token: activity_token(&run, 5),
                reason: Some("retryable".into()),
                identity: IDENTITY.into(),
                ..Default::default()
            }),
        })
        .await
        .expect("failed");
    let snap = h.execs.snapshot(WF, &run).unwrap();
    // Activity is retried: still pending, no ActivityTaskFailed event written.
    assert_eq!(snap.activity_infos.len(), 1);
    // The ActivityTaskStarted event is not written while the activity may still retry.
    assert_eq!(snap.execution_info.next_event_id, 6);
}

// ---- batch 4: reload after cache clear, child completed errors

#[tokio::test]
async fn reload_after_cache_clear_continues_workflow() {
    let h = Harness::new();
    let (run, sched) = with_scheduled_activity(&h).await;
    h.cache.clear_all_for_test();
    activity_started(&h, &run, sched, "act-req")
        .await
        .expect("started after reload");
    h.cache.clear_all_for_test();
    h.engine
        .respond_activity_task_completed(&HistoryRespondActivityTaskCompletedRequest {
            domain_uuid: DOMAIN_ID.into(),
            complete_request: Some(RespondActivityTaskCompletedRequest {
                task_token: activity_token(&run, sched),
                result: b"r".to_vec(),
                identity: IDENTITY.into(),
            }),
        })
        .await
        .expect("completed after reload");
    let snap = h.execs.snapshot(WF, &run).unwrap();
    assert!(snap.activity_infos.is_empty());
    assert_eq!(snap.execution_info.next_event_id, 9);
}

#[tokio::test]
async fn reload_after_cache_clear_preserves_decision_state() {
    let h = Harness::new();
    let run = start(&h).await;
    h.cache.clear_all_for_test();
    decision_started(&h, &run, 2, "dec-req")
        .await
        .expect("started");
    h.cache.clear_all_for_test();
    decision_completed(&h, &run, 2, vec![complete_decision()])
        .await
        .expect("completed");
    assert_eq!(
        h.execs.snapshot(WF, &run).unwrap().execution_info.state,
        WORKFLOW_STATE_COMPLETED
    );
}

#[tokio::test]
async fn queued_semaphore_grant_updates_the_hold_once_after_cache_reload() {
    let h = Harness::build_with_config(
        |_| {},
        |config| config.enable_distributed_semaphore = std::sync::Arc::new(|_| true),
    );
    let run = run_first_decision(
        &h,
        Decision {
            decision_type: Some(DecisionType::AcquireSemaphore),
            acquire_semaphore_decision_attributes: Some(AcquireSemaphoreDecisionAttributes {
                semaphore_name: "permits".into(),
                wait_timeout_seconds: Some(60),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await;
    let pending = h.execs.snapshot(WF, &run).unwrap();
    assert_eq!(pending.semaphore_infos.len(), 1);
    let hold = &pending.semaphore_infos[0];
    assert_eq!(hold.token_id, 0);
    use crate::task::deps::ptask_type::{
        TASK_TYPE_SEMAPHORE_ACQUIRE_TIMEOUT, TRANSFER_TASK_TYPE_ACQUIRE_SEMAPHORE,
        TRANSFER_TASK_TYPE_RELEASE_SEMAPHORE,
    };
    assert!(h
        .execs
        .transfer_types()
        .contains(&TRANSFER_TASK_TYPE_ACQUIRE_SEMAPHORE));
    assert!(h
        .execs
        .timer_types()
        .contains(&TASK_TYPE_SEMAPHORE_ACQUIRE_TIMEOUT));

    h.cache.clear_all_for_test();
    let mut callback = RecordSemaphoreAcquiredRequest {
        domain_uuid: DOMAIN_ID.into(),
        workflow_execution: exec(&run),
        initiated_id: hold.initiated_id,
        token_id: 3,
        semaphore_name: "another-semaphore".into(),
    };
    assert_eq!(
        h.engine
            .record_semaphore_acquired(&callback)
            .await
            .unwrap_err()
            .to_string(),
        "Pending semaphore hold is for a different semaphore."
    );
    callback.semaphore_name = "permits".into();
    h.engine.record_semaphore_acquired(&callback).await.unwrap();
    let granted = h.execs.snapshot(WF, &run).unwrap();
    assert_eq!(granted.semaphore_infos[0].token_id, 3);
    assert_eq!(
        granted.execution_info.next_event_id,
        pending.execution_info.next_event_id + 2,
        "the grant records an event and schedules a decision"
    );
    h.cache.clear_all_for_test();
    h.engine.record_semaphore_acquired(&callback).await.unwrap();
    callback.token_id = 4;
    assert!(matches!(
        h.engine.record_semaphore_acquired(&callback).await,
        Err(HistoryError::EventAlreadyStarted(_))
    ));
    let after_retries = h.execs.snapshot(WF, &run).unwrap();
    assert_eq!(after_retries.semaphore_infos[0].token_id, 3);
    assert_eq!(
        after_retries.execution_info.next_event_id,
        granted.execution_info.next_event_id
    );

    let schedule_id = granted.execution_info.decision_schedule_id;
    decision_started(&h, &run, schedule_id, "release-decision")
        .await
        .unwrap();
    decision_completed(
        &h,
        &run,
        schedule_id,
        vec![Decision {
            decision_type: Some(DecisionType::ReleaseSemaphore),
            release_semaphore_decision_attributes: Some(
                cadence_api::tasks::ReleaseSemaphoreDecisionAttributes {
                    initiated_event_id: Some(hold.initiated_id),
                },
            ),
            ..Default::default()
        }],
    )
    .await
    .unwrap();
    assert!(h
        .execs
        .snapshot(WF, &run)
        .unwrap()
        .semaphore_infos
        .is_empty());
    assert!(h
        .execs
        .transfer_types()
        .contains(&TRANSFER_TASK_TYPE_RELEASE_SEMAPHORE));
}

#[tokio::test]
async fn record_child_execution_completed_unknown_child_entity_not_exists() {
    let h = Harness::new();
    let run = start(&h).await;
    let err = h
        .engine
        .record_child_execution_completed(&RecordChildExecutionCompletedRequest {
            domain_uuid: DOMAIN_ID.into(),
            workflow_execution: exec(&run),
            initiated_id: 1,
            completed_execution: Some(WorkflowExecution {
                workflow_id: "child".into(),
                run_id: String::new(),
            }),
            completion_event: Some(HistoryEvent {
                event_type: Some(cadence_api::enums::EventType::WorkflowExecutionCompleted),
                ..Default::default()
            }),
            started_id: 3,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(err.to_string().to_lowercase().contains("child"), "{err}");
}

#[tokio::test]
async fn record_child_execution_completed_child_not_started_is_stale() {
    let h = Harness::new();
    let d = Decision {
        decision_type: Some(DecisionType::StartChildWorkflowExecution),
        start_child_workflow_execution_decision_attributes: Some(
            StartChildWorkflowExecutionDecisionAttributes {
                domain: DOMAIN_NAME.into(),
                workflow_id: "child-1".into(),
                workflow_type: Some(WorkflowType {
                    name: "child-type".into(),
                }),
                task_list: Some(tl()),
                execution_start_to_close_timeout_seconds: Some(100),
                task_start_to_close_timeout_seconds: Some(10),
                ..Default::default()
            },
        ),
        ..Default::default()
    };
    let run = run_first_decision(&h, d).await;
    let res = h
        .engine
        .record_child_execution_completed(&RecordChildExecutionCompletedRequest {
            domain_uuid: DOMAIN_ID.into(),
            workflow_execution: exec(&run),
            initiated_id: 5,
            completed_execution: Some(WorkflowExecution {
                workflow_id: "child-1".into(),
                run_id: String::new(),
            }),
            completion_event: Some(HistoryEvent {
                event_type: Some(cadence_api::enums::EventType::WorkflowExecutionCompleted),
                ..Default::default()
            }),
            started_id: 7,
            ..Default::default()
        })
        .await;
    assert!(res.is_err());
}

// ---- batch 5: query workflow (history_engine_test.go TestQueryWorkflow_*), sticky query, cancel heartbeat

mod query_ports {
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use cadence_api::enums::{
        QueryConsistencyLevel, QueryRejectCondition, QueryResultType, WorkflowExecutionCloseStatus,
    };

    use super::*;
    use crate::engine::runtime::{ClientChecker, QueryMatchingClient};
    use crate::engine::test_support::TestConfig;
    use crate::query::{
        Registry, TerminationState, TerminationType, WorkflowQueryResult as RegResult,
    };

    /// Minimal fake Matching: records the task list of every QueryWorkflow call.
    #[derive(Default)]
    struct FakeMatching {
        answer: Vec<u8>,
        sticky_unavailable: bool,
        calls: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl QueryMatchingClient for FakeMatching {
        async fn query_workflow(
            &self,
            _: &str,
            _: &QueryWorkflowRequest,
            task_list: Option<&TaskList>,
        ) -> HResult<QueryWorkflowResponse> {
            self.calls
                .lock()
                .unwrap()
                .push(task_list.map(|t| t.name.clone()).unwrap_or_default());
            if self.sticky_unavailable {
                return Err(HistoryError::StickyWorkerUnavailable);
            }
            Ok(QueryWorkflowResponse {
                query_result: self.answer.clone(),
                ..Default::default()
            })
        }
    }

    struct SupportsSticky;
    impl ClientChecker for SupportsSticky {
        fn supports_sticky_query(&self, _: &str, _: &str) -> bool {
            true
        }
    }

    fn harness_with(matching: Arc<FakeMatching>, raw: Arc<FakeMatching>) -> Harness {
        Harness::build(move |e| {
            e.matching_client = matching;
            e.raw_matching_client = raw;
            e.client_checker = Arc::new(SupportsSticky);
        })
    }

    fn qreq(
        run: &str,
        level: Option<QueryConsistencyLevel>,
        reject: Option<QueryRejectCondition>,
    ) -> HistoryQueryWorkflowRequest {
        HistoryQueryWorkflowRequest {
            domain_uuid: DOMAIN_ID.into(),
            request: Some(QueryWorkflowRequest {
                domain: DOMAIN_NAME.into(),
                execution: exec(run),
                query: Some(WorkflowQuery::default()),
                query_reject_condition: reject,
                query_consistency_level: level,
            }),
        }
    }

    /// First decision completed (activity scheduled), then a signal schedules and starts a second decision.
    async fn with_in_flight_decision(h: &Harness) -> String {
        let (run, _) = with_scheduled_activity(h).await;
        signal(h, &run).await; // 6 signaled, 7 decision scheduled
        decision_started(h, &run, 7, "dec-req-2")
            .await
            .expect("decision started");
        run
    }

    async fn raw_registry(h: &Harness, run: &str) -> Arc<Registry> {
        let (ctx, release) = h
            .engine
            .execution_cache
            .get_or_create_workflow_execution(DOMAIN_ID, &exec(run).unwrap())
            .await
            .expect("ctx");
        let state = ctx.load_workflow_execution().await.expect("load");
        let reg = state
            .get_query_registry()
            .raw_registry_for_test()
            .expect("raw registry");
        release(None);
        reg
    }

    fn assert_registry_empty(r: &Registry) {
        assert!(!r.has_buffered_query());
        assert!(!r.has_completed_query());
        assert!(!r.has_unblocked_query());
        assert!(!r.has_failed_query());
    }

    #[tokio::test]
    async fn query_strong_reject_when_consistent_query_not_enabled() {
        // TestQueryWorkflow_RejectBasedOnNotEnabled (cluster-level switch half).
        let h = Harness::build(|e| {
            e.config = Arc::new(TestConfig {
                no_consistent_query: true,
                ..Default::default()
            })
        });
        let err = h
            .engine
            .query_workflow(
                &qreq("any", Some(QueryConsistencyLevel::Strong), None),
                None,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("does not enable strongly consistent query"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn query_strong_reject_when_consistent_query_not_enabled_by_domain() {
        // TestQueryWorkflow_RejectBasedOnNotEnabled (per-domain half).
        let h = Harness::build(|e| {
            e.config = Arc::new(TestConfig {
                no_consistent_query_by_domain: true,
                ..Default::default()
            })
        });
        let err = h
            .engine
            .query_workflow(
                &qreq("any", Some(QueryConsistencyLevel::Strong), None),
                None,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("does not enable strongly consistent query"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn query_reject_based_on_completed() {
        let h = Harness::new();
        let run = run_first_decision(&h, complete_decision()).await;
        let resp = h
            .engine
            .query_workflow(&qreq(&run, None, Some(QueryRejectCondition::NotOpen)), None)
            .await
            .expect("query")
            .response
            .unwrap();
        assert!(resp.query_result.is_empty());
        assert_eq!(
            resp.query_rejected.unwrap().close_status,
            Some(WorkflowExecutionCloseStatus::Completed)
        );
    }

    #[tokio::test]
    async fn query_reject_based_on_failed() {
        let h = Harness::new();
        let fail = Decision {
            decision_type: Some(DecisionType::FailWorkflowExecution),
            fail_workflow_execution_decision_attributes: Some(
                FailWorkflowExecutionDecisionAttributes {
                    reason: Some("failure reason".into()),
                    details: vec![1, 2, 3],
                },
            ),
            ..Default::default()
        };
        let run = run_first_decision(&h, fail).await;
        for cond in [
            QueryRejectCondition::NotOpen,
            QueryRejectCondition::NotCompletedCleanly,
        ] {
            let resp = h
                .engine
                .query_workflow(&qreq(&run, None, Some(cond)), None)
                .await
                .expect("query")
                .response
                .unwrap();
            assert!(resp.query_result.is_empty());
            assert_eq!(
                resp.query_rejected.unwrap().close_status,
                Some(WorkflowExecutionCloseStatus::Failed)
            );
        }
    }

    #[tokio::test]
    async fn query_first_decision_not_completed() {
        // TestQueryWorkflow_FirstDecisionNotCompleted: the load loop waits ~1s, then ErrQueryWorkflowBeforeFirstDecision.
        let h = Harness::new();
        let run = start(&h).await;
        decision_started(&h, &run, 2, "dec-req").await.unwrap();
        let err = h
            .engine
            .query_workflow(&qreq(&run, None, None), None)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("at least one decision task"),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn query_directly_through_matching() {
        let matching = Arc::new(FakeMatching {
            answer: vec![1, 2, 3],
            ..Default::default()
        });
        let h = harness_with(matching.clone(), Arc::new(FakeMatching::default()));
        let run = with_in_flight_decision(&h).await;
        let resp = h
            .engine
            .query_workflow(
                &qreq(
                    &run,
                    Some(QueryConsistencyLevel::Eventual),
                    Some(QueryRejectCondition::NotOpen),
                ),
                None,
            )
            .await
            .expect("query")
            .response
            .unwrap();
        assert!(resp.query_rejected.is_none());
        assert_eq!(resp.query_result, vec![1, 2, 3]);
        assert_eq!(matching.calls.lock().unwrap().as_slice(), [TL.to_string()]);
    }

    #[tokio::test]
    async fn query_consistent_buffer_full() {
        let h = Harness::new();
        let run = with_in_flight_decision(&h).await;
        let reg = raw_registry(&h, &run).await;
        reg.buffer_query(WorkflowQuery::default()); // max buffered query count is 1
        let err = h
            .engine
            .query_workflow(&qreq(&run, Some(QueryConsistencyLevel::Strong), None), None)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("consistent query buffer is full"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn query_decision_task_dispatch_timeout() {
        let h = Harness::new();
        let run = with_in_flight_decision(&h).await;
        let reg = raw_registry(&h, &run).await;
        let deadline = Instant::now() + Duration::from_millis(800);
        let res = h
            .engine
            .query_workflow(
                &qreq(&run, Some(QueryConsistencyLevel::Strong), None),
                Some(deadline),
            )
            .await;
        assert!(res.is_err());
        assert_registry_empty(&reg);
    }

    #[tokio::test]
    async fn query_decision_task_dispatch_complete() {
        let h = Harness::new();
        let run = with_in_flight_decision(&h).await;
        let reg = raw_registry(&h, &run).await;
        let updater = {
            let reg = reg.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                let ids = reg.get_buffered_ids();
                assert_eq!(ids.len(), 1);
                for id in ids {
                    let state = TerminationState {
                        termination_type: TerminationType::Completed,
                        query_result: Some(RegResult {
                            result_type: Some(QueryResultType::Answered),
                            answer: Some(vec![1, 2, 3]),
                            error_message: String::new(),
                        }),
                        failure: None,
                    };
                    reg.set_termination_state(&id, state).unwrap();
                }
            }
        };
        let started = Instant::now();
        let req = qreq(&run, Some(QueryConsistencyLevel::Strong), None);
        let (res, _) = tokio::join!(h.engine.query_workflow(&req, None), updater);
        assert!(started.elapsed() >= Duration::from_millis(300));
        assert_eq!(
            res.expect("query").response.unwrap().query_result,
            vec![1, 2, 3]
        );
        assert!(!reg.has_buffered_query());
        assert!(!reg.has_completed_query());
    }

    fn active_active_attr() -> ClusterAttribute {
        ClusterAttribute {
            scope: crate::constants::TEST_ACTIVE_CLUSTER_ATTRIBUTE.0.into(),
            name: crate::constants::TEST_ACTIVE_CLUSTER_ATTRIBUTE.1.into(),
        }
    }

    /// Starts a run carrying `TestActiveClusterSelectionPolicy` on an active-active domain active in this cluster.
    async fn active_active_in_flight_decision(h: &Harness) -> String {
        *h.domain_active_clusters.lock().unwrap() = vec![
            (None, CLUSTER.into()),
            (Some(active_active_attr()), CLUSTER.into()),
        ];
        let mut req = start_req("start-req");
        req.start_request
            .as_mut()
            .unwrap()
            .active_cluster_selection_policy = Some(ActiveClusterSelectionPolicy {
            cluster_attribute: Some(active_active_attr()),
        });
        let run = h
            .engine
            .start_workflow_execution(&req)
            .await
            .expect("start")
            .run_id;
        decision_started(h, &run, 2, "dec-req")
            .await
            .expect("decision started");
        decision_completed(h, &run, 2, vec![schedule_activity_decision("act-1")])
            .await
            .expect("decision completed");
        signal(h, &run).await;
        decision_started(h, &run, 7, "dec-req-2")
            .await
            .expect("decision started");
        run
    }

    /// TestQueryWorkflow_DecisionTaskDispatch_Complete_ActiveActive
    #[tokio::test]
    async fn query_decision_task_dispatch_complete_active_active() {
        let h = Harness::new();
        let run = active_active_in_flight_decision(&h).await;
        let reg = raw_registry(&h, &run).await;
        let updater = {
            let reg = reg.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                let ids = reg.get_buffered_ids();
                assert_eq!(ids.len(), 1);
                for id in ids {
                    let state = TerminationState {
                        termination_type: TerminationType::Completed,
                        query_result: Some(RegResult {
                            result_type: Some(QueryResultType::Answered),
                            answer: Some(vec![1, 2, 3]),
                            error_message: String::new(),
                        }),
                        failure: None,
                    };
                    reg.set_termination_state(&id, state).unwrap();
                }
            }
        };
        let started = Instant::now();
        let req = qreq(&run, Some(QueryConsistencyLevel::Strong), None);
        let (res, _) = tokio::join!(h.engine.query_workflow(&req, None), updater);
        assert!(started.elapsed() >= Duration::from_millis(300));
        assert_eq!(
            res.expect("query").response.unwrap().query_result,
            vec![1, 2, 3]
        );
        assert!(!reg.has_buffered_query());
        assert!(!reg.has_completed_query());
    }

    /// Active in another cluster: the strong query is not buffered and goes straight through matching (standby path).
    #[tokio::test]
    async fn query_active_active_attribute_active_elsewhere_goes_direct() {
        let matching = Arc::new(FakeMatching {
            answer: vec![4, 5],
            ..Default::default()
        });
        let h = harness_with(matching.clone(), Arc::new(FakeMatching::default()));
        let run = active_active_in_flight_decision(&h).await;
        *h.domain_active_clusters.lock().unwrap() = vec![
            (None, CLUSTER.into()),
            (Some(active_active_attr()), "cluster-b".into()),
        ];
        let reg = raw_registry(&h, &run).await;
        let req = qreq(&run, Some(QueryConsistencyLevel::Strong), None);
        let _ = h
            .engine
            .query_workflow(&req, Some(Instant::now() + Duration::from_secs(2)))
            .await;
        assert!(!reg.has_buffered_query());
    }

    /// Start with a cluster attribute the domain does not define: Go `ClusterAttributeNotFoundError` -> errClusterAttributeNotFound.
    #[tokio::test]
    async fn start_unknown_cluster_attribute_is_rejected() {
        let h = Harness::new();
        h.domain_active_clusters.lock().unwrap().clear();
        let mut req = start_req("start-req");
        req.start_request
            .as_mut()
            .unwrap()
            .active_cluster_selection_policy = Some(ActiveClusterSelectionPolicy {
            cluster_attribute: Some(active_active_attr()),
        });
        let err = h.engine.start_workflow_execution(&req).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            crate::engine::start_workflow_execution::err_cluster_attribute_not_found().to_string()
        );
    }

    #[tokio::test]
    async fn query_decision_task_dispatch_unblocked() {
        let matching = Arc::new(FakeMatching {
            answer: vec![1, 2, 3],
            ..Default::default()
        });
        let h = harness_with(matching.clone(), Arc::new(FakeMatching::default()));
        let run = with_in_flight_decision(&h).await;
        let reg = raw_registry(&h, &run).await;
        let updater = {
            let reg = reg.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                for id in reg.get_buffered_ids() {
                    reg.set_termination_state(
                        &id,
                        TerminationState {
                            termination_type: TerminationType::Unblocked,
                            query_result: None,
                            failure: None,
                        },
                    )
                    .unwrap();
                }
            }
        };
        let req = qreq(&run, Some(QueryConsistencyLevel::Strong), None);
        let (res, _) = tokio::join!(h.engine.query_workflow(&req, None), updater);
        assert_eq!(
            res.expect("query").response.unwrap().query_result,
            vec![1, 2, 3]
        );
        assert_registry_empty(&reg);
        assert_eq!(matching.calls.lock().unwrap().len(), 1);
    }

    /// Completes the first decision with sticky attributes, leaving the run sticky-enabled with an activity pending.
    async fn sticky_run(h: &Harness) -> String {
        let run = start(h).await;
        decision_started(h, &run, 2, "dec-req")
            .await
            .expect("started");
        h.engine
            .respond_decision_task_completed(&HistoryRespondDecisionTaskCompletedRequest {
                domain_uuid: DOMAIN_ID.into(),
                complete_request: Some(RespondDecisionTaskCompletedRequest {
                    task_token: token(&run, 2),
                    decisions: vec![schedule_activity_decision("act-1")],
                    identity: IDENTITY.into(),
                    sticky_attributes: Some(StickyExecutionAttributes {
                        worker_task_list: Some(TaskList {
                            name: "sticky-tl".into(),
                            ..Default::default()
                        }),
                        schedule_to_start_timeout_seconds: Some(5),
                    }),
                    ..Default::default()
                }),
            })
            .await
            .expect("completed");
        run
    }

    #[tokio::test]
    async fn query_sticky_goes_to_sticky_task_list() {
        let matching = Arc::new(FakeMatching::default());
        let raw = Arc::new(FakeMatching {
            answer: vec![9],
            ..Default::default()
        });
        let h = harness_with(matching.clone(), raw.clone());
        let run = sticky_run(&h).await;
        let resp = h
            .engine
            .query_workflow(
                &qreq(&run, Some(QueryConsistencyLevel::Eventual), None),
                None,
            )
            .await
            .expect("query")
            .response
            .unwrap();
        assert_eq!(resp.query_result, vec![9]);
        assert_eq!(
            raw.calls.lock().unwrap().as_slice(),
            ["sticky-tl".to_string()]
        );
        assert!(matching.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn query_sticky_worker_unavailable_falls_back_to_normal_task_list() {
        let matching = Arc::new(FakeMatching {
            answer: vec![7],
            ..Default::default()
        });
        let raw = Arc::new(FakeMatching {
            sticky_unavailable: true,
            ..Default::default()
        });
        let h = harness_with(matching.clone(), raw.clone());
        let run = sticky_run(&h).await;
        let resp = h
            .engine
            .query_workflow(
                &qreq(&run, Some(QueryConsistencyLevel::Eventual), None),
                None,
            )
            .await
            .expect("query")
            .response
            .unwrap();
        assert_eq!(resp.query_result, vec![7]);
        assert_eq!(raw.calls.lock().unwrap().len(), 1);
        assert_eq!(matching.calls.lock().unwrap().as_slice(), [TL.to_string()]);
    }

    // ---- activity heartbeat after a cancel request (RecordActivityTaskHeartbeat returns CancelRequested)

    #[tokio::test]
    async fn record_activity_heartbeat_after_cancel_request_reports_cancel_requested() {
        let h = Harness::new();
        let (run, sched) = with_scheduled_activity(&h).await;
        activity_started(&h, &run, sched, "act-req").await.unwrap();
        signal(&h, &run).await; // 6 started? decision scheduled at 8 (see respond_activity_canceled_after_cancel_requested_success)
        decision_started(&h, &run, 8, "dec-req-2")
            .await
            .expect("started");
        decision_completed(&h, &run, 8, vec![cancel_activity_decision()])
            .await
            .expect("completed");
        let resp = h
            .engine
            .record_activity_task_heartbeat(&HistoryRecordActivityTaskHeartbeatRequest {
                domain_uuid: DOMAIN_ID.into(),
                heartbeat_request: Some(RecordActivityTaskHeartbeatRequest {
                    task_token: activity_token(&run, sched),
                    details: b"hb".to_vec(),
                    identity: IDENTITY.into(),
                }),
            })
            .await
            .expect("heartbeat");
        assert!(resp.cancel_requested);
    }
}

// ---- history-txnsizelimit / respond parity part 2 tests

fn token_attempt(run: &str, schedule_id: i64, attempt: i64) -> Vec<u8> {
    JsonTaskTokenSerializer::serialize(&TaskToken {
        domain_id: DOMAIN_ID.into(),
        workflow_id: WF.into(),
        run_id: run.into(),
        schedule_id,
        schedule_attempt: attempt,
        ..Default::default()
    })
    .unwrap()
}

/// Go handler.go L574-602: TransactionSizeLimitError on the decision update terminates
/// the workflow with TRANSACTION_SIZE_EXCEEDS_LIMIT and the call fails with BadRequest.
#[tokio::test]
async fn respond_decision_completed_transaction_size_limit_terminates_workflow() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    h.txn_size_limit
        .store(2000, std::sync::atomic::Ordering::SeqCst);
    let big = Decision {
        decision_type: Some(DecisionType::CompleteWorkflowExecution),
        complete_workflow_execution_decision_attributes: Some(
            CompleteWorkflowExecutionDecisionAttributes {
                result: vec![7u8; 8000],
            },
        ),
        ..Default::default()
    };
    let err = decision_completed(&h, &run, 2, vec![big])
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("exceeds limit of 2000 bytes"),
        "{err}"
    );
    let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert_eq!(info.close_status, WORKFLOW_CLOSE_STATUS_TERMINATED);
}

/// Go failDecisionHelper: attempts above DecisionRetryMaxAttempts terminate the workflow.
#[tokio::test]
async fn respond_decision_completed_attempts_exceed_limit_terminates_workflow() {
    let h = Harness::build_with_config(
        |_| {},
        |c| c.decision_retry_max_attempts = std::sync::Arc::new(|_| 1),
    );
    let run = start(&h).await;
    let bad = Decision {
        decision_type: Some(DecisionType::ScheduleActivityTask),
        schedule_activity_task_decision_attributes: Some(Default::default()),
        ..Default::default()
    };
    for _ in 0..4 {
        let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
        if info.close_status == WORKFLOW_CLOSE_STATUS_TERMINATED {
            break;
        }
        decision_started(&h, &run, info.decision_schedule_id, "dec-req")
            .await
            .unwrap();
        h.engine
            .respond_decision_task_completed(&HistoryRespondDecisionTaskCompletedRequest {
                domain_uuid: DOMAIN_ID.into(),
                complete_request: Some(RespondDecisionTaskCompletedRequest {
                    task_token: token_attempt(
                        &run,
                        info.decision_schedule_id,
                        info.decision_attempt,
                    ),
                    decisions: vec![bad.clone()],
                    identity: IDENTITY.into(),
                    ..Default::default()
                }),
            })
            .await
            .unwrap();
    }
    let info = h.execs.snapshot(WF, &run).unwrap().execution_info;
    assert_eq!(info.close_status, WORKFLOW_CLOSE_STATUS_TERMINATED);
}

/// Go L624-627: a workflow closed by the decision returns an empty response.
#[tokio::test]
async fn respond_decision_completed_closing_workflow_returns_empty_response() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    let resp = decision_completed(&h, &run, 2, vec![complete_decision()])
        .await
        .unwrap();
    assert!(resp.started_response.is_none());
    assert!(resp.activities_to_dispatch_locally.is_empty());
}

/// Go L645: the new decision returned from RespondDecisionTaskCompleted has sticky enabled.
#[tokio::test]
async fn respond_decision_completed_new_decision_has_sticky_enabled() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    let resp = h
        .engine
        .respond_decision_task_completed(&HistoryRespondDecisionTaskCompletedRequest {
            domain_uuid: DOMAIN_ID.into(),
            complete_request: Some(RespondDecisionTaskCompletedRequest {
                task_token: token(&run, 2),
                decisions: vec![schedule_activity_decision("a1")],
                identity: IDENTITY.into(),
                force_create_new_decision_task: true,
                return_new_decision_task: true,
                ..Default::default()
            }),
        })
        .await
        .unwrap();
    assert!(
        resp.started_response
            .expect("new decision")
            .sticky_execution_enabled
    );
}

/// Go HandleDecisionTaskStarted: not-running workflow -> ErrNotExists "workflow execution already completed".
#[tokio::test]
async fn record_decision_started_on_closed_workflow_not_running_message() {
    let h = Harness::new();
    let run = start(&h).await;
    decision_started(&h, &run, 2, "dec-req").await.unwrap();
    decision_completed(&h, &run, 2, vec![complete_decision()])
        .await
        .unwrap();
    let err = decision_started(&h, &run, 2, "dec-req-2")
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("workflow execution already completed"),
        "{err}"
    );
}

// Exercise the production persistence path and real notifier, rather than injecting
// a notification into a fake channel. The original bug completed the write but
// left this poll asleep until expiration.
#[tokio::test]
async fn poll_mutable_state_wakes_on_close_after_continue_as_new() {
    use std::future::Future;
    use std::task::Poll;
    use std::time::Duration;

    for empty_run_id in [false, true] {
        let h = Harness::new();
        let old_run = run_first_decision(
            &h,
            Decision {
                decision_type: Some(DecisionType::ContinueAsNewWorkflowExecution),
                continue_as_new_workflow_execution_decision_attributes: Some(
                    ContinueAsNewWorkflowExecutionDecisionAttributes {
                        workflow_type: Some(WorkflowType {
                            name: "wf-type".into(),
                        }),
                        task_list: Some(tl()),
                        execution_start_to_close_timeout_seconds: Some(100),
                        task_start_to_close_timeout_seconds: Some(10),
                        ..Default::default()
                    },
                ),
                ..Default::default()
            },
        )
        .await;
        let run = h.execs.current_run(WF).unwrap().run_id;
        assert_ne!(old_run, run);
        decision_started(&h, &run, 2, "new-run-decision")
            .await
            .unwrap();
        let before = h.execs.snapshot(WF, &run).unwrap().execution_info;
        let request = PollMutableStateRequest {
            domain_uuid: DOMAIN_ID.into(),
            execution: exec(if empty_run_id { "" } else { &run }),
            // Close-only callers may ask for an ID far beyond the current history.
            expected_next_event_id: i64::MAX,
            ..Default::default()
        };
        let poll = h.engine.poll_mutable_state(&request, None);
        tokio::pin!(poll);
        std::future::poll_fn(|cx| {
            assert!(
                matches!(poll.as_mut().poll(cx), Poll::Pending),
                "must subscribe before closing"
            );
            Poll::Ready(())
        })
        .await;
        decision_completed(&h, &run, 2, vec![complete_decision()])
            .await
            .unwrap();
        let response = tokio::time::timeout(Duration::from_millis(250), poll)
            .await
            .expect("close notification must wake the poll before its one-second expiry")
            .unwrap();
        let closed = h.execs.snapshot(WF, &run).unwrap().execution_info;
        assert_eq!(response.execution.unwrap().run_id, run);
        assert_eq!(response.workflow_state, Some(WORKFLOW_STATE_COMPLETED));
        assert_eq!(
            response.workflow_close_state,
            Some(WORKFLOW_CLOSE_STATUS_COMPLETED)
        );
        assert!(response.next_event_id > before.next_event_id);
        assert_eq!(response.next_event_id, closed.next_event_id);
        assert_eq!(response.last_first_event_id, closed.last_first_event_id);
    }
}

#[tokio::test]
async fn child_completion_after_parent_cache_reload_is_durable_and_idempotent() {
    check_child_completion_reload(false).await;
}

#[tokio::test]
async fn canceled_child_completion_is_retried_from_persisted_parent_state() {
    check_child_completion_reload(true).await;
}

async fn check_child_completion_reload(cancel_update: bool) {
    let h = Harness::new();
    let run = run_first_decision(
        &h,
        Decision {
            decision_type: Some(DecisionType::StartChildWorkflowExecution),
            start_child_workflow_execution_decision_attributes: Some(
                StartChildWorkflowExecutionDecisionAttributes {
                    domain: DOMAIN_NAME.into(),
                    workflow_id: "restart-child".into(),
                    workflow_type: Some(WorkflowType {
                        name: "child-type".into(),
                    }),
                    task_list: Some(tl()),
                    execution_start_to_close_timeout_seconds: Some(100),
                    task_start_to_close_timeout_seconds: Some(10),
                    ..Default::default()
                },
            ),
            ..Default::default()
        },
    )
    .await;
    let child = WorkflowExecution {
        workflow_id: "restart-child".into(),
        run_id: uuid::Uuid::new_v4().to_string(),
    };
    let parent = exec(&run).unwrap();
    let (context, release) = h.cache.get_or_create(DOMAIN_ID, &parent).await.unwrap();
    context
        .load_state()
        .await
        .unwrap()
        .add_child_started(DOMAIN_NAME, &child, 5, None)
        .unwrap();
    context.update_as_active(h.clock.now()).await.unwrap();
    release(None);
    h.cache.clear_all_for_test();
    let before = h
        .execs
        .snapshot(WF, &run)
        .unwrap()
        .execution_info
        .next_event_id;
    let request = RecordChildExecutionCompletedRequest {
        domain_uuid: DOMAIN_ID.into(),
        workflow_execution: Some(parent),
        initiated_id: 5,
        first_execution_run_id: child.run_id.clone(),
        completed_execution: Some(child),
        completion_event: Some(HistoryEvent {
            event_type: Some(cadence_api::enums::EventType::WorkflowExecutionCompleted),
            workflow_execution_completed_event_attributes: Some(
                WorkflowExecutionCompletedEventAttributes {
                    result: b"child-result".to_vec(),
                    ..Default::default()
                },
            ),
            ..Default::default()
        }),
        started_id: EMPTY_EVENT_ID,
        child_start_version: None,
    };
    let mut other_branch = request.clone();
    other_branch.first_execution_run_id = uuid::Uuid::new_v4().to_string();
    let err = h
        .engine
        .record_child_execution_completed(&other_branch)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("another branch"), "{err}");
    if cancel_update {
        let entered = std::sync::Arc::new(tokio::sync::Notify::new());
        let resume = std::sync::Arc::new(tokio::sync::Notify::new());
        *h.execs.update_pause.lock().unwrap() = Some((entered.clone(), resume));
        let engine = h.engine.clone();
        let canceled_request = request.clone();
        let update = tokio::spawn(async move {
            engine
                .record_child_execution_completed(&canceled_request)
                .await
        });
        entered.notified().await;
        update.abort();
        assert!(update.await.unwrap_err().is_cancelled());
        *h.execs.update_pause.lock().unwrap() = None;
        assert!(!h
            .execs
            .snapshot(WF, &run)
            .unwrap()
            .child_execution_infos
            .is_empty());
        // Do not clear the cache: cancellation itself must discard the uncommitted removal.
    }
    h.engine
        .record_child_execution_completed(&request)
        .await
        .unwrap();
    let after = h.execs.snapshot(WF, &run).unwrap();
    assert!(after.child_execution_infos.is_empty());
    assert!(after.execution_info.next_event_id > before);
    h.cache.clear_all_for_test();
    assert!(h
        .engine
        .record_child_execution_completed(&request)
        .await
        .unwrap_err()
        .is_entity_not_exists());
    assert_eq!(
        h.execs
            .snapshot(WF, &run)
            .unwrap()
            .execution_info
            .next_event_id,
        after.execution_info.next_event_id
    );
}

// ---- transfer max read level is advanced before the notify callback fires
mod notify_order {
    use super::*;
    use crate::engine::notify_tasks::NotifyTaskInfo;
    use crate::engine::runtime::{QueueAction, QueueProcessor};
    use crate::wiring::assembly::real_engine_harness::Harness;
    use std::sync::{Arc, Mutex};

    type Seen = Arc<Mutex<Vec<(i64, i64)>>>;

    /// Records (max notified transfer task id, shard immediate max read level at notify time).
    struct Recorder {
        shard: Arc<Mutex<Option<Arc<crate::shard_context::ShardContext>>>>,
        seen: Arc<Mutex<Vec<(i64, i64)>>>,
    }

    #[async_trait::async_trait]
    impl QueueProcessor for Recorder {
        fn start(&self) {}
        async fn stop(&self) {}
        async fn handle_action(&self, _: &str, _: QueueAction) -> HResult<Vec<String>> {
            Ok(vec![])
        }
        fn notify_new_task(&self, _: &str, info: &NotifyTaskInfo) {
            let max_id = info.tasks.iter().map(|t| t.task_id).max().unwrap_or(0);
            let shard = self.shard.lock().unwrap().clone().expect("shard set");
            let level = shard
                .update_if_needed_and_get_queue_max_read_level(
                    crate::shard_context::HistoryTaskCategory::Transfer,
                    CLUSTER,
                )
                .task_id;
            self.seen.lock().unwrap().push((max_id, level));
        }
        async fn failover_domain(&self, _: &std::collections::HashSet<String>) {}
        async fn lock_task_processing(&self) {}
        fn unlock_task_processing(&self) {}
    }

    fn harness() -> (Harness, Seen) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let shard = Arc::new(Mutex::new(None));
        let rec = Arc::new(Recorder {
            shard: shard.clone(),
            seen: seen.clone(),
        });
        let h = Harness::build(move |e| {
            e.queue_processors
                .insert(crate::engine::deps::HistoryTaskCategory::Transfer, rec);
        });
        *shard.lock().unwrap() = Some(h.core.shard.clone());
        (h, seen)
    }

    /// Create path (engine_start.rs) and update path (engine_cache.rs): the level covers the notified ids.
    #[tokio::test]
    async fn level_advanced_before_notify_on_create_and_update() {
        let (h, seen) = harness();
        let run = start(&h).await;
        decision_started(&h, &run, 2, "dec-req")
            .await
            .expect("started");
        decision_completed(&h, &run, 2, vec![schedule_activity_decision("act-1")])
            .await
            .expect("completed");
        let seen = seen.lock().unwrap();
        assert!(
            seen.len() >= 2,
            "expected create and update transfer notifications, got {seen:?}"
        );
        for (id, level) in seen.iter() {
            assert!(
                level >= id,
                "max read level {level} behind notified transfer task {id}"
            );
        }
    }
}

// ---- WriteCancelGuard: a dropped task-bearing write future must wake the queues (persistence_error)
mod write_cancel_guard {
    use super::*;
    use crate::engine::notify_tasks::NotifyTaskInfo;
    use crate::engine::runtime::{QueueAction, QueueProcessor};
    use std::sync::{Arc, Mutex};
    use tokio::sync::Notify;

    /// Records (task ids, persistence_error) per notification.
    #[derive(Default)]
    struct Rec(Mutex<Vec<(Vec<i64>, bool)>>);

    #[async_trait::async_trait]
    impl QueueProcessor for Rec {
        fn start(&self) {}
        async fn stop(&self) {}
        async fn handle_action(&self, _: &str, _: QueueAction) -> HResult<Vec<String>> {
            Ok(vec![])
        }
        fn notify_new_task(&self, _: &str, info: &NotifyTaskInfo) {
            self.0.lock().unwrap().push((
                info.tasks.iter().map(|t| t.task_id).collect(),
                info.persistence_error,
            ));
        }
        async fn failover_domain(&self, _: &std::collections::HashSet<String>) {}
        async fn lock_task_processing(&self) {}
        fn unlock_task_processing(&self) {}
    }

    fn harness() -> (Harness, Arc<Rec>, Arc<Rec>) {
        let (tr, ti) = (Arc::new(Rec::default()), Arc::new(Rec::default()));
        let (a, b) = (tr.clone(), ti.clone());
        let h = Harness::build(move |e| {
            e.queue_processors
                .insert(crate::engine::deps::HistoryTaskCategory::Transfer, a);
            e.queue_processors
                .insert(crate::engine::deps::HistoryTaskCategory::Timer, b);
        });
        (h, tr, ti)
    }

    fn pause() -> (Arc<Notify>, Arc<Notify>) {
        (Arc::new(Notify::new()), Arc::new(Notify::new()))
    }

    /// Update path: abort while the write is in flight -> woken once with persistence_error, nothing stored;
    /// retry lands the tasks exactly once.
    #[tokio::test]
    async fn dropped_update_write_notifies_with_persistence_error_and_loses_no_task() {
        let (h, transfer, _timer) = harness();
        let run = start(&h).await;
        decision_started(&h, &run, 2, "dec-req")
            .await
            .expect("started");
        let (entered, resume) = pause();
        *h.execs.update_pause.lock().unwrap() = Some((entered.clone(), resume));
        let before_tasks = h.execs.transfer_types().len();
        let before_notes = transfer.0.lock().unwrap().len();
        let (engine, r) = (h.engine.clone(), run.clone());
        let task = tokio::spawn(async move {
            let _ =
                decision_completed_on(&engine, &r, 2, vec![schedule_activity_decision("act-1")])
                    .await;
        });
        entered.notified().await;
        assert_eq!(
            transfer.0.lock().unwrap().len(),
            before_notes,
            "no notify while write is in flight"
        );
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        {
            let notes = transfer.0.lock().unwrap();
            assert_eq!(
                notes.len(),
                before_notes + 1,
                "exactly one wake-up from the guard: {notes:?}"
            );
            let (ids, err) = notes.last().unwrap();
            assert!(
                *err && !ids.is_empty(),
                "guard notifies with persistence_error and the task ids"
            );
        }
        assert_eq!(
            h.execs.transfer_types().len(),
            before_tasks,
            "aborted write must not store tasks"
        );
        // Retry after cancel: succeeds, task stored exactly once, notified without persistence_error.
        *h.execs.update_pause.lock().unwrap() = None;
        h.cache.clear_all_for_test();
        decision_completed(&h, &run, 2, vec![schedule_activity_decision("act-1")])
            .await
            .expect("retry");
        let activity_tasks = h.execs.transfer_types().len() - before_tasks;
        assert_eq!(
            activity_tasks, 1,
            "activity transfer task stored exactly once"
        );
        let notes = transfer.0.lock().unwrap();
        assert_eq!(notes.len(), before_notes + 2);
        assert!(
            !notes.last().unwrap().1,
            "successful write notifies without persistence_error"
        );
    }

    /// Completed (not dropped) write: guard is disarmed, so exactly one normal notification.
    #[tokio::test]
    async fn completed_update_write_notifies_once_without_error() {
        let (h, transfer, _timer) = harness();
        let run = start(&h).await;
        decision_started(&h, &run, 2, "dec-req")
            .await
            .expect("started");
        let before = transfer.0.lock().unwrap().len();
        decision_completed(&h, &run, 2, vec![schedule_activity_decision("act-1")])
            .await
            .expect("completed");
        let notes = transfer.0.lock().unwrap();
        assert_eq!(notes.len(), before + 1);
        assert!(!notes.last().unwrap().1);
    }

    /// Create path: abort the start while the create write is in flight.
    #[tokio::test]
    async fn dropped_create_write_notifies_with_persistence_error() {
        let (h, transfer, _timer) = harness();
        let (entered, resume) = pause();
        *h.execs.create_pause.lock().unwrap() = Some((entered.clone(), resume));
        let engine = h.engine.clone();
        let task = tokio::spawn(async move {
            engine
                .start_workflow_execution(&start_req("start-req"))
                .await
        });
        entered.notified().await;
        assert!(transfer.0.lock().unwrap().is_empty());
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        {
            let notes = transfer.0.lock().unwrap();
            assert_eq!(notes.len(), 1, "{notes:?}");
            assert!(notes[0].1 && !notes[0].0.is_empty());
        }
        assert!(
            h.execs.transfer_types().is_empty(),
            "aborted create stores nothing"
        );
        *h.execs.create_pause.lock().unwrap() = None;
        let run = start(&h).await;
        let baseline = Harness::new();
        start(&baseline).await;
        assert_eq!(
            h.execs.transfer_types(),
            baseline.execs.transfer_types(),
            "same tasks as a clean start, none duplicated"
        );
        assert!(!run.is_empty());
        let notes = transfer.0.lock().unwrap();
        assert_eq!(notes.len(), 2);
        assert!(!notes[1].1);
    }

    /// tokio::time::timeout cancellation (client deadline) behaves like abort.
    #[tokio::test]
    async fn timeout_cancellation_wakes_waiters() {
        let (h, transfer, _timer) = harness();
        let run = start(&h).await;
        decision_started(&h, &run, 2, "dec-req")
            .await
            .expect("started");
        let (entered, resume) = pause();
        *h.execs.update_pause.lock().unwrap() = Some((entered, resume));
        let before = transfer.0.lock().unwrap().len();
        let res = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            decision_completed(&h, &run, 2, vec![schedule_activity_decision("act-1")]),
        )
        .await;
        assert!(res.is_err(), "timed out");
        let notes = transfer.0.lock().unwrap();
        assert_eq!(notes.len(), before + 1);
        assert!(notes.last().unwrap().1);
    }
}
