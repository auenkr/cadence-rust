//! Replay tests over hand-built histories (shapes taken from the Go client's
//! decision-task handler tests).

use std::time::Duration;

use cadence_proto::api as pb;
use cadence_proto::api::decision::Attributes as DA;
use cadence_proto::api::history_event::Attributes as A;

use super::converter;
use super::core::{ActivityOptions, WorkflowContext, WorkflowError, WorkflowResult};
use super::registry::Registry;
use super::replay::{process_decision_task, Query, ReplayError, TaskInput};
use crate::parentclosepolicy as pcp;

fn ev(id: i64, a: A) -> pb::HistoryEvent {
    pb::HistoryEvent {
        event_id: id,
        attributes: Some(a),
        ..Default::default()
    }
}

fn started(task_list: &str) -> A {
    A::WorkflowExecutionStartedEventAttributes(pb::WorkflowExecutionStartedEventAttributes {
        task_list: Some(pb::TaskList {
            name: task_list.to_owned(),
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn signal(name: &str, data: Vec<u8>) -> A {
    A::WorkflowExecutionSignaledEventAttributes(pb::WorkflowExecutionSignaledEventAttributes {
        signal_name: name.to_owned(),
        input: Some(pb::Payload { data }),
        ..Default::default()
    })
}

fn dt_sched() -> A {
    A::DecisionTaskScheduledEventAttributes(Default::default())
}
fn dt_started() -> A {
    A::DecisionTaskStartedEventAttributes(Default::default())
}
fn dt_completed() -> A {
    A::DecisionTaskCompletedEventAttributes(Default::default())
}

fn activity_scheduled(id: &str) -> A {
    A::ActivityTaskScheduledEventAttributes(pb::ActivityTaskScheduledEventAttributes {
        activity_id: id.to_owned(),
        ..Default::default()
    })
}

fn input(wf_type: &str, events: Vec<pb::HistoryEvent>) -> TaskInput {
    TaskInput {
        workflow_id: "wf".into(),
        run_id: "run".into(),
        workflow_type: wf_type.into(),
        domain: "cadence-system".into(),
        events,
        queries: Vec::new(),
    }
}

fn request() -> pcp::Request {
    pcp::Request {
        domain_name: "d".into(),
        ..Default::default()
    }
}

fn pcp_registry() -> Registry {
    let mut r = Registry::default();
    pcp::register_sdk(&mut r);
    r
}

#[test]
fn converter_roundtrip() {
    let v = converter::encode(&"x").unwrap();
    assert_eq!(v, b"\"x\"\n");
    let s: String = converter::decode(&v).unwrap();
    assert_eq!(s, "x");
}

#[test]
fn parent_close_policy_schedules_activity_for_signal() {
    // Go's SDK JSON converter applies types.ParentClosePolicy.MarshalText and
    // the json tags on types.WorkflowExecution.
    let payload = concat!(
        r#"{"ParentExecution":{"workflowId":"parent","runId":"parent-run"},"Executions":["#,
        r#"{"DomainID":"domain-id","DomainName":"d","WorkflowID":"terminate-child","RunID":"terminate-run","Policy":"TERMINATE"},"#,
        r#"{"DomainID":"domain-id","DomainName":"d","WorkflowID":"cancel-child","RunID":"cancel-run","Policy":"REQUEST_CANCEL"}],"DomainName":""}"#,
        "\n"
    );
    let events = vec![
        ev(1, started(pcp::TASK_LIST)),
        ev(2, signal(pcp::SIGNAL_NAME, payload.as_bytes().to_vec())),
        ev(3, dt_sched()),
        ev(4, dt_started()),
    ];
    let out = process_decision_task(&pcp_registry(), input(pcp::WORKFLOW_TYPE, events)).unwrap();
    assert_eq!(out.decisions.len(), 1);
    let Some(DA::ScheduleActivityTaskDecisionAttributes(a)) = &out.decisions[0].attributes else {
        panic!("expected schedule activity, got {:?}", out.decisions[0]);
    };
    assert_eq!(a.activity_id, "0");
    assert_eq!(a.activity_type.as_ref().unwrap().name, pcp::ACTIVITY_TYPE);
    assert_eq!(a.task_list.as_ref().unwrap().name, pcp::TASK_LIST);
    assert_eq!(a.schedule_to_start_timeout.as_ref().unwrap().seconds, 60);
    assert_eq!(a.start_to_close_timeout.as_ref().unwrap().seconds, 300);
    assert_eq!(a.schedule_to_close_timeout.as_ref().unwrap().seconds, 360);
    let retry = a.retry_policy.as_ref().unwrap();
    assert_eq!(retry.initial_interval.as_ref().unwrap().seconds, 10);
    assert!((retry.backoff_coefficient - 1.7).abs() < 1e-9);
    assert_eq!(retry.maximum_interval.as_ref().unwrap().seconds, 300);
    assert_eq!(
        retry.expiration_interval.as_ref().unwrap().seconds,
        630_720_000
    );
    assert_eq!(a.input.as_ref().unwrap().data, payload.as_bytes());
}

fn pcp_after_activity(result: A) -> Vec<pb::HistoryEvent> {
    vec![
        ev(1, started(pcp::TASK_LIST)),
        ev(
            2,
            signal(pcp::SIGNAL_NAME, converter::encode(&request()).unwrap()),
        ),
        ev(3, dt_sched()),
        ev(4, dt_started()),
        ev(5, dt_completed()),
        ev(6, activity_scheduled("0")),
        ev(
            7,
            A::ActivityTaskStartedEventAttributes(pb::ActivityTaskStartedEventAttributes {
                scheduled_event_id: 6,
                ..Default::default()
            }),
        ),
        ev(8, result),
        ev(9, dt_sched()),
        ev(10, dt_started()),
    ]
}

#[test]
fn parent_close_policy_completes_after_activity_success() {
    let done = A::ActivityTaskCompletedEventAttributes(pb::ActivityTaskCompletedEventAttributes {
        scheduled_event_id: 6,
        ..Default::default()
    });
    let out = process_decision_task(
        &pcp_registry(),
        input(pcp::WORKFLOW_TYPE, pcp_after_activity(done)),
    )
    .unwrap();
    assert_eq!(out.decisions.len(), 1);
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
    ));
}

#[test]
fn parent_close_policy_ignores_activity_failure() {
    let failed = A::ActivityTaskFailedEventAttributes(pb::ActivityTaskFailedEventAttributes {
        scheduled_event_id: 6,
        failure: Some(pb::Failure {
            reason: "boom".into(),
            ..Default::default()
        }),
        ..Default::default()
    });
    let out = process_decision_task(
        &pcp_registry(),
        input(pcp::WORKFLOW_TYPE, pcp_after_activity(failed)),
    )
    .unwrap();
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
    ));
}

#[test]
fn parent_close_policy_without_signal_completes_immediately() {
    let events = vec![
        ev(1, started(pcp::TASK_LIST)),
        ev(2, dt_sched()),
        ev(3, dt_started()),
    ];
    let out = process_decision_task(&pcp_registry(), input(pcp::WORKFLOW_TYPE, events)).unwrap();
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
    ));
}

#[test]
fn replay_detects_nondeterminism() {
    // History recorded a timer where the workflow now schedules an activity.
    let events = vec![
        ev(1, started(pcp::TASK_LIST)),
        ev(
            2,
            signal(pcp::SIGNAL_NAME, converter::encode(&request()).unwrap()),
        ),
        ev(3, dt_sched()),
        ev(4, dt_started()),
        ev(5, dt_completed()),
        ev(
            6,
            A::TimerStartedEventAttributes(pb::TimerStartedEventAttributes {
                timer_id: "0".into(),
                ..Default::default()
            }),
        ),
        ev(7, dt_sched()),
        ev(8, dt_started()),
    ];
    let err = process_decision_task(&pcp_registry(), input(pcp::WORKFLOW_TYPE, events))
        .err()
        .expect("must fail");
    assert!(matches!(err, ReplayError::NonDeterministic(_)), "{err:?}");
}

#[test]
fn unknown_workflow_type_is_reported() {
    let events = vec![ev(1, started("tl")), ev(2, dt_sched()), ev(3, dt_started())];
    let err = process_decision_task(&Registry::default(), input("nope", events))
        .err()
        .expect("must fail");
    assert!(matches!(err, ReplayError::UnknownWorkflowType(_)));
}

async fn timer_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    let _ = ctx.timer(Duration::from_secs(5)).await;
    Ok(Some(converter::encode(&"done").unwrap()))
}

#[test]
fn timer_start_and_fire() {
    let mut r = Registry::default();
    r.register_workflow("timer", timer_workflow);
    let first = vec![ev(1, started("tl")), ev(2, dt_sched()), ev(3, dt_started())];
    let out = process_decision_task(&r, input("timer", first)).unwrap();
    let Some(DA::StartTimerDecisionAttributes(t)) = &out.decisions[0].attributes else {
        panic!("expected start timer");
    };
    assert_eq!(t.timer_id, "0");
    assert_eq!(t.start_to_fire_timeout.as_ref().unwrap().seconds, 5);

    let second = vec![
        ev(1, started("tl")),
        ev(2, dt_sched()),
        ev(3, dt_started()),
        ev(4, dt_completed()),
        ev(
            5,
            A::TimerStartedEventAttributes(pb::TimerStartedEventAttributes {
                timer_id: "0".into(),
                ..Default::default()
            }),
        ),
        ev(
            6,
            A::TimerFiredEventAttributes(pb::TimerFiredEventAttributes {
                timer_id: "0".into(),
                started_event_id: 5,
            }),
        ),
        ev(7, dt_sched()),
        ev(8, dt_started()),
    ];
    let out = process_decision_task(&r, input("timer", second)).unwrap();
    let Some(DA::CompleteWorkflowExecutionDecisionAttributes(c)) = &out.decisions[0].attributes
    else {
        panic!("expected complete");
    };
    assert_eq!(c.result.as_ref().unwrap().data, b"\"done\"\n");
}

async fn side_effect_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    let v: i32 = ctx.side_effect(|| 42)?;
    Ok(Some(converter::encode(&v).unwrap()))
}

#[test]
fn side_effect_records_marker_then_replays_value() {
    let mut r = Registry::default();
    r.register_workflow("se", side_effect_workflow);
    let first = vec![ev(1, started("tl")), ev(2, dt_sched()), ev(3, dt_started())];
    let out = process_decision_task(&r, input("se", first)).unwrap();
    assert_eq!(out.decisions.len(), 2);
    let Some(DA::RecordMarkerDecisionAttributes(m)) = &out.decisions[0].attributes else {
        panic!("expected marker");
    };
    assert_eq!(m.marker_name, "SideEffect");
    let marker_details = m.details.clone().unwrap();

    // Replay with the recorded marker: the closure result comes from history.
    let second = vec![
        ev(1, started("tl")),
        ev(2, dt_sched()),
        ev(3, dt_started()),
        ev(4, dt_completed()),
        ev(
            5,
            A::MarkerRecordedEventAttributes(pb::MarkerRecordedEventAttributes {
                marker_name: "SideEffect".into(),
                details: Some(marker_details),
                ..Default::default()
            }),
        ),
        ev(
            6,
            A::WorkflowExecutionCompletedEventAttributes(Default::default()),
        ),
    ];
    let out = process_decision_task(&r, input("se", second)).unwrap();
    assert!(out.decisions.is_empty());
}

async fn can_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    Err(ctx.continue_as_new(&7))
}

#[test]
fn continue_as_new_decision() {
    let mut r = Registry::default();
    r.register_workflow("can", can_workflow);
    let events = vec![ev(1, started("tl")), ev(2, dt_sched()), ev(3, dt_started())];
    let out = process_decision_task(&r, input("can", events)).unwrap();
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::ContinueAsNewWorkflowExecutionDecisionAttributes(_))
    ));
}

async fn activity_cancel_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    let options = ActivityOptions {
        schedule_to_start: Duration::from_secs(1),
        start_to_close: Duration::from_secs(1),
        ..Default::default()
    };
    let f = ctx.execute_activity("a", &options, &1);
    f.cancel();
    let _ = f.await;
    Ok(None)
}

#[test]
fn cancelling_unsent_activity_removes_decision() {
    let mut r = Registry::default();
    r.register_workflow("c", activity_cancel_workflow);
    let events = vec![ev(1, started("tl")), ev(2, dt_sched()), ev(3, dt_started())];
    let out = process_decision_task(&r, input("c", events)).unwrap();
    assert_eq!(out.decisions.len(), 1);
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
    ));
}

async fn query_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    ctx.set_query_handler(
        "state",
        |_args: &[u8]| Ok(converter::encode(&"ok").unwrap()),
    );
    std::future::pending::<()>().await;
    Err(WorkflowError::generic("unreachable"))
}

#[test]
fn query_is_answered_and_unknown_query_fails() {
    let mut r = Registry::default();
    r.register_workflow("q", query_workflow);
    let events = vec![ev(1, started("tl")), ev(2, dt_sched()), ev(3, dt_started())];
    let mut task = input("q", events);
    task.queries = vec![
        Query {
            id: "1".into(),
            query_type: "state".into(),
            args: Vec::new(),
        },
        Query {
            id: "2".into(),
            query_type: "missing".into(),
            args: Vec::new(),
        },
    ];
    let out = process_decision_task(&r, task).unwrap();
    assert_eq!(out.query_results[0].1, Ok(b"\"ok\"\n".to_vec()));
    let err = out.query_results[1].1.clone().unwrap_err();
    assert!(err.starts_with("unknown queryType missing"), "{err}");
}

// ------------------------------------------------- step 3: SDK features

use super::features::{
    ChildError, ChildWorkflowOptions, ExternalError, LocalActivityOptions, LocalFailure,
};
use std::sync::atomic::{AtomicU32, Ordering};

fn first_task() -> Vec<pb::HistoryEvent> {
    vec![ev(1, started("tl")), ev(2, dt_sched()), ev(3, dt_started())]
}

fn execution(id: &str, run: &str) -> Option<pb::WorkflowExecution> {
    Some(pb::WorkflowExecution {
        workflow_id: id.into(),
        run_id: run.into(),
    })
}

fn child_options() -> ChildWorkflowOptions {
    ChildWorkflowOptions {
        workflow_id: Some("child-1".into()),
        execution_start_to_close: Duration::from_secs(60),
        ..Default::default()
    }
}

fn child_initiated() -> A {
    A::StartChildWorkflowExecutionInitiatedEventAttributes(
        pb::StartChildWorkflowExecutionInitiatedEventAttributes {
            workflow_id: "child-1".into(),
            ..Default::default()
        },
    )
}

fn child_started() -> A {
    A::ChildWorkflowExecutionStartedEventAttributes(
        pb::ChildWorkflowExecutionStartedEventAttributes {
            workflow_execution: execution("child-1", "r1"),
            initiated_event_id: 5,
            ..Default::default()
        },
    )
}

async fn child_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    let out: String = ctx
        .execute_child_workflow("child", &child_options(), &"in")
        .get()
        .await?;
    Ok(Some(converter::encode(&out).unwrap()))
}

fn child_registry() -> Registry {
    let mut r = Registry::default();
    r.register_workflow("p", child_workflow);
    r
}

#[test]
fn child_workflow_start_decision_uses_go_defaults() {
    let out = process_decision_task(&child_registry(), input("p", first_task())).unwrap();
    assert_eq!(out.decisions.len(), 1);
    let Some(DA::StartChildWorkflowExecutionDecisionAttributes(a)) = &out.decisions[0].attributes
    else {
        panic!("expected start child");
    };
    assert_eq!(a.domain, "cadence-system");
    assert_eq!(a.workflow_id, "child-1");
    assert_eq!(a.workflow_type.as_ref().unwrap().name, "child");
    assert_eq!(a.task_list.as_ref().unwrap().name, "tl");
    assert_eq!(a.input.as_ref().unwrap().data, b"\"in\"\n");
    assert_eq!(
        a.execution_start_to_close_timeout.as_ref().unwrap().seconds,
        60
    );
    assert_eq!(a.task_start_to_close_timeout.as_ref().unwrap().seconds, 10);
    assert_eq!(a.parent_close_policy, pb::ParentClosePolicy::Abandon as i32);
    assert_eq!(
        a.workflow_id_reuse_policy,
        pb::WorkflowIdReusePolicy::AllowDuplicateFailedOnly as i32
    );
}

fn child_history(close: A) -> Vec<pb::HistoryEvent> {
    let mut e = first_task();
    e.extend([
        ev(4, dt_completed()),
        ev(5, child_initiated()),
        ev(6, child_started()),
        ev(7, close),
        ev(8, dt_sched()),
        ev(9, dt_started()),
    ]);
    e
}

#[test]
fn child_workflow_result_completes_parent() {
    let close = A::ChildWorkflowExecutionCompletedEventAttributes(
        pb::ChildWorkflowExecutionCompletedEventAttributes {
            workflow_execution: execution("child-1", "r1"),
            initiated_event_id: 5,
            started_event_id: 6,
            result: Some(pb::Payload {
                data: b"\"out\"\n".to_vec(),
            }),
            ..Default::default()
        },
    );
    let out = process_decision_task(&child_registry(), input("p", child_history(close))).unwrap();
    let Some(DA::CompleteWorkflowExecutionDecisionAttributes(c)) = &out.decisions[0].attributes
    else {
        panic!("expected complete, got {:?}", out.decisions);
    };
    assert_eq!(c.result.as_ref().unwrap().data, b"\"out\"\n");
}

#[test]
fn child_workflow_failure_fails_parent_with_child_reason() {
    let close = A::ChildWorkflowExecutionFailedEventAttributes(
        pb::ChildWorkflowExecutionFailedEventAttributes {
            workflow_execution: execution("child-1", "r1"),
            failure: Some(pb::Failure {
                reason: "custom".into(),
                details: b"d".to_vec(),
                options: None,
            }),
            ..Default::default()
        },
    );
    let out = process_decision_task(&child_registry(), input("p", child_history(close))).unwrap();
    let Some(DA::FailWorkflowExecutionDecisionAttributes(f)) = &out.decisions[0].attributes else {
        panic!("expected fail");
    };
    assert_eq!(f.failure.as_ref().unwrap().reason, "custom");
}

#[test]
fn child_workflow_terminal_events_map_to_errors() {
    for (close, want) in [
        (
            A::ChildWorkflowExecutionTimedOutEventAttributes(
                pb::ChildWorkflowExecutionTimedOutEventAttributes {
                    workflow_execution: execution("child-1", "r1"),
                    timeout_type: 2,
                    ..Default::default()
                },
            ),
            "timed out",
        ),
        (
            A::ChildWorkflowExecutionTerminatedEventAttributes(
                pb::ChildWorkflowExecutionTerminatedEventAttributes {
                    workflow_execution: execution("child-1", "r1"),
                    ..Default::default()
                },
            ),
            "Terminated",
        ),
    ] {
        let out =
            process_decision_task(&child_registry(), input("p", child_history(close))).unwrap();
        let Some(DA::FailWorkflowExecutionDecisionAttributes(f)) = &out.decisions[0].attributes
        else {
            panic!("expected fail");
        };
        let msg = std::str::from_utf8(&f.failure.as_ref().unwrap().details).unwrap();
        assert!(msg.contains(want), "{msg}");
    }
}

#[test]
fn start_child_failed_reports_already_started() {
    let mut e = first_task();
    e.extend([
        ev(4, dt_completed()),
        ev(5, child_initiated()),
        ev(
            6,
            A::StartChildWorkflowExecutionFailedEventAttributes(
                pb::StartChildWorkflowExecutionFailedEventAttributes {
                    workflow_id: "child-1".into(),
                    initiated_event_id: 5,
                    ..Default::default()
                },
            ),
        ),
        ev(7, dt_sched()),
        ev(8, dt_started()),
    ]);
    let out = process_decision_task(&child_registry(), input("p", e)).unwrap();
    let Some(DA::FailWorkflowExecutionDecisionAttributes(f)) = &out.decisions[0].attributes else {
        panic!("expected fail");
    };
    let msg = std::str::from_utf8(&f.failure.as_ref().unwrap().details).unwrap();
    assert!(msg.contains("already started"), "{msg}");
}

async fn child_default_id_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    let options = ChildWorkflowOptions {
        execution_start_to_close: Duration::from_secs(5),
        task_list: Some("other".into()),
        ..Default::default()
    };
    let f = ctx.execute_child_workflow("child", &options, &());
    let _ = f.workflow_id();
    std::future::pending::<()>().await;
    Ok(None)
}

#[test]
fn child_workflow_default_id_uses_run_id_and_sequence_and_validates() {
    let mut r = Registry::default();
    r.register_workflow("d", child_default_id_workflow);
    let out = process_decision_task(&r, input("d", first_task())).unwrap();
    let Some(DA::StartChildWorkflowExecutionDecisionAttributes(a)) = &out.decisions[0].attributes
    else {
        panic!("expected start child");
    };
    assert_eq!(a.workflow_id, "run_0");
    assert_eq!(a.task_list.as_ref().unwrap().name, "other");

    async fn invalid(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
        let r = ctx
            .execute_child_workflow("c", &ChildWorkflowOptions::default(), &())
            .await;
        assert!(matches!(r, Err(ChildError::Invalid(_))));
        Ok(None)
    }
    let mut r = Registry::default();
    r.register_workflow("i", invalid);
    let out = process_decision_task(&r, input("i", first_task())).unwrap();
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
    ));
}

async fn child_cancel_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    let f = ctx.execute_child_workflow("child", &child_options(), &());
    ctx.cancelled().await;
    f.cancel();
    match f.await {
        Err(ChildError::Canceled) => Err(WorkflowError::Canceled),
        other => Err(WorkflowError::generic(format!("unexpected {other:?}"))),
    }
}

fn cancel_requested() -> A {
    A::WorkflowExecutionCancelRequestedEventAttributes(Default::default())
}

fn child_cancel_registry() -> Registry {
    let mut r = Registry::default();
    r.register_workflow("cc", child_cancel_workflow);
    r
}

#[test]
fn started_child_cancel_emits_child_only_request_and_completes_canceled() {
    let mut e = first_task();
    e.extend([
        ev(4, dt_completed()),
        ev(5, child_initiated()),
        ev(6, child_started()),
        ev(7, cancel_requested()),
        ev(8, dt_sched()),
        ev(9, dt_started()),
    ]);
    let out = process_decision_task(&child_cancel_registry(), input("cc", e.clone())).unwrap();
    let Some(DA::RequestCancelExternalWorkflowExecutionDecisionAttributes(a)) =
        &out.decisions[0].attributes
    else {
        panic!("expected request cancel, got {:?}", out.decisions);
    };
    assert!(a.child_workflow_only);
    assert!(a.control.is_empty());
    assert_eq!(
        a.workflow_execution.as_ref().unwrap().workflow_id,
        "child-1"
    );
    assert_eq!(a.domain, "cadence-system");

    e.extend([
        ev(10, dt_completed()),
        ev(
            11,
            A::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(
                pb::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes {
                    workflow_execution: execution("child-1", ""),
                    child_workflow_only: true,
                    ..Default::default()
                },
            ),
        ),
        ev(
            12,
            A::ExternalWorkflowExecutionCancelRequestedEventAttributes(
                pb::ExternalWorkflowExecutionCancelRequestedEventAttributes {
                    initiated_event_id: 11,
                    workflow_execution: execution("child-1", "r1"),
                    ..Default::default()
                },
            ),
        ),
        ev(
            13,
            A::ChildWorkflowExecutionCanceledEventAttributes(
                pb::ChildWorkflowExecutionCanceledEventAttributes {
                    workflow_execution: execution("child-1", "r1"),
                    ..Default::default()
                },
            ),
        ),
        ev(14, dt_sched()),
        ev(15, dt_started()),
    ]);
    let out = process_decision_task(&child_cancel_registry(), input("cc", e)).unwrap();
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::CancelWorkflowExecutionDecisionAttributes(_))
    ));
}

#[test]
fn child_cancel_before_started_is_forwarded_once_started() {
    let mut e = first_task();
    e.extend([
        ev(4, dt_completed()),
        ev(5, child_initiated()),
        ev(6, cancel_requested()),
        ev(7, dt_sched()),
        ev(8, dt_started()),
    ]);
    // Cancel requested before the child started: no cancel decision yet.
    let out = process_decision_task(&child_cancel_registry(), input("cc", e.clone())).unwrap();
    assert!(out.decisions.is_empty());

    e.extend([
        ev(9, dt_completed()),
        ev(10, child_started()),
        ev(11, dt_sched()),
        ev(12, dt_started()),
    ]);
    let out = process_decision_task(&child_cancel_registry(), input("cc", e)).unwrap();
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::RequestCancelExternalWorkflowExecutionDecisionAttributes(_))
    ));
}

async fn signal_external_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    ctx.signal_external_workflow("d", "other", "", "sig", &5)
        .await?;
    Ok(None)
}

fn signal_external_history(reply: A) -> Vec<pb::HistoryEvent> {
    let mut e = first_task();
    e.extend([
        ev(4, dt_completed()),
        ev(
            5,
            A::SignalExternalWorkflowExecutionInitiatedEventAttributes(
                pb::SignalExternalWorkflowExecutionInitiatedEventAttributes {
                    domain: "d".into(),
                    workflow_execution: execution("other", ""),
                    signal_name: "sig".into(),
                    control: b"0".to_vec(),
                    ..Default::default()
                },
            ),
        ),
        ev(6, reply),
        ev(7, dt_sched()),
        ev(8, dt_started()),
    ]);
    e
}

#[test]
fn signal_external_workflow_decision_and_results() {
    let mut r = Registry::default();
    r.register_workflow("s", signal_external_workflow);
    let out = process_decision_task(&r, input("s", first_task())).unwrap();
    let Some(DA::SignalExternalWorkflowExecutionDecisionAttributes(a)) =
        &out.decisions[0].attributes
    else {
        panic!("expected signal external");
    };
    assert_eq!(a.control, b"0");
    assert_eq!(a.signal_name, "sig");
    assert_eq!(a.input.as_ref().unwrap().data, b"5\n");
    assert!(!a.child_workflow_only);
    assert_eq!(a.workflow_execution.as_ref().unwrap().workflow_id, "other");

    let ok = A::ExternalWorkflowExecutionSignaledEventAttributes(
        pb::ExternalWorkflowExecutionSignaledEventAttributes {
            initiated_event_id: 5,
            ..Default::default()
        },
    );
    let out = process_decision_task(&r, input("s", signal_external_history(ok))).unwrap();
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
    ));

    let failed = A::SignalExternalWorkflowExecutionFailedEventAttributes(
        pb::SignalExternalWorkflowExecutionFailedEventAttributes {
            cause: pb::SignalExternalWorkflowExecutionFailedCause::UnknownExternalWorkflowExecution
                as i32,
            initiated_event_id: 5,
            ..Default::default()
        },
    );
    let out = process_decision_task(&r, input("s", signal_external_history(failed))).unwrap();
    let Some(DA::FailWorkflowExecutionDecisionAttributes(f)) = &out.decisions[0].attributes else {
        panic!("expected fail");
    };
    let msg = std::str::from_utf8(&f.failure.as_ref().unwrap().details).unwrap();
    assert_eq!(
        msg,
        ExternalError::UnknownExternalWorkflowExecution.to_string()
    );
}

async fn cancel_external_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    ctx.request_cancel_external_workflow("d", "other", "run")
        .await?;
    Ok(None)
}

#[test]
fn cancel_external_workflow_decision_and_result() {
    let mut r = Registry::default();
    r.register_workflow("ce", cancel_external_workflow);
    let out = process_decision_task(&r, input("ce", first_task())).unwrap();
    let Some(DA::RequestCancelExternalWorkflowExecutionDecisionAttributes(a)) =
        &out.decisions[0].attributes
    else {
        panic!("expected cancel external");
    };
    assert_eq!(a.control, b"0");
    assert!(!a.child_workflow_only);
    assert_eq!(a.workflow_execution.as_ref().unwrap().run_id, "run");

    let mut e = first_task();
    e.extend([
        ev(4, dt_completed()),
        ev(
            5,
            A::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(
                pb::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes {
                    domain: "d".into(),
                    workflow_execution: execution("other", "run"),
                    control: b"0".to_vec(),
                    ..Default::default()
                },
            ),
        ),
        ev(
            6,
            A::RequestCancelExternalWorkflowExecutionFailedEventAttributes(
                pb::RequestCancelExternalWorkflowExecutionFailedEventAttributes {
                    cause: 2,
                    initiated_event_id: 5,
                    workflow_execution: execution("other", "run"),
                    ..Default::default()
                },
            ),
        ),
        ev(7, dt_sched()),
        ev(8, dt_started()),
    ]);
    let out = process_decision_task(&r, input("ce", e)).unwrap();
    let Some(DA::FailWorkflowExecutionDecisionAttributes(f)) = &out.decisions[0].attributes else {
        panic!("expected fail");
    };
    let msg = std::str::from_utf8(&f.failure.as_ref().unwrap().details).unwrap();
    assert!(msg.starts_with("cancel external workflow failed"), "{msg}");
}

async fn upsert_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    assert!(ctx.upsert_search_attributes(&[]).is_err());
    assert!(ctx
        .upsert_search_attributes(&[("CadenceChangeVersion", serde_json::json!("x"))])
        .is_err());
    ctx.upsert_search_attributes(&[("CustomKeywordField", serde_json::json!("v"))])
        .unwrap();
    assert_eq!(ctx.info().search_attributes["CustomKeywordField"], b"\"v\"");
    Ok(None)
}

fn upsert_event() -> A {
    A::UpsertWorkflowSearchAttributesEventAttributes(Default::default())
}

#[test]
fn upsert_search_attributes_decision_and_replay() {
    let mut r = Registry::default();
    r.register_workflow("u", upsert_workflow);
    let out = process_decision_task(&r, input("u", first_task())).unwrap();
    assert_eq!(out.decisions.len(), 2);
    let Some(DA::UpsertWorkflowSearchAttributesDecisionAttributes(a)) =
        &out.decisions[0].attributes
    else {
        panic!("expected upsert");
    };
    assert_eq!(
        a.search_attributes.as_ref().unwrap().indexed_fields["CustomKeywordField"].data,
        b"\"v\""
    );

    let mut e = first_task();
    e.extend([
        ev(4, dt_completed()),
        ev(5, upsert_event()),
        ev(
            6,
            A::WorkflowExecutionCompletedEventAttributes(Default::default()),
        ),
    ]);
    let out = process_decision_task(&r, input("u", e)).unwrap();
    assert!(out.decisions.is_empty());
}

async fn version_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    let v = ctx.get_version("chg", -1, 2)?;
    Ok(Some(converter::encode(&v).unwrap()))
}

#[test]
fn get_version_records_marker_and_change_version_upsert() {
    let mut r = Registry::default();
    r.register_workflow("v", version_workflow);
    let out = process_decision_task(&r, input("v", first_task())).unwrap();
    assert_eq!(out.decisions.len(), 3);
    let Some(DA::RecordMarkerDecisionAttributes(m)) = &out.decisions[0].attributes else {
        panic!("expected marker");
    };
    assert_eq!(m.marker_name, "Version");
    let details = m.details.clone().unwrap();
    assert_eq!(details.data, b"\"chg\"\n2\n");
    let Some(DA::UpsertWorkflowSearchAttributesDecisionAttributes(u)) =
        &out.decisions[1].attributes
    else {
        panic!("expected upsert");
    };
    let upsert = u.search_attributes.clone().unwrap();
    assert_eq!(
        upsert.indexed_fields["CadenceChangeVersion"].data,
        b"[\"chg-2\"]"
    );

    // Replay the recorded history: marker and upsert need no matching decision.
    let mut e = first_task();
    e.extend([
        ev(4, dt_completed()),
        ev(
            5,
            A::MarkerRecordedEventAttributes(pb::MarkerRecordedEventAttributes {
                marker_name: "Version".into(),
                details: Some(details),
                ..Default::default()
            }),
        ),
        ev(
            6,
            A::UpsertWorkflowSearchAttributesEventAttributes(
                pb::UpsertWorkflowSearchAttributesEventAttributes {
                    search_attributes: Some(upsert),
                    ..Default::default()
                },
            ),
        ),
        ev(
            7,
            A::WorkflowExecutionCompletedEventAttributes(Default::default()),
        ),
    ]);
    let out = process_decision_task(&r, input("v", e)).unwrap();
    assert!(out.decisions.is_empty());

    // History without a marker replays as DefaultVersion and records nothing.
    let mut old = first_task();
    old.extend([
        ev(4, dt_completed()),
        ev(
            5,
            A::WorkflowExecutionCompletedEventAttributes(Default::default()),
        ),
    ]);
    let out = process_decision_task(&r, input("v", old)).unwrap();
    assert!(out.decisions.is_empty());
}

static LA_RUNS: AtomicU32 = AtomicU32::new(0);

async fn local_activity_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    let options = LocalActivityOptions {
        schedule_to_close: Duration::from_secs(10),
        ..Default::default()
    };
    let v: i32 = ctx
        .execute_local_activity("pkg.la", &options, || {
            LA_RUNS.fetch_add(1, Ordering::SeqCst);
            Ok::<_, LocalFailure>(7)
        })
        .get()
        .await?;
    Ok(Some(converter::encode(&(v + 1)).unwrap()))
}

#[test]
fn local_activity_runs_once_records_marker_and_replays_from_history() {
    let mut r = Registry::default();
    r.register_workflow("la", local_activity_workflow);
    let out = process_decision_task(&r, input("la", first_task())).unwrap();
    assert_eq!(LA_RUNS.load(Ordering::SeqCst), 1);
    assert_eq!(out.decisions.len(), 2);
    let Some(DA::RecordMarkerDecisionAttributes(m)) = &out.decisions[0].attributes else {
        panic!("expected marker");
    };
    assert_eq!(m.marker_name, "LocalActivity");
    let details = m.details.clone().unwrap();
    let json: serde_json::Value = converter::decode(&details.data).unwrap();
    assert_eq!(json["activityId"], "0");
    assert_eq!(json["activityType"], "pkg.la");
    assert_eq!(json["resultJson"], "7\n");
    let Some(DA::CompleteWorkflowExecutionDecisionAttributes(c)) = &out.decisions[1].attributes
    else {
        panic!("expected complete");
    };
    assert_eq!(c.result.as_ref().unwrap().data, b"8\n");

    // Replay: the closure must not run again; the marker supplies the result.
    let mut e = first_task();
    e.extend([
        ev(4, dt_completed()),
        ev(
            5,
            A::MarkerRecordedEventAttributes(pb::MarkerRecordedEventAttributes {
                marker_name: "LocalActivity".into(),
                details: Some(details),
                ..Default::default()
            }),
        ),
        ev(
            6,
            A::WorkflowExecutionCompletedEventAttributes(Default::default()),
        ),
    ]);
    let out = process_decision_task(&r, input("la", e)).unwrap();
    assert!(out.decisions.is_empty());
    assert_eq!(LA_RUNS.load(Ordering::SeqCst), 1);
}

#[test]
fn local_activity_requires_schedule_to_close() {
    async fn bad(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
        let r = ctx
            .execute_local_activity("la", &LocalActivityOptions::default(), || {
                Ok::<_, LocalFailure>(1)
            })
            .await;
        assert!(r.is_err());
        Ok(None)
    }
    let mut r = Registry::default();
    r.register_workflow("bad", bad);
    let out = process_decision_task(&r, input("bad", first_task())).unwrap();
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
    ));
}

#[test]
fn local_activity_failure_is_recorded_and_surfaced() {
    async fn failing(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
        let options = LocalActivityOptions {
            schedule_to_close: Duration::from_secs(10),
            ..Default::default()
        };
        let r: Result<i32, _> = ctx
            .execute_local_activity("la", &options, || {
                Err::<i32, _>(LocalFailure {
                    reason: "boom".into(),
                    details: b"\"why\"\n".to_vec(),
                })
            })
            .get()
            .await;
        Err(r.unwrap_err().into())
    }
    let mut r = Registry::default();
    r.register_workflow("f", failing);
    let out = process_decision_task(&r, input("f", first_task())).unwrap();
    let Some(DA::FailWorkflowExecutionDecisionAttributes(f)) = &out.decisions[1].attributes else {
        panic!("expected fail");
    };
    assert_eq!(f.failure.as_ref().unwrap().reason, "boom");
}

// ------------------------------------------------------------ batcher

mod batcher_workflows {
    use super::*;
    use crate::batcher as b;
    use crate::batcher::workflow::TuneSignal;

    fn params() -> b::BatchParams {
        b::BatchParams {
            domain_name: "d".into(),
            query: "q".into(),
            reason: "r".into(),
            batch_type: "terminate".into(),
            ..Default::default()
        }
    }

    fn start_with(params: &b::BatchParams) -> A {
        A::WorkflowExecutionStartedEventAttributes(pb::WorkflowExecutionStartedEventAttributes {
            task_list: Some(pb::TaskList {
                name: b::TASK_LIST.into(),
                ..Default::default()
            }),
            input: Some(pb::Payload {
                data: converter::encode(params).unwrap(),
            }),
            ..Default::default()
        })
    }

    fn registry() -> Registry {
        let mut r = Registry::default();
        b::workflow::register_sdk(&mut r);
        r
    }

    fn decoded_params(a: &pb::ScheduleActivityTaskDecisionAttributes) -> b::BatchParams {
        converter::decode(&a.input.as_ref().unwrap().data).unwrap()
    }

    #[test]
    fn v1_schedules_activity_with_go_options_and_returns_its_result() {
        let p = params();
        let mut e = vec![
            ev(1, start_with(&p)),
            ev(2, dt_sched()),
            ev(3, dt_started()),
        ];
        let out =
            process_decision_task(&registry(), input(b::V1_WORKFLOW_TYPE, e.clone())).unwrap();
        let Some(DA::ScheduleActivityTaskDecisionAttributes(a)) = &out.decisions[0].attributes
        else {
            panic!("expected schedule activity");
        };
        assert_eq!(a.activity_type.as_ref().unwrap().name, b::ACTIVITY_TYPE);
        assert_eq!(a.heartbeat_timeout.as_ref().unwrap().seconds, 10);
        assert_eq!(a.schedule_to_start_timeout.as_ref().unwrap().seconds, 300);
        let retry = a.retry_policy.as_ref().unwrap();
        assert_eq!(
            retry.non_retryable_error_reasons,
            vec!["non-retriable-error"]
        );
        assert_eq!(retry.maximum_attempts, 0);
        assert_eq!(decoded_params(a).rps, 50);

        let result = b::HeartBeatDetails {
            success_count: 3,
            ..Default::default()
        };
        e.extend([
            ev(4, dt_completed()),
            ev(5, activity_scheduled("0")),
            ev(
                6,
                A::ActivityTaskCompletedEventAttributes(pb::ActivityTaskCompletedEventAttributes {
                    scheduled_event_id: 5,
                    result: Some(pb::Payload {
                        data: converter::encode(&result).unwrap(),
                    }),
                    ..Default::default()
                }),
            ),
            ev(7, dt_sched()),
            ev(8, dt_started()),
        ]);
        let out = process_decision_task(&registry(), input(b::V1_WORKFLOW_TYPE, e)).unwrap();
        let Some(DA::CompleteWorkflowExecutionDecisionAttributes(c)) = &out.decisions[0].attributes
        else {
            panic!("expected complete");
        };
        let back: b::HeartBeatDetails =
            converter::decode(&c.result.as_ref().unwrap().data).unwrap();
        assert_eq!(back.success_count, 3);
    }

    #[test]
    fn invalid_params_fail_the_workflow() {
        let mut p = params();
        p.batch_type = "bogus".into();
        let e = vec![
            ev(1, start_with(&p)),
            ev(2, dt_sched()),
            ev(3, dt_started()),
        ];
        let out = process_decision_task(&registry(), input(b::V1_WORKFLOW_TYPE, e)).unwrap();
        let Some(DA::FailWorkflowExecutionDecisionAttributes(f)) = &out.decisions[0].attributes
        else {
            panic!("expected fail");
        };
        let msg = std::str::from_utf8(&f.failure.as_ref().unwrap().details).unwrap();
        assert_eq!(msg, "not supported batch type: bogus");
    }

    #[test]
    fn v2_tune_signal_cancels_activity_and_restarts_with_progress() {
        let p = params();
        let tune = TuneSignal {
            rps: 7,
            concurrency: 0,
        };
        let mut e = vec![
            ev(1, start_with(&p)),
            ev(2, dt_sched()),
            ev(3, dt_started()),
            ev(4, dt_completed()),
            ev(5, activity_scheduled("0")),
            ev(6, signal(b::TUNE_SIGNAL, converter::encode(&tune).unwrap())),
            ev(7, dt_sched()),
            ev(8, dt_started()),
        ];
        let out =
            process_decision_task(&registry(), input(b::V2_WORKFLOW_TYPE, e.clone())).unwrap();
        assert!(matches!(
            out.decisions[0].attributes,
            Some(DA::RequestCancelActivityTaskDecisionAttributes(_))
        ));

        let progress = b::HeartBeatDetails {
            current_page: 2,
            page_token: vec![9],
            ..Default::default()
        };
        e.extend([
            ev(9, dt_completed()),
            ev(
                10,
                A::ActivityTaskCancelRequestedEventAttributes(
                    pb::ActivityTaskCancelRequestedEventAttributes {
                        activity_id: "0".into(),
                        ..Default::default()
                    },
                ),
            ),
            ev(
                11,
                A::ActivityTaskCanceledEventAttributes(pb::ActivityTaskCanceledEventAttributes {
                    scheduled_event_id: 5,
                    details: Some(pb::Payload {
                        data: converter::encode(&progress).unwrap(),
                    }),
                    ..Default::default()
                }),
            ),
            ev(12, dt_sched()),
            ev(13, dt_started()),
        ]);
        let out = process_decision_task(&registry(), input(b::V2_WORKFLOW_TYPE, e)).unwrap();
        let Some(DA::ScheduleActivityTaskDecisionAttributes(a)) = &out.decisions[0].attributes
        else {
            panic!("expected reschedule, got {:?}", out.decisions);
        };
        assert_eq!(a.activity_type.as_ref().unwrap().name, b::V2_ACTIVITY_TYPE);
        let restarted = decoded_params(a);
        assert_eq!(restarted.rps, 7);
        assert_eq!(restarted.concurrency, 5);
        assert_eq!(restarted.progress, Some(progress));
    }
}

#[test]
fn scanner_daemon_workflows_run_one_scavenger_activity() {
    use crate::scanner as sc;
    let mut r = Registry::default();
    sc::daemon_workflows::register_sdk(&mut r);
    for (wf, act) in [
        (sc::TASK_LIST_WORKFLOW_TYPE, sc::SCAVENGER_ACTIVITY_TYPE),
        (
            sc::HISTORY_WORKFLOW_TYPE,
            sc::HISTORY_SCAVENGER_ACTIVITY_TYPE,
        ),
    ] {
        let e = vec![
            ev(1, started(sc::TASK_LIST)),
            ev(2, dt_sched()),
            ev(3, dt_started()),
        ];
        let out = process_decision_task(&r, input(wf, e.clone())).unwrap();
        let Some(DA::ScheduleActivityTaskDecisionAttributes(a)) = &out.decisions[0].attributes
        else {
            panic!("expected schedule activity");
        };
        assert_eq!(a.activity_type.as_ref().unwrap().name, act);
        assert_eq!(a.heartbeat_timeout.as_ref().unwrap().seconds, 300);
        assert_eq!(a.schedule_to_start_timeout.as_ref().unwrap().seconds, 300);
        assert_eq!(a.retry_policy.as_ref().unwrap().backoff_coefficient, 1.7);

        let mut done = e;
        done.extend([
            ev(4, dt_completed()),
            ev(5, activity_scheduled("0")),
            ev(
                6,
                A::ActivityTaskCompletedEventAttributes(pb::ActivityTaskCompletedEventAttributes {
                    scheduled_event_id: 5,
                    ..Default::default()
                }),
            ),
            ev(7, dt_sched()),
            ev(8, dt_started()),
        ]);
        let out = process_decision_task(&r, input(wf, done)).unwrap();
        assert!(matches!(
            out.decisions[0].attributes,
            Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
        ));
    }
}

mod domain_deprecation_workflow {
    use super::*;
    use crate::domaindeprecation as dd;
    use crate::domaindeprecation::entities::DomainDeprecationParams;

    fn start(force: bool) -> A {
        let params = DomainDeprecationParams {
            domain_name: "orders".into(),
            security_token: "t".into(),
            force,
        };
        A::WorkflowExecutionStartedEventAttributes(pb::WorkflowExecutionStartedEventAttributes {
            task_list: Some(pb::TaskList {
                name: dd::TASK_LIST.into(),
                ..Default::default()
            }),
            input: Some(pb::Payload {
                data: converter::encode(&params).unwrap(),
            }),
            ..Default::default()
        })
    }

    fn registry() -> Registry {
        let mut r = Registry::default();
        dd::workflow::register_sdk(&mut r);
        r
    }

    fn first_activity(
        out: &super::super::replay::TaskOutput,
    ) -> pb::ScheduleActivityTaskDecisionAttributes {
        let Some(DA::ScheduleActivityTaskDecisionAttributes(a)) = &out.decisions[0].attributes
        else {
            panic!("expected schedule activity, got {:?}", out.decisions);
        };
        a.clone()
    }

    fn completed_step(events: &mut Vec<pb::HistoryEvent>, activity_id: &str, result: Vec<u8>) {
        let n = events.len() as i64;
        events.extend([
            ev(n + 1, dt_completed()),
            ev(n + 2, activity_scheduled(activity_id)),
            ev(
                n + 3,
                A::ActivityTaskCompletedEventAttributes(pb::ActivityTaskCompletedEventAttributes {
                    scheduled_event_id: n + 2,
                    result: Some(pb::Payload { data: result }),
                    ..Default::default()
                }),
            ),
            ev(n + 4, dt_sched()),
            ev(n + 5, dt_started()),
        ]);
    }

    #[test]
    fn checks_pollers_first_unless_forced_and_uses_go_retry_policy() {
        let r = registry();
        let e = vec![ev(1, start(false)), ev(2, dt_sched()), ev(3, dt_started())];
        let out = process_decision_task(&r, input(dd::WORKFLOW_TYPE, e)).unwrap();
        let a = first_activity(&out);
        assert_eq!(
            a.activity_type.as_ref().unwrap().name,
            dd::CHECK_ACTIVE_POLLERS_ACTIVITY
        );
        assert_eq!(a.heartbeat_timeout.as_ref().unwrap().seconds, 30);
        let retry = a.retry_policy.as_ref().unwrap();
        assert_eq!(retry.backoff_coefficient, 1.7);
        assert_eq!(retry.expiration_interval.as_ref().unwrap().seconds, 86_400);
        assert_eq!(retry.non_retryable_error_reasons.len(), 3);

        let e = vec![ev(1, start(true)), ev(2, dt_sched()), ev(3, dt_started())];
        let out = process_decision_task(&r, input(dd::WORKFLOW_TYPE, e)).unwrap();
        assert_eq!(
            first_activity(&out).activity_type.unwrap().name,
            dd::DISABLE_ARCHIVAL_ACTIVITY
        );
    }

    #[test]
    fn after_forced_deprecation_activities_starts_batch_v2_child_with_go_options() {
        let mut e = vec![ev(1, start(true)), ev(2, dt_sched()), ev(3, dt_started())];
        completed_step(&mut e, "0", vec![]);
        let out = process_decision_task(&registry(), input(dd::WORKFLOW_TYPE, e.clone())).unwrap();
        assert_eq!(
            first_activity(&out).activity_type.unwrap().name,
            dd::DEPRECATE_DOMAIN_ACTIVITY
        );
        completed_step(&mut e, "1", vec![]);
        let out = process_decision_task(&registry(), input(dd::WORKFLOW_TYPE, e)).unwrap();
        let Some(DA::StartChildWorkflowExecutionDecisionAttributes(c)) =
            &out.decisions[0].attributes
        else {
            panic!("expected child start, got {:?}", out.decisions);
        };
        assert_eq!(
            c.workflow_type.as_ref().unwrap().name,
            "cadence-sys-batch-workflow-v2"
        );
        assert!(c
            .workflow_id
            .starts_with("domain-deprecation-batch-orders-"));
        assert!(c.workflow_id.ends_with("-1"));
        assert_eq!(
            c.execution_start_to_close_timeout.as_ref().unwrap().seconds,
            30 * 86_400
        );
        assert_eq!(c.task_start_to_close_timeout.as_ref().unwrap().seconds, 300);
        assert_eq!(c.domain, "cadence-system");
        assert_eq!(c.task_list.as_ref().unwrap().name, dd::TASK_LIST);
    }

    #[test]
    fn active_pollers_fail_before_archival_or_deprecation() {
        let events = vec![
            ev(1, start(false)),
            ev(2, dt_sched()),
            ev(3, dt_started()),
            ev(4, dt_completed()),
            ev(5, activity_scheduled("0")),
            ev(
                6,
                A::ActivityTaskFailedEventAttributes(pb::ActivityTaskFailedEventAttributes {
                    scheduled_event_id: 5,
                    failure: Some(pb::Failure {
                        reason: dd::helpers::ERR_ACTIVE_POLLERS_NON_RETRYABLE.into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            ),
            ev(7, dt_sched()),
            ev(8, dt_started()),
        ];
        let out = process_decision_task(&registry(), input(dd::WORKFLOW_TYPE, events)).unwrap();
        let [decision] = out.decisions.as_slice() else {
            panic!("expected only a workflow failure");
        };
        let Some(DA::FailWorkflowExecutionDecisionAttributes(failure)) = &decision.attributes
        else {
            panic!("expected a workflow failure");
        };
        assert_eq!(
            failure.failure.as_ref().unwrap().reason,
            dd::helpers::ERR_ACTIVE_POLLERS_NON_RETRYABLE
        );
    }

    #[test]
    fn replays_go_child_id_and_checks_visibility_before_retrying() {
        let r = registry();
        let mut e = vec![ev(1, start(true)), ev(2, dt_sched()), ev(3, dt_started())];
        completed_step(&mut e, "0", vec![]);
        completed_step(&mut e, "1", vec![]);
        let id = "domain-deprecation-batch-orders-e47608ca-caaf-4c34-a06f-53ff8e2ec5d0-1";
        let n = e.len() as i64;
        e.extend([
            ev(n + 1, dt_completed()),
            ev(
                n + 2,
                A::StartChildWorkflowExecutionInitiatedEventAttributes(
                    pb::StartChildWorkflowExecutionInitiatedEventAttributes {
                        workflow_id: id.into(),
                        workflow_type: Some(pb::WorkflowType {
                            name: crate::batcher::V2_WORKFLOW_TYPE.into(),
                        }),
                        ..Default::default()
                    },
                ),
            ),
            ev(
                n + 3,
                A::ChildWorkflowExecutionStartedEventAttributes(
                    pb::ChildWorkflowExecutionStartedEventAttributes {
                        workflow_execution: execution(id, "child-run"),
                        initiated_event_id: n + 2,
                        ..Default::default()
                    },
                ),
            ),
            ev(
                n + 4,
                A::ChildWorkflowExecutionCompletedEventAttributes(
                    pb::ChildWorkflowExecutionCompletedEventAttributes {
                        workflow_execution: execution(id, "child-run"),
                        initiated_event_id: n + 2,
                        started_event_id: n + 3,
                        result: Some(pb::Payload {
                            data: b"{}\n".to_vec(),
                        }),
                        ..Default::default()
                    },
                ),
            ),
            ev(n + 5, dt_sched()),
            ev(n + 6, dt_started()),
        ]);
        let out = process_decision_task(&r, input(dd::WORKFLOW_TYPE, e.clone())).unwrap();
        let Some(DA::StartTimerDecisionAttributes(timer)) = &out.decisions[0].attributes else {
            panic!("expected a visibility refresh timer");
        };
        assert_eq!(timer.start_to_fire_timeout.as_ref().unwrap().seconds, 180);

        let n = e.len() as i64;
        e.extend([
            ev(n + 1, dt_completed()),
            ev(
                n + 2,
                A::TimerStartedEventAttributes(pb::TimerStartedEventAttributes {
                    timer_id: timer.timer_id.clone(),
                    ..Default::default()
                }),
            ),
            ev(
                n + 3,
                A::TimerFiredEventAttributes(pb::TimerFiredEventAttributes {
                    timer_id: timer.timer_id.clone(),
                    started_event_id: n + 2,
                }),
            ),
            ev(n + 4, dt_sched()),
            ev(n + 5, dt_started()),
        ]);
        let out = process_decision_task(&r, input(dd::WORKFLOW_TYPE, e.clone())).unwrap();
        let check = first_activity(&out);
        assert_eq!(
            check.activity_type.unwrap().name,
            dd::CHECK_OPEN_WORKFLOWS_ACTIVITY
        );

        let mut still_open = e.clone();
        completed_step(&mut still_open, &check.activity_id, b"true\n".to_vec());
        let out = process_decision_task(&r, input(dd::WORKFLOW_TYPE, still_open)).unwrap();
        let Some(DA::StartChildWorkflowExecutionDecisionAttributes(child)) =
            &out.decisions[0].attributes
        else {
            panic!("expected a second termination batch");
        };
        assert!(child.workflow_id.ends_with("-2"));

        completed_step(&mut e, &check.activity_id, b"false\n".to_vec());
        let out = process_decision_task(&r, input(dd::WORKFLOW_TYPE, e)).unwrap();
        assert!(matches!(
            out.decisions.as_slice(),
            [pb::Decision {
                attributes: Some(DA::CompleteWorkflowExecutionDecisionAttributes(_)),
            }]
        ));
    }

    #[test]
    fn deterministic_uuid_is_stable_and_shaped_like_a_v4_uuid() {
        let id = dd::workflow::deterministic_uuid("run", 1);
        assert_eq!(id, dd::workflow::deterministic_uuid("run", 1));
        assert_ne!(id, dd::workflow::deterministic_uuid("run", 2));
        let parts: Vec<_> = id.split('-').collect();
        assert_eq!(
            parts.iter().map(|p| p.len()).collect::<Vec<_>>(),
            [8, 4, 4, 4, 12]
        );
        assert!(parts[2].starts_with('4'));
        assert!(matches!(parts[3].as_bytes()[0], b'8' | b'9' | b'a' | b'b'));
    }
}

// ------------------------------------------------- coroutine dispatcher order
//
// Ports of go.uber.org/cadence internal/internal_coroutines_test.go: the same
// workflow code must produce the same interleaving as Go's dispatcher.

mod go_dispatcher_order {
    use super::*;
    use std::cell::RefCell;

    thread_local! {
        static HISTORY: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }

    fn log(s: impl Into<String>) {
        HISTORY.with(|h| h.borrow_mut().push(s.into()));
    }

    #[allow(clippy::type_complexity)]
    fn run(
        wf: fn(
            WorkflowContext,
            Vec<u8>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = WorkflowResult>>>,
    ) -> Vec<String> {
        HISTORY.with(|h| h.borrow_mut().clear());
        let mut r = Registry::default();
        r.register_workflow("co", wf);
        let out = process_decision_task(&r, input("co", first_task())).unwrap();
        assert!(
            matches!(
                out.decisions.last().and_then(|d| d.attributes.as_ref()),
                Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
            ),
            "workflow must complete in one task"
        );
        HISTORY.with(|h| h.borrow().clone())
    }

    #[test]
    fn non_blocking_children() {
        let h = run(|ctx, _| {
            Box::pin(async move {
                for i in 0..10 {
                    ctx.go(async move { log(format!("child-{i}")) });
                }
                log("root");
                Ok(None)
            })
        });
        let mut want = vec!["root".to_owned()];
        want.extend((0..10).map(|i| format!("child-{i}")));
        assert_eq!(h, want);
    }

    #[test]
    fn nonbuffered_channel() {
        let h = run(|ctx, _| {
            Box::pin(async move {
                let c1 = ctx.new_channel::<String>();
                let c = c1.clone();
                ctx.go(async move {
                    log("child-start");
                    let v = c.receive().await.expect("more");
                    log(format!("child-end-{v}"));
                });
                log("root-before-channel-put");
                c1.send("value1".into()).await;
                log("root-after-channel-put");
                Ok(None)
            })
        });
        assert_eq!(
            h,
            [
                "root-before-channel-put",
                "child-start",
                "child-end-value1",
                "root-after-channel-put"
            ]
        );
    }

    #[test]
    fn buffered_channel_put() {
        let h = run(|ctx, _| {
            Box::pin(async move {
                let c1 = ctx.new_buffered_channel::<String>(1);
                let c = c1.clone();
                ctx.go(async move {
                    log("child-start");
                    let v1 = c.receive().await.expect("more");
                    log(format!("child-end-{v1}"));
                    let v2 = c.receive().await.unwrap_or_default();
                    log(format!("child-end-{v2}"));
                });
                log("root-before-channel-put");
                c1.send("value1".into()).await;
                log("root-after-channel-put1");
                c1.send("value2".into()).await;
                log("root-after-channel-put2");
                Ok(None)
            })
        });
        assert_eq!(
            h,
            [
                "root-before-channel-put",
                "root-after-channel-put1",
                "child-start",
                "child-end-value1",
                "child-end-value2",
                "root-after-channel-put2",
            ]
        );
    }

    #[test]
    fn buffered_channel_get() {
        let h = run(|ctx, _| {
            Box::pin(async move {
                let c1 = ctx.new_channel::<String>();
                let c2 = ctx.new_buffered_channel::<String>(2);
                for n in 1..=2 {
                    let (c1, c2) = (c1.clone(), c2.clone());
                    ctx.go(async move {
                        log(format!("child{n}-start"));
                        c2.send(format!("bar{n}")).await;
                        log(format!("child{n}-get"));
                        let v = c1.receive().await.expect("more");
                        log(format!("child{n}-end-{v}"));
                    });
                }
                log("root-before-channel-get1");
                c2.receive().await;
                log("root-before-channel-get2");
                c2.receive().await;
                log("root-before-channel-put");
                c1.send("value1".into()).await;
                log("root-after-channel-put1");
                c1.send("value2".into()).await;
                log("root-after-channel-put2");
                Ok(None)
            })
        });
        assert_eq!(
            h,
            [
                "root-before-channel-get1",
                "child1-start",
                "child1-get",
                "child2-start",
                "child2-get",
                "root-before-channel-get2",
                "root-before-channel-put",
                "root-after-channel-put1",
                "root-after-channel-put2",
                "child1-end-value1",
                "child2-end-value2",
            ]
        );
    }

    #[test]
    fn channel_close() {
        let h = run(|ctx, _| {
            Box::pin(async move {
                let jobs = ctx.new_buffered_channel::<i32>(5);
                let done = ctx.new_channel::<bool>();
                let (j, d) = (jobs.clone(), done.clone());
                ctx.go(async move {
                    loop {
                        match j.receive().await {
                            Some(v) => log(format!("received job {v}")),
                            None => {
                                log("received all jobs");
                                d.send(true).await;
                                return;
                            }
                        }
                    }
                });
                for n in 1..=3 {
                    jobs.send(n).await;
                    log(format!("sent job {n}"));
                }
                jobs.close();
                log("sent all jobs");
                done.receive().await;
                log("done");
                Ok(None)
            })
        });
        assert_eq!(
            h,
            [
                "sent job 1",
                "sent job 2",
                "sent job 3",
                "sent all jobs",
                "received job 1",
                "received job 2",
                "received job 3",
                "received all jobs",
                "done",
            ]
        );
    }

    /// Go writes no `resultJson` for an error-only local activity.
    #[test]
    fn err_only_local_activity_marker_has_no_result_json() {
        let mut r = Registry::default();
        r.register_workflow("la0", |ctx: WorkflowContext, _| async move {
            let options = super::super::features::LocalActivityOptions {
                schedule_to_close: Duration::from_secs(10),
                ..Default::default()
            };
            ctx.execute_local_activity_err_only("la", &options, || Ok(()))
                .await?;
            Ok(None)
        });
        let out = process_decision_task(&r, input("la0", first_task())).unwrap();
        let Some(DA::RecordMarkerDecisionAttributes(m)) = &out.decisions[0].attributes else {
            panic!("expected marker");
        };
        let json: serde_json::Value = converter::decode(&m.details.as_ref().unwrap().data).unwrap();
        assert!(json.get("resultJson").is_none(), "{json}");
    }
}

/// Go `Selector` over a timer and a signal channel: the signal wins, the timer
/// is cancelled, and the value is consumed like the Go case callback.
async fn selector_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    let timer = ctx.timer(Duration::from_secs(60));
    let ch = ctx.signal_channel("sig");
    let mut sel = super::selector::Selector::new();
    let t = sel.add(&timer);
    let s = sel.add(&ch);
    let picked = sel.select().await;
    timer.cancel();
    if picked == Some(t) {
        return Ok(Some(converter::encode(&"timer").unwrap()));
    }
    assert_eq!(picked, Some(s));
    let v: String = ch.receive_async().unwrap();
    Ok(Some(converter::encode(&v).unwrap()))
}

#[test]
fn selector_picks_signal_and_cancels_timer() {
    let mut r = Registry::default();
    r.register_workflow("sel", selector_workflow);
    let first = vec![ev(1, started("tl")), ev(2, dt_sched()), ev(3, dt_started())];
    let out = process_decision_task(&r, input("sel", first)).unwrap();
    assert_eq!(out.decisions.len(), 1);
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::StartTimerDecisionAttributes(_))
    ));

    let second = vec![
        ev(1, started("tl")),
        ev(2, dt_sched()),
        ev(3, dt_started()),
        ev(4, dt_completed()),
        ev(
            5,
            A::TimerStartedEventAttributes(pb::TimerStartedEventAttributes {
                timer_id: "0".into(),
                ..Default::default()
            }),
        ),
        ev(6, signal("sig", converter::encode(&"hello").unwrap())),
        ev(7, dt_sched()),
        ev(8, dt_started()),
    ];
    let out = process_decision_task(&r, input("sel", second)).unwrap();
    assert_eq!(out.decisions.len(), 2, "{:?}", out.decisions);
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::CancelTimerDecisionAttributes(_))
    ));
    let Some(DA::CompleteWorkflowExecutionDecisionAttributes(c)) = &out.decisions[1].attributes
    else {
        panic!("expected complete");
    };
    assert_eq!(c.result.as_ref().unwrap().data, b"\"hello\"\n");
}

#[test]
fn archival_replay_pumps_signal_that_arrived_before_the_timer() {
    use crate::archiver::request::{ArchivalTarget, ArchiveRequest};
    use crate::archiver::workflow::{archival_workflow, ArchiverWorkflowConfig};
    use crate::archiver::{SIGNAL_NAME, TASK_LIST, WORKFLOW_TYPE};

    struct Config;
    impl ArchiverWorkflowConfig for Config {
        fn archiver_concurrency(&self) -> i64 {
            1
        }
        fn archivals_per_iteration(&self) -> i64 {
            2
        }
        fn time_limit_per_archival_iteration(&self) -> Duration {
            Duration::from_secs(60)
        }
    }

    let mut registry = Registry::default();
    registry.register_workflow(WORKFLOW_TYPE, |ctx, input| async move {
        archival_workflow(
            ctx,
            input,
            &Config,
            std::rc::Rc::new(|_| panic!("unknown archival targets must be ignored")),
            crate::metrics::noop(),
        )
        .await
    });
    let mut history = vec![
        ev(1, started(TASK_LIST)),
        ev(2, dt_sched()),
        ev(3, dt_started()),
    ];
    let output = process_decision_task(&registry, input(WORKFLOW_TYPE, history.clone())).unwrap();
    let Some(DA::RecordMarkerDecisionAttributes(marker)) = &output.decisions[0].attributes else {
        panic!("expected the archival configuration marker");
    };
    let Some(DA::StartTimerDecisionAttributes(timer)) = &output.decisions[1].attributes else {
        panic!("expected the archival iteration timer");
    };
    assert_eq!(timer.timer_id, "1");
    let request = ArchiveRequest {
        targets: Some(vec![ArchivalTarget::Unknown(42)]),
        ..Default::default()
    };
    history.extend([
        ev(4, dt_completed()),
        ev(
            5,
            A::MarkerRecordedEventAttributes(pb::MarkerRecordedEventAttributes {
                marker_name: marker.marker_name.clone(),
                details: marker.details.clone(),
                ..Default::default()
            }),
        ),
        ev(
            6,
            A::TimerStartedEventAttributes(pb::TimerStartedEventAttributes {
                timer_id: timer.timer_id.clone(),
                ..Default::default()
            }),
        ),
        ev(7, signal(SIGNAL_NAME, converter::encode(&request).unwrap())),
        ev(
            8,
            A::TimerFiredEventAttributes(pb::TimerFiredEventAttributes {
                timer_id: timer.timer_id.clone(),
                started_event_id: 6,
            }),
        ),
        ev(9, dt_sched()),
        ev(10, dt_started()),
    ]);
    let output = process_decision_task(&registry, input(WORKFLOW_TYPE, history)).unwrap();
    assert_eq!(output.decisions.len(), 1);
    let Some(DA::ContinueAsNewWorkflowExecutionDecisionAttributes(next)) =
        &output.decisions[0].attributes
    else {
        panic!("expected continue-as-new after processing the signal");
    };
    assert_eq!(next.input.as_ref().unwrap().data, b"null\n");
    assert_eq!(
        next.execution_start_to_close_timeout
            .as_ref()
            .unwrap()
            .seconds,
        2_592_000
    );
    assert_eq!(
        next.task_start_to_close_timeout.as_ref().unwrap().seconds,
        60
    );
}

/// Ready cases are taken in the order they were added (Go first pass).
async fn selector_order_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    let a = ctx.signal_channel("a");
    let b = ctx.signal_channel("b");
    let mut sel = super::selector::Selector::new();
    sel.add(&b);
    sel.add(&a);
    let picked = sel.select().await.unwrap();
    Ok(Some(converter::encode(&picked).unwrap()))
}

#[test]
fn selector_first_ready_case_in_add_order() {
    let mut r = Registry::default();
    r.register_workflow("selo", selector_order_workflow);
    let events = vec![
        ev(1, started("tl")),
        ev(2, signal("a", converter::encode(&1).unwrap())),
        ev(3, signal("b", converter::encode(&2).unwrap())),
        ev(4, dt_sched()),
        ev(5, dt_started()),
    ];
    let out = process_decision_task(&r, input("selo", events)).unwrap();
    let Some(DA::CompleteWorkflowExecutionDecisionAttributes(c)) = &out.decisions[0].attributes
    else {
        panic!("expected complete");
    };
    assert_eq!(c.result.as_ref().unwrap().data, b"0\n");
}

/// Blocked selector, two cases resolved by one batch: the case whose event is
/// applied first wins (Go callback-fire order), not the first added.
async fn selector_fire_order_workflow(ctx: WorkflowContext, _: Vec<u8>) -> WorkflowResult {
    let a = ctx.signal_channel("a");
    let b = ctx.signal_channel("b");
    let mut sel = super::selector::Selector::new();
    sel.add(&a);
    sel.add(&b);
    let picked = sel.select().await.unwrap();
    Ok(Some(converter::encode(&picked).unwrap()))
}

#[test]
fn selector_blocked_picks_first_fired_case() {
    let mut r = Registry::default();
    r.register_workflow("self", selector_fire_order_workflow);
    let events = vec![
        ev(1, started("tl")),
        ev(2, dt_sched()),
        ev(3, dt_started()),
        ev(4, dt_completed()),
        ev(5, signal("b", converter::encode(&2).unwrap())),
        ev(6, signal("a", converter::encode(&1).unwrap())),
        ev(7, dt_sched()),
        ev(8, dt_started()),
    ];
    let out = process_decision_task(&r, input("self", events)).unwrap();
    let Some(DA::CompleteWorkflowExecutionDecisionAttributes(c)) = &out.decisions[0].attributes
    else {
        panic!("expected complete");
    };
    assert_eq!(c.result.as_ref().unwrap().data, b"1\n");
}

// --- system workflow replays: ES analyzer and failover manager V2 ---

fn started_with(task_list: &str, data: Vec<u8>) -> A {
    let A::WorkflowExecutionStartedEventAttributes(mut a) = started(task_list) else {
        unreachable!()
    };
    a.input = Some(pb::Payload { data });
    A::WorkflowExecutionStartedEventAttributes(a)
}

fn first_decision(
    r: &Registry,
    wf_type: &str,
    task_list: &str,
    data: Vec<u8>,
) -> Vec<pb::Decision> {
    let events = vec![
        ev(1, started_with(task_list, data)),
        ev(2, dt_sched()),
        ev(3, dt_started()),
    ];
    process_decision_task(r, input(wf_type, events))
        .unwrap()
        .decisions
}

fn scheduled_activity(d: &[pb::Decision]) -> &pb::ScheduleActivityTaskDecisionAttributes {
    assert_eq!(d.len(), 1, "{d:?}");
    let Some(DA::ScheduleActivityTaskDecisionAttributes(a)) = &d[0].attributes else {
        panic!("expected schedule activity, got {:?}", d[0]);
    };
    a
}

fn es_analyzer_registry() -> Registry {
    let a = std::sync::Arc::new(crate::esanalyzer::workflow::Analyzer {
        client: crate::client::CadenceClient::connect_lazy("http://127.0.0.1:1").unwrap(),
        domains: None,
        http: reqwest::Client::new(),
        es: None,
        pinot: None,
        dynamic: Default::default(),
        metrics: crate::metrics::noop(),
    });
    let mut r = Registry::default();
    let mut acts = super::activity::ActivityRegistry::default();
    crate::esanalyzer::workflow::register_sdk(&mut r, &mut acts, a);
    r
}

#[tokio::test]
async fn es_analyzer_workflows_schedule_emit_activities() {
    use crate::esanalyzer as esa;
    let r = es_analyzer_registry();
    for (wf, act) in [
        (
            esa::WORKFLOW_TYPE,
            esa::EMIT_WORKFLOW_VERSION_METRICS_ACTIVITY,
        ),
        (
            esa::DOMAIN_WORKFLOW_TYPE_COUNT_WORKFLOW,
            esa::EMIT_DOMAIN_WORKFLOW_TYPE_COUNT_METRICS_ACTIVITY,
        ),
    ] {
        let d = first_decision(&r, wf, esa::TASK_LIST, Vec::new());
        let a = scheduled_activity(&d);
        assert_eq!(a.activity_type.as_ref().unwrap().name, act);
        assert_eq!(a.task_list.as_ref().unwrap().name, esa::TASK_LIST);
        assert_eq!(a.schedule_to_start_timeout.as_ref().unwrap().seconds, 60);
        assert_eq!(a.start_to_close_timeout.as_ref().unwrap().seconds, 300);
        let retry = a.retry_policy.as_ref().unwrap();
        assert_eq!(retry.initial_interval.as_ref().unwrap().seconds, 10);
        assert_eq!(retry.expiration_interval.as_ref().unwrap().seconds, 600);
    }
}

#[tokio::test]
async fn es_analyzer_workflow_completes_after_activity() {
    use crate::esanalyzer as esa;
    let events = vec![
        ev(1, started(esa::TASK_LIST)),
        ev(2, dt_sched()),
        ev(3, dt_started()),
        ev(4, dt_completed()),
        ev(5, activity_scheduled("0")),
        ev(
            6,
            A::ActivityTaskStartedEventAttributes(pb::ActivityTaskStartedEventAttributes {
                scheduled_event_id: 5,
                ..Default::default()
            }),
        ),
        ev(
            7,
            A::ActivityTaskCompletedEventAttributes(pb::ActivityTaskCompletedEventAttributes {
                scheduled_event_id: 5,
                started_event_id: 6,
                ..Default::default()
            }),
        ),
        ev(8, dt_sched()),
        ev(9, dt_started()),
    ];
    let out =
        process_decision_task(&es_analyzer_registry(), input(esa::WORKFLOW_TYPE, events)).unwrap();
    assert_eq!(out.decisions.len(), 1);
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
    ));
}

fn failover_registry() -> Registry {
    let fc = crate::failovermanager::workflow::FailoverContext {
        frontend: crate::client::CadenceClient::connect_lazy("http://127.0.0.1:1").unwrap(),
        current_cluster: "c1".into(),
        remote_frontends: Default::default(),
    };
    let mut r = Registry::default();
    let mut acts = super::activity::ActivityRegistry::default();
    crate::failovermanager::register_sdk(&mut r, &mut acts, fc);
    r
}

#[tokio::test]
async fn failover_v2_schedules_get_domains_activity() {
    use crate::failovermanager as fm;
    let params =
        br#"{"\u017fOURcEclUSTeRs":["c1"],"targetcluster":"c2","TargetCluster":null}"#.to_vec();
    let d = first_decision(
        &failover_registry(),
        fm::FAILOVER_V2_WORKFLOW_TYPE,
        fm::TASK_LIST,
        params,
    );
    let a = scheduled_activity(&d);
    assert_eq!(
        a.activity_type.as_ref().unwrap().name,
        fm::GET_DOMAINS_FOR_FAILOVER_V2_ACTIVITY
    );
    let sent: serde_json::Value = serde_json::from_slice(&a.input.as_ref().unwrap().data).unwrap();
    assert_eq!(sent["SourceClusters"], serde_json::json!(["c1"]));
    assert_eq!(sent["TargetCluster"], "c2");
}

#[tokio::test]
async fn replay_preserves_activity_timeout_details_and_previous_start_to_close_failure() {
    use crate::failovermanager as fm;
    let params = br#"{"SourceClusters":["c1"],"TargetCluster":"c2"}"#;
    let details = br#"{"NextIndex":1,"FailedDomains":null}"#;
    for (timeout_type, reason, expected) in [
        (4, "cadenceInternal:Timeout HEARTBEAT", details.as_slice()),
        (
            1,
            "previous frontend failure",
            b"previous details".as_slice(),
        ),
    ] {
        let events = vec![
            ev(1, started_with(fm::TASK_LIST, params.to_vec())),
            ev(2, dt_sched()),
            ev(3, dt_started()),
            ev(4, dt_completed()),
            ev(
                5,
                A::ActivityTaskScheduledEventAttributes(pb::ActivityTaskScheduledEventAttributes {
                    activity_id: "0".into(),
                    activity_type: Some(pb::ActivityType {
                        name: fm::GET_DOMAINS_FOR_FAILOVER_V2_ACTIVITY.into(),
                    }),
                    ..Default::default()
                }),
            ),
            ev(
                6,
                A::ActivityTaskTimedOutEventAttributes(pb::ActivityTaskTimedOutEventAttributes {
                    scheduled_event_id: 5,
                    timeout_type,
                    details: Some(pb::Payload {
                        data: details.to_vec(),
                    }),
                    last_failure: Some(pb::Failure {
                        reason: "previous frontend failure".into(),
                        details: b"previous details".to_vec(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            ),
            ev(7, dt_sched()),
            ev(8, dt_started()),
        ];
        let output = process_decision_task(
            &failover_registry(),
            input(fm::FAILOVER_V2_WORKFLOW_TYPE, events),
        )
        .unwrap();
        let Some(DA::FailWorkflowExecutionDecisionAttributes(failed)) =
            &output.decisions[0].attributes
        else {
            panic!("expected failure decision, got {:?}", output.decisions);
        };
        let failure = failed.failure.as_ref().unwrap();
        assert_eq!(failure.reason, reason);
        assert_eq!(failure.details, expected);
    }
}

#[tokio::test]
async fn failover_v2_rejects_invalid_params() {
    use crate::failovermanager as fm;
    let params = br#"{"SourceClusters":["c2"],"TargetCluster":"c2"}"#.to_vec();
    let d = first_decision(
        &failover_registry(),
        fm::FAILOVER_V2_WORKFLOW_TYPE,
        fm::TASK_LIST,
        params,
    );
    assert_eq!(d.len(), 1);
    assert!(
        matches!(
            d[0].attributes,
            Some(DA::FailWorkflowExecutionDecisionAttributes(_))
        ),
        "{d:?}"
    );
}

#[tokio::test]
async fn rebalance_v2_schedules_get_domains_activity() {
    use crate::failovermanager as fm;
    let d = first_decision(
        &failover_registry(),
        fm::REBALANCE_V2_WORKFLOW_TYPE,
        fm::TASK_LIST,
        b"null".to_vec(),
    );
    let a = scheduled_activity(&d);
    assert_eq!(
        a.activity_type.as_ref().unwrap().name,
        fm::GET_DOMAINS_FOR_REBALANCE_V2_ACTIVITY
    );
}

// --- system workflow replays: failover V1, scheduler, diagnostics ---

#[tokio::test]
async fn failover_v1_records_version_and_schedules_get_domains() {
    use crate::failovermanager as fm;
    let params = br#"{"targetcluster":"c2","SoUrCeClUsTeR":"c1"}"#.to_vec();
    let d = first_decision(
        &failover_registry(),
        fm::LEGACY_WORKFLOW_TYPE,
        fm::TASK_LIST,
        params,
    );
    // GetVersion: Version marker + CadenceChangeVersion upsert, then the activity.
    assert_eq!(d.len(), 3, "{d:?}");
    assert!(
        matches!(d[0].attributes, Some(DA::RecordMarkerDecisionAttributes(_))),
        "{d:?}"
    );
    assert!(
        matches!(
            d[1].attributes,
            Some(DA::UpsertWorkflowSearchAttributesDecisionAttributes(_))
        ),
        "{d:?}"
    );
    let Some(DA::ScheduleActivityTaskDecisionAttributes(a)) = &d[2].attributes else {
        panic!("expected schedule activity, got {:?}", d[2]);
    };
    assert_eq!(
        a.activity_type.as_ref().unwrap().name,
        fm::GET_DOMAINS_ACTIVITY
    );
    let sent: serde_json::Value = serde_json::from_slice(&a.input.as_ref().unwrap().data).unwrap();
    assert_eq!(sent["TargetCluster"], "c2");
    assert_eq!(sent["SourceCluster"], "c1");
}

#[tokio::test]
async fn failover_v1_rejects_same_source_and_target() {
    use crate::failovermanager as fm;
    let params = br#"{"TargetCluster":"c1","SourceCluster":"c1"}"#.to_vec();
    let d = first_decision(
        &failover_registry(),
        fm::LEGACY_WORKFLOW_TYPE,
        fm::TASK_LIST,
        params,
    );
    assert_eq!(d.len(), 1, "{d:?}");
    let Some(DA::FailWorkflowExecutionDecisionAttributes(f)) = &d[0].attributes else {
        panic!("expected fail, got {d:?}");
    };
    let fl = f.failure.as_ref().unwrap();
    let msg = format!("{} {}", fl.reason, String::from_utf8_lossy(&fl.details));
    assert!(
        msg.contains(crate::failovermanager::workflow::ERR_MSG_TARGET_CLUSTER_IS_SAME_AS_SOURCE),
        "{msg}"
    );
}

#[tokio::test]
async fn failover_v1_state_query_answers_initialized() {
    use crate::failovermanager as fm;
    let params = br#"{"TargetCluster":"c2","SourceCluster":"c1"}"#.to_vec();
    let events = vec![
        ev(1, started_with(fm::TASK_LIST, params)),
        ev(2, dt_sched()),
        ev(3, dt_started()),
    ];
    let mut task = input(fm::LEGACY_WORKFLOW_TYPE, events);
    task.queries = vec![Query {
        id: "1".into(),
        query_type: crate::failovermanager::workflow::QUERY_TYPE.into(),
        args: Vec::new(),
    }];
    let out = process_decision_task(&failover_registry(), task).unwrap();
    let body = out.query_results[0].1.clone().unwrap();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        v["State"],
        crate::failovermanager::workflow::WORKFLOW_INITIALIZED
    );
    assert_eq!(v["TargetCluster"], "c2");
}

#[tokio::test]
async fn failover_v1_preserves_nil_and_empty_domain_batches() {
    use crate::failovermanager as fm;
    for (listed, expected) in [
        (b"null".as_slice(), serde_json::Value::Null),
        (b"[]", serde_json::json!([])),
    ] {
        let events = vec![
            ev(
                1,
                started_with(
                    fm::TASK_LIST,
                    br#"{"TargetCluster":"c2","SourceCluster":"c1"}"#.to_vec(),
                ),
            ),
            ev(2, dt_sched()),
            ev(3, dt_started()),
            ev(4, dt_completed()),
            ev(
                5,
                A::ActivityTaskScheduledEventAttributes(pb::ActivityTaskScheduledEventAttributes {
                    activity_id: "0".into(),
                    activity_type: Some(pb::ActivityType {
                        name: fm::GET_DOMAINS_ACTIVITY.into(),
                    }),
                    ..Default::default()
                }),
            ),
            ev(
                6,
                A::ActivityTaskCompletedEventAttributes(pb::ActivityTaskCompletedEventAttributes {
                    scheduled_event_id: 5,
                    result: Some(pb::Payload {
                        data: listed.to_vec(),
                    }),
                    ..Default::default()
                }),
            ),
            ev(7, dt_sched()),
            ev(8, dt_started()),
        ];
        let output = process_decision_task(
            &failover_registry(),
            input(fm::LEGACY_WORKFLOW_TYPE, events),
        )
        .unwrap();
        let activity = scheduled_activity(&output.decisions);
        assert_eq!(
            activity.activity_type.as_ref().unwrap().name,
            fm::FAILOVER_ACTIVITY
        );
        let request: serde_json::Value =
            serde_json::from_slice(&activity.input.as_ref().unwrap().data).unwrap();
        assert_eq!(request["Domains"], expected);
    }
}

#[tokio::test]
async fn rebalance_v1_schedules_get_rebalance_domains() {
    use crate::failovermanager as fm;
    let d = first_decision(
        &failover_registry(),
        fm::REBALANCE_WORKFLOW_TYPE,
        fm::TASK_LIST,
        b"{}".to_vec(),
    );
    let a = scheduled_activity(&d);
    assert_eq!(
        a.activity_type.as_ref().unwrap().name,
        fm::GET_REBALANCE_DOMAINS_ACTIVITY
    );
}

#[tokio::test]
async fn rebalance_v1_null_params_fail_the_decision_only_when_a_batch_is_needed() {
    use crate::failovermanager as fm;
    let decisions = first_decision(
        &failover_registry(),
        fm::REBALANCE_WORKFLOW_TYPE,
        fm::TASK_LIST,
        b"null".to_vec(),
    );
    assert_eq!(
        scheduled_activity(&decisions)
            .activity_type
            .as_ref()
            .unwrap()
            .name,
        fm::GET_REBALANCE_DOMAINS_ACTIVITY
    );
    let history_after_listing = |result: &[u8]| {
        vec![
            ev(1, started_with(fm::TASK_LIST, b"null".to_vec())),
            ev(2, dt_sched()),
            ev(3, dt_started()),
            ev(4, dt_completed()),
            ev(
                5,
                A::ActivityTaskScheduledEventAttributes(pb::ActivityTaskScheduledEventAttributes {
                    activity_id: "0".into(),
                    activity_type: Some(pb::ActivityType {
                        name: fm::GET_REBALANCE_DOMAINS_ACTIVITY.into(),
                    }),
                    ..Default::default()
                }),
            ),
            ev(
                6,
                A::ActivityTaskCompletedEventAttributes(pb::ActivityTaskCompletedEventAttributes {
                    scheduled_event_id: 5,
                    result: Some(pb::Payload {
                        data: result.to_vec(),
                    }),
                    ..Default::default()
                }),
            ),
            ev(7, dt_sched()),
            ev(8, dt_started()),
        ]
    };

    let empty = process_decision_task(
        &failover_registry(),
        input(fm::REBALANCE_WORKFLOW_TYPE, history_after_listing(b"null")),
    )
    .unwrap();
    assert!(matches!(
        empty.decisions[0].attributes,
        Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
    ));

    let populated = process_decision_task(
        &failover_registry(),
        input(
            fm::REBALANCE_WORKFLOW_TYPE,
            history_after_listing(br#"[{"domainname":"d","preferredcluster":"c"}]"#),
        ),
    );
    assert!(
        matches!(populated, Err(ReplayError::Internal(message)) if message.contains("nil pointer"))
    );
}

#[tokio::test]
async fn rebalance_v1_resumes_synthetic_history_with_later_sorted_cluster_first() {
    use crate::failovermanager as fm;

    let schedule = |id: &str, name: &str, payload: &[u8]| {
        A::ActivityTaskScheduledEventAttributes(pb::ActivityTaskScheduledEventAttributes {
            activity_id: id.into(),
            activity_type: Some(pb::ActivityType { name: name.into() }),
            input: Some(pb::Payload {
                data: payload.to_vec(),
            }),
            ..Default::default()
        })
    };
    let complete = |scheduled_event_id, payload: &[u8]| {
        A::ActivityTaskCompletedEventAttributes(pb::ActivityTaskCompletedEventAttributes {
            scheduled_event_id,
            result: Some(pb::Payload {
                data: payload.to_vec(),
            }),
            ..Default::default()
        })
    };
    let zeta_batch = br#"{"Domains":["z1"],"TargetCluster":"zeta"}"#;
    let alpha_batch = br#"{"Domains":["a1","a2"],"TargetCluster":"alpha"}"#;
    let mut events = vec![
        ev(
            1,
            started_with(fm::TASK_LIST, br#"{"BatchFailoverSize":10}"#.to_vec()),
        ),
        ev(2, dt_sched()),
        ev(3, dt_started()),
        ev(4, dt_completed()),
        ev(5, schedule("0", fm::GET_REBALANCE_DOMAINS_ACTIVITY, b"")),
        ev(
            6,
            complete(
                5,
                br#"[{"DomainName":"a1","PreferredCluster":"alpha"},{"DomainName":"z1","PreferredCluster":"zeta"},{"DomainName":"a2","PreferredCluster":"alpha"}]"#,
            ),
        ),
        ev(7, dt_sched()),
        ev(8, dt_started()),
        ev(9, dt_completed()),
        ev(
            10,
            A::MarkerRecordedEventAttributes(pb::MarkerRecordedEventAttributes {
                marker_name: "Version".into(),
                details: Some(pb::Payload {
                    data: b"\"active-active-cluster-attribute-failover\"\n1\n".to_vec(),
                }),
                ..Default::default()
            }),
        ),
        ev(11, schedule("1", fm::FAILOVER_ACTIVITY, zeta_batch)),
        ev(
            12,
            A::ActivityTaskFailedEventAttributes(pb::ActivityTaskFailedEventAttributes {
                scheduled_event_id: 11,
                failure: Some(pb::Failure {
                    reason: "fail".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        ),
        ev(13, dt_sched()),
        ev(14, dt_started()),
    ];
    let registry = failover_registry();
    let out = process_decision_task(
        &registry,
        input(fm::REBALANCE_WORKFLOW_TYPE, events.clone()),
    )
    .unwrap();
    let next = scheduled_activity(&out.decisions);
    let actual: serde_json::Value = converter::decode(&next.input.as_ref().unwrap().data).unwrap();
    assert_eq!(actual["Domains"], serde_json::json!(["a1", "a2"]));
    assert_eq!(actual["TargetCluster"], "alpha");

    events.extend([
        ev(15, dt_completed()),
        ev(16, schedule("2", fm::FAILOVER_ACTIVITY, alpha_batch)),
        ev(17, complete(16, br#"{"SuccessDomains":["a1","a2"]}"#)),
        ev(18, dt_sched()),
        ev(19, dt_started()),
    ]);
    let out = process_decision_task(&registry, input(fm::REBALANCE_WORKFLOW_TYPE, events)).unwrap();
    let Some(DA::CompleteWorkflowExecutionDecisionAttributes(completed)) =
        &out.decisions[0].attributes
    else {
        panic!("expected workflow completion, got {:?}", out.decisions);
    };
    let result: fm::workflow::RebalanceResult =
        converter::decode(&completed.result.as_ref().unwrap().data).unwrap();
    assert_eq!(result.success_domains, ["a1", "a2"]);
    assert_eq!(result.failed_domains, ["z1"]);
}

#[tokio::test]
#[ignore = "requires the Go history captured by the Worker parity CI lane"]
async fn rebalance_v1_replays_captured_go_history() {
    use crate::failovermanager as fm;
    use crate::failovermanager::workflow::{FailoverActivityParams, RebalanceResult};
    use prost::Message;

    let dir = std::path::PathBuf::from(
        std::env::var_os("REBALANCE_CAPTURE_OUT").expect("set REBALANCE_CAPTURE_OUT"),
    );
    let execution = pb::WorkflowExecution::decode(
        std::fs::read(dir.join("go-execution.pb"))
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    let history =
        pb::History::decode(std::fs::read(dir.join("go-history.pb")).unwrap().as_slice()).unwrap();
    let events = history.events;
    let Some(A::WorkflowExecutionStartedEventAttributes(started)) = &events[0].attributes else {
        panic!("Go history must begin with a workflow start");
    };
    let workflow_type = &started.workflow_type.as_ref().unwrap().name;
    assert_eq!(workflow_type, fm::REBALANCE_WORKFLOW_TYPE);
    let applies: Vec<_> = events
        .iter()
        .filter_map(|event| {
            let Some(A::ActivityTaskScheduledEventAttributes(activity)) = &event.attributes else {
                return None;
            };
            (activity.activity_type.as_ref()?.name == fm::FAILOVER_ACTIVITY)
                .then_some((event.event_id, activity))
        })
        .collect();
    let [(first_id, first), (second_id, second)] = applies.as_slice() else {
        panic!("Go history must contain two legacy apply activities");
    };
    let decode_apply = |input: &Option<pb::Payload>| {
        converter::decode::<FailoverActivityParams>(&input.as_ref().unwrap().data).unwrap()
    };
    let first_params = decode_apply(&first.input);
    let second_params = decode_apply(&second.input);
    assert_eq!(first_params.target_cluster, "zeta");
    assert_eq!(second_params.target_cluster, "alpha");
    assert_eq!(second_params.domains.as_deref().unwrap(), ["a1", "a2"]);
    let failed = events
        .iter()
        .position(|event| {
            matches!(&event.attributes, Some(A::ActivityTaskFailedEventAttributes(failure))
                if failure.scheduled_event_id == *first_id)
        })
        .expect("the first Go apply activity should fail");
    let is_decision_started = |event: &pb::HistoryEvent| {
        matches!(
            &event.attributes,
            Some(A::DecisionTaskStartedEventAttributes(_))
        )
    };
    let after_failure = failed + 1;
    let resume = after_failure
        + events[after_failure..]
            .iter()
            .position(is_decision_started)
            .unwrap();
    assert!(events[resume].event_id < *second_id);

    let registry = failover_registry();
    let replay_through = |end| {
        process_decision_task(
            &registry,
            TaskInput {
                workflow_id: execution.workflow_id.clone(),
                run_id: execution.run_id.clone(),
                workflow_type: workflow_type.clone(),
                domain: "cadence-system".into(),
                events: events[..=end].to_vec(),
                queries: Vec::new(),
            },
        )
        .unwrap()
        .decisions
    };
    let decisions = replay_through(resume);
    let next = scheduled_activity(&decisions);
    assert_eq!(next.activity_type, second.activity_type);
    assert_eq!(next.activity_id, second.activity_id);
    assert_eq!(decode_apply(&next.input), second_params);

    let final_start = events.iter().rposition(is_decision_started).unwrap();
    let Some(A::WorkflowExecutionCompletedEventAttributes(go_completion)) =
        &events.last().unwrap().attributes
    else {
        panic!("Go workflow must complete");
    };
    let decisions = replay_through(final_start);
    let [pb::Decision {
        attributes: Some(DA::CompleteWorkflowExecutionDecisionAttributes(rust_completion)),
    }] = decisions.as_slice()
    else {
        panic!("expected Rust workflow completion, got {decisions:?}");
    };
    let decode_result = |payload: &Option<pb::Payload>| {
        converter::decode::<RebalanceResult>(&payload.as_ref().unwrap().data).unwrap()
    };
    let go_result = decode_result(&go_completion.result);
    assert_eq!(go_result.success_domains, ["a1", "a2"]);
    assert_eq!(go_result.failed_domains, ["z1"]);
    assert_eq!(decode_result(&rust_completion.result), go_result);
}

fn scheduler_registry(fired: std::sync::Arc<AtomicU32>) -> Registry {
    use crate::scheduler::workflow::{scheduler_workflow, CounterFn, ProcessFireFn};
    let mut r = Registry::default();
    r.register_workflow(crate::scheduler::WORKFLOW_TYPE, move |ctx, i| {
        let counter: CounterFn = std::rc::Rc::new(|_, _, _| {});
        let f = fired.clone();
        let fire: ProcessFireFn = std::rc::Rc::new(move |_| {
            f.fetch_add(1, Ordering::SeqCst);
            Ok(Default::default())
        });
        scheduler_workflow(ctx, i, counter, fire)
    });
    r
}

fn scheduler_input(cron: &str) -> Vec<u8> {
    let mut i = crate::scheduler::types::SchedulerWorkflowInput {
        domain: "d".into(),
        schedule_id: "s".into(),
        ..Default::default()
    };
    i.spec.cron_expression = cron.into();
    converter::encode(&i).unwrap()
}

fn scheduler_first_decision(r: &Registry, data: Vec<u8>) -> (Vec<pb::Decision>, Vec<u8>) {
    let t = pb::HistoryEvent {
        event_time: Some(prost_types::Timestamp {
            seconds: 1_767_225_600, // 2026-01-01T00:00:00Z
            nanos: 0,
        }),
        ..Default::default()
    };
    let with_time = |id, a| pb::HistoryEvent {
        event_id: id,
        attributes: Some(a),
        ..t.clone()
    };
    let events = vec![
        with_time(1, started_with(crate::scheduler::TASK_LIST, data)),
        with_time(2, dt_sched()),
        with_time(3, dt_started()),
    ];
    let mut task = input(crate::scheduler::WORKFLOW_TYPE, events);
    task.queries = vec![Query {
        id: "1".into(),
        query_type: crate::scheduler::QUERY_DESCRIBE.into(),
        args: Vec::new(),
    }];
    let out = process_decision_task(r, task).unwrap();
    let q = out.query_results[0].1.clone().unwrap();
    (out.decisions, q)
}

#[tokio::test]
async fn scheduler_first_task_upserts_and_waits_for_next_fire() {
    let fired = std::sync::Arc::new(AtomicU32::new(0));
    let r = scheduler_registry(fired.clone());
    let (d, q) = scheduler_first_decision(&r, scheduler_input("*/5 * * * *"));
    assert_eq!(
        fired.load(Ordering::SeqCst),
        0,
        "no fire before the first cron tick"
    );
    assert!(
        d.iter().any(|d| matches!(
            d.attributes,
            Some(DA::UpsertWorkflowSearchAttributesDecisionAttributes(_))
        )),
        "{d:?}"
    );
    assert!(
        d.iter()
            .any(|d| matches!(d.attributes, Some(DA::StartTimerDecisionAttributes(_)))),
        "{d:?}"
    );
    assert!(!d.iter().any(|d| matches!(
        d.attributes,
        Some(DA::FailWorkflowExecutionDecisionAttributes(_))
            | Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
    )));
    let v: serde_json::Value = serde_json::from_slice(&q).unwrap();
    assert!(v.is_object(), "{v}");
}

#[tokio::test]
async fn scheduler_invalid_cron_fails_workflow() {
    let r = scheduler_registry(Default::default());
    let events = vec![
        ev(
            1,
            started_with(crate::scheduler::TASK_LIST, scheduler_input("not a cron")),
        ),
        ev(2, dt_sched()),
        ev(3, dt_started()),
    ];
    let out = process_decision_task(&r, input(crate::scheduler::WORKFLOW_TYPE, events)).unwrap();
    let fail = out.decisions.iter().find_map(|d| match &d.attributes {
        Some(DA::FailWorkflowExecutionDecisionAttributes(f)) => Some(f),
        _ => None,
    });
    let f = fail.unwrap_or_else(|| panic!("{:?}", out.decisions));
    let fl = f.failure.as_ref().unwrap();
    let msg = format!("{} {}", fl.reason, String::from_utf8_lossy(&fl.details));
    assert!(msg.contains("invalid cron expression"), "{msg}");
}

fn diagnostics_registry() -> Registry {
    diagnostics_registry_with_metrics(crate::metrics::noop())
}

fn diagnostics_registry_with_metrics(metrics: crate::metrics::Sink) -> Registry {
    let dc = crate::diagnostics::workflow::DiagnosticsContext {
        client: crate::client::CadenceClient::connect_lazy("http://127.0.0.1:1").unwrap(),
        metrics,
        kafka: None,
        cluster: "c1".into(),
    };
    let mut r = Registry::default();
    let mut acts = super::activity::ActivityRegistry::default();
    crate::diagnostics::workflow::register_sdk(&mut r, &mut acts, dc);
    r
}

fn diagnostics_input() -> Vec<u8> {
    converter::encode(&crate::diagnostics::DiagnosticsWorkflowInput {
        domain: "d".into(),
        workflow_id: "w".into(),
        run_id: "r".into(),
    })
    .unwrap()
}

#[tokio::test]
async fn diagnostics_workflow_schedules_identify_issues() {
    use crate::diagnostics as dg;
    let d = first_decision(
        &diagnostics_registry(),
        dg::WORKFLOW_TYPE,
        dg::TASK_LIST,
        diagnostics_input(),
    );
    let a = scheduled_activity(&d);
    assert_eq!(
        a.activity_type.as_ref().unwrap().name,
        dg::IDENTIFY_ISSUES_ACTIVITY
    );
    let sent: serde_json::Value = serde_json::from_slice(&a.input.as_ref().unwrap().data).unwrap();
    assert_eq!(
        sent,
        serde_json::json!({"Domain": "d", "Execution": {"workflowId": "w", "runId": "r"}})
    );
    assert_eq!(a.schedule_to_close_timeout.as_ref().unwrap().seconds, 10);
    assert_eq!(a.schedule_to_start_timeout.as_ref().unwrap().seconds, 5);
    assert_eq!(a.start_to_close_timeout.as_ref().unwrap().seconds, 5);
    assert!(a.retry_policy.is_none());
}

#[tokio::test]
async fn diagnostics_workflow_wraps_the_go_activity_failure_message() {
    use crate::diagnostics as dg;
    let events = vec![
        ev(1, started_with(dg::TASK_LIST, diagnostics_input())),
        ev(2, dt_sched()),
        ev(3, dt_started()),
        ev(4, dt_completed()),
        ev(5, activity_scheduled("0")),
        ev(
            6,
            A::ActivityTaskFailedEventAttributes(pb::ActivityTaskFailedEventAttributes {
                scheduled_event_id: 5,
                failure: Some(pb::Failure {
                    reason: super::core::REASON_GENERIC.to_owned(),
                    details: b"failed to get history: frontend unavailable".to_vec(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        ),
        ev(7, dt_sched()),
        ev(8, dt_started()),
    ];
    let out =
        process_decision_task(&diagnostics_registry(), input(dg::WORKFLOW_TYPE, events)).unwrap();
    let Some(DA::FailWorkflowExecutionDecisionAttributes(failure)) = &out.decisions[0].attributes
    else {
        panic!("expected workflow failure, got {:?}", out.decisions);
    };
    let failure = failure.failure.as_ref().unwrap();
    assert_eq!(failure.reason, super::core::REASON_GENERIC);
    assert_eq!(
        failure.details,
        b"IdentifyIssues: failed to get history: frontend unavailable"
    );
}

#[test]
fn child_error_wrapping_uses_the_go_sdk_message() {
    use super::features::ChildError;
    let child_failure = ChildError::Failed {
        reason: super::core::REASON_GENERIC.to_owned(),
        details: b"batch retry exhausted".to_vec(),
    };
    assert_eq!(child_failure.go_message(), "batch retry exhausted");
    assert_eq!(ChildError::Canceled.go_message(), "CanceledError");
    assert_eq!(
        ChildError::TimedOut(1).go_message(),
        "TimeoutType: START_TO_CLOSE"
    );
}

#[tokio::test]
async fn diagnostics_workflow_runs_root_cause_after_identify() {
    use crate::diagnostics as dg;
    let mut events = vec![
        ev(1, started_with(dg::TASK_LIST, diagnostics_input())),
        ev(2, dt_sched()),
        ev(3, dt_started()),
        ev(4, dt_completed()),
        ev(5, activity_scheduled("0")),
        ev(
            6,
            A::ActivityTaskStartedEventAttributes(pb::ActivityTaskStartedEventAttributes {
                scheduled_event_id: 5,
                ..Default::default()
            }),
        ),
        ev(
            7,
            A::ActivityTaskCompletedEventAttributes(pb::ActivityTaskCompletedEventAttributes {
                scheduled_event_id: 5,
                started_event_id: 6,
                result: Some(pb::Payload {
                    data: b"null\n".to_vec(),
                }),
                ..Default::default()
            }),
        ),
        ev(8, dt_sched()),
        ev(9, dt_started()),
    ];
    let out = process_decision_task(
        &diagnostics_registry(),
        input(dg::WORKFLOW_TYPE, events.clone()),
    )
    .unwrap();
    let a = scheduled_activity(&out.decisions);
    assert_eq!(
        a.activity_type.as_ref().unwrap().name,
        dg::ROOT_CAUSE_ISSUES_ACTIVITY
    );
    let sent: serde_json::Value = serde_json::from_slice(&a.input.as_ref().unwrap().data).unwrap();
    assert_eq!(sent, serde_json::json!({"Domain": "d", "Issues": null}));
    assert!(a.retry_policy.is_none());

    events.extend([
        ev(10, dt_completed()),
        ev(11, activity_scheduled(&a.activity_id)),
        ev(
            12,
            A::ActivityTaskCompletedEventAttributes(pb::ActivityTaskCompletedEventAttributes {
                scheduled_event_id: 11,
                ..Default::default()
            }),
        ),
        ev(13, dt_sched()),
        ev(14, dt_started()),
    ]);
    let metrics =
        std::sync::Arc::new(cadence_service_core::matching_metrics::RecordingMetricSink::default());
    let out = process_decision_task(
        &diagnostics_registry_with_metrics(metrics.clone()),
        input(dg::WORKFLOW_TYPE, events),
    )
    .unwrap();
    assert!(matches!(
        out.decisions[0].attributes,
        Some(DA::CompleteWorkflowExecutionDecisionAttributes(_))
    ));
    let events = metrics.events();
    let scope = dg::workflow::DIAGNOSTICS_WORKFLOW_SCOPE;
    assert!(events.iter().all(|event| event.tags["operation"] == scope));
    for name in [
        dg::workflow::DIAGNOSTICS_WORKFLOW_STARTED_COUNT,
        dg::workflow::DIAGNOSTICS_WORKFLOW_SUCCESS,
    ] {
        let counter: Vec<_> = events.iter().filter(|event| event.name == name).collect();
        assert_eq!(counter.len(), 1);
        assert_eq!(counter[0].tags["domain"], "d");
    }
    for name in [
        dg::workflow::DIAGNOSTICS_WORKFLOW_EXECUTION_LATENCY,
        dg::workflow::DIAGNOSTICS_WORKFLOW_EXECUTION_LATENCY_HISTOGRAM,
    ] {
        let domains: Vec<_> = events
            .iter()
            .filter(|event| event.name == name)
            .map(|event| event.tags["domain"].as_str())
            .collect();
        assert_eq!(domains, ["d", "all"]);
    }
}

#[tokio::test]
async fn diagnostics_starter_starts_child_and_answers_query() {
    use crate::diagnostics as dg;
    let data = converter::encode(&dg::DiagnosticsStarterWorkflowInput {
        domain: "d".into(),
        identity: "me".into(),
        workflow_id: "w".into(),
        run_id: "r".into(),
    })
    .unwrap();
    let A::WorkflowExecutionStartedEventAttributes(mut st) = started_with(dg::TASK_LIST, data)
    else {
        unreachable!()
    };
    st.execution_start_to_close_timeout = Some(prost_types::Duration {
        seconds: 600,
        nanos: 0,
    });
    st.task_start_to_close_timeout = Some(prost_types::Duration {
        seconds: 10,
        nanos: 0,
    });
    let mut events = vec![
        ev(1, A::WorkflowExecutionStartedEventAttributes(st)),
        ev(2, dt_sched()),
        ev(3, dt_started()),
    ];
    let starter_task = |events| {
        let mut task = input(dg::STARTER_WORKFLOW_TYPE, events);
        task.queries = vec![Query {
            id: "1".into(),
            query_type: dg::QUERY_REPORT.into(),
            args: Vec::new(),
        }];
        task
    };
    let registry = diagnostics_registry();
    let out = process_decision_task(&registry, starter_task(events.clone())).unwrap();
    assert_eq!(out.decisions.len(), 1, "{:?}", out.decisions);
    let Some(DA::StartChildWorkflowExecutionDecisionAttributes(c)) = &out.decisions[0].attributes
    else {
        panic!("expected start child, got {:?}", out.decisions);
    };
    assert_eq!(c.workflow_type.as_ref().unwrap().name, dg::WORKFLOW_TYPE);
    let initial: dg::workflow::DiagnosticsStarterWorkflowResult =
        converter::decode(out.query_results[0].1.as_ref().unwrap()).unwrap();
    assert_eq!(initial.diagnostics_result, Some(Default::default()));
    assert!(!initial.diagnostics_completed);

    let child_id = &c.workflow_id;
    let child_report = dg::workflow::DiagnosticsWorkflowResult {
        retries: Some(dg::workflow::Section {
            issues: Vec::new(),
            runbook: dg::LINK_TO_RETRIES_RUNBOOK.to_owned(),
        }),
        ..Default::default()
    };
    let child_execution = execution(child_id, "child-run");
    events.extend([
        ev(4, dt_completed()),
        ev(
            5,
            A::StartChildWorkflowExecutionInitiatedEventAttributes(
                pb::StartChildWorkflowExecutionInitiatedEventAttributes {
                    workflow_id: child_id.to_owned(),
                    ..Default::default()
                },
            ),
        ),
        ev(
            6,
            A::ChildWorkflowExecutionStartedEventAttributes(
                pb::ChildWorkflowExecutionStartedEventAttributes {
                    workflow_execution: child_execution.clone(),
                    initiated_event_id: 5,
                    ..Default::default()
                },
            ),
        ),
        ev(
            7,
            A::ChildWorkflowExecutionCompletedEventAttributes(
                pb::ChildWorkflowExecutionCompletedEventAttributes {
                    workflow_execution: child_execution,
                    initiated_event_id: 5,
                    started_event_id: 6,
                    result: Some(pb::Payload {
                        data: converter::encode(&child_report).unwrap(),
                    }),
                    ..Default::default()
                },
            ),
        ),
        ev(8, dt_sched()),
        ev(9, dt_started()),
    ]);
    let out = process_decision_task(&registry, starter_task(events.clone())).unwrap();
    let activity = scheduled_activity(&out.decisions);
    assert_eq!(
        activity.activity_type.as_ref().unwrap().name,
        dg::EMIT_USAGE_LOGS_ACTIVITY
    );
    assert!(activity.retry_policy.is_none());
    let usage: dg::workflow::UsageDataInput =
        converter::decode(&activity.input.as_ref().unwrap().data).unwrap();
    assert_eq!(usage.issue_type, "-Retry");
    assert_eq!(&usage.diagnostics_workflow_id, child_id);
    assert_eq!(usage.diagnostics_run_id, "child-run");
    assert_eq!(usage.environment, "c1");
    let report = dg::workflow::DiagnosticsStarterWorkflowResult {
        diagnostics_result: Some(child_report),
        diagnostics_completed: true,
    };
    let query_result: dg::workflow::DiagnosticsStarterWorkflowResult =
        converter::decode(out.query_results[0].1.as_ref().unwrap()).unwrap();
    assert_eq!(query_result, report);

    for outcome in [
        A::ActivityTaskCompletedEventAttributes(pb::ActivityTaskCompletedEventAttributes {
            scheduled_event_id: 11,
            ..Default::default()
        }),
        A::ActivityTaskFailedEventAttributes(pb::ActivityTaskFailedEventAttributes {
            scheduled_event_id: 11,
            failure: Some(pb::Failure {
                reason: "Kafka unavailable".into(),
                ..Default::default()
            }),
            ..Default::default()
        }),
    ] {
        let mut history = events.clone();
        history.extend([
            ev(10, dt_completed()),
            ev(11, activity_scheduled(&activity.activity_id)),
            ev(12, outcome),
            ev(13, dt_sched()),
            ev(14, dt_started()),
        ]);
        let out = process_decision_task(&registry, starter_task(history)).unwrap();
        let Some(DA::CompleteWorkflowExecutionDecisionAttributes(completed)) =
            &out.decisions[0].attributes
        else {
            panic!("expected complete, got {:?}", out.decisions);
        };
        let body: dg::workflow::DiagnosticsStarterWorkflowResult =
            converter::decode(&completed.result.as_ref().unwrap().data).unwrap();
        assert_eq!(body, report);
    }
}

#[test]
#[ignore = "requires the persisted Go system histories captured by CI"]
fn replays_captured_go_system_workflows() {
    use std::path::PathBuf;
    use std::rc::Rc;

    use crate::{archiver, batcher, scanner};
    use archiver::client_worker::DynWorkflowConfig;
    use archiver::workflow::archival_workflow;
    use prost::Message;

    let root = PathBuf::from(std::env::var_os("REBALANCE_CAPTURE_OUT").unwrap());
    let mut registry = pcp_registry();
    scanner::daemon_workflows::register_sdk(&mut registry);
    batcher::workflow::register_sdk(&mut registry);
    registry.register_workflow(archiver::WORKFLOW_TYPE, |ctx, input| async move {
        archival_workflow(
            ctx,
            input,
            &DynWorkflowConfig(Default::default()),
            Rc::new(|_| {
                panic!(
                    "replay must consume the recorded deletion marker without executing its body"
                )
            }),
            crate::metrics::noop(),
        )
        .await
    });

    for (name, workflow_type, activity_type) in [
        (
            "scanner",
            scanner::TASK_LIST_WORKFLOW_TYPE,
            scanner::SCAVENGER_ACTIVITY_TYPE,
        ),
        (
            "batcher",
            batcher::V2_WORKFLOW_TYPE,
            batcher::V2_ACTIVITY_TYPE,
        ),
        ("parent-close", pcp::WORKFLOW_TYPE, pcp::ACTIVITY_TYPE),
        (
            "archiver",
            archiver::WORKFLOW_TYPE,
            archiver::ARCHIVE_VISIBILITY_ACTIVITY_TYPE,
        ),
        (
            "archiver-history",
            archiver::WORKFLOW_TYPE,
            archiver::UPLOAD_ACTIVITY_TYPE,
        ),
    ] {
        let dir = root.join(name);
        let read = |file| std::fs::read(dir.join(file)).unwrap();
        let execution = pb::WorkflowExecution::decode(read("go-execution.pb").as_slice()).unwrap();
        let history = pb::History::decode(read("go-history.pb").as_slice()).unwrap();
        let events = history.events;
        let Some(A::WorkflowExecutionStartedEventAttributes(started)) = &events[0].attributes
        else {
            panic!("{name}: missing workflow start");
        };
        assert_eq!(started.workflow_type.as_ref().unwrap().name, workflow_type);
        let scheduled_id = events
            .iter()
            .find_map(|e| match &e.attributes {
                Some(A::ActivityTaskScheduledEventAttributes(activity))
                    if activity.activity_type.as_ref().unwrap().name == activity_type =>
                {
                    Some(e.event_id)
                }
                _ => None,
            })
            .expect("capture must contain a real activity decision");
        assert!(events.iter().any(|e| {
            matches!(&e.attributes, Some(A::ActivityTaskCompletedEventAttributes(a)) if a.scheduled_event_id == scheduled_id)
        }), "{name}: activity did not complete");
        assert!(matches!(
            &events.last().unwrap().attributes,
            Some(
                A::WorkflowExecutionCompletedEventAttributes(_)
                    | A::WorkflowExecutionContinuedAsNewEventAttributes(_)
            )
        ));

        if name == "archiver-history" {
            assert!(events.iter().any(|e| {
                matches!(&e.attributes, Some(A::MarkerRecordedEventAttributes(m)) if m.marker_name == "LocalActivity")
            }));
        }
        let output = process_decision_task(
            &registry,
            TaskInput {
                workflow_id: execution.workflow_id,
                run_id: execution.run_id,
                workflow_type: workflow_type.to_owned(),
                domain: "cadence-system".into(),
                events,
                queries: Vec::new(),
            },
        )
        .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert!(
            output.decisions.is_empty(),
            "{name}: replay emitted fresh decisions"
        );
        println!("{name} replayed its persisted Go history through completion");
    }
}
