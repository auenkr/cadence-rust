//! Go `service/worker/scanner/data_corruption_workflow.go`: the
//! `check-data-corruption-workflow` workflow and its two activities, started by
//! `Service.startFixerWorkflowWorker` on the cadence-system domain.

use std::sync::Arc;
use std::time::Duration;

use cadence_persistence::history_contract::GoExecutionStore;
use cadence_persistence::history_reader::HistoryNodeStore;

use crate::metrics::{inc_counter, Sink};
use crate::reconciliation::domain_cache::DomainCache;
use crate::reconciliation::entity::{AnyEntity, Execution};
use crate::reconciliation::fetcher::{concrete_execution, ExecutionRequest, Retryer};
use crate::reconciliation::invariant::{FixResult, FixResultType, Invariant};
use crate::reconciliation::invariants::{HistoryExists, OpenCurrentExecution};
use crate::sdk::activity::{ActivityContext, ActivityOutput, ActivityRegistry};
use crate::sdk::converter;
use crate::sdk::core::{
    ActivityOptions, SignalChannel, WorkflowContext, WorkflowError, WorkflowResult,
};
use crate::sdk::registry::Registry;
use crate::sdk::selector::Selector;

use super::shardscanner::activities::go_err;
use super::shardscanner::shard::tag_value;

/// Go `reconciliation.CheckDataCorruptionWorkflowType`.
pub const WORKFLOW_TYPE: &str = "check-data-corruption-workflow";
/// Go `reconciliation.CheckDataCorruptionWorkflowTaskList`.
pub const TASK_LIST: &str = "check-data-corruption-workflow-tl";
/// Go `reconciliation.CheckDataCorruptionWorkflowSignalName`.
pub const SIGNAL_NAME: &str = "check-data-corruption-workflow-signal";
/// Go registers activities by function: `activity.Register(fn)` uses the
/// fully qualified Go function name.
pub const EXECUTION_FIXER_ACTIVITY: &str =
    "github.com/uber/cadence/service/worker/scanner.ExecutionFixerActivity";
pub const EMIT_RESULT_METRICS_ACTIVITY: &str =
    "github.com/uber/cadence/service/worker/scanner.EmitResultMetricsActivity";

const WORKFLOW_TIMER: Duration = Duration::from_secs(5 * 60);
const MAX_SIGNAL_NUMBER: i64 = 1000;
const FIXER_ACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);
/// Go `metrics.CheckDataCorruptionWorkflowScope` operation.
const OPERATION: &str = "CheckDataCorruptionWorkflow";

/// Go `scannerContext` as used by the fixer activities (`resource` fields).
#[derive(Clone)]
pub struct DataCorruptionContext {
    pub exec: Arc<dyn GoExecutionStore>,
    pub history: Option<Arc<dyn HistoryNodeStore>>,
    pub domain_cache: Arc<dyn DomainCache>,
    pub sink: Sink,
}

fn pending_executions(signal: &SignalChannel) -> impl Iterator<Item = Execution> + '_ {
    // Go ReceiveAsync drops undecodable signals and continues draining the channel.
    std::iter::from_fn(|| signal.receive_async_raw())
        .filter_map(|payload| converter::decode(&payload).ok())
}

/// Go `CheckDataCorruptionWorkflow`.
pub async fn check_data_corruption_workflow(
    ctx: WorkflowContext,
    input: Vec<u8>,
) -> WorkflowResult {
    let mut fix_list: Vec<Execution> = if input.is_empty() {
        Vec::new()
    } else {
        converter::decode::<Option<Vec<Execution>>>(&input)
            .map_err(|e| WorkflowError::generic(e.to_string()))?
            .unwrap_or_default()
    };
    let signal_ch = ctx.signal_channel(SIGNAL_NAME);
    let mut signal_count: i64 = 0;
    let max_received_signal_number: i64 = ctx.side_effect(|| MAX_SIGNAL_NUMBER)?;

    loop {
        let timer = ctx.timer(WORKFLOW_TIMER);
        let mut selector = Selector::new();
        let timer_case = selector.add(&timer);
        let signal_case = selector.add(&signal_ch);
        let chosen = selector.select().await;
        if chosen == Some(signal_case) {
            let previous_len = fix_list.len();
            fix_list.extend(pending_executions(&signal_ch));
            signal_count += (fix_list.len() - previous_len) as i64;
        } else {
            debug_assert_eq!(chosen, Some(timer_case));
        }
        if fix_list.is_empty() {
            return Ok(None);
        }
        timer.cancel();

        let activity_options = ActivityOptions {
            schedule_to_start: Duration::from_secs(60),
            start_to_close: FIXER_ACTIVITY_TIMEOUT * fix_list.len() as u32,
            heartbeat: FIXER_ACTIVITY_TIMEOUT,
            retry_policy: super::daemon_workflows::activity_options().retry_policy,
            ..Default::default()
        };
        let fix_results: Option<Vec<FixResult>> = match ctx
            .execute_activity(EXECUTION_FIXER_ACTIVITY, &activity_options, &fix_list)
            .get::<Option<Vec<FixResult>>>()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                if !ctx.is_replaying() {
                    eprintln!("failed to run execution fixer activity: {e:?}");
                }
                return Err(WorkflowError::from(e));
            }
        };

        let activity_options = ActivityOptions {
            schedule_to_start: Duration::from_secs(60),
            start_to_close: Duration::from_secs(60),
            ..Default::default()
        };
        if let Err(e) = ctx
            .execute_activity(
                EMIT_RESULT_METRICS_ACTIVITY,
                &activity_options,
                &fix_results,
            )
            .await
        {
            if !ctx.is_replaying() {
                eprintln!("failed to run execution fixer activity: {e:?}");
            }
            return Err(WorkflowError::from(e));
        }

        fix_list = Vec::new();
        if signal_count > max_received_signal_number {
            fix_list.extend(pending_executions(&signal_ch));
            return Err(ctx.continue_as_new(&fix_list));
        }
    }
}

fn heartbeat_index(details: Option<&[u8]>) -> i64 {
    // Go ignores GetHeartbeatDetails errors, leaving the index at zero.
    details
        .and_then(|data| converter::decode(data).ok())
        .unwrap_or_default()
}

/// Go `ExecutionFixerActivity`.
pub async fn execution_fixer_activity(
    c: Arc<DataCorruptionContext>,
    ctx: ActivityContext,
    input: Vec<u8>,
) -> ActivityOutput {
    let fix_list: Vec<Execution> = converter::decode::<Option<Vec<Execution>>>(&input)
        .map_err(|e| go_err(e.to_string()))?
        .unwrap_or_default();
    let mut result: Vec<FixResult> = Vec::new();
    for index in heartbeat_index(ctx.info.heartbeat_details.as_deref())..fix_list.len() as i64 {
        let execution = &fix_list[index as usize];
        let shard_id = execution.shard_id;
        let pr = Retryer::new(shard_id, c.exec.clone(), c.history.clone()).with_activity(&ctx);
        let request = ExecutionRequest {
            domain_id: execution.domain_id.clone(),
            workflow_id: execution.workflow_id.clone(),
            run_id: execution.run_id.clone(),
            domain_name: String::new(),
        };
        let concrete = concrete_execution(&pr, &request).await.map_err(go_err)?;
        let entity = AnyEntity::Concrete(concrete);

        let current_execution_invariant = OpenCurrentExecution {
            pr: pr.clone(),
            dc: c.domain_cache.clone(),
        };
        result.push(current_execution_invariant.fix(&entity).await);
        let history_invariant = HistoryExists {
            pr,
            dc: c.domain_cache.clone(),
        };
        result.push(history_invariant.fix(&entity).await);
        let _ = ctx
            .record_heartbeat(Some(
                converter::encode(&index).map_err(|e| go_err(e.to_string()))?,
            ))
            .await;
    }
    // A Go nil result slice stays null when the attempt has no executions left.
    let result = (!result.is_empty()).then_some(result);
    Ok(Some(
        converter::encode(&result).map_err(|e| go_err(e.to_string()))?,
    ))
}

/// Go `EmitResultMetricsActivity`.
pub async fn emit_result_metrics_activity(
    c: Arc<DataCorruptionContext>,
    _ctx: ActivityContext,
    input: Vec<u8>,
) -> ActivityOutput {
    let fix_results: Vec<FixResult> = converter::decode::<Option<Vec<FixResult>>>(&input)
        .map_err(|e| go_err(e.to_string()))?
        .unwrap_or_default();
    for result in &fix_results {
        let tags = [("invariantType", tag_value(&result.invariant_name))];
        inc_counter(&*c.sink, OPERATION, "data_corruption_workflow_count", &tags);
        match result.fix_result_type {
            FixResultType::Failed => inc_counter(
                &*c.sink,
                OPERATION,
                "data_corruption_workflow_failure",
                &tags,
            ),
            FixResultType::Fixed => inc_counter(
                &*c.sink,
                OPERATION,
                "data_corruption_workflow_success",
                &tags,
            ),
            FixResultType::Skipped => {
                inc_counter(&*c.sink, OPERATION, "data_corruption_workflow_skips", &tags)
            }
        }
    }
    Ok(None)
}

pub fn register_workflows(registry: &mut Registry) {
    registry.register_workflow(WORKFLOW_TYPE, check_data_corruption_workflow);
}

pub fn register_activities(registry: &mut ActivityRegistry, c: Arc<DataCorruptionContext>) {
    let fixer = c.clone();
    registry.register(EXECUTION_FIXER_ACTIVITY, move |ctx, input| {
        execution_fixer_activity(fixer.clone(), ctx, input)
    });
    registry.register(EMIT_RESULT_METRICS_ACTIVITY, move |ctx, input| {
        emit_result_metrics_activity(c.clone(), ctx, input)
    });
}

#[cfg(test)]
mod tests {
    use cadence_proto::api as pb;
    use pb::decision::Attributes as Decision;
    use pb::history_event::Attributes as Event;

    use super::*;
    use crate::sdk::replay::{process_decision_task, TaskInput};

    #[test]
    fn names_match_go() {
        assert_eq!(WORKFLOW_TYPE, "check-data-corruption-workflow");
        assert_eq!(TASK_LIST, "check-data-corruption-workflow-tl");
        assert_eq!(SIGNAL_NAME, "check-data-corruption-workflow-signal");
    }

    #[test]
    fn fix_list_json_roundtrip_matches_go_field_names() {
        let e = Execution {
            shard_id: 3,
            domain_id: "d".into(),
            workflow_id: "w".into(),
            run_id: "r".into(),
            state: 1,
        };
        let bytes = converter::encode(&vec![e.clone()]).unwrap();
        let text = String::from_utf8(bytes.clone()).unwrap();
        assert!(text.contains("\"ShardID\":3") && text.contains("\"RunID\":\"r\""));
        let back: Vec<Execution> = converter::decode(&bytes).unwrap();
        assert_eq!(back, vec![e]);
    }

    #[test]
    fn fixer_retries_from_go_heartbeat_index_or_restarts_on_decode_error() {
        assert_eq!(heartbeat_index(Some(b"3\n")), 3);
        assert_eq!(heartbeat_index(Some(b"\"invalid\"\n")), 0);
        assert_eq!(heartbeat_index(None), 0);
    }

    #[test]
    fn fixer_reads_and_writes_go_results_with_an_unset_check() {
        let input = br#"[{"FixResultType":"skipped","InvariantName":"TimerInvalid","CheckResult":{"CheckResultType":"","InvariantName":"","Info":"","InfoDetails":""},"Info":"timer is not a TaskTypeUserTimer","InfoDetails":""}]"#;
        let decoded: Option<Vec<FixResult>> = converter::decode(input).unwrap();
        let fix = &decoded.as_ref().unwrap()[0];
        assert_eq!(fix.fix_result_type, FixResultType::Skipped);
        let output = converter::encode(&decoded).unwrap();
        assert_eq!(output.strip_suffix(b"\n"), Some(input.as_slice()));
    }

    #[test]
    fn workflow_batches_valid_signals_after_an_undecodable_signal() {
        let run = Execution {
            shard_id: 7,
            domain_id: "d".into(),
            workflow_id: "w".into(),
            run_id: "r".into(),
            state: 1,
        };
        let signal = |data| {
            Event::WorkflowExecutionSignaledEventAttributes(
                pb::WorkflowExecutionSignaledEventAttributes {
                    signal_name: SIGNAL_NAME.into(),
                    input: Some(pb::Payload { data }),
                    ..Default::default()
                },
            )
        };
        let valid = converter::encode(&run).unwrap();
        let events = [
            Event::WorkflowExecutionStartedEventAttributes(
                pb::WorkflowExecutionStartedEventAttributes {
                    task_list: Some(pb::TaskList {
                        name: TASK_LIST.into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ),
            signal(b"invalid".to_vec()),
            signal(valid.clone()),
            signal(valid),
            Event::DecisionTaskScheduledEventAttributes(Default::default()),
            Event::DecisionTaskStartedEventAttributes(Default::default()),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, attributes)| pb::HistoryEvent {
            event_id: (index + 1) as i64,
            attributes: Some(attributes),
            ..Default::default()
        })
        .collect();
        let mut registry = Registry::default();
        register_workflows(&mut registry);
        let output = process_decision_task(
            &registry,
            TaskInput {
                workflow_id: "fixer".into(),
                run_id: "run".into(),
                workflow_type: WORKFLOW_TYPE.into(),
                domain: "cadence-system".into(),
                events,
                queries: Vec::new(),
            },
        )
        .unwrap();
        let activity = output
            .decisions
            .iter()
            .find_map(|decision| match &decision.attributes {
                Some(Decision::ScheduleActivityTaskDecisionAttributes(activity)) => Some(activity),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            activity.activity_type.as_ref().unwrap().name,
            EXECUTION_FIXER_ACTIVITY
        );
        assert_eq!(
            activity.start_to_close_timeout.as_ref().unwrap().seconds,
            120
        );
        let batch: Vec<Execution> =
            converter::decode(&activity.input.as_ref().unwrap().data).unwrap();
        assert_eq!(batch, vec![run.clone(), run]);
    }
}
