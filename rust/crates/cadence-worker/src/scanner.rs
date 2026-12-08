//! Scanner and fixer system workflow names from Go `scanner`.
pub mod daemon_workflows;
pub mod data_corruption;
pub mod executions;
pub mod history_scavenger;
pub mod pagination;
pub(crate) mod persistence_metrics;
pub mod shard_batches;
pub mod shards;
pub mod shardscanner;
pub mod tasklist;
pub mod tasklist_scavenger;

pub const TASK_LIST: &str = "cadence-sys-tl-scanner-tasklist-0";
pub const WORKFLOW_ID: &str = "cadence-sys-tl-scanner";
pub const SCAVENGER_ACTIVITY_TYPE: &str = "cadence-sys-tl-scanner-scvg-activity";
pub const HISTORY_TASK_LIST: &str = "cadence-sys-history-scanner-tasklist-0";
pub const HISTORY_WORKFLOW_ID: &str = "cadence-sys-history-scanner";
pub const HISTORY_SCAVENGER_ACTIVITY_TYPE: &str = "cadence-sys-history-scanner-scvg-activity";
pub const CONCRETE_EXECUTIONS_TASK_LIST: &str = "cadence-sys-executions-scanner-tasklist-0";
pub const CONCRETE_EXECUTIONS_WORKFLOW_ID: &str = "cadence-sys-executions-scanner";
pub const CONCRETE_EXECUTIONS_FIXER_TASK_LIST: &str = "cadence-sys-executions-fixer-tasklist-0";
pub const CONCRETE_EXECUTIONS_FIXER_WORKFLOW_ID: &str = "cadence-sys-executions-fixer";
pub const CURRENT_EXECUTIONS_TASK_LIST: &str = "cadence-sys-current-executions-scanner-tasklist-0";
pub const CURRENT_EXECUTIONS_WORKFLOW_ID: &str = "cadence-sys-current-executions-scanner";
pub const CURRENT_EXECUTIONS_FIXER_TASK_LIST: &str =
    "cadence-sys-current-executions-fixer-tasklist-0";
pub const CURRENT_EXECUTIONS_FIXER_WORKFLOW_ID: &str = "cadence-sys-current-executions-fixer";
pub const TIMERS_TASK_LIST: &str = "cadence-sys-timers-scanner-tasklist-0";
pub const TIMERS_WORKFLOW_ID: &str = "cadence-sys-timers-scanner";
pub const TIMERS_FIXER_TASK_LIST: &str = "cadence-sys-timers-fixer-tasklist-0";
pub const TIMERS_FIXER_WORKFLOW_ID: &str = "cadence-sys-timers-fixer";
pub const TASK_LIST_WORKFLOW_TYPE: &str = "cadence-sys-tl-scanner-workflow";
pub const HISTORY_WORKFLOW_TYPE: &str = "cadence-sys-history-scanner-workflow";
pub const CONCRETE_EXECUTIONS_WORKFLOW_TYPE: &str = "cadence-sys-executions-scanner-workflow";
pub const CONCRETE_EXECUTIONS_FIXER_WORKFLOW_TYPE: &str = "cadence-sys-executions-fixer-workflow";
pub const CURRENT_EXECUTIONS_WORKFLOW_TYPE: &str =
    "cadence-sys-current-executions-scanner-workflow";
pub const CURRENT_EXECUTIONS_FIXER_WORKFLOW_TYPE: &str =
    "cadence-sys-current-executions-fixer-workflow";
pub const TIMERS_WORKFLOW_TYPE: &str = "cadence-sys-timers-scanner-workflow";
pub const TIMERS_FIXER_WORKFLOW_TYPE: &str = "cadence-sys-timers-fixer-workflow";

/// Start policy used by the Go worker's periodic scanner workflows.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StartOptions {
    pub workflow_id: &'static str,
    pub task_list: &'static str,
    pub execution_timeout_seconds: u64,
    pub cron_schedule: &'static str,
    /// Cadence's WorkflowIDReusePolicyAllowDuplicate wire value.
    pub allow_duplicate: bool,
}

pub const TASK_LIST_START: StartOptions = StartOptions {
    workflow_id: WORKFLOW_ID,
    task_list: TASK_LIST,
    execution_timeout_seconds: 5 * 24 * 60 * 60,
    cron_schedule: "0 */12 * * *",
    allow_duplicate: true,
};
pub const HISTORY_START: StartOptions = StartOptions {
    workflow_id: HISTORY_WORKFLOW_ID,
    task_list: HISTORY_TASK_LIST,
    execution_timeout_seconds: 20 * 365 * 24 * 60 * 60,
    cron_schedule: "0 */12 * * *",
    allow_duplicate: true,
};
pub const EXECUTIONS_START_OPTIONS: [StartOptions; 6] = [
    StartOptions {
        workflow_id: CONCRETE_EXECUTIONS_WORKFLOW_ID,
        task_list: CONCRETE_EXECUTIONS_TASK_LIST,
        execution_timeout_seconds: 20 * 365 * 24 * 60 * 60,
        cron_schedule: "*/5 * * * *",
        allow_duplicate: true,
    },
    StartOptions {
        workflow_id: CONCRETE_EXECUTIONS_FIXER_WORKFLOW_ID,
        task_list: CONCRETE_EXECUTIONS_FIXER_TASK_LIST,
        execution_timeout_seconds: 20 * 365 * 24 * 60 * 60,
        cron_schedule: "*/5 * * * *",
        allow_duplicate: true,
    },
    StartOptions {
        workflow_id: CURRENT_EXECUTIONS_WORKFLOW_ID,
        task_list: CURRENT_EXECUTIONS_TASK_LIST,
        execution_timeout_seconds: 20 * 365 * 24 * 60 * 60,
        cron_schedule: "*/5 * * * *",
        allow_duplicate: true,
    },
    StartOptions {
        workflow_id: CURRENT_EXECUTIONS_FIXER_WORKFLOW_ID,
        task_list: CURRENT_EXECUTIONS_FIXER_TASK_LIST,
        execution_timeout_seconds: 20 * 365 * 24 * 60 * 60,
        cron_schedule: "*/5 * * * *",
        allow_duplicate: true,
    },
    StartOptions {
        workflow_id: TIMERS_WORKFLOW_ID,
        task_list: TIMERS_TASK_LIST,
        execution_timeout_seconds: 20 * 365 * 24 * 60 * 60,
        cron_schedule: "*/5 * * * *",
        allow_duplicate: true,
    },
    StartOptions {
        workflow_id: TIMERS_FIXER_WORKFLOW_ID,
        task_list: TIMERS_FIXER_TASK_LIST,
        execution_timeout_seconds: 20 * 365 * 24 * 60 * 60,
        cron_schedule: "*/5 * * * *",
        allow_duplicate: true,
    },
];

pub const EXECUTIONS_CRON_SCHEDULE: &str = "*/5 * * * *";
pub const ACTIVITY_SCHEDULE_TO_START_TIMEOUT_SECONDS: u64 = 5 * 60;
pub const ACTIVITY_START_TO_CLOSE_TIMEOUT_SECONDS: u64 = 20 * 365 * 24 * 60 * 60;
pub const ACTIVITY_HEARTBEAT_TIMEOUT_SECONDS: u64 = 5 * 60;
pub const ACTIVITY_RETRY_INITIAL_INTERVAL_SECONDS: u64 = 10;
pub const ACTIVITY_RETRY_BACKOFF_COEFFICIENT_MILLI: u64 = 1_700;
pub const ACTIVITY_RETRY_MAXIMUM_INTERVAL_SECONDS: u64 = 5 * 60;

// Registered shardscanner activities from Go's
// `scanner/shardscanner/activities.go`.
pub const SHARD_SCANNER_EMIT_METRICS_ACTIVITY: &str =
    "cadence-sys-shardscanner-emit-metrics-activity";
pub const SHARD_SCANNER_CONFIG_ACTIVITY: &str = "cadence-sys-shardscanner-config-activity";
pub const SHARD_FIXER_CONFIG_ACTIVITY: &str = "cadence-sys-shardscanner-fixer-config-activity";
pub const SHARD_SCAN_ACTIVITY: &str = "cadence-sys-shardscanner-scanshard-activity";
pub const SHARD_CORRUPTED_KEYS_ACTIVITY: &str = "cadence-sys-shardscanner-corruptedkeys-activity";
pub const SHARD_FIX_ACTIVITY: &str = "cadence-sys-shardscanner-fixshard-activity";

/// Workflow and activity registration descriptors used by the Go Worker
/// process. These names are part of persisted history and must stay exact.
pub fn registrations() -> Vec<crate::runtime::WorkflowRegistration> {
    use crate::runtime::WorkflowRegistration;

    vec![
        WorkflowRegistration {
            workflow_type: TASK_LIST_WORKFLOW_TYPE,
            task_list: TASK_LIST,
            activities: &[SCAVENGER_ACTIVITY_TYPE],
        },
        WorkflowRegistration {
            workflow_type: HISTORY_WORKFLOW_TYPE,
            task_list: HISTORY_TASK_LIST,
            activities: &[HISTORY_SCAVENGER_ACTIVITY_TYPE],
        },
        WorkflowRegistration {
            workflow_type: CONCRETE_EXECUTIONS_WORKFLOW_TYPE,
            task_list: CONCRETE_EXECUTIONS_TASK_LIST,
            activities: &[
                SHARD_SCANNER_EMIT_METRICS_ACTIVITY,
                SHARD_SCANNER_CONFIG_ACTIVITY,
                SHARD_SCAN_ACTIVITY,
            ],
        },
        WorkflowRegistration {
            workflow_type: CONCRETE_EXECUTIONS_FIXER_WORKFLOW_TYPE,
            task_list: CONCRETE_EXECUTIONS_FIXER_TASK_LIST,
            activities: &[
                SHARD_FIXER_CONFIG_ACTIVITY,
                SHARD_CORRUPTED_KEYS_ACTIVITY,
                SHARD_FIX_ACTIVITY,
            ],
        },
        WorkflowRegistration {
            workflow_type: CURRENT_EXECUTIONS_WORKFLOW_TYPE,
            task_list: CURRENT_EXECUTIONS_TASK_LIST,
            activities: &[
                SHARD_SCANNER_EMIT_METRICS_ACTIVITY,
                SHARD_SCANNER_CONFIG_ACTIVITY,
                SHARD_SCAN_ACTIVITY,
            ],
        },
        WorkflowRegistration {
            workflow_type: CURRENT_EXECUTIONS_FIXER_WORKFLOW_TYPE,
            task_list: CURRENT_EXECUTIONS_FIXER_TASK_LIST,
            activities: &[
                SHARD_FIXER_CONFIG_ACTIVITY,
                SHARD_CORRUPTED_KEYS_ACTIVITY,
                SHARD_FIX_ACTIVITY,
            ],
        },
        WorkflowRegistration {
            workflow_type: TIMERS_WORKFLOW_TYPE,
            task_list: TIMERS_TASK_LIST,
            activities: &[
                SHARD_SCANNER_EMIT_METRICS_ACTIVITY,
                SHARD_SCANNER_CONFIG_ACTIVITY,
                SHARD_SCAN_ACTIVITY,
            ],
        },
        WorkflowRegistration {
            workflow_type: TIMERS_FIXER_WORKFLOW_TYPE,
            task_list: TIMERS_FIXER_TASK_LIST,
            activities: &[
                SHARD_FIXER_CONFIG_ACTIVITY,
                SHARD_CORRUPTED_KEYS_ACTIVITY,
                SHARD_FIX_ACTIVITY,
            ],
        },
    ]
}

/// Go scanner `startWorkflow` request for `cclient.StartWorkflowOptions`
/// (SDK default 10s decision timeout).
pub fn start_request(
    opts: &StartOptions,
    workflow_type: &str,
    input: Option<Vec<u8>>,
) -> cadence_proto::api::StartWorkflowExecutionRequest {
    use cadence_proto::api::{
        Payload, StartWorkflowExecutionRequest, TaskList, TaskListKind, WorkflowType,
    };
    StartWorkflowExecutionRequest {
        domain: crate::workercommon::SYSTEM_DOMAIN.to_owned(),
        workflow_id: opts.workflow_id.to_owned(),
        workflow_type: Some(WorkflowType {
            name: workflow_type.to_owned(),
        }),
        task_list: Some(TaskList {
            name: opts.task_list.to_owned(),
            kind: TaskListKind::Normal as i32,
            base_name: String::new(),
        }),
        input: input.map(|data| Payload { data }),
        execution_start_to_close_timeout: Some(prost_types::Duration {
            seconds: opts.execution_timeout_seconds as i64,
            nanos: 0,
        }),
        task_start_to_close_timeout: Some(prost_types::Duration {
            seconds: 10,
            nanos: 0,
        }),
        identity: format!("{}@cadence-worker", std::process::id()),
        request_id: uuid::Uuid::new_v4().to_string(),
        // proto WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
        workflow_id_reuse_policy: if opts.allow_duplicate { 2 } else { 0 },
        cron_schedule: opts.cron_schedule.to_owned(),
        ..Default::default()
    }
}

/// Go `scannerStartUpDelay`.
pub const START_UP_DELAY: std::time::Duration = std::time::Duration::from_secs(4);

/// Go `startScanner`: start the cron workflow in the background, treating
/// WorkflowExecutionAlreadyStarted as success.
pub fn spawn_start(
    client: crate::client::CadenceClient,
    opts: StartOptions,
    workflow_type: &'static str,
) {
    spawn_start_with_input(client, opts, workflow_type, None);
}

/// Go `startWorkflow` with a workflow argument.
pub fn spawn_start_with_input(
    client: crate::client::CadenceClient,
    opts: StartOptions,
    workflow_type: &'static str,
    input: Option<Vec<u8>>,
) {
    tokio::spawn(async move {
        crate::workercommon::start_workflow_with_retry(START_UP_DELAY, || {
            let mut c = client.clone();
            let input = input.clone();
            async move {
                match c
                    .start_workflow(start_request(&opts, workflow_type, input))
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(s) if s.code() == tonic::Code::AlreadyExists => Ok(()),
                    Err(s) => {
                        eprintln!("failed to start {workflow_type}: {s}");
                        Err(s)
                    }
                }
            }
        })
        .await;
    });
}

#[cfg(test)]
mod tests {
    #[test]
    fn worker_registration_names_and_task_lists_match_go() {
        let registrations = super::registrations();
        assert_eq!(registrations.len(), 8);
        for (registration, (workflow_type, task_list)) in registrations.iter().zip([
            (super::TASK_LIST_WORKFLOW_TYPE, super::TASK_LIST),
            (super::HISTORY_WORKFLOW_TYPE, super::HISTORY_TASK_LIST),
            (
                super::CONCRETE_EXECUTIONS_WORKFLOW_TYPE,
                super::CONCRETE_EXECUTIONS_TASK_LIST,
            ),
            (
                super::CONCRETE_EXECUTIONS_FIXER_WORKFLOW_TYPE,
                super::CONCRETE_EXECUTIONS_FIXER_TASK_LIST,
            ),
            (
                super::CURRENT_EXECUTIONS_WORKFLOW_TYPE,
                super::CURRENT_EXECUTIONS_TASK_LIST,
            ),
            (
                super::CURRENT_EXECUTIONS_FIXER_WORKFLOW_TYPE,
                super::CURRENT_EXECUTIONS_FIXER_TASK_LIST,
            ),
            (super::TIMERS_WORKFLOW_TYPE, super::TIMERS_TASK_LIST),
            (
                super::TIMERS_FIXER_WORKFLOW_TYPE,
                super::TIMERS_FIXER_TASK_LIST,
            ),
        ]) {
            assert_eq!(registration.workflow_type, workflow_type);
            assert_eq!(registration.task_list, task_list);
        }
        assert_eq!(
            registrations[2].activities,
            &[
                super::SHARD_SCANNER_EMIT_METRICS_ACTIVITY,
                super::SHARD_SCANNER_CONFIG_ACTIVITY,
                super::SHARD_SCAN_ACTIVITY,
            ]
        );
        assert_eq!(
            registrations[3].activities,
            &[
                super::SHARD_FIXER_CONFIG_ACTIVITY,
                super::SHARD_CORRUPTED_KEYS_ACTIVITY,
                super::SHARD_FIX_ACTIVITY,
            ]
        );
    }

    #[test]
    fn scanner_workflow_types_match_go() {
        assert_eq!(super::TASK_LIST, "cadence-sys-tl-scanner-tasklist-0");
        assert_eq!(super::WORKFLOW_ID, "cadence-sys-tl-scanner");
        assert_eq!(
            super::SCAVENGER_ACTIVITY_TYPE,
            "cadence-sys-tl-scanner-scvg-activity"
        );
        assert_eq!(
            super::HISTORY_TASK_LIST,
            "cadence-sys-history-scanner-tasklist-0"
        );
        assert_eq!(super::HISTORY_WORKFLOW_ID, "cadence-sys-history-scanner");
        assert_eq!(
            super::HISTORY_SCAVENGER_ACTIVITY_TYPE,
            "cadence-sys-history-scanner-scvg-activity"
        );
        assert_eq!(
            super::TASK_LIST_WORKFLOW_TYPE,
            "cadence-sys-tl-scanner-workflow"
        );
        assert_eq!(
            super::HISTORY_WORKFLOW_TYPE,
            "cadence-sys-history-scanner-workflow"
        );
        assert_eq!(
            super::CONCRETE_EXECUTIONS_WORKFLOW_TYPE,
            "cadence-sys-executions-scanner-workflow"
        );
        assert_eq!(
            super::CURRENT_EXECUTIONS_WORKFLOW_TYPE,
            "cadence-sys-current-executions-scanner-workflow"
        );
        assert_eq!(
            super::TIMERS_WORKFLOW_TYPE,
            "cadence-sys-timers-scanner-workflow"
        );
        assert_eq!(super::EXECUTIONS_CRON_SCHEDULE, "*/5 * * * *");
        assert_eq!(
            super::CONCRETE_EXECUTIONS_WORKFLOW_ID,
            "cadence-sys-executions-scanner"
        );
        assert_eq!(
            super::CONCRETE_EXECUTIONS_FIXER_WORKFLOW_ID,
            "cadence-sys-executions-fixer"
        );
        assert_eq!(
            super::CURRENT_EXECUTIONS_WORKFLOW_ID,
            "cadence-sys-current-executions-scanner"
        );
        assert_eq!(
            super::CURRENT_EXECUTIONS_FIXER_WORKFLOW_ID,
            "cadence-sys-current-executions-fixer"
        );
        assert_eq!(super::TIMERS_WORKFLOW_ID, "cadence-sys-timers-scanner");
        assert_eq!(super::TIMERS_FIXER_WORKFLOW_ID, "cadence-sys-timers-fixer");
        assert_eq!(super::EXECUTIONS_START_OPTIONS.len(), 6);
        assert!(super::EXECUTIONS_START_OPTIONS.iter().all(|options| {
            options.execution_timeout_seconds == 630_720_000
                && options.cron_schedule == "*/5 * * * *"
                && options.allow_duplicate
        }));
        assert_eq!(super::TASK_LIST_START.execution_timeout_seconds, 432_000);
        assert_eq!(super::HISTORY_START.execution_timeout_seconds, 630_720_000);
        assert_eq!(super::TASK_LIST_START.cron_schedule, "0 */12 * * *");
        assert_eq!(super::ACTIVITY_RETRY_BACKOFF_COEFFICIENT_MILLI, 1_700);
    }
}
