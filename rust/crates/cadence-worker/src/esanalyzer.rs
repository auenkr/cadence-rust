//! ES analyzer system workflow names and query templates from Go `esanalyzer`.

pub mod queries;
pub mod workflow;

/// Go `taskListName`.
pub const TASK_LIST: &str = "cadence-sys-es-analyzer";
pub const WORKFLOW_TYPE: &str = "cadence-sys-es-analyzer-workflow";
pub const EMIT_WORKFLOW_VERSION_METRICS_ACTIVITY: &str =
    "cadence-sys-es-analyzer-emit-workflow-version-metrics";
pub const DOMAIN_WORKFLOW_TYPE_COUNT_WORKFLOW: &str =
    "cadence-sys-es-analyzer-domain-wf-type-count-workflow";
pub const EMIT_DOMAIN_WORKFLOW_TYPE_COUNT_METRICS_ACTIVITY: &str =
    "cadence-sys-es-analyzer-emit-domain-workflow-type-count-metrics";
