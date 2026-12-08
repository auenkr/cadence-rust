//! Client-direction conversions (internal request -> proto request, proto
//! response -> internal response) for the remote Frontend gRPC client.
//!
//! Mirrors Go `common/types/mapper/proto` `From*Request` / `To*Response`.
//! Remote clusters speak Thrift-style unix nanoseconds, so timestamps in
//! responses are returned as nanoseconds (like the TChannel client).
use super::*;
use crate::api as p;
use cadence_api::{enums as e, service_types as st, tasks as tk, types as t};
use tonic::Status;

fn ns(v: i64) -> prost_types::Timestamp {
    timestamp_nanos(v)
}

fn wf_type(v: t::WorkflowType) -> p::WorkflowType {
    p::WorkflowType { name: v.name }
}

pub fn wf_type_in(v: p::WorkflowType) -> t::WorkflowType {
    t::WorkflowType { name: v.name }
}

fn secs(v: Option<i32>) -> Option<prost_types::Duration> {
    v.map(|s| duration(i64::from(s)))
}

/// Go `proto.FromStartWorkflowExecutionRequest`.
pub fn start_request_out(v: t::StartWorkflowExecutionRequest) -> p::StartWorkflowExecutionRequest {
    p::StartWorkflowExecutionRequest {
        domain: v.domain,
        workflow_id: v.workflow_id,
        workflow_type: v.workflow_type.map(wf_type),
        task_list: v.task_list.map(task_list_out),
        input: payload(v.input),
        execution_start_to_close_timeout: secs(v.execution_start_to_close_timeout_seconds),
        task_start_to_close_timeout: secs(v.task_start_to_close_timeout_seconds),
        identity: v.identity,
        request_id: v.request_id,
        workflow_id_reuse_policy: v.workflow_id_reuse_policy.map_or(0, |x| x as i32 + 1),
        retry_policy: v.retry_policy.map(retry_out),
        cron_schedule: v.cron_schedule,
        memo: v.memo.map(memo),
        search_attributes: v.search_attributes.map(search_attributes),
        header: v.header.map(header),
        delay_start: secs(v.delay_start_seconds),
        jitter_start: secs(v.jitter_start_seconds),
        first_run_at: v.first_run_at_timestamp.map(ns),
        cron_overlap_policy: v.cron_overlap_policy.map_or(0, |x| x as i32 + 1),
        active_cluster_selection_policy: v
            .active_cluster_selection_policy
            .map(selection_policy_out),
    }
}

pub fn signal_request_out(
    v: t::SignalWorkflowExecutionRequest,
) -> p::SignalWorkflowExecutionRequest {
    p::SignalWorkflowExecutionRequest {
        domain: v.domain,
        workflow_execution: v.workflow_execution.map(execution_out),
        identity: v.identity,
        request_id: v.request_id,
        signal_name: v.signal_name,
        signal_input: payload(v.input),
        control: v.control,
    }
}

pub fn terminate_request_out(
    v: t::TerminateWorkflowExecutionRequest,
) -> p::TerminateWorkflowExecutionRequest {
    p::TerminateWorkflowExecutionRequest {
        domain: v.domain,
        workflow_execution: v.workflow_execution.map(execution_out),
        reason: v.reason,
        details: payload(v.details),
        identity: v.identity,
        first_execution_run_id: v.first_execution_run_id,
    }
}

pub fn cancel_request_out(
    v: st::RequestCancelWorkflowExecutionRequest,
) -> p::RequestCancelWorkflowExecutionRequest {
    p::RequestCancelWorkflowExecutionRequest {
        domain: v.domain,
        workflow_execution: v.workflow_execution.map(execution_out),
        identity: v.identity,
        request_id: v.request_id,
        cause: v.cause,
        first_execution_run_id: v.first_execution_run_id,
    }
}

pub fn start_async_request_out(
    v: t::StartWorkflowExecutionAsyncRequest,
) -> p::StartWorkflowExecutionAsyncRequest {
    p::StartWorkflowExecutionAsyncRequest {
        request: v.request.map(start_request_out),
    }
}

pub fn signal_with_start_request_out(
    v: st::SignalWithStartWorkflowExecutionRequest,
) -> p::SignalWithStartWorkflowExecutionRequest {
    p::SignalWithStartWorkflowExecutionRequest {
        start_request: Some(p::StartWorkflowExecutionRequest {
            domain: v.domain,
            workflow_id: v.workflow_id,
            workflow_type: v.workflow_type.map(wf_type),
            task_list: v.task_list.map(task_list_out),
            input: payload(v.input),
            execution_start_to_close_timeout: secs(v.execution_start_to_close_timeout_seconds),
            task_start_to_close_timeout: secs(v.task_start_to_close_timeout_seconds),
            identity: v.identity,
            request_id: v.request_id,
            workflow_id_reuse_policy: v.workflow_id_reuse_policy.map_or(0, |x| x as i32 + 1),
            retry_policy: v.retry_policy.map(retry_out),
            cron_schedule: v.cron_schedule,
            memo: v.memo.map(memo),
            search_attributes: v.search_attributes.map(search_attributes),
            header: v.header.map(header),
            delay_start: secs(v.delay_start_seconds),
            jitter_start: secs(v.jitter_start_seconds),
            first_run_at: v.first_run_at_timestamp.map(ns),
            cron_overlap_policy: v.cron_overlap_policy.map_or(0, |x| x as i32 + 1),
            active_cluster_selection_policy: v
                .active_cluster_selection_policy
                .map(selection_policy_out),
        }),
        signal_name: v.signal_name,
        signal_input: payload(v.signal_input),
        control: v.control,
    }
}

pub fn signal_with_start_async_request_out(
    v: st::SignalWithStartWorkflowExecutionAsyncRequest,
) -> p::SignalWithStartWorkflowExecutionAsyncRequest {
    p::SignalWithStartWorkflowExecutionAsyncRequest {
        request: v.request.map(signal_with_start_request_out),
    }
}

pub fn reset_request_out(v: t::ResetWorkflowExecutionRequest) -> p::ResetWorkflowExecutionRequest {
    p::ResetWorkflowExecutionRequest {
        domain: v.domain,
        workflow_execution: v.workflow_execution.map(execution_out),
        reason: v.reason,
        decision_finish_event_id: v.decision_finish_event_id,
        request_id: v.request_id,
        skip_signal_reapply: v.skip_signal_reapply,
    }
}

pub fn restart_request_out(
    v: t::RestartWorkflowExecutionRequest,
) -> p::RestartWorkflowExecutionRequest {
    p::RestartWorkflowExecutionRequest {
        domain: v.domain,
        workflow_execution: v.workflow_execution.map(execution_out),
        identity: v.identity,
        reason: v.reason,
    }
}

pub fn diagnose_request_out(
    v: t::DiagnoseWorkflowExecutionRequest,
) -> p::DiagnoseWorkflowExecutionRequest {
    p::DiagnoseWorkflowExecutionRequest {
        domain: v.domain,
        workflow_execution: v.workflow_execution.map(execution_out),
        identity: v.identity,
    }
}

pub fn diagnose_response_in(
    v: p::DiagnoseWorkflowExecutionResponse,
) -> t::DiagnoseWorkflowExecutionResponse {
    t::DiagnoseWorkflowExecutionResponse {
        domain: v.domain,
        diagnostic_workflow_execution: v.diagnostic_workflow_execution.map(execution),
    }
}

pub fn refresh_request_out(v: t::RefreshWorkflowTasksRequest) -> p::RefreshWorkflowTasksRequest {
    p::RefreshWorkflowTasksRequest {
        domain: v.domain,
        workflow_execution: v.execution.map(execution_out),
    }
}

pub fn reset_sticky_request_out(
    v: st::ResetStickyTaskListRequest,
) -> p::ResetStickyTaskListRequest {
    p::ResetStickyTaskListRequest {
        domain: v.domain,
        workflow_execution: v.execution.map(execution_out),
    }
}

fn consistency_out(v: Option<e::QueryConsistencyLevel>) -> i32 {
    v.map_or(0, |x| x as i32 + 1)
}

pub fn describe_request_out(
    v: st::DescribeWorkflowExecutionRequest,
) -> p::DescribeWorkflowExecutionRequest {
    p::DescribeWorkflowExecutionRequest {
        domain: v.domain,
        workflow_execution: v.execution.map(execution_out),
        query_consistency_level: consistency_out(v.query_consistency_level),
    }
}

pub fn query_request_out(v: tk::QueryWorkflowRequest) -> p::QueryWorkflowRequest {
    p::QueryWorkflowRequest {
        domain: v.domain,
        workflow_execution: v.execution.map(execution_out),
        query: v.query.map(|q| p::WorkflowQuery {
            query_type: q.query_type,
            query_args: payload(q.query_args),
        }),
        query_reject_condition: v.query_reject_condition.map_or(0, |x| x as i32 + 1),
        query_consistency_level: consistency_out(v.query_consistency_level),
    }
}

pub fn query_response_in(v: p::QueryWorkflowResponse) -> Result<tk::QueryWorkflowResponse, Status> {
    Ok(tk::QueryWorkflowResponse {
        query_result: data(v.query_result),
        query_rejected: v
            .query_rejected
            .map(|q| {
                Ok::<_, Status>(cadence_api::errors::QueryRejected {
                    close_status: enum_in(
                        q.close_status,
                        e::WorkflowExecutionCloseStatus::from_i32,
                    )?,
                })
            })
            .transpose()?,
    })
}

pub fn history_request_out(
    v: st::GetWorkflowExecutionHistoryRequest,
) -> p::GetWorkflowExecutionHistoryRequest {
    p::GetWorkflowExecutionHistoryRequest {
        domain: v.domain,
        workflow_execution: v.execution.map(execution_out),
        page_size: v.maximum_page_size,
        next_page_token: v.next_page_token,
        wait_for_new_event: v.wait_for_new_event,
        history_event_filter_type: v.history_event_filter_type.map_or(0, |x| x as i32 + 1),
        skip_archival: v.skip_archival,
        query_consistency_level: consistency_out(v.query_consistency_level),
    }
}

/// Go `proto.FromExportWorkflowExecutionRequest`.
pub fn export_request_out(
    v: t::ExportWorkflowExecutionRequest,
) -> p::ExportWorkflowExecutionRequest {
    p::ExportWorkflowExecutionRequest {
        domain: v.domain,
        workflow_execution: v.execution.map(execution_out),
        page_size: v.page_size,
        next_page_token: v.next_page_token,
        last_event_id: v.last_event_id,
    }
}

/// Go `proto.ToExportWorkflowExecutionResponse`; raw batches stay byte-exact.
pub fn export_response_in(
    v: p::ExportWorkflowExecutionResponse,
) -> Result<t::ExportWorkflowExecutionResponse, Status> {
    Ok(t::ExportWorkflowExecutionResponse {
        execution: v.execution.map(execution),
        history_batches: v
            .history_batches
            .into_iter()
            .map(|b| {
                Ok::<_, Status>(t::DataBlob {
                    checksum: b.checksum,
                    encoding_type: enum_in(b.encoding_type, e::EncodingType::from_i32)?,
                    data: b.data,
                })
            })
            .collect::<Result<_, _>>()?,
        next_page_token: v.next_page_token,
        version: v.version,
    })
}

pub fn history_in(v: p::History) -> Result<st::History, Status> {
    Ok(st::History {
        events: v
            .events
            .into_iter()
            .map(history_in::event)
            .collect::<Result<_, _>>()?,
    })
}

pub fn history_response_in(
    v: p::GetWorkflowExecutionHistoryResponse,
) -> Result<st::GetWorkflowExecutionHistoryResponse, Status> {
    Ok(st::GetWorkflowExecutionHistoryResponse {
        history: v.history.map(history_in).transpose()?,
        raw_history: v
            .raw_history
            .into_iter()
            .map(|b| {
                Ok::<_, Status>(t::DataBlob {
                    checksum: b.checksum,
                    encoding_type: enum_in(b.encoding_type, e::EncodingType::from_i32)?,
                    data: b.data,
                })
            })
            .collect::<Result<_, _>>()?,
        next_page_token: v.next_page_token,
        archived: v.archived,
    })
}

fn time_filter_out(v: st::StartTimeFilter) -> p::StartTimeFilter {
    p::StartTimeFilter {
        earliest_time: v.earliest_time.map(ns),
        latest_time: v.latest_time.map(ns),
    }
}

pub fn list_open_request_out(
    v: st::ListOpenWorkflowExecutionsRequest,
) -> p::ListOpenWorkflowExecutionsRequest {
    use p::list_open_workflow_executions_request::Filters;
    let filters = if let Some(f) = v.execution_filter {
        Some(Filters::ExecutionFilter(p::WorkflowExecutionFilter {
            workflow_id: f.workflow_id,
            run_id: f.run_id,
        }))
    } else {
        v.type_filter
            .map(|f| Filters::TypeFilter(p::WorkflowTypeFilter { name: f.name }))
    };
    p::ListOpenWorkflowExecutionsRequest {
        domain: v.domain,
        page_size: v.maximum_page_size,
        next_page_token: v.next_page_token,
        start_time_filter: v.start_time_filter.map(time_filter_out),
        filters,
    }
}

pub fn list_closed_request_out(
    v: st::ListClosedWorkflowExecutionsRequest,
) -> p::ListClosedWorkflowExecutionsRequest {
    use p::list_closed_workflow_executions_request::Filters;
    let filters = if let Some(f) = v.execution_filter {
        Some(Filters::ExecutionFilter(p::WorkflowExecutionFilter {
            workflow_id: f.workflow_id,
            run_id: f.run_id,
        }))
    } else if let Some(f) = v.type_filter {
        Some(Filters::TypeFilter(p::WorkflowTypeFilter { name: f.name }))
    } else {
        v.status_filter.map(|s| {
            Filters::StatusFilter(p::StatusFilter {
                status: s as i32 + 1,
            })
        })
    };
    p::ListClosedWorkflowExecutionsRequest {
        domain: v.domain,
        page_size: v.maximum_page_size,
        next_page_token: v.next_page_token,
        start_time_filter: v.start_time_filter.map(time_filter_out),
        filters,
    }
}

pub fn list_request_out(v: st::ListWorkflowExecutionsRequest) -> p::ListWorkflowExecutionsRequest {
    p::ListWorkflowExecutionsRequest {
        domain: v.domain,
        page_size: v.page_size,
        next_page_token: v.next_page_token,
        query: v.query,
    }
}

pub fn scan_request_out(v: st::ListWorkflowExecutionsRequest) -> p::ScanWorkflowExecutionsRequest {
    p::ScanWorkflowExecutionsRequest {
        domain: v.domain,
        page_size: v.page_size,
        next_page_token: v.next_page_token,
        query: v.query,
    }
}

pub fn list_archived_request_out(
    v: st::ListArchivedWorkflowExecutionsRequest,
) -> p::ListArchivedWorkflowExecutionsRequest {
    p::ListArchivedWorkflowExecutionsRequest {
        domain: v.domain,
        page_size: v.page_size,
        next_page_token: v.next_page_token,
        query: v.query,
    }
}

pub fn count_request_out(
    v: st::CountWorkflowExecutionsRequest,
) -> p::CountWorkflowExecutionsRequest {
    p::CountWorkflowExecutionsRequest {
        domain: v.domain,
        query: v.query,
    }
}

/// Go `proto.ToWorkflowExecutionInfo` (timestamps as unix nanoseconds).
pub fn info_in(v: p::WorkflowExecutionInfo) -> Result<st::WorkflowExecutionInfo, Status> {
    let parent = v.parent_execution_info;
    Ok(st::WorkflowExecutionInfo {
        execution: v.workflow_execution.map(execution),
        workflow_type: v.r#type.map(wf_type_in),
        start_time: nanos(v.start_time),
        close_time: nanos(v.close_time),
        close_status: enum_in(v.close_status, e::WorkflowExecutionCloseStatus::from_i32)?,
        history_length: v.history_length,
        memo: v.memo.map(memo_in),
        parent_domain_id: parent.as_ref().map(|x| x.domain_id.clone()),
        parent_domain: parent.as_ref().map(|x| x.domain_name.clone()),
        auto_reset_points: v.auto_reset_points.map(reset_points_in),
        active_cluster_selection_policy: v.active_cluster_selection_policy.map(selection_policy_in),
        parent_execution: parent
            .as_ref()
            .and_then(|x| x.workflow_execution.clone())
            .map(execution),
        parent_initiated_id: parent.as_ref().map(|x| x.initiated_id),
        execution_time: nanos(v.execution_time),
        search_attributes: v.search_attributes.map(search_attributes_in),
        task_list: v.task_list_info.map(task_list).transpose()?,
        is_cron: v.is_cron,
        cron_schedule: if v.cron_schedule.is_empty() {
            None
        } else {
            Some(v.cron_schedule)
        },
        cron_overlap_policy: enum_in(v.cron_overlap_policy, e::CronOverlapPolicy::from_i32)?,
        update_time: nanos(v.update_time),
        partition_config: if v.partition_config.is_empty() {
            None
        } else {
            Some(v.partition_config)
        },
        execution_status: enum_in(v.execution_status, e::WorkflowExecutionStatus::from_i32)?,
        scheduled_execution_time: nanos(v.scheduled_execution_time),
    })
}

fn infos_in(v: Vec<p::WorkflowExecutionInfo>) -> Result<Vec<st::WorkflowExecutionInfo>, Status> {
    v.into_iter().map(info_in).collect()
}

pub fn list_open_response_in(
    v: p::ListOpenWorkflowExecutionsResponse,
) -> Result<st::ListOpenWorkflowExecutionsResponse, Status> {
    Ok(st::ListOpenWorkflowExecutionsResponse {
        executions: infos_in(v.executions)?,
        next_page_token: v.next_page_token,
    })
}

pub fn list_closed_response_in(
    v: p::ListClosedWorkflowExecutionsResponse,
) -> Result<st::ListClosedWorkflowExecutionsResponse, Status> {
    Ok(st::ListClosedWorkflowExecutionsResponse {
        executions: infos_in(v.executions)?,
        next_page_token: v.next_page_token,
    })
}

pub fn list_response_in(
    v: p::ListWorkflowExecutionsResponse,
) -> Result<st::ListWorkflowExecutionsResponse, Status> {
    Ok(st::ListWorkflowExecutionsResponse {
        executions: infos_in(v.executions)?,
        next_page_token: v.next_page_token,
    })
}

pub fn scan_response_in(
    v: p::ScanWorkflowExecutionsResponse,
) -> Result<st::ListWorkflowExecutionsResponse, Status> {
    Ok(st::ListWorkflowExecutionsResponse {
        executions: infos_in(v.executions)?,
        next_page_token: v.next_page_token,
    })
}

pub fn list_archived_response_in(
    v: p::ListArchivedWorkflowExecutionsResponse,
) -> Result<st::ListArchivedWorkflowExecutionsResponse, Status> {
    Ok(st::ListArchivedWorkflowExecutionsResponse {
        executions: infos_in(v.executions)?,
        next_page_token: v.next_page_token,
    })
}

pub fn describe_response_in(
    v: p::DescribeWorkflowExecutionResponse,
) -> Result<st::DescribeWorkflowExecutionResponse, Status> {
    Ok(st::DescribeWorkflowExecutionResponse {
        execution_configuration: v
            .execution_configuration
            .map(|c| {
                Ok::<_, Status>(st::WorkflowExecutionConfiguration {
                    task_list: c.task_list.map(task_list).transpose()?,
                    execution_start_to_close_timeout_seconds: seconds(
                        c.execution_start_to_close_timeout,
                    )?,
                    task_start_to_close_timeout_seconds: seconds(c.task_start_to_close_timeout)?,
                })
            })
            .transpose()?,
        workflow_execution_info: v.workflow_execution_info.map(info_in).transpose()?,
        pending_activities: v
            .pending_activities
            .into_iter()
            .map(|a| {
                let last_failure = failure_in(a.last_failure)?;
                Ok::<_, Status>(tk::PendingActivityInfo {
                    activity_id: a.activity_id,
                    activity_type: a.activity_type.map(|t| t::ActivityType { name: t.name }),
                    state: enum_in(a.state, e::PendingActivityState::from_i32)?,
                    attempt: a.attempt,
                    scheduled_timestamp: nanos(a.scheduled_time),
                    last_started_timestamp: nanos(a.last_started_time),
                    heartbeat_details: data(a.heartbeat_details),
                    maximum_attempts: a.maximum_attempts,
                    schedule_id: a.schedule_id,
                    last_heartbeat_timestamp: nanos(a.last_heartbeat_time),
                    expiration_timestamp: nanos(a.expiration_time),
                    last_worker_identity: a.last_worker_identity,
                    started_worker_identity: a.started_worker_identity,
                    last_failure_reason: last_failure.0,
                    last_failure_details: last_failure.1,
                    last_failure_options: last_failure.2,
                })
            })
            .collect::<Result<_, _>>()?,
        pending_children: v
            .pending_children
            .into_iter()
            .map(|c| {
                let execution = c.workflow_execution.unwrap_or_default();
                Ok::<_, Status>(tk::PendingChildExecutionInfo {
                    domain: c.domain,
                    workflow_id: execution.workflow_id,
                    run_id: execution.run_id,
                    workflow_type_name: c.workflow_type_name,
                    initiated_id: c.initiated_id,
                    parent_close_policy: enum_in(
                        c.parent_close_policy,
                        e::ParentClosePolicy::from_i32,
                    )?,
                })
            })
            .collect::<Result<_, _>>()?,
        pending_decision: v
            .pending_decision
            .map(|d| {
                Ok::<_, Status>(tk::PendingDecisionInfo {
                    state: enum_in(d.state, e::PendingDecisionState::from_i32)?,
                    scheduled_timestamp: nanos(d.scheduled_time),
                    started_timestamp: nanos(d.started_time),
                    attempt: i64::from(d.attempt),
                    schedule_id: d.schedule_id,
                    original_scheduled_timestamp: nanos(d.original_scheduled_time),
                })
            })
            .transpose()?,
    })
}

pub fn partitions_request_out(
    v: tk::ListTaskListPartitionsRequest,
) -> p::ListTaskListPartitionsRequest {
    p::ListTaskListPartitionsRequest {
        domain: v.domain,
        task_list: v.task_list.map(task_list_out),
    }
}

pub fn partitions_response_in(
    v: p::ListTaskListPartitionsResponse,
) -> Result<tk::ListTaskListPartitionsResponse, Status> {
    let meta = |m: p::TaskListPartitionMetadata| tk::TaskListPartitionMetadata {
        key: m.key,
        owner_host_name: m.owner_host_name,
    };
    Ok(tk::ListTaskListPartitionsResponse {
        activity_task_list_partitions: v
            .activity_task_list_partitions
            .into_iter()
            .map(meta)
            .collect(),
        decision_task_list_partitions: v
            .decision_task_list_partitions
            .into_iter()
            .map(meta)
            .collect(),
    })
}

// ---- Worker API (client direction) ----

pub fn query_in(v: p::WorkflowQuery) -> tk::WorkflowQuery {
    tk::WorkflowQuery {
        query_type: v.query_type,
        query_args: data(v.query_args),
    }
}

fn query_out(v: tk::WorkflowQuery) -> p::WorkflowQuery {
    p::WorkflowQuery {
        query_type: v.query_type,
        query_args: payload(v.query_args),
    }
}

pub fn poll_decision_response_in(
    v: p::PollForDecisionTaskResponse,
) -> Result<tk::PollForDecisionTaskResponse, Status> {
    let queries: std::collections::HashMap<String, tk::WorkflowQuery> = v
        .queries
        .into_iter()
        .map(|(k, q)| (k, query_in(q)))
        .collect();
    Ok(tk::PollForDecisionTaskResponse {
        task_token: v.task_token,
        workflow_execution: v.workflow_execution.map(execution),
        workflow_type: v.workflow_type.map(|x| t::WorkflowType { name: x.name }),
        previous_started_event_id: v.previous_started_event_id,
        started_event_id: v.started_event_id,
        attempt: v.attempt,
        backlog_count_hint: v.backlog_count_hint,
        next_event_id: v.next_event_id,
        scheduled_timestamp: nanos(v.scheduled_time),
        started_timestamp: nanos(v.started_time),
        history: v.history.map(history_in).transpose()?,
        next_page_token: v.next_page_token,
        workflow_execution_task_list: v.workflow_execution_task_list.map(task_list).transpose()?,
        query: v.query.map(query_in),
        query_id: None,
        queries: if queries.is_empty() {
            None
        } else {
            Some(queries)
        },
        total_history_bytes: v.total_history_bytes,
        auto_config_hint: v.auto_config_hint.map(auto_config_hint_in),
    })
}

pub fn poll_decision_response_out(
    v: tk::PollForDecisionTaskResponse,
) -> Result<p::PollForDecisionTaskResponse, Status> {
    Ok(p::PollForDecisionTaskResponse {
        task_token: v.task_token,
        workflow_execution: v.workflow_execution.map(execution_out),
        workflow_type: v.workflow_type.map(|x| p::WorkflowType { name: x.name }),
        previous_started_event_id: v.previous_started_event_id,
        started_event_id: v.started_event_id,
        attempt: v.attempt,
        backlog_count_hint: v.backlog_count_hint,
        next_event_id: v.next_event_id,
        scheduled_time: v.scheduled_timestamp.map(timestamp_nanos),
        started_time: v.started_timestamp.map(timestamp_nanos),
        history: v.history.map(history).transpose()?,
        next_page_token: v.next_page_token,
        workflow_execution_task_list: v.workflow_execution_task_list.map(task_list_out),
        query: v.query.map(query_out),
        queries: v
            .queries
            .unwrap_or_default()
            .into_iter()
            .map(|(k, q)| (k, query_out(q)))
            .collect(),
        total_history_bytes: v.total_history_bytes,
        auto_config_hint: v.auto_config_hint.map(auto_config_hint_out),
    })
}

pub fn respond_decision_completed_request_out(
    v: tk::RespondDecisionTaskCompletedRequest,
) -> Result<p::RespondDecisionTaskCompletedRequest, Status> {
    Ok(p::RespondDecisionTaskCompletedRequest {
        task_token: v.task_token,
        decisions: v
            .decisions
            .into_iter()
            .map(decisions_out::decision_out)
            .collect::<Result<_, _>>()?,
        execution_context: v.execution_context,
        identity: v.identity,
        sticky_attributes: v.sticky_attributes.map(|s| p::StickyExecutionAttributes {
            worker_task_list: s.worker_task_list.map(task_list_out),
            schedule_to_start_timeout: s
                .schedule_to_start_timeout_seconds
                .map(|x| duration(x.into())),
        }),
        return_new_decision_task: v.return_new_decision_task,
        force_create_new_decision_task: v.force_create_new_decision_task,
        binary_checksum: v.binary_checksum,
        query_results: v
            .query_results
            .unwrap_or_default()
            .into_iter()
            .map(|(k, r)| {
                (
                    k,
                    p::WorkflowQueryResult {
                        result_type: r.result_type.map_or(0, |x| x as i32 + 1),
                        answer: payload(r.answer),
                        error_message: r.error_message,
                    },
                )
            })
            .collect(),
    })
}

pub fn respond_decision_completed_response_in(
    v: p::RespondDecisionTaskCompletedResponse,
) -> Result<tk::RespondDecisionTaskCompletedResponse, Status> {
    Ok(tk::RespondDecisionTaskCompletedResponse {
        decision_task: v.decision_task.map(poll_decision_response_in).transpose()?,
        activities_to_dispatch_locally: v
            .activities_to_dispatch_locally
            .into_iter()
            .map(|(id, activity)| (id, activity_local_dispatch_in(activity)))
            .collect(),
    })
}

pub fn activity_local_dispatch_in(
    a: p::ActivityLocalDispatchInfo,
) -> tk::ActivityLocalDispatchInfo {
    tk::ActivityLocalDispatchInfo {
        activity_id: a.activity_id,
        scheduled_timestamp: nanos(a.scheduled_time),
        started_timestamp: nanos(a.started_time),
        scheduled_timestamp_of_this_attempt: nanos(a.scheduled_time_of_this_attempt),
        task_token: a.task_token,
    }
}

pub fn respond_decision_failed_request_out(
    v: tk::RespondDecisionTaskFailedRequest,
) -> p::RespondDecisionTaskFailedRequest {
    p::RespondDecisionTaskFailedRequest {
        task_token: v.task_token,
        cause: v.cause.map_or(0, |x| x as i32 + 1),
        details: payload(v.details),
        identity: v.identity,
        binary_checksum: v.binary_checksum,
    }
}

pub fn poll_activity_response_in(
    v: p::PollForActivityTaskResponse,
) -> Result<tk::PollForActivityTaskResponse, Status> {
    Ok(tk::PollForActivityTaskResponse {
        task_token: v.task_token,
        workflow_execution: v.workflow_execution.map(execution),
        activity_id: v.activity_id,
        activity_type: v.activity_type.map(|x| t::ActivityType { name: x.name }),
        input: data(v.input),
        scheduled_timestamp: nanos(v.scheduled_time),
        schedule_to_close_timeout_seconds: seconds(v.schedule_to_close_timeout)?,
        started_timestamp: nanos(v.started_time),
        start_to_close_timeout_seconds: seconds(v.start_to_close_timeout)?,
        heartbeat_timeout_seconds: seconds(v.heartbeat_timeout)?,
        attempt: v.attempt,
        scheduled_timestamp_of_this_attempt: nanos(v.scheduled_time_of_this_attempt),
        heartbeat_details: data(v.heartbeat_details),
        workflow_type: v.workflow_type.map(|x| t::WorkflowType { name: x.name }),
        workflow_domain: v.workflow_domain,
        header: v.header.map(header_in),
        auto_config_hint: v.auto_config_hint.map(auto_config_hint_in),
    })
}

pub fn respond_activity_completed_request_out(
    v: tk::RespondActivityTaskCompletedRequest,
) -> p::RespondActivityTaskCompletedRequest {
    p::RespondActivityTaskCompletedRequest {
        task_token: v.task_token,
        result: payload(v.result),
        identity: v.identity,
    }
}

fn by_id(workflow_id: String, run_id: String) -> Option<p::WorkflowExecution> {
    Some(p::WorkflowExecution {
        workflow_id,
        run_id,
    })
}

pub fn respond_activity_completed_by_id_request_out(
    v: tk::RespondActivityTaskCompletedByIDRequest,
) -> p::RespondActivityTaskCompletedByIdRequest {
    p::RespondActivityTaskCompletedByIdRequest {
        domain: v.domain,
        workflow_execution: by_id(v.workflow_id, v.run_id),
        activity_id: v.activity_id,
        result: payload(v.result),
        identity: v.identity,
    }
}

pub fn respond_activity_failed_request_out(
    v: tk::RespondActivityTaskFailedRequest,
) -> p::RespondActivityTaskFailedRequest {
    p::RespondActivityTaskFailedRequest {
        task_token: v.task_token,
        failure: failure(v.reason, v.details, v.failure_options),
        identity: v.identity,
        heartbeat_details: payload(v.heartbeat_details),
    }
}

pub fn respond_activity_failed_by_id_request_out(
    v: tk::RespondActivityTaskFailedByIDRequest,
) -> p::RespondActivityTaskFailedByIdRequest {
    p::RespondActivityTaskFailedByIdRequest {
        domain: v.domain,
        workflow_execution: by_id(v.workflow_id, v.run_id),
        activity_id: v.activity_id,
        failure: failure(v.reason, v.details, v.failure_options),
        identity: v.identity,
        heartbeat_details: payload(v.heartbeat_details),
    }
}

pub fn respond_activity_canceled_request_out(
    v: tk::RespondActivityTaskCanceledRequest,
) -> p::RespondActivityTaskCanceledRequest {
    p::RespondActivityTaskCanceledRequest {
        task_token: v.task_token,
        details: payload(v.details),
        identity: v.identity,
    }
}

pub fn respond_activity_canceled_by_id_request_out(
    v: tk::RespondActivityTaskCanceledByIDRequest,
) -> p::RespondActivityTaskCanceledByIdRequest {
    p::RespondActivityTaskCanceledByIdRequest {
        domain: v.domain,
        workflow_execution: by_id(v.workflow_id, v.run_id),
        activity_id: v.activity_id,
        details: payload(v.details),
        identity: v.identity,
    }
}

pub fn heartbeat_request_out(
    v: tk::RecordActivityTaskHeartbeatRequest,
) -> p::RecordActivityTaskHeartbeatRequest {
    p::RecordActivityTaskHeartbeatRequest {
        task_token: v.task_token,
        details: payload(v.details),
        identity: v.identity,
    }
}

pub fn heartbeat_by_id_request_out(
    v: tk::RecordActivityTaskHeartbeatByIDRequest,
) -> p::RecordActivityTaskHeartbeatByIdRequest {
    p::RecordActivityTaskHeartbeatByIdRequest {
        domain: v.domain,
        workflow_execution: by_id(v.workflow_id, v.run_id),
        activity_id: v.activity_id,
        details: payload(v.details),
        identity: v.identity,
    }
}

// ---- Schedule API (client direction) ----

use cadence_api::schedule as sc;

fn schedule_state_in(v: p::ScheduleState) -> sc::ScheduleState {
    sc::ScheduleState {
        paused: v.paused,
        pause_info: v.pause_info.map(|i| sc::SchedulePauseInfo {
            reason: i.reason,
            paused_time_nano: nanos(i.paused_at),
            paused_by: i.paused_by,
        }),
    }
}

fn schedule_info_in(v: p::ScheduleInfo) -> sc::ScheduleInfo {
    sc::ScheduleInfo {
        last_run_time_nano: nanos(v.last_run_time),
        next_run_time_nano: nanos(v.next_run_time),
        total_runs: v.total_runs,
        create_time_nano: nanos(v.create_time),
        last_update_time_nano: nanos(v.last_update_time),
        ongoing_backfills: v
            .ongoing_backfills
            .into_iter()
            .map(|b| sc::BackfillInfo {
                backfill_id: b.backfill_id,
                start_time_nano: nanos(b.start_time),
                end_time_nano: nanos(b.end_time),
                runs_completed: b.runs_completed,
                runs_total: b.runs_total,
            })
            .collect(),
        missed_runs: v.missed_runs,
        skipped_runs: v.skipped_runs,
        buffered_fire_count: v.buffered_fire_count,
        running_workflow_count: v.running_workflow_count,
    }
}

pub fn create_schedule_request_out(v: sc::CreateScheduleRequest) -> p::CreateScheduleRequest {
    p::CreateScheduleRequest {
        domain: v.domain,
        schedule_id: v.schedule_id,
        spec: v.spec.map(schedule_spec_out),
        action: v.action.map(schedule_action_out),
        policies: v.policies.map(schedule_policies_out),
        memo: v.memo.map(memo),
        search_attributes: v.search_attributes.map(search_attributes),
        state: v.state.map(schedule_state_out),
    }
}

pub fn create_schedule_response_in(
    v: p::CreateScheduleResponse,
) -> Result<sc::CreateScheduleResponse, Status> {
    Ok(sc::CreateScheduleResponse {
        schedule_id: v.schedule_id,
    })
}

pub fn describe_schedule_request_out(v: sc::DescribeScheduleRequest) -> p::DescribeScheduleRequest {
    p::DescribeScheduleRequest {
        domain: v.domain,
        schedule_id: v.schedule_id,
    }
}

pub fn describe_schedule_response_in(
    v: p::DescribeScheduleResponse,
) -> Result<sc::DescribeScheduleResponse, Status> {
    Ok(sc::DescribeScheduleResponse {
        spec: v.spec.map(schedule_spec_in),
        action: v.action.map(schedule_action_in).transpose()?,
        policies: v.policies.map(schedule_policies_in).transpose()?,
        state: v.state.map(schedule_state_in),
        info: v.info.map(schedule_info_in),
        memo: v.memo.map(memo_in),
        search_attributes: v.search_attributes.map(search_attributes_in),
    })
}

pub fn list_schedules_request_out(v: sc::ListSchedulesRequest) -> p::ListSchedulesRequest {
    p::ListSchedulesRequest {
        domain: v.domain,
        page_size: v.page_size,
        next_page_token: v.next_page_token,
    }
}

pub fn list_schedules_response_in(
    v: p::ListSchedulesResponse,
) -> Result<sc::ListSchedulesResponse, Status> {
    Ok(sc::ListSchedulesResponse {
        schedules: v
            .schedules
            .into_iter()
            .map(|e| sc::ScheduleListEntry {
                schedule_id: e.schedule_id,
                workflow_type: e.workflow_type.map(|x| t::WorkflowType { name: x.name }),
                state: e.state.map(schedule_state_in),
                cron_expression: e.cron_expression,
                memo: e.memo.map(memo_in),
                search_attributes: e.search_attributes.map(search_attributes_in),
            })
            .collect(),
        next_page_token: v.next_page_token,
    })
}

pub fn delete_schedule_request_out(v: sc::DeleteScheduleRequest) -> p::DeleteScheduleRequest {
    p::DeleteScheduleRequest {
        domain: v.domain,
        schedule_id: v.schedule_id,
    }
}

pub fn pause_schedule_request_out(v: sc::PauseScheduleRequest) -> p::PauseScheduleRequest {
    p::PauseScheduleRequest {
        domain: v.domain,
        schedule_id: v.schedule_id,
        reason: v.reason,
        identity: v.identity,
    }
}

pub fn unpause_schedule_request_out(v: sc::UnpauseScheduleRequest) -> p::UnpauseScheduleRequest {
    p::UnpauseScheduleRequest {
        domain: v.domain,
        schedule_id: v.schedule_id,
        reason: v.reason,
        catch_up_policy: v.catch_up_policy.map_or(0, |x| x as i32 + 1),
    }
}

pub fn backfill_schedule_request_out(v: sc::BackfillScheduleRequest) -> p::BackfillScheduleRequest {
    p::BackfillScheduleRequest {
        domain: v.domain,
        schedule_id: v.schedule_id,
        start_time: v.start_time_nano.map(timestamp_from_nanos),
        end_time: v.end_time_nano.map(timestamp_from_nanos),
        overlap_policy: v.overlap_policy.map_or(0, |x| x as i32 + 1),
        backfill_id: v.backfill_id,
    }
}

pub fn update_schedule_request_out(v: sc::UpdateScheduleRequest) -> p::UpdateScheduleRequest {
    p::UpdateScheduleRequest {
        domain: v.domain,
        schedule_id: v.schedule_id,
        spec: v.spec.map(schedule_spec_out),
        action: v.action.map(schedule_action_out),
        policies: v.policies.map(schedule_policies_out),
        search_attributes: v.search_attributes.map(search_attributes),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exec() -> t::WorkflowExecution {
        t::WorkflowExecution {
            workflow_id: "w".into(),
            run_id: "r".into(),
        }
    }

    #[test]
    fn describe_request_round_trip() {
        let out = describe_request_out(st::DescribeWorkflowExecutionRequest {
            domain: "d".into(),
            execution: Some(exec()),
            query_consistency_level: Some(e::QueryConsistencyLevel::Strong),
        });
        assert_eq!(out.domain, "d");
        assert_eq!(out.query_consistency_level, 2);
        assert_eq!(execution(out.workflow_execution.unwrap()), exec());
    }

    #[test]
    fn query_round_trip() {
        let out = query_request_out(tk::QueryWorkflowRequest {
            domain: "d".into(),
            execution: Some(exec()),
            query: Some(tk::WorkflowQuery {
                query_type: "q".into(),
                query_args: b"a".to_vec(),
            }),
            query_reject_condition: Some(e::QueryRejectCondition::NotOpen),
            query_consistency_level: None,
        });
        assert_eq!(out.query.as_ref().unwrap().query_type, "q");
        assert_eq!(out.query_reject_condition, 1);
        let back = query_response_in(p::QueryWorkflowResponse {
            query_result: payload(b"ans".to_vec()),
            query_rejected: Some(p::QueryRejected { close_status: 2 }),
        })
        .unwrap();
        assert_eq!(back.query_result, b"ans");
        assert_eq!(
            back.query_rejected.unwrap().close_status,
            Some(e::WorkflowExecutionCloseStatus::Failed)
        );
    }

    #[test]
    fn history_request_round_trip() {
        let out = history_request_out(st::GetWorkflowExecutionHistoryRequest {
            domain: "d".into(),
            execution: Some(exec()),
            maximum_page_size: 7,
            next_page_token: b"t".to_vec(),
            wait_for_new_event: true,
            history_event_filter_type: Some(e::HistoryEventFilterType::CloseEvent),
            skip_archival: true,
            query_consistency_level: None,
        });
        assert_eq!(out.page_size, 7);
        assert_eq!(out.history_event_filter_type, 2);
        assert!(out.wait_for_new_event && out.skip_archival);
    }

    #[test]
    fn history_events_round_trip() {
        let event = st::HistoryEvent {
            event_id: 5,
            timestamp: Some(1_700_000_000_123_456_789),
            event_type: Some(e::EventType::WorkflowExecutionSignaled),
            version: 3,
            task_id: 9,
            workflow_execution_signaled_event_attributes: Some(
                st::WorkflowExecutionSignaledEventAttributes {
                    signal_name: "s".into(),
                    input: b"i".to_vec(),
                    identity: "id".into(),
                    ..Default::default()
                },
            ),
            ..Default::default()
        };
        let proto = history::event(event.clone()).unwrap();
        let back = history_in::event(proto).unwrap();
        assert_eq!(back.event_id, 5);
        assert_eq!(back.event_type, event.event_type);
        assert_eq!(
            back.workflow_execution_signaled_event_attributes
                .unwrap()
                .signal_name,
            "s"
        );
    }

    #[test]
    fn list_closed_filters_round_trip() {
        let out = list_closed_request_out(st::ListClosedWorkflowExecutionsRequest {
            domain: "d".into(),
            maximum_page_size: 3,
            status_filter: Some(e::WorkflowExecutionCloseStatus::Failed),
            ..Default::default()
        });
        assert!(matches!(
            out.filters,
            Some(
                p::list_closed_workflow_executions_request::Filters::StatusFilter(
                    p::StatusFilter { status: 2 }
                )
            )
        ));
        let open = list_open_request_out(st::ListOpenWorkflowExecutionsRequest {
            domain: "d".into(),
            execution_filter: Some(st::WorkflowExecutionFilter {
                workflow_id: "w".into(),
                run_id: String::new(),
            }),
            ..Default::default()
        });
        assert!(matches!(
            open.filters,
            Some(p::list_open_workflow_executions_request::Filters::ExecutionFilter(_))
        ));
    }

    #[test]
    fn execution_info_round_trip() {
        let info = st::WorkflowExecutionInfo {
            execution: Some(exec()),
            workflow_type: Some(t::WorkflowType { name: "T".into() }),
            start_time: Some(1_700_000_000_000_000_000),
            close_status: Some(e::WorkflowExecutionCloseStatus::Completed),
            history_length: 4,
            is_cron: true,
            cron_schedule: Some("* * * * *".into()),
            ..Default::default()
        };
        let back = info_in(info_nanos(info.clone())).unwrap();
        assert_eq!(back.execution, info.execution);
        assert_eq!(back.start_time, info.start_time);
        assert_eq!(back.close_status, info.close_status);
        assert_eq!(back.cron_schedule, info.cron_schedule);
        assert_eq!(back.history_length, 4);
    }

    #[test]
    fn describe_response_round_trip() {
        let resp = st::DescribeWorkflowExecutionResponse {
            workflow_execution_info: Some(st::WorkflowExecutionInfo {
                execution: Some(exec()),
                ..Default::default()
            }),
            pending_children: vec![tk::PendingChildExecutionInfo {
                domain: "d".into(),
                workflow_id: "cw".into(),
                run_id: "cr".into(),
                workflow_type_name: "CT".into(),
                initiated_id: 8,
                parent_close_policy: Some(e::ParentClosePolicy::Terminate),
            }],
            ..Default::default()
        };
        let back = describe_response_in(describe(resp.clone())).unwrap();
        assert_eq!(back.pending_children[0].workflow_id, "cw");
        assert_eq!(
            back.pending_children[0].parent_close_policy,
            Some(e::ParentClosePolicy::Terminate)
        );
    }

    #[test]
    fn start_family_requests() {
        let start = start_request_out(t::StartWorkflowExecutionRequest {
            domain: "d".into(),
            workflow_id: "w".into(),
            first_run_at_timestamp: Some(1_500_000_000),
            ..Default::default()
        });
        assert_eq!(start.first_run_at.unwrap().nanos, 500_000_000);
        let sws = signal_with_start_request_out(st::SignalWithStartWorkflowExecutionRequest {
            domain: "d".into(),
            workflow_id: "w".into(),
            signal_name: "s".into(),
            signal_input: b"x".to_vec(),
            ..Default::default()
        });
        assert_eq!(sws.start_request.unwrap().workflow_id, "w");
        assert_eq!(sws.signal_name, "s");
        let reset = reset_request_out(t::ResetWorkflowExecutionRequest {
            decision_finish_event_id: 4,
            skip_signal_reapply: true,
            ..Default::default()
        });
        assert!(reset.skip_signal_reapply && reset.decision_finish_event_id == 4);
    }

    #[test]
    fn poll_decision_round_trip() {
        let src = tk::PollForDecisionTaskResponse {
            task_token: vec![1, 2],
            workflow_execution: Some(exec()),
            started_event_id: 3,
            attempt: 2,
            next_event_id: 9,
            scheduled_timestamp: Some(1_500_000_000),
            started_timestamp: Some(2_500_000_000),
            query: Some(tk::WorkflowQuery {
                query_type: "q".into(),
                query_args: vec![7],
            }),
            ..Default::default()
        };
        let back =
            poll_decision_response_in(poll_decision_response_out(src.clone()).unwrap()).unwrap();
        assert_eq!(back.task_token, src.task_token);
        assert_eq!(back.scheduled_timestamp, src.scheduled_timestamp);
        assert_eq!(back.started_timestamp, src.started_timestamp);
        assert_eq!(back.query, src.query);
        assert_eq!(back.next_event_id, 9);
    }

    #[test]
    fn activity_requests_out() {
        let failed =
            respond_activity_failed_by_id_request_out(tk::RespondActivityTaskFailedByIDRequest {
                domain: "d".into(),
                workflow_id: "w".into(),
                run_id: "r".into(),
                activity_id: "a".into(),
                reason: Some("boom".into()),
                details: vec![1],
                ..Default::default()
            });
        assert_eq!(failed.workflow_execution.unwrap().run_id, "r");
        assert_eq!(failed.failure.unwrap().reason, "boom");
        let hb = heartbeat_request_out(tk::RecordActivityTaskHeartbeatRequest {
            task_token: vec![9],
            details: vec![4],
            identity: "i".into(),
        });
        assert_eq!(hb.details.unwrap().data, vec![4]);
    }

    #[test]
    fn decision_completed_request_out_maps_sticky() {
        let out = respond_decision_completed_request_out(tk::RespondDecisionTaskCompletedRequest {
            task_token: vec![1],
            sticky_attributes: Some(t::StickyExecutionAttributes {
                worker_task_list: Some(t::TaskList {
                    name: "s".into(),
                    ..Default::default()
                }),
                schedule_to_start_timeout_seconds: Some(5),
            }),
            ..Default::default()
        })
        .unwrap();
        let sticky = out.sticky_attributes.unwrap();
        assert_eq!(sticky.worker_task_list.unwrap().name, "s");
        assert_eq!(sticky.schedule_to_start_timeout.unwrap().seconds, 5);
    }

    #[test]
    fn schedule_describe_round_trip() {
        let spec = sc::ScheduleSpec {
            cron_expression: "* * * * *".into(),
            start_time_nano: Some(5_000_000_001),
            ..Default::default()
        };
        let proto = p::DescribeScheduleResponse {
            spec: Some(schedule_spec_out(spec.clone())),
            state: Some(schedule_state_out(sc::ScheduleState {
                paused: true,
                pause_info: None,
            })),
            ..Default::default()
        };
        let back = describe_schedule_response_in(proto).unwrap();
        assert_eq!(back.spec.unwrap(), spec);
        assert!(back.state.unwrap().paused);
    }
}
