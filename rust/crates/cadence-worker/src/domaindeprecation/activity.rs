//! Port of Go `domaindeprecation/activities.go` over a frontend `Backend`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use cadence_proto::api as pb;
use tonic::transport::Channel;

use super::entities::DomainDeprecationParams;
use super::helpers::{ERR_ACTIVE_POLLERS_NON_RETRYABLE, ERR_DOMAIN_DOES_NOT_EXIST_NON_RETRYABLE};
use super::{
    CHECK_ACTIVE_POLLERS_ACTIVITY, CHECK_OPEN_WORKFLOWS_ACTIVITY, DEPRECATE_DOMAIN_ACTIVITY,
    DISABLE_ARCHIVAL_ACTIVITY,
};
use crate::client::FrontendMetadata;
use crate::sdk::activity::{ActivityFailure, ActivityRegistry};
use crate::sdk::converter;

/// Go `scheduler.TaskListName`, whose pollers are ignored.
const SCHEDULER_TASK_LIST: &str = crate::scheduler::TASK_LIST;

fn frontend_request<T>(message: T, deadline: Option<Instant>) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    // Go client.Bean applies FrontendDefaultTimeout to all four RPC paths.
    let timeout = Duration::from_secs(10);
    request.set_timeout(deadline.map_or(timeout, |deadline| {
        timeout.min(deadline.saturating_duration_since(Instant::now()))
    }));
    request
}

pub enum DescribeError {
    NotFound,
    Other(String),
}

#[derive(Clone, Debug, Default)]
pub struct DomainInfo {
    /// Replication cluster names (empty when no replication configuration).
    pub clusters: Vec<String>,
    pub history_archival_disabled: bool,
    pub visibility_archival_disabled: bool,
}

/// Task lists of a domain in one cluster with their poller counts.
#[derive(Clone, Debug, Default)]
pub struct TaskLists {
    pub decision: Vec<(String, usize)>,
    pub activity: Vec<(String, usize)>,
}

pub enum TaskListsError {
    Resolve(String),
    Fetch(String),
}

pub trait Backend: Send + Sync + 'static {
    fn describe_domain(
        &self,
        name: &str,
        deadline: Option<Instant>,
    ) -> impl std::future::Future<Output = Result<DomainInfo, DescribeError>> + Send;
    fn task_lists_by_domain(
        &self,
        cluster: &str,
        domain: &str,
        deadline: Option<Instant>,
    ) -> impl std::future::Future<Output = Result<TaskLists, TaskListsError>> + Send;
    /// Disables history and visibility archival; returns the resulting
    /// (history_disabled, visibility_disabled).
    fn disable_archival(
        &self,
        domain: &str,
        security_token: &str,
        deadline: Option<Instant>,
    ) -> impl std::future::Future<Output = Result<(bool, bool), String>> + Send;
    fn deprecate_domain(
        &self,
        domain: &str,
        security_token: &str,
        deadline: Option<Instant>,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send;
    fn count_open(
        &self,
        domain: &str,
        deadline: Option<Instant>,
    ) -> impl std::future::Future<Output = Result<i64, String>> + Send;
}

fn custom(reason: &str, message: Option<String>) -> ActivityFailure {
    ActivityFailure::Failed {
        reason: reason.to_owned(),
        details: message
            .map(|m| converter::encode(&m).unwrap_or_default())
            .unwrap_or_default(),
    }
}

async fn describe<B: Backend>(
    b: &B,
    name: &str,
    deadline: Option<Instant>,
) -> Result<DomainInfo, ActivityFailure> {
    b.describe_domain(name, deadline)
        .await
        .map_err(|e| match e {
            DescribeError::NotFound => custom(ERR_DOMAIN_DOES_NOT_EXIST_NON_RETRYABLE, None),
            DescribeError::Other(m) => {
                ActivityFailure::generic(format!("failed to describe domain: {m}"))
            }
        })
}

pub async fn check_active_pollers<B: Backend>(
    b: &B,
    params: &DomainDeprecationParams,
    deadline: Option<Instant>,
) -> Result<(), ActivityFailure> {
    let info = describe(b, &params.domain_name, deadline).await?;
    if info.clusters.is_empty() {
        return Ok(());
    }
    let mut active = Vec::new();
    for cluster in &info.clusters {
        let lists = b
            .task_lists_by_domain(cluster, &params.domain_name, deadline)
            .await
            .map_err(|e| match e {
                TaskListsError::Resolve(e) => ActivityFailure::generic(format!(
                    "failed to get frontend client for cluster {cluster}: {e}"
                )),
                TaskListsError::Fetch(e) => ActivityFailure::generic(format!(
                    "failed to get task lists for domain {} in cluster {cluster}: {e}",
                    params.domain_name
                )),
            })?;
        for (name, pollers) in lists.decision.iter().chain(lists.activity.iter()) {
            if name != SCHEDULER_TASK_LIST && *pollers > 0 {
                active.push(format!("{name} (cluster: {cluster})"));
            }
        }
    }
    if active.is_empty() {
        return Ok(());
    }
    Err(custom(
        ERR_ACTIVE_POLLERS_NON_RETRYABLE,
        Some(format!(
            "domain {} has active pollers on task lists: [{}], use Force to override",
            params.domain_name,
            active.join(" ")
        )),
    ))
}

pub async fn disable_archival<B: Backend>(
    b: &B,
    params: &DomainDeprecationParams,
    deadline: Option<Instant>,
) -> Result<(), ActivityFailure> {
    let info = describe(b, &params.domain_name, deadline).await?;
    if info.history_archival_disabled && info.visibility_archival_disabled {
        return Ok(());
    }
    let (history, visibility) = b
        .disable_archival(&params.domain_name, &params.security_token, deadline)
        .await
        .map_err(|e| ActivityFailure::generic(format!("failed to update domain: {e}")))?;
    if !history || !visibility {
        return Err(ActivityFailure::generic(format!(
            "failed to disable archival for domain {}",
            params.domain_name
        )));
    }
    Ok(())
}

pub async fn deprecate_domain<B: Backend>(
    b: &B,
    params: &DomainDeprecationParams,
    deadline: Option<Instant>,
) -> Result<(), ActivityFailure> {
    b.deprecate_domain(&params.domain_name, &params.security_token, deadline)
        .await
        .map_err(|e| ActivityFailure::generic(format!("failed to deprecate domain: {e}")))
}

pub async fn check_open_workflows<B: Backend>(
    b: &B,
    params: &DomainDeprecationParams,
    deadline: Option<Instant>,
) -> Result<bool, ActivityFailure> {
    b.count_open(&params.domain_name, deadline)
        .await
        .map(|c| c > 0)
        .map_err(|e| ActivityFailure::generic(format!("failed to count open workflows: {e}")))
}

fn decode_params(input: &[u8]) -> Result<DomainDeprecationParams, ActivityFailure> {
    super::entities::decode_params(input).map_err(|e| ActivityFailure::generic(e.to_string()))
}

pub fn register_activities<B: Backend>(registry: &mut ActivityRegistry, backend: Arc<B>) {
    macro_rules! unit {
        ($name:expr, $f:ident) => {{
            let b = backend.clone();
            registry.register_with_auto_heartbeat($name, move |ctx, input| {
                let b = b.clone();
                async move {
                    $f(&*b, &decode_params(&input)?, ctx.deadline()).await?;
                    Ok(None)
                }
            });
        }};
    }
    unit!(CHECK_ACTIVE_POLLERS_ACTIVITY, check_active_pollers);
    unit!(DISABLE_ARCHIVAL_ACTIVITY, disable_archival);
    unit!(DEPRECATE_DOMAIN_ACTIVITY, deprecate_domain);
    let b = backend;
    registry.register_with_auto_heartbeat(CHECK_OPEN_WORKFLOWS_ACTIVITY, move |ctx, input| {
        let b = b.clone();
        async move {
            let open = check_open_workflows(&*b, &decode_params(&input)?, ctx.deadline()).await?;
            converter::encode(&open)
                .map(Some)
                .map_err(|e| ActivityFailure::generic(e.to_string()))
        }
    });
}

/// Frontend gRPC backend. `remote` resolves another cluster's frontend channel.
pub struct GrpcBackend {
    local: Channel,
    current_cluster: String,
    remote: crate::batcher::grpc::AdminResolver,
}

impl GrpcBackend {
    pub fn new(
        local: Channel,
        current_cluster: String,
        remote: crate::batcher::grpc::AdminResolver,
    ) -> Self {
        Self {
            local,
            current_cluster,
            remote,
        }
    }
}

impl Backend for GrpcBackend {
    async fn describe_domain(
        &self,
        name: &str,
        deadline: Option<Instant>,
    ) -> Result<DomainInfo, DescribeError> {
        use pb::domain_api_client::DomainApiClient;
        let mut api =
            DomainApiClient::with_interceptor(self.local.clone(), FrontendMetadata::ClientBean);
        let resp = api
            .describe_domain(frontend_request(
                pb::DescribeDomainRequest {
                    describe_by: Some(pb::describe_domain_request::DescribeBy::Name(
                        name.to_owned(),
                    )),
                },
                deadline,
            ))
            .await
            .map_err(|s| {
                if s.code() == tonic::Code::NotFound
                    && crate::parentclosepolicy_processor::detail_name(&s)
                        == "uber.cadence.api.v1.EntityNotExistsError"
                {
                    DescribeError::NotFound
                } else {
                    DescribeError::Other(s.message().to_owned())
                }
            })?;
        let d = resp.into_inner().domain.unwrap_or_default();
        Ok(DomainInfo {
            clusters: d.clusters.into_iter().map(|c| c.cluster_name).collect(),
            history_archival_disabled: d.history_archival_status
                == pb::ArchivalStatus::Disabled as i32,
            visibility_archival_disabled: d.visibility_archival_status
                == pb::ArchivalStatus::Disabled as i32,
        })
    }

    async fn task_lists_by_domain(
        &self,
        cluster: &str,
        domain: &str,
        deadline: Option<Instant>,
    ) -> Result<TaskLists, TaskListsError> {
        use pb::workflow_api_client::WorkflowApiClient;
        let channel = if cluster == self.current_cluster {
            self.local.clone()
        } else {
            (self.remote)(cluster).ok_or_else(|| {
                TaskListsError::Resolve(format!("unknown cluster name: {cluster}"))
            })?
        };
        let resp = WorkflowApiClient::with_interceptor(channel, FrontendMetadata::ClientBean)
            .get_task_lists_by_domain(frontend_request(
                pb::GetTaskListsByDomainRequest {
                    domain: domain.to_owned(),
                },
                deadline,
            ))
            .await
            .map_err(|s| TaskListsError::Fetch(s.message().to_owned()))?
            .into_inner();
        let conv = |m: std::collections::HashMap<String, pb::DescribeTaskListResponse>| {
            let mut v: Vec<_> = m.into_iter().map(|(k, t)| (k, t.pollers.len())).collect();
            v.sort();
            v
        };
        Ok(TaskLists {
            decision: conv(resp.decision_task_list_map),
            activity: conv(resp.activity_task_list_map),
        })
    }

    async fn disable_archival(
        &self,
        domain: &str,
        token: &str,
        deadline: Option<Instant>,
    ) -> Result<(bool, bool), String> {
        use pb::domain_api_client::DomainApiClient;
        let disabled = pb::ArchivalStatus::Disabled as i32;
        let mut api =
            DomainApiClient::with_interceptor(self.local.clone(), FrontendMetadata::ClientBean);
        let resp = api
            .update_domain(frontend_request(
                pb::UpdateDomainRequest {
                    security_token: token.to_owned(),
                    name: domain.to_owned(),
                    history_archival_status: disabled,
                    visibility_archival_status: disabled,
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec![
                            "history_archival_status".to_owned(),
                            "visibility_archival_status".to_owned(),
                        ],
                    }),
                    ..Default::default()
                },
                deadline,
            ))
            .await
            .map_err(|s| s.message().to_owned())?
            .into_inner();
        let d = resp.domain.unwrap_or_default();
        Ok((
            d.history_archival_status == disabled,
            d.visibility_archival_status == disabled,
        ))
    }

    async fn deprecate_domain(
        &self,
        domain: &str,
        token: &str,
        deadline: Option<Instant>,
    ) -> Result<(), String> {
        use pb::domain_api_client::DomainApiClient;
        DomainApiClient::with_interceptor(self.local.clone(), FrontendMetadata::ClientBean)
            .deprecate_domain(frontend_request(
                pb::DeprecateDomainRequest {
                    security_token: token.to_owned(),
                    name: domain.to_owned(),
                },
                deadline,
            ))
            .await
            .map(|_| ())
            .map_err(|s| s.message().to_owned())
    }

    async fn count_open(&self, domain: &str, deadline: Option<Instant>) -> Result<i64, String> {
        use pb::visibility_api_client::VisibilityApiClient;
        VisibilityApiClient::with_interceptor(self.local.clone(), FrontendMetadata::ClientBean)
            .count_workflow_executions(frontend_request(
                pb::CountWorkflowExecutionsRequest {
                    domain: domain.to_owned(),
                    query: "CloseTime = missing".to_owned(),
                },
                deadline,
            ))
            .await
            .map(|r| r.into_inner().count)
            .map_err(|s| s.message().to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Fake {
        missing: bool,
        info: DomainInfo,
        lists: Vec<(String, TaskLists)>,
        task_lists_error: Option<fn(String) -> TaskListsError>,
        update_result: (bool, bool),
        open: i64,
        updates: Mutex<u32>,
    }

    impl Backend for Fake {
        async fn describe_domain(
            &self,
            _: &str,
            _: Option<Instant>,
        ) -> Result<DomainInfo, DescribeError> {
            if self.missing {
                Err(DescribeError::NotFound)
            } else {
                Ok(self.info.clone())
            }
        }
        async fn task_lists_by_domain(
            &self,
            c: &str,
            _: &str,
            _: Option<Instant>,
        ) -> Result<TaskLists, TaskListsError> {
            if let Some(error) = self.task_lists_error {
                return Err(error("unavailable".to_owned()));
            }
            Ok(self
                .lists
                .iter()
                .find(|(n, _)| n == c)
                .map(|(_, l)| l.clone())
                .unwrap_or_default())
        }
        async fn disable_archival(
            &self,
            _: &str,
            _: &str,
            _: Option<Instant>,
        ) -> Result<(bool, bool), String> {
            *self.updates.lock().unwrap() += 1;
            Ok(self.update_result)
        }
        async fn deprecate_domain(
            &self,
            _: &str,
            _: &str,
            _: Option<Instant>,
        ) -> Result<(), String> {
            Ok(())
        }
        async fn count_open(&self, _: &str, _: Option<Instant>) -> Result<i64, String> {
            Ok(self.open)
        }
    }

    fn params() -> DomainDeprecationParams {
        DomainDeprecationParams {
            domain_name: "d".into(),
            ..Default::default()
        }
    }

    fn block<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(f)
    }

    #[test]
    fn missing_domain_is_non_retryable() {
        let f = Fake {
            missing: true,
            ..Default::default()
        };
        let err = block(check_active_pollers(&f, &params(), None)).unwrap_err();
        assert_eq!(err, custom("domain does not exist", None));
    }

    #[test]
    fn active_pollers_ignore_scheduler_list_and_report_others() {
        let mut f = Fake::default();
        f.info.clusters = vec!["c1".into()];
        f.lists = vec![(
            "c1".into(),
            TaskLists {
                decision: vec![("cadence-scheduler".into(), 2), ("tl".into(), 1)],
                activity: vec![("idle".into(), 0)],
            },
        )];
        let err = block(check_active_pollers(&f, &params(), None)).unwrap_err();
        let ActivityFailure::Failed { reason, details } = err else {
            panic!()
        };
        assert_eq!(reason, "domain has active pollers");
        let msg: String = converter::decode(&details).unwrap();
        assert_eq!(
            msg,
            "domain d has active pollers on task lists: [tl (cluster: c1)], use Force to override"
        );
        f.lists[0].1.decision.remove(1);
        assert!(block(check_active_pollers(&f, &params(), None)).is_ok());
    }

    #[test]
    fn lookup_and_rpc_failures_have_distinct_go_prefixes() {
        let mut f = Fake::default();
        f.info.clusters = vec!["remote".into()];
        f.task_lists_error = Some(TaskListsError::Resolve);
        assert_eq!(
            block(check_active_pollers(&f, &params(), None)).unwrap_err(),
            ActivityFailure::generic(
                "failed to get frontend client for cluster remote: unavailable"
            )
        );
        f.task_lists_error = Some(TaskListsError::Fetch);
        assert_eq!(
            block(check_active_pollers(&f, &params(), None)).unwrap_err(),
            ActivityFailure::generic(
                "failed to get task lists for domain d in cluster remote: unavailable"
            )
        );
    }

    #[test]
    fn no_replication_config_skips_poller_check() {
        assert!(block(check_active_pollers(&Fake::default(), &params(), None)).is_ok());
    }

    #[test]
    fn disable_archival_skips_when_already_disabled_and_validates_result() {
        let mut f = Fake::default();
        f.info.history_archival_disabled = true;
        f.info.visibility_archival_disabled = true;
        block(disable_archival(&f, &params(), None)).unwrap();
        assert_eq!(*f.updates.lock().unwrap(), 0);
        f.info.visibility_archival_disabled = false;
        f.update_result = (true, false);
        assert!(block(disable_archival(&f, &params(), None)).is_err());
        f.update_result = (true, true);
        block(disable_archival(&f, &params(), None)).unwrap();
    }

    #[test]
    fn open_workflow_count_maps_to_bool() {
        let mut f = Fake::default();
        assert!(!block(check_open_workflows(&f, &params(), None)).unwrap());
        f.open = 3;
        assert!(block(check_open_workflows(&f, &params(), None)).unwrap());
    }
}
