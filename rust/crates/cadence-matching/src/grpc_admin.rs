//! Native internal AdminAPI adapters over the shared Rust state.
//! Each adapter reuses the JSON admin handlers in-process, mirroring how the
//! public gRPC adapters reuse the HTTP handlers.

use crate::grpc::Frontend;
use cadence_proto::admin as a;
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub struct Admin {
    pub frontend: Frontend,
}

impl Admin {
    fn history_client(
        &self,
    ) -> Result<
        cadence_proto::history::history_api_client::HistoryApiClient<tonic::transport::Channel>,
        Status,
    > {
        let channel = self
            .frontend
            .state
            .history_admin_channel
            .clone()
            .ok_or_else(|| Status::internal("History client is not configured."))?;
        Ok(cadence_proto::history::history_api_client::HistoryApiClient::new(channel))
    }

    /// Go client/history routes shard-keyed calls to the shard owner.
    fn history_client_for_shard(
        &self,
        shard: i32,
    ) -> Result<
        cadence_proto::history::history_api_client::HistoryApiClient<tonic::transport::Channel>,
        Status,
    > {
        let channel = crate::admin::history_channel_for(&self.frontend.state, shard, None)
            .map_err(Status::internal)?
            .ok_or_else(|| Status::internal("History client is not configured."))?;
        Ok(cadence_proto::history::history_api_client::HistoryApiClient::new(channel))
    }

    async fn call<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        input: &Req,
    ) -> Result<Resp, Status> {
        self.call_with(axum::http::Method::POST, path, input).await
    }

    async fn call_with<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        method: axum::http::Method,
        path: &str,
        input: &Req,
    ) -> Result<Resp, Status> {
        self.frontend.call(method, path, input).await
    }
}

use cadence_proto::convert::cross_cluster as xc;

fn encoding_type_out(v: Option<cadence_api::enums::EncodingType>) -> i32 {
    // Go FromDataBlob: ThriftRW=1, JSON=2, anything else/unset=0 (invalid).
    match v {
        Some(cadence_api::enums::EncodingType::ThriftRW) => 1,
        Some(cadence_api::enums::EncodingType::JSON) => 2,
        _ => 0,
    }
}

fn data_blob_out(v: cadence_api::types::DataBlob) -> cadence_proto::api::DataBlob {
    cadence_proto::api::DataBlob {
        checksum: v.checksum,
        encoding_type: encoding_type_out(v.encoding_type),
        data: v.data,
    }
}

fn data_blob_in(v: Option<cadence_proto::api::DataBlob>) -> Option<cadence_api::types::DataBlob> {
    v.map(|b| cadence_api::types::DataBlob {
        checksum: b.checksum,
        encoding_type: match b.encoding_type {
            1 => Some(cadence_api::enums::EncodingType::ThriftRW),
            2 => Some(cadence_api::enums::EncodingType::JSON),
            _ => None,
        },
        data: b.data,
    })
}

/// Wire values are identical in Thrift and protobuf (INVALID=0, HEALTHY=1,
/// DRAINED=2); Go casts directly, so no offset is applied.
fn isolation_state_out(v: Option<cadence_api::enums::IsolationGroupState>) -> i32 {
    v.map_or(0, |s| s as i32)
}

fn isolation_state_in(v: i32) -> Option<cadence_api::enums::IsolationGroupState> {
    cadence_api::enums::IsolationGroupState::from_i32(v)
}

fn filters_in(v: Vec<a::DynamicConfigFilter>) -> Vec<cadence_api::admin::DynamicConfigFilter> {
    v.into_iter()
        .map(|f| cadence_api::admin::DynamicConfigFilter {
            name: f.name,
            value: data_blob_in(f.value),
        })
        .collect()
}

fn filters_out(v: Vec<cadence_api::admin::DynamicConfigFilter>) -> Vec<a::DynamicConfigFilter> {
    v.into_iter()
        .map(|f| a::DynamicConfigFilter {
            name: f.name,
            value: f.value.map(data_blob_out),
        })
        .collect()
}

fn values_in(v: Vec<a::DynamicConfigValue>) -> Vec<cadence_api::admin::DynamicConfigValue> {
    v.into_iter()
        .map(|c| cadence_api::admin::DynamicConfigValue {
            value: data_blob_in(c.value),
            filters: filters_in(c.filters),
        })
        .collect()
}

fn values_out(v: Vec<cadence_api::admin::DynamicConfigValue>) -> Vec<a::DynamicConfigValue> {
    v.into_iter()
        .map(|c| a::DynamicConfigValue {
            value: c.value.map(data_blob_out),
            filters: filters_out(c.filters),
        })
        .collect()
}

fn async_config_in(
    v: Option<cadence_proto::api::AsyncWorkflowConfiguration>,
) -> Option<cadence_api::types::AsyncWorkflowConfiguration> {
    v.map(|c| cadence_api::types::AsyncWorkflowConfiguration {
        enabled: c.enabled,
        predefined_queue_name: c.predefined_queue_name,
        queue_type: c.queue_type,
        queue_config: data_blob_in(c.queue_config),
    })
}

fn async_config_out(
    v: Option<cadence_api::types::AsyncWorkflowConfiguration>,
) -> Option<cadence_proto::api::AsyncWorkflowConfiguration> {
    v.map(|c| cadence_proto::api::AsyncWorkflowConfiguration {
        enabled: c.enabled,
        predefined_queue_name: c.predefined_queue_name,
        queue_type: c.queue_type,
        queue_config: c.queue_config.map(data_blob_out),
    })
}

#[tonic::async_trait]
impl a::admin_api_server::AdminApi for Admin {
    async fn describe_cluster(
        &self,
        _request: Request<a::DescribeClusterRequest>,
    ) -> Result<Response<a::DescribeClusterResponse>, Status> {
        let v = crate::admin::describe_cluster_for(&self.frontend.state.admin)
            .map_err(Status::internal)?;
        Ok(Response::new(a::DescribeClusterResponse {
            supported_client_versions: v.supported_client_versions.map(|s| {
                cadence_proto::api::SupportedClientVersions {
                    go_sdk: s.go_sdk,
                    java_sdk: s.java_sdk,
                }
            }),
            membership_info: v.membership_info.map(|m| a::MembershipInfo {
                current_host: m.current_host.map(|h| a::HostInfo {
                    identity: h.identity,
                }),
                reachable_members: m.reachable_members,
                rings: m
                    .rings
                    .into_iter()
                    .map(|r| a::RingInfo {
                        role: r.role,
                        member_count: r.member_count,
                        members: r
                            .members
                            .into_iter()
                            .map(|h| a::HostInfo {
                                identity: h.identity,
                            })
                            .collect(),
                    })
                    .collect(),
            }),
            persistence_info: v
                .persistence_info
                .unwrap_or_default()
                .into_iter()
                .map(|(k, p)| {
                    (
                        k,
                        a::PersistenceInfo {
                            backend: p.backend,
                            settings: vec![],
                            features: p
                                .features
                                .into_iter()
                                .map(|f| a::PersistenceFeature {
                                    key: f.key,
                                    enabled: f.enabled,
                                })
                                .collect(),
                        },
                    )
                })
                .collect(),
        }))
    }

    async fn refresh_workflow_tasks(
        &self,
        request: Request<a::RefreshWorkflowTasksRequest>,
    ) -> Result<Response<a::RefreshWorkflowTasksResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::RefreshWorkflowTasksRequest {
            domain: r.domain,
            domain_id: String::new(),
            workflow_execution: r.workflow_execution.map(|e| {
                cadence_api::types::WorkflowExecution {
                    workflow_id: e.workflow_id,
                    run_id: e.run_id,
                }
            }),
        };
        let _: cadence_api::admin::RefreshWorkflowTasksResponse = self
            .call("/api/v1/admin/workflows/refresh-tasks", &input)
            .await?;
        Ok(Response::new(a::RefreshWorkflowTasksResponse {}))
    }

    async fn delete_workflow(
        &self,
        request: Request<a::DeleteWorkflowRequest>,
    ) -> Result<Response<a::DeleteWorkflowResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::DeleteWorkflowRequest {
            skip_errors: false,
            domain: r.domain,
            workflow_execution: r.workflow_execution.map(|e| {
                cadence_api::types::WorkflowExecution {
                    workflow_id: e.workflow_id,
                    run_id: e.run_id,
                }
            }),
        };
        let v: cadence_api::admin::DeleteWorkflowResponse =
            self.call("/api/v1/admin/workflows/delete", &input).await?;
        Ok(Response::new(a::DeleteWorkflowResponse {
            history_deleted: v.history_deleted,
            executions_deleted: v.executions_deleted,
            visibility_deleted: v.visibility_deleted,
        }))
    }

    async fn add_search_attribute(
        &self,
        request: Request<a::AddSearchAttributeRequest>,
    ) -> Result<Response<a::AddSearchAttributeResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::AddSearchAttributeRequest {
            search_attribute: Some(
                r.search_attribute
                    .into_iter()
                    .map(|(k, v)| {
                        (
                            k,
                            // proto: INVALID=0, STRING=1 ... DATETIME=6; thrift: STRING=0 ... DATETIME=5.
                            cadence_api::enums::IndexedValueType::from_i32(v - 1)
                                .unwrap_or(cadence_api::enums::IndexedValueType::String),
                        )
                    })
                    .collect(),
            ),
            security_token: r.security_token,
        };
        let _: cadence_api::admin::AddSearchAttributeResponse = self
            .call("/api/v1/admin/search-attributes/add", &input)
            .await?;
        Ok(Response::new(a::AddSearchAttributeResponse {}))
    }

    async fn get_dynamic_config(
        &self,
        request: Request<a::GetDynamicConfigRequest>,
    ) -> Result<Response<a::GetDynamicConfigResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::GetDynamicConfigRequest {
            config_name: r.config_name,
            filters: filters_in(r.filters),
        };
        let v: cadence_api::admin::GetDynamicConfigResponse = self
            .call("/api/v1/admin/dynamic-config/get", &input)
            .await?;
        Ok(Response::new(a::GetDynamicConfigResponse {
            value: v.value.map(data_blob_out),
        }))
    }

    async fn update_dynamic_config(
        &self,
        request: Request<a::UpdateDynamicConfigRequest>,
    ) -> Result<Response<a::UpdateDynamicConfigResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::UpdateDynamicConfigRequest {
            config_name: r.config_name,
            config_values: values_in(r.config_values),
        };
        let _: cadence_api::admin::UpdateDynamicConfigResponse = self
            .call("/api/v1/admin/dynamic-config/update", &input)
            .await?;
        Ok(Response::new(a::UpdateDynamicConfigResponse {}))
    }

    async fn restore_dynamic_config(
        &self,
        request: Request<a::RestoreDynamicConfigRequest>,
    ) -> Result<Response<a::RestoreDynamicConfigResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::RestoreDynamicConfigRequest {
            config_name: r.config_name,
            filters: filters_in(r.filters),
        };
        let _: cadence_api::admin::RestoreDynamicConfigResponse = self
            .call("/api/v1/admin/dynamic-config/restore", &input)
            .await?;
        Ok(Response::new(a::RestoreDynamicConfigResponse {}))
    }

    async fn list_dynamic_config(
        &self,
        request: Request<a::ListDynamicConfigRequest>,
    ) -> Result<Response<a::ListDynamicConfigResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::ListDynamicConfigRequest {
            config_name: r.config_name,
        };
        let v: cadence_api::admin::ListDynamicConfigResponse = self
            .call("/api/v1/admin/dynamic-config/list", &input)
            .await?;
        Ok(Response::new(a::ListDynamicConfigResponse {
            entries: v
                .entries
                .into_iter()
                .map(|e| a::DynamicConfigEntry {
                    name: e.name,
                    values: values_out(e.values),
                })
                .collect(),
        }))
    }

    async fn get_operational_dynamic_config(
        &self,
        request: Request<a::GetOperationalDynamicConfigRequest>,
    ) -> Result<Response<a::GetOperationalDynamicConfigResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::GetDynamicConfigRequest {
            config_name: r.config_name,
            filters: filters_in(r.filters),
        };
        let v: cadence_api::admin::GetDynamicConfigResponse = self
            .call("/api/v1/admin/dynamic-config-operational/get", &input)
            .await?;
        Ok(Response::new(a::GetOperationalDynamicConfigResponse {
            value: v.value.map(data_blob_out),
        }))
    }

    async fn update_operational_dynamic_config(
        &self,
        request: Request<a::UpdateOperationalDynamicConfigRequest>,
    ) -> Result<Response<a::UpdateOperationalDynamicConfigResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::UpdateDynamicConfigRequest {
            config_name: r.config_name,
            config_values: values_in(r.config_values),
        };
        let _: cadence_api::admin::UpdateDynamicConfigResponse = self
            .call("/api/v1/admin/dynamic-config-operational/update", &input)
            .await?;
        Ok(Response::new(a::UpdateOperationalDynamicConfigResponse {}))
    }

    async fn restore_operational_dynamic_config(
        &self,
        request: Request<a::RestoreOperationalDynamicConfigRequest>,
    ) -> Result<Response<a::RestoreOperationalDynamicConfigResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::RestoreDynamicConfigRequest {
            config_name: r.config_name,
            filters: filters_in(r.filters),
        };
        let _: cadence_api::admin::RestoreDynamicConfigResponse = self
            .call("/api/v1/admin/dynamic-config-operational/restore", &input)
            .await?;
        Ok(Response::new(a::RestoreOperationalDynamicConfigResponse {}))
    }

    async fn list_operational_dynamic_config(
        &self,
        request: Request<a::ListOperationalDynamicConfigRequest>,
    ) -> Result<Response<a::ListOperationalDynamicConfigResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::ListDynamicConfigRequest {
            config_name: r.config_name,
        };
        let v: cadence_api::admin::ListDynamicConfigResponse = self
            .call("/api/v1/admin/dynamic-config-operational/list", &input)
            .await?;
        Ok(Response::new(a::ListOperationalDynamicConfigResponse {
            entries: v
                .entries
                .into_iter()
                .map(|e| a::DynamicConfigEntry {
                    name: e.name,
                    values: values_out(e.values),
                })
                .collect(),
        }))
    }

    async fn get_global_isolation_groups(
        &self,
        _request: Request<a::GetGlobalIsolationGroupsRequest>,
    ) -> Result<Response<a::GetGlobalIsolationGroupsResponse>, Status> {
        let v: cadence_api::admin::GetGlobalIsolationGroupsResponse = self
            .call(
                "/api/v1/admin/isolation-groups/global/get",
                &serde_json::json!({}),
            )
            .await?;
        Ok(Response::new(a::GetGlobalIsolationGroupsResponse {
            isolation_groups: v.isolation_groups.map(|c| {
                cadence_proto::api::IsolationGroupConfiguration {
                    isolation_groups: c
                        .isolation_groups
                        .into_iter()
                        .map(|g| cadence_proto::api::IsolationGroupPartition {
                            name: g.name,
                            state: isolation_state_out(g.state),
                        })
                        .collect(),
                }
            }),
        }))
    }

    async fn update_global_isolation_groups(
        &self,
        request: Request<a::UpdateGlobalIsolationGroupsRequest>,
    ) -> Result<Response<a::UpdateGlobalIsolationGroupsResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::UpdateGlobalIsolationGroupsRequest {
            isolation_groups: r.isolation_groups.map(|c| {
                cadence_api::types::IsolationGroupConfiguration {
                    isolation_groups: c
                        .isolation_groups
                        .into_iter()
                        .map(|g| cadence_api::types::IsolationGroupPartition {
                            name: g.name,
                            state: isolation_state_in(g.state),
                        })
                        .collect(),
                }
            }),
        };
        let _: cadence_api::admin::UpdateGlobalIsolationGroupsResponse = self
            .call("/api/v1/admin/isolation-groups/global/update", &input)
            .await?;
        Ok(Response::new(a::UpdateGlobalIsolationGroupsResponse {}))
    }

    async fn get_domain_isolation_groups(
        &self,
        request: Request<a::GetDomainIsolationGroupsRequest>,
    ) -> Result<Response<a::GetDomainIsolationGroupsResponse>, Status> {
        let r = request.into_inner();
        if r.domain.is_empty() {
            return Err(Status::invalid_argument("Domain is not set."));
        }
        let input = cadence_api::admin::GetDomainIsolationGroupsRequest { domain: r.domain };
        let v: cadence_api::admin::GetDomainIsolationGroupsResponse = self
            .call("/api/v1/admin/isolation-groups/domain/get", &input)
            .await?;
        Ok(Response::new(a::GetDomainIsolationGroupsResponse {
            isolation_groups: v.isolation_groups.map(|c| {
                cadence_proto::api::IsolationGroupConfiguration {
                    isolation_groups: c
                        .isolation_groups
                        .into_iter()
                        .map(|g| cadence_proto::api::IsolationGroupPartition {
                            name: g.name,
                            state: isolation_state_out(g.state),
                        })
                        .collect(),
                }
            }),
        }))
    }

    async fn update_domain_isolation_groups(
        &self,
        request: Request<a::UpdateDomainIsolationGroupsRequest>,
    ) -> Result<Response<a::UpdateDomainIsolationGroupsResponse>, Status> {
        let r = request.into_inner();
        if r.domain.is_empty() {
            return Err(Status::invalid_argument("Domain is not set."));
        }
        let input = cadence_api::admin::UpdateDomainIsolationGroupsRequest {
            domain: r.domain,
            isolation_groups: r.isolation_groups.map(|c| {
                cadence_api::types::IsolationGroupConfiguration {
                    isolation_groups: c
                        .isolation_groups
                        .into_iter()
                        .map(|g| cadence_api::types::IsolationGroupPartition {
                            name: g.name,
                            state: isolation_state_in(g.state),
                        })
                        .collect(),
                }
            }),
        };
        let _: cadence_api::admin::UpdateDomainIsolationGroupsResponse = self
            .call("/api/v1/admin/isolation-groups/domain/update", &input)
            .await?;
        Ok(Response::new(a::UpdateDomainIsolationGroupsResponse {}))
    }

    async fn get_domain_async_workflow_configuraton(
        &self,
        request: Request<a::GetDomainAsyncWorkflowConfiguratonRequest>,
    ) -> Result<Response<a::GetDomainAsyncWorkflowConfiguratonResponse>, Status> {
        let r = request.into_inner();
        if r.domain.is_empty() {
            return Err(Status::invalid_argument("Domain is not set."));
        }
        let input =
            cadence_api::admin::GetDomainAsyncWorkflowConfiguratonRequest { domain: r.domain };
        let v: cadence_api::admin::GetDomainAsyncWorkflowConfiguratonResponse = self
            .call("/api/v1/admin/async-workflow-config/get", &input)
            .await?;
        Ok(Response::new(
            a::GetDomainAsyncWorkflowConfiguratonResponse {
                configuration: async_config_out(v.configuration),
            },
        ))
    }

    async fn update_domain_async_workflow_configuraton(
        &self,
        request: Request<a::UpdateDomainAsyncWorkflowConfiguratonRequest>,
    ) -> Result<Response<a::UpdateDomainAsyncWorkflowConfiguratonResponse>, Status> {
        let r = request.into_inner();
        if r.domain.is_empty() {
            return Err(Status::invalid_argument("Domain is not set."));
        }
        let input = cadence_api::admin::UpdateDomainAsyncWorkflowConfiguratonRequest {
            domain: r.domain,
            configuration: async_config_in(r.configuration),
        };
        let _: cadence_api::admin::UpdateDomainAsyncWorkflowConfiguratonResponse = self
            .call("/api/v1/admin/async-workflow-config/update", &input)
            .await?;
        Ok(Response::new(
            a::UpdateDomainAsyncWorkflowConfiguratonResponse {},
        ))
    }

    async fn update_task_list_partition_config(
        &self,
        request: Request<a::UpdateTaskListPartitionConfigRequest>,
    ) -> Result<Response<a::UpdateTaskListPartitionConfigResponse>, Status> {
        let r = request.into_inner();
        if r.domain.is_empty() {
            return Err(Status::invalid_argument("Domain is not set."));
        }
        let matching = crate::grpc_matching::Matching::new(self.frontend.state.clone());
        let domain_id = self
            .frontend
            .state
            .domains
            .domain_id(&r.domain)
            .map_err(|e| crate::grpc::domain_not_found(e.message))?;
        validate_partition_config_request(&r).map_err(Status::invalid_argument)?;
        let task_list = r.task_list.unwrap_or_default();
        let config = r.partition_config.unwrap_or_default();
        let resp = cadence_proto::matching::matching_api_server::MatchingApi::update_task_list_partition_config(
            &matching,
            Request::new(cadence_proto::matching::UpdateTaskListPartitionConfigRequest {
                domain_id,
                task_list: Some(task_list),
                task_list_type: r.task_list_type,
                partition_config: Some(config),
            }),
        )
        .await?;
        let _ = resp;
        Ok(Response::new(a::UpdateTaskListPartitionConfigResponse {}))
    }

    async fn describe_history_host(
        &self,
        request: Request<a::DescribeHistoryHostRequest>,
    ) -> Result<Response<a::DescribeHistoryHostResponse>, Status> {
        use a::describe_history_host_request::DescribeBy;
        let mut input = cadence_api::admin::DescribeHistoryHostRequest::default();
        match request.into_inner().describe_by {
            Some(DescribeBy::HostAddress(address)) => input.host_address = Some(address),
            Some(DescribeBy::ShardId(id)) => input.shard_id_for_host = Some(id),
            Some(DescribeBy::WorkflowExecution(execution)) => {
                input.execution_for_host = Some(cadence_api::types::WorkflowExecution {
                    workflow_id: execution.workflow_id,
                    run_id: execution.run_id,
                });
            }
            None => {}
        }
        let v: cadence_api::admin::DescribeHistoryHostResponse = self
            .call("/api/v1/admin/history-host/describe", &input)
            .await?;
        Ok(Response::new(a::DescribeHistoryHostResponse {
            number_of_shards: v.number_of_shards,
            shard_ids: v.shard_ids,
            domain_cache: v.domain_cache.map(|d| a::DomainCacheInfo {
                num_of_items_in_cache_by_id: d.num_of_items_in_cache_by_id,
                num_of_items_in_cache_by_name: d.num_of_items_in_cache_by_name,
            }),
            shard_controller_status: v.shard_controller_status,
            address: v.address,
        }))
    }

    async fn describe_shard_distribution(
        &self,
        request: Request<a::DescribeShardDistributionRequest>,
    ) -> Result<Response<a::DescribeShardDistributionResponse>, Status> {
        let request = request.into_inner();
        let v = cadence_service_core::admin::shard_distribution_for(
            &self.frontend.state.admin,
            self.frontend.state.num_history_shards,
            &cadence_api::admin::DescribeShardDistributionRequest {
                page_id: Some(request.page_id),
                page_size: Some(request.page_size),
            },
        );
        Ok(Response::new(a::DescribeShardDistributionResponse {
            number_of_shards: v.number_of_shards,
            shards: v.shards.unwrap_or_default(),
        }))
    }

    async fn close_shard(
        &self,
        request: Request<a::CloseShardRequest>,
    ) -> Result<Response<a::CloseShardResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::CloseShardRequest {
            shard_id: r.shard_id,
        };
        let _: cadence_api::admin::CloseShardResponse =
            self.call("/api/v1/admin/shards/close", &input).await?;
        Ok(Response::new(a::CloseShardResponse {}))
    }

    async fn remove_task(
        &self,
        request: Request<a::RemoveTaskRequest>,
    ) -> Result<Response<a::RemoveTaskResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::RemoveTaskRequest {
            shard_id: r.shard_id,
            task_type: Some(r.task_type),
            task_id: r.task_id,
            visibility_timestamp: r.visibility_time.map(|t| {
                t.seconds
                    .saturating_mul(1_000_000_000)
                    .saturating_add(i64::from(t.nanos))
            }),
            cluster_name: r.cluster_name,
        };
        let _: cadence_api::admin::RemoveTaskResponse =
            self.call("/api/v1/admin/tasks/remove", &input).await?;
        Ok(Response::new(a::RemoveTaskResponse {}))
    }

    async fn reset_queue(
        &self,
        request: Request<a::ResetQueueRequest>,
    ) -> Result<Response<a::ResetQueueResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::ResetQueueRequest {
            shard_id: r.shard_id,
            cluster_name: r.cluster_name,
            task_type: Some(r.task_type),
        };
        let _: cadence_api::admin::ResetQueueResponse =
            self.call("/api/v1/admin/queues/reset", &input).await?;
        Ok(Response::new(a::ResetQueueResponse {}))
    }

    async fn describe_queue(
        &self,
        request: Request<a::DescribeQueueRequest>,
    ) -> Result<Response<a::DescribeQueueResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::DescribeQueueRequest {
            shard_id: r.shard_id,
            cluster_name: r.cluster_name,
            task_type: Some(r.task_type),
        };
        let v: cadence_api::admin::DescribeQueueResponse =
            self.call("/api/v1/admin/queues/describe", &input).await?;
        Ok(Response::new(a::DescribeQueueResponse {
            processing_queue_states: v.processing_queue_states,
        }))
    }

    async fn get_workflow_execution_raw_history_v2(
        &self,
        request: Request<a::GetWorkflowExecutionRawHistoryV2Request>,
    ) -> Result<Response<a::GetWorkflowExecutionRawHistoryV2Response>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::GetWorkflowExecutionRawHistoryV2Request {
            domain: r.domain,
            execution: r
                .workflow_execution
                .map(|e| cadence_api::types::WorkflowExecution {
                    workflow_id: e.workflow_id,
                    run_id: e.run_id,
                }),
            start_event_id: r.start_event.as_ref().map(|e| e.event_id),
            start_event_version: r.start_event.as_ref().map(|e| e.version),
            end_event_id: r.end_event.as_ref().map(|e| e.event_id),
            end_event_version: r.end_event.as_ref().map(|e| e.version),
            maximum_page_size: r.page_size,
            next_page_token: r.next_page_token,
        };
        if input
            .execution
            .as_ref()
            .is_none_or(|e| e.workflow_id.is_empty())
        {
            return Err(Status::invalid_argument("Invalid WorkflowID."));
        }
        if input.execution.as_ref().is_none_or(|e| e.run_id.is_empty()) {
            return Err(Status::invalid_argument("Invalid RunID."));
        }
        if input.maximum_page_size <= 0 {
            return Err(Status::invalid_argument("Invalid PageSize."));
        }
        let v: cadence_api::admin::GetWorkflowExecutionRawHistoryV2Response = self
            .call("/api/v1/admin/workflows/raw-history", &input)
            .await?;
        Ok(Response::new(a::GetWorkflowExecutionRawHistoryV2Response {
            next_page_token: v.next_page_token,
            history_batches: v
                .history_batches
                .into_iter()
                .map(|b| cadence_proto::api::DataBlob {
                    checksum: b.checksum,
                    encoding_type: match b.encoding_type {
                        Some(cadence_api::enums::EncodingType::ThriftRW) => 1,
                        Some(cadence_api::enums::EncodingType::JSON) => 2,
                        _ => 0,
                    },
                    data: b.data,
                })
                .collect(),
            version_history: v
                .version_history
                .map(crate::grpc_convert::version_history_out),
        }))
    }

    async fn describe_workflow_execution(
        &self,
        request: Request<a::DescribeWorkflowExecutionRequest>,
    ) -> Result<Response<a::DescribeWorkflowExecutionResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::AdminDescribeWorkflowExecutionRequest {
            domain: r.domain,
            execution: r
                .workflow_execution
                .map(|e| cadence_api::types::WorkflowExecution {
                    workflow_id: e.workflow_id,
                    run_id: e.run_id,
                }),
        };
        if input.domain.is_empty() {
            return Err(Status::invalid_argument("Domain is not set."));
        }
        if input
            .execution
            .as_ref()
            .is_none_or(|e| e.workflow_id.is_empty())
        {
            return Err(Status::invalid_argument("Execution is not set on request."));
        }
        let v: cadence_api::admin::AdminDescribeWorkflowExecutionResponse = self
            .call("/api/v1/admin/workflows/describe", &input)
            .await?;
        Ok(Response::new(a::DescribeWorkflowExecutionResponse {
            shard_id: v.shard_id,
            history_addr: v.history_addr,
            mutable_state_in_cache: v.mutable_state_in_cache,
            mutable_state_in_database: v.mutable_state_in_database,
        }))
    }

    async fn maintain_corrupt_workflow(
        &self,
        request: Request<a::MaintainCorruptWorkflowRequest>,
    ) -> Result<Response<a::MaintainCorruptWorkflowResponse>, Status> {
        let r = request.into_inner();
        let input = cadence_api::admin::MaintainCorruptWorkflowRequest {
            skip_errors: false,
            domain: r.domain,
            execution: r
                .workflow_execution
                .map(|e| cadence_api::types::WorkflowExecution {
                    workflow_id: e.workflow_id,
                    run_id: e.run_id,
                }),
        };
        let v: cadence_api::admin::MaintainCorruptWorkflowResponse = self
            .call("/api/v1/admin/workflows/maintain-corrupt", &input)
            .await
            .map_err(|status| {
                // Go returns a value BadRequestError here, which the gRPC mapper treats as unknown.
                if status.code() == tonic::Code::InvalidArgument
                    && status.message() == "Execution is missing"
                {
                    Status::unknown(status.message())
                } else {
                    status
                }
            })?;
        Ok(Response::new(a::MaintainCorruptWorkflowResponse {
            history_deleted: v.history_deleted,
            executions_deleted: v.executions_deleted,
            visibility_deleted: v.visibility_deleted,
        }))
    }

    async fn reapply_events(
        &self,
        request: Request<a::ReapplyEventsRequest>,
    ) -> Result<Response<a::ReapplyEventsResponse>, Status> {
        let r = request.into_inner();
        if r.domain.is_empty() {
            return Err(Status::invalid_argument("Domain not set on request."));
        }
        let Some(execution) = r.workflow_execution else {
            return Err(Status::invalid_argument("Execution is not set on request."));
        };
        if execution.workflow_id.is_empty() {
            return Err(Status::invalid_argument(
                "WorkflowId is not set on request.",
            ));
        }
        let events = r
            .events
            .ok_or_else(|| Status::invalid_argument("WorkflowId is not set on request."))?;
        let input = cadence_api::admin::ReapplyEventsRequest {
            domain: r.domain,
            workflow_execution: Some(cadence_api::types::WorkflowExecution {
                workflow_id: execution.workflow_id,
                run_id: execution.run_id,
            }),
            events: data_blob_in(Some(events)),
        };
        let _: cadence_api::admin::ReapplyEventsResponse = self
            .call("/api/v1/admin/workflows/reapply-events", &input)
            .await?;
        Ok(Response::new(a::ReapplyEventsResponse {}))
    }

    async fn get_replication_messages(
        &self,
        request: Request<a::GetReplicationMessagesRequest>,
    ) -> Result<Response<a::GetReplicationMessagesResponse>, Status> {
        let r = request.into_inner();
        if r.cluster_name.is_empty() {
            return Err(Status::invalid_argument("Cluster name is not set."));
        }
        let mut history = self.history_client()?;
        let response = history
            .get_replication_messages(crate::admin::history_admin_request(
                cadence_proto::history::GetReplicationMessagesRequest {
                    tokens: r.tokens,
                    cluster_name: r.cluster_name,
                },
            ))
            .await?
            .into_inner();
        Ok(Response::new(a::GetReplicationMessagesResponse {
            shard_messages: response.shard_messages,
        }))
    }

    async fn get_dlq_replication_messages(
        &self,
        request: Request<a::GetDlqReplicationMessagesRequest>,
    ) -> Result<Response<a::GetDlqReplicationMessagesResponse>, Status> {
        let r = request.into_inner();
        if r.task_infos.is_empty() {
            return Err(Status::invalid_argument(
                "Replication task info is not set.",
            ));
        }
        let shard = (cadence_common::membership::fingerprint32(
            r.task_infos[0]
                .workflow_execution
                .as_ref()
                .map(|e| e.workflow_id.as_str())
                .unwrap_or_default()
                .as_bytes(),
        ) % crate::admin::shard_count(&self.frontend.state).max(1) as u32)
            as i32;
        let mut history = self.history_client_for_shard(shard)?;
        let response = history
            .get_dlq_replication_messages(crate::admin::history_admin_request(
                cadence_proto::history::GetDlqReplicationMessagesRequest {
                    task_infos: r.task_infos,
                },
            ))
            .await?
            .into_inner();
        Ok(Response::new(a::GetDlqReplicationMessagesResponse {
            replication_tasks: response.replication_tasks,
        }))
    }

    async fn get_domain_replication_messages(
        &self,
        request: Request<a::GetDomainReplicationMessagesRequest>,
    ) -> Result<Response<a::GetDomainReplicationMessagesResponse>, Status> {
        let r = request.into_inner();
        let req = cadence_api::admin::GetDomainReplicationMessagesRequest {
            last_retrieved_message_id: r.last_retrieved_message_id,
            last_processed_message_id: r.last_processed_message_id,
            cluster_name: r.cluster_name,
        };
        let response = cadence_service_core::admin::domain_replication_messages_response(
            &self.frontend.state,
            req,
        )
        .map_err(Status::internal)?;
        Ok(Response::new(a::GetDomainReplicationMessagesResponse {
            messages: response
                .messages
                .map(cadence_service_core::replication_convert::replication_messages_out),
        }))
    }

    async fn count_dlq_messages(
        &self,
        request: Request<a::CountDlqMessagesRequest>,
    ) -> Result<Response<a::CountDlqMessagesResponse>, Status> {
        let r = request.into_inner();
        let persistence = self
            .frontend
            .state
            .domain_metadata_persistence
            .as_ref()
            .ok_or_else(|| {
                Status::internal(
                    "domain replication DLQ is unavailable for this persistence backend",
                )
            })?;
        let domain = persistence
            .domain_replication_dlq_size()
            .map_err(Status::internal)?;
        let mut history = self.history_client()?;
        let response = history
            .count_dlq_messages(crate::admin::history_admin_request(
                cadence_proto::history::CountDlqMessagesRequest {
                    force_fetch: r.force_fetch,
                },
            ))
            .await?
            .into_inner();
        Ok(Response::new(a::CountDlqMessagesResponse {
            history: response.entries,
            domain,
        }))
    }

    async fn read_dlq_messages(
        &self,
        request: Request<a::ReadDlqMessagesRequest>,
    ) -> Result<Response<a::ReadDlqMessagesResponse>, Status> {
        let r = request.into_inner();
        match r.r#type {
            0 => return Err(Status::invalid_argument("Queue type is not set.")),
            1 => {}
            2 => {
                let response = crate::admin::read_domain_dlq_messages(
                    &self.frontend.state,
                    cadence_api::admin::ReadDLQMessagesRequest {
                        dlq_type: Some(cadence_api::enums::DLQType::Domain),
                        inclusive_end_message_id: r.inclusive_end_message_id,
                        maximum_page_size: r.page_size,
                        next_page_token: r.next_page_token,
                        ..Default::default()
                    },
                )
                .map_err(Status::internal)?;
                return Ok(Response::new(a::ReadDlqMessagesResponse {
                    r#type: 0,
                    replication_tasks:
                        cadence_service_core::replication_convert::replication_tasks_out(
                            response.replication_tasks,
                        ),
                    replication_tasks_info: vec![],
                    next_page_token: response.next_page_token,
                }));
            }
            _ => return Err(Status::invalid_argument("The DLQ type is not supported.")),
        }
        let mut history = self.history_client_for_shard(r.shard_id)?;
        let response = history
            .read_dlq_messages(crate::admin::history_admin_request(
                cadence_proto::history::ReadDlqMessagesRequest {
                    r#type: r.r#type,
                    shard_id: r.shard_id,
                    source_cluster: r.source_cluster,
                    inclusive_end_message_id: Some(
                        r.inclusive_end_message_id.unwrap_or(i64::MAX - 1),
                    ),
                    page_size: if r.page_size <= 0 { 1000 } else { r.page_size },
                    next_page_token: r.next_page_token,
                },
            ))
            .await?
            .into_inner();
        Ok(Response::new(a::ReadDlqMessagesResponse {
            r#type: response.r#type,
            replication_tasks: response.replication_tasks,
            replication_tasks_info: response.replication_tasks_info,
            next_page_token: response.next_page_token,
        }))
    }

    async fn purge_dlq_messages(
        &self,
        request: Request<a::PurgeDlqMessagesRequest>,
    ) -> Result<Response<a::PurgeDlqMessagesResponse>, Status> {
        let r = request.into_inner();
        match r.r#type {
            0 => return Err(Status::invalid_argument("Queue type is not set.")),
            1 => {}
            2 => {
                crate::admin::purge_domain_dlq_messages(
                    &self.frontend.state,
                    cadence_api::admin::PurgeDLQMessagesRequest {
                        dlq_type: Some(cadence_api::enums::DLQType::Domain),
                        inclusive_end_message_id: r.inclusive_end_message_id,
                        ..Default::default()
                    },
                )
                .map_err(Status::internal)?;
                return Ok(Response::new(a::PurgeDlqMessagesResponse {}));
            }
            _ => return Err(Status::invalid_argument("The DLQ type is not supported.")),
        }
        let mut history = self.history_client_for_shard(r.shard_id)?;
        history
            .purge_dlq_messages(crate::admin::history_admin_request(
                cadence_proto::history::PurgeDlqMessagesRequest {
                    r#type: r.r#type,
                    shard_id: r.shard_id,
                    source_cluster: r.source_cluster,
                    inclusive_end_message_id: Some(
                        r.inclusive_end_message_id.unwrap_or(i64::MAX - 1),
                    ),
                },
            ))
            .await?;
        Ok(Response::new(a::PurgeDlqMessagesResponse {}))
    }

    async fn merge_dlq_messages(
        &self,
        request: Request<a::MergeDlqMessagesRequest>,
    ) -> Result<Response<a::MergeDlqMessagesResponse>, Status> {
        let r = request.into_inner();
        match r.r#type {
            0 => return Err(Status::invalid_argument("Queue type is not set.")),
            1 => {}
            2 => {
                let response = crate::admin::merge_domain_dlq_messages(
                    &self.frontend.state,
                    cadence_api::admin::MergeDLQMessagesRequest {
                        dlq_type: Some(cadence_api::enums::DLQType::Domain),
                        inclusive_end_message_id: r.inclusive_end_message_id,
                        maximum_page_size: r.page_size,
                        next_page_token: r.next_page_token,
                        ..Default::default()
                    },
                )
                .await
                .map_err(Status::internal)?;
                return Ok(Response::new(a::MergeDlqMessagesResponse {
                    next_page_token: response.next_page_token,
                }));
            }
            _ => return Err(Status::invalid_argument("The DLQ type is not supported.")),
        }
        let mut history = self.history_client_for_shard(r.shard_id)?;
        let response = history
            .merge_dlq_messages(crate::admin::history_admin_request(
                cadence_proto::history::MergeDlqMessagesRequest {
                    r#type: r.r#type,
                    shard_id: r.shard_id,
                    source_cluster: r.source_cluster,
                    inclusive_end_message_id: Some(
                        r.inclusive_end_message_id.unwrap_or(i64::MAX - 1),
                    ),
                    page_size: r.page_size,
                    next_page_token: r.next_page_token,
                },
            ))
            .await?
            .into_inner();
        Ok(Response::new(a::MergeDlqMessagesResponse {
            next_page_token: response.next_page_token,
        }))
    }

    async fn resend_replication_tasks(
        &self,
        request: Request<a::ResendReplicationTasksRequest>,
    ) -> Result<Response<a::ResendReplicationTasksResponse>, Status> {
        let input = resend_replication_input(request.into_inner());
        let _: cadence_api::admin::ResendReplicationTasksResponse = self
            .call("/api/v1/admin/replication/resend", &input)
            .await?;
        Ok(Response::new(a::ResendReplicationTasksResponse {}))
    }

    async fn get_cross_cluster_tasks(
        &self,
        request: Request<a::GetCrossClusterTasksRequest>,
    ) -> Result<Response<a::GetCrossClusterTasksResponse>, Status> {
        let r = request.into_inner();
        if r.target_cluster.is_empty() {
            return Err(Status::invalid_argument("Cluster name is not set."));
        }
        let input = cadence_api::admin::GetCrossClusterTasksRequest {
            shard_ids: r.shard_ids,
            target_cluster: r.target_cluster,
        };
        let out: cadence_api::admin::GetCrossClusterTasksResponse = self
            .call("/api/v1/admin/cross-cluster/tasks", &input)
            .await?;
        Ok(Response::new(a::GetCrossClusterTasksResponse {
            tasks_by_shard: xc::tasks_by_shard_out(out.tasks_by_shard)?,
            failed_cause_by_shard: xc::failed_causes_out(out.failed_cause_by_shard),
        }))
    }

    async fn respond_cross_cluster_tasks_completed(
        &self,
        request: Request<a::RespondCrossClusterTasksCompletedRequest>,
    ) -> Result<Response<a::RespondCrossClusterTasksCompletedResponse>, Status> {
        let r = request.into_inner();
        if r.target_cluster.is_empty() {
            return Err(Status::invalid_argument("Cluster name is not set."));
        }
        let input = cadence_api::admin::RespondCrossClusterTasksCompletedRequest {
            shard_id: r.shard_id,
            target_cluster: r.target_cluster,
            task_responses: r
                .task_responses
                .into_iter()
                .map(xc::task_response_in)
                .collect::<Result<_, _>>()?,
            fetch_new_tasks: r.fetch_new_tasks,
        };
        let out: cadence_api::admin::RespondCrossClusterTasksCompletedResponse = self
            .call("/api/v1/admin/cross-cluster/tasks-completed", &input)
            .await?;
        Ok(Response::new(
            a::RespondCrossClusterTasksCompletedResponse {
                tasks: xc::task_requests_out(out.tasks)?,
            },
        ))
    }
}

pub async fn serve(
    addr: std::net::SocketAddr,
    state: crate::handlers::AppState,
) -> anyhow::Result<()> {
    let limit = state.grpc_max_message_size;
    let service = Admin {
        frontend: Frontend {
            state: state.clone(),
        },
    };
    let _ = &state;
    let reflection = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(cadence_proto::FILE_DESCRIPTOR_SET)
        .with_service_name("uber.cadence.admin.v1.AdminAPI")
        .build_v1()?;
    tonic::transport::Server::builder()
        .tcp_nodelay(true)
        .add_service(reflection)
        .add_service(
            a::admin_api_server::AdminApiServer::new(service).max_decoding_message_size(limit),
        )
        .serve(addr)
        .await?;
    Ok(())
}

fn resend_replication_input(
    r: a::ResendReplicationTasksRequest,
) -> cadence_api::admin::ResendReplicationTasksRequest {
    let execution = r.workflow_execution.unwrap_or_default();
    cadence_api::admin::ResendReplicationTasksRequest {
        domain_id: r.domain_id,
        workflow_id: execution.workflow_id,
        run_id: execution.run_id,
        remote_cluster: r.remote_cluster,
        start_event_id: r.start_event.as_ref().map(|i| i.event_id),
        start_version: r.start_event.as_ref().map(|i| i.version),
        end_event_id: r.end_event.as_ref().map(|i| i.event_id),
        end_version: r.end_event.as_ref().map(|i| i.version),
    }
}

/// Go `adminHandlerImpl.UpdateTaskListPartitionConfig` request checks that
/// follow the domain lookup, in Go order with Go messages.
pub(crate) fn validate_partition_config_request(
    r: &a::UpdateTaskListPartitionConfigRequest,
) -> Result<(), &'static str> {
    let task_list = r
        .task_list
        .as_ref()
        .ok_or("TaskList is not set on request.")?;
    if task_list.kind == 0 {
        return Err("Task list kind not set.");
    }
    if task_list.kind != 1 {
        return Err("Only normal tasklist's partition config can be updated.");
    }
    if r.task_list_type == 0 {
        return Err("Task list type not set.");
    }
    let config = r
        .partition_config
        .as_ref()
        .ok_or("Task list partition config is not set in the request.")?;
    if config.write_partitions.len() > config.read_partitions.len() {
        return Err(
            "The number of write partitions cannot be larger than the number of read partitions.",
        );
    }
    if config.write_partitions.is_empty() {
        return Err("The number of partitions must be larger than 0.");
    }
    Ok(())
}

#[cfg(test)]
mod fix_fe_admin_tests {
    use super::*;
    use cadence_api::enums::{EncodingType, IsolationGroupState};

    #[test]
    fn partition_config_validation_matches_go_order() {
        use cadence_proto::api;
        let part = api::TaskListPartition::default;
        let mut r = a::UpdateTaskListPartitionConfigRequest {
            domain: "d".into(),
            ..Default::default()
        };
        assert_eq!(
            validate_partition_config_request(&r),
            Err("TaskList is not set on request.")
        );
        r.task_list = Some(api::TaskList::default());
        assert_eq!(
            validate_partition_config_request(&r),
            Err("Task list kind not set.")
        );
        r.task_list.as_mut().unwrap().kind = 2;
        assert_eq!(
            validate_partition_config_request(&r),
            Err("Only normal tasklist's partition config can be updated.")
        );
        r.task_list.as_mut().unwrap().kind = 1;
        assert_eq!(
            validate_partition_config_request(&r),
            Err("Task list type not set.")
        );
        r.task_list_type = 1;
        assert_eq!(
            validate_partition_config_request(&r),
            Err("Task list partition config is not set in the request.")
        );
        let mut cfg = api::TaskListPartitionConfig::default();
        cfg.write_partitions.insert(0, part());
        r.partition_config = Some(cfg.clone());
        assert_eq!(
            validate_partition_config_request(&r),
            Err("The number of write partitions cannot be larger than the number of read partitions.")
        );
        r.partition_config = Some(api::TaskListPartitionConfig::default());
        assert_eq!(
            validate_partition_config_request(&r),
            Err("The number of partitions must be larger than 0.")
        );
        cfg.read_partitions.insert(0, part());
        r.partition_config = Some(cfg);
        assert_eq!(validate_partition_config_request(&r), Ok(()));
    }

    #[test]
    fn isolation_state_has_no_offset() {
        assert_eq!(isolation_state_out(Some(IsolationGroupState::Healthy)), 1);
        assert_eq!(isolation_state_out(Some(IsolationGroupState::Drained)), 2);
        assert_eq!(isolation_state_out(None), 0);
        assert_eq!(isolation_state_in(1), Some(IsolationGroupState::Healthy));
        assert_eq!(isolation_state_in(2), Some(IsolationGroupState::Drained));
        assert_eq!(isolation_state_in(0), Some(IsolationGroupState::Invalid));
    }

    #[test]
    fn data_blob_preserves_encoding() {
        for (enc, wire) in [
            (Some(EncodingType::ThriftRW), 1),
            (Some(EncodingType::JSON), 2),
            (None, 0),
        ] {
            let out = data_blob_out(cadence_api::types::DataBlob {
                checksum: Vec::new(),
                encoding_type: enc,
                data: vec![7],
            });
            assert_eq!(out.encoding_type, wire);
            assert_eq!(out.data, vec![7]);
            let back = data_blob_in(Some(out)).unwrap();
            assert_eq!(back.encoding_type, enc);
        }
    }

    #[test]
    fn resend_replication_passes_event_ids_and_versions() {
        let input = resend_replication_input(a::ResendReplicationTasksRequest {
            domain_id: "d".into(),
            workflow_execution: Some(cadence_proto::api::WorkflowExecution {
                workflow_id: "w".into(),
                run_id: "r".into(),
            }),
            remote_cluster: "c".into(),
            start_event: Some(a::VersionHistoryItem {
                event_id: 3,
                version: 11,
            }),
            end_event: Some(a::VersionHistoryItem {
                event_id: 9,
                version: 12,
            }),
        });
        assert_eq!(
            (
                input.start_event_id,
                input.start_version,
                input.end_event_id,
                input.end_version
            ),
            (Some(3), Some(11), Some(9), Some(12))
        );
        assert_eq!(
            (input.workflow_id.as_str(), input.run_id.as_str()),
            ("w", "r")
        );
    }
}

#[cfg(test)]
mod domain_dlq_handler_tests {
    use super::*;
    use cadence_persistence::matching_domain_metadata::{
        DomainMetadataPersistence, DomainReplicationDlqMessage, MatchingDomainMetadata,
    };
    use cadence_proto::admin::admin_api_server::AdminApi as _;
    use cadence_thrift::{
        value::{Struct, Value},
        ToThrift,
    };
    use std::sync::{Arc, Mutex};
    #[derive(Debug, Default)]
    struct Queue {
        deletes: Mutex<Vec<(i64, i64)>>,
        reads: Mutex<Vec<(i64, i64, usize)>>,
    }
    impl DomainMetadataPersistence for Queue {
        fn metadata_version(&self) -> Result<i64, String> {
            Ok(0)
        }
        fn create_domain(&self, _: &MatchingDomainMetadata, _: i64) -> Result<(), String> {
            Ok(())
        }
        fn update_domain(&self, _: &MatchingDomainMetadata, _: i64) -> Result<(), String> {
            Ok(())
        }
        fn delete_domain(&self, _: &str) -> Result<(), String> {
            Ok(())
        }
        fn get_domain_replication_dlq_ack_levels(
            &self,
        ) -> Result<std::collections::HashMap<String, i64>, String> {
            Ok(std::collections::HashMap::from([(
                "domainReplication".into(),
                -1,
            )]))
        }
        fn update_domain_replication_dlq_ack_level(&self, _: String, _: i64) -> Result<(), String> {
            Ok(())
        }
        fn delete_domain_replication_dlq_range(&self, first: i64, last: i64) -> Result<(), String> {
            self.deletes.lock().unwrap().push((first, last));
            Ok(())
        }
        fn read_domain_replication_dlq(
            &self,
            first: i64,
            last: i64,
            count: usize,
        ) -> Result<Vec<DomainReplicationDlqMessage>, String> {
            self.reads.lock().unwrap().push((first, last, count));
            let mut writer = cadence_thrift::protocol::Writer::new();
            cadence_thrift::value::write_struct(
                &mut writer,
                &cadence_api::types::ReplicationTask {
                    source_task_id: Some(999),
                    ..Default::default()
                }
                .to_thrift(),
            );
            let payload = writer.into_bytes();
            Ok((0..2)
                .filter(|id| *id > first && *id <= last)
                .take(count)
                .map(|id| DomainReplicationDlqMessage {
                    id,
                    payload: payload.clone(),
                })
                .collect())
        }
    }
    #[tokio::test]
    async fn domain_dlq_grpc_and_thrift_use_persistence_and_propagate_merge_errors() {
        let queue = Arc::new(Queue::default());
        let state = crate::handlers::AppState {
            domain_metadata_persistence: Some(queue.clone()),
            ..Default::default()
        };
        let admin = Admin {
            frontend: Frontend {
                state: state.clone(),
            },
        };
        let read = admin
            .read_dlq_messages(Request::new(a::ReadDlqMessagesRequest {
                r#type: 2,
                page_size: 1,
                inclusive_end_message_id: Some(1),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(read.replication_tasks.len(), 1);
        assert_eq!(read.replication_tasks[0].source_task_id, 0);
        assert_eq!(read.next_page_token, 0_i64.to_le_bytes());
        let second = admin
            .read_dlq_messages(Request::new(a::ReadDlqMessagesRequest {
                r#type: 2,
                page_size: 1,
                next_page_token: read.next_page_token,
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(second.replication_tasks[0].source_task_id, 1);
        let req = cadence_api::admin::ReadDLQMessagesRequest {
            dlq_type: Some(cadence_api::enums::DLQType::Domain),
            maximum_page_size: 1,
            ..Default::default()
        };
        let (reply, error) = crate::yarpc::dispatch(
            &state,
            "AdminService::ReadDLQMessages",
            &Struct {
                fields: vec![(1, Value::Struct(req.to_thrift()))],
            },
            std::time::Instant::now() + std::time::Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(error.is_none());
        assert!(reply.get(0).is_some());
        admin
            .purge_dlq_messages(Request::new(a::PurgeDlqMessagesRequest {
                r#type: 2,
                inclusive_end_message_id: Some(1),
                ..Default::default()
            }))
            .await
            .unwrap();
        assert_eq!(*queue.deletes.lock().unwrap(), vec![(-1, 1)]);
        let error = admin
            .merge_dlq_messages(Request::new(a::MergeDlqMessagesRequest {
                r#type: 2,
                page_size: 1,
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal);
        assert_eq!(
            error.message(),
            "Encounter non domain replication task in domain replication queue."
        );
        assert_eq!(queue.reads.lock().unwrap()[0], (-1, 1, 1));
    }
}
