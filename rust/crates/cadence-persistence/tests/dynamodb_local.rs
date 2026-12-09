#[path = "dynamodb_local/cross_cluster.rs"]
mod cross_cluster;
#[path = "dynamodb_local/matching_catalog.rs"]
mod matching_catalog;

use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use aws_sdk_dynamodb::config::interceptors::{
    BeforeDeserializationInterceptorContextMut, BeforeTransmitInterceptorContextRef,
};
use aws_sdk_dynamodb::config::retry::RetryConfig;
use aws_sdk_dynamodb::config::{
    BehaviorVersion, ConfigBag, Credentials, Intercept, Region, RuntimeComponents,
};
use aws_sdk_dynamodb::error::BoxError;
use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;
use cadence_api::enums::{EncodingType, EventType};
use cadence_api::service_types::HistoryEvent;
use cadence_api::tasks::WorkflowExecutionCompletedEventAttributes;
use cadence_api::types::{DomainConfiguration, DomainInfo, DomainReplicationConfiguration};
use cadence_common::go_string::GoString;
use cadence_persistence::config_store::{ConfigStoreRow, ConfigWriteError};
use cadence_persistence::domain_audit::DomainAuditLog;
use cadence_persistence::dynamodb::{
    DynamoConfigStore, DynamoDomainStore, DynamoExecutionStore, DynamoHistoryEvents,
    DynamoHistoryReader, DynamoHistoryTaskDlqStore, DynamoMatchingTaskStore, DynamoSemaphoreStore,
    DynamoSemaphoreTaskStore, DynamoShardStore, DynamoTable, DynamoVisibilityStore,
};
use cadence_persistence::history_contract::*;
use cadence_persistence::history_reader::{
    read_history_branch, HistoryNodeStore, ReadHistoryBranchRequest,
};
use cadence_persistence::history_sql::{HistoryPersistenceError, ShardRow, ShardStore};
use cadence_persistence::history_task_dlq_cassandra::{
    DlqKey, DlqPartition, DlqTask, DlqTaskWrite,
};
use cadence_persistence::history_task_sql::{HistoryTaskQuery, ReplicationDlqQuery};
use cadence_persistence::matching_domain_metadata::{
    DomainMetadataPersistence, DomainReadError, GoDomainBlob, MatchingDomainMetadata,
};
use cadence_persistence::rate_limited::{
    PersistenceLimiter, RateLimitedExecutionStore, RateLimitedHistoryV2Store, RateLimitedNodeStore,
};
use cadence_persistence::semaphore_tasks::{
    SemaphoreTask, SemaphoreTaskBucket, SemaphoreTaskError, SemaphoreTaskStore,
};
use cadence_persistence::semaphores::GrantOutcome;
use cadence_persistence::semaphores_native::SemaphorePersistenceBytes;
use cadence_persistence::sqlblobs::Encoding;
use cadence_persistence::visibility_reader::{VisibilityFilter, VisibilityRow, VisibilityStore};

use cadence_persistence::matching_blob::{TaskData, TaskDataBytes, TaskListData};
use cadence_persistence::matching_native_task_store::{
    AllocatedTaskBytes, MatchingTaskStoreBytes, MatchingTaskStoreBytesError, TaskListKeyBytes,
};
use cadence_persistence::matching_task_store::{
    AllocatedTask, MatchingTaskStore, MatchingTaskStoreError, TaskListKey,
};
use uuid::Uuid;

const ALPHA: &str = "00000000-0000-4000-8000-000000000001";
const BETA: &str = "00000000-0000-4000-8000-000000000002";
const FORK: &str = "00000000-0000-4000-8000-000000000003";

fn domain(id: &str, name: &str) -> MatchingDomainMetadata {
    MatchingDomainMetadata {
        info: DomainInfo {
            uuid: id.into(),
            name: name.into(),
            ..Default::default()
        },
        configuration: DomainConfiguration::default(),
        replication: DomainReplicationConfiguration::default(),
        is_global_domain: false,
        archival_bucket: String::new(),
        status_raw: 0,
        archival_status_raw: 0,
        history_archival_status_raw: 0,
        visibility_archival_status_raw: 0,
        config_version: 0,
        notification_version: 0,
        failover_notification_version: 0,
        failover_version: 0,
        previous_failover_version: -1,
        failover_end_time_nanos: None,
        last_updated_time_nanos: 123,
        bad_binaries: None,
        isolation_groups: None,
        async_workflow_config: None,
        active_clusters_config: None,
        decoded_bad_binaries: None,
        decoded_isolation_groups: None,
        decoded_async_workflow_config: None,
        config_decode_error: None,
    }
}

fn large_domain(id: &str, name: &str) -> MatchingDomainMetadata {
    let mut metadata = domain(id, name);
    metadata.info.description = "durable!".repeat(410 * 1024 / "durable!".len());
    metadata
}

fn shard(range_id: i64) -> ShardRow {
    ShardRow {
        shard_id: 17,
        range_id,
        data: vec![0, range_id as u8, 255],
        data_encoding: "thriftrw".into(),
    }
}

fn config_row(version: i64) -> ConfigStoreRow {
    ConfigStoreRow {
        version,
        data: version.to_be_bytes().to_vec(),
        encoding: "thriftrw".into(),
    }
}

fn large_config_row(version: i64) -> ConfigStoreRow {
    ConfigStoreRow {
        version,
        data: [0, 255, 128, 42].repeat(410 * 1024 / 4),
        encoding: "thriftrw".into(),
    }
}

fn history_request() -> HistoryBranchRequest {
    HistoryBranchRequest {
        shard_id: 17,
        tree_id: ALPHA.into(),
        branch_id: BETA.into(),
        current_timestamp_unix_nanos: 1_000,
        min_node_id: 1,
        max_node_id: 3,
        page_size: 1,
        ..Default::default()
    }
}

fn event(node_id: i64, event_type: EventType) -> DataBlob {
    let batch = cadence_thrift::history_blob::encode(vec![HistoryEvent {
        event_id: node_id,
        event_type: Some(event_type),
        ..Default::default()
    }]);
    DataBlob {
        data: batch.data,
        encoding: "thriftrw".into(),
    }
}

async fn write_history(history: &dyn GoHistoryV2Store) {
    let start = HistoryBranchRequest {
        node_id: 1,
        transaction_id: 5,
        data: event(1, EventType::WorkflowExecutionStarted),
        is_new_branch: true,
        ..history_request()
    };
    history.append_history_nodes(start.clone()).await.unwrap();
    history.append_history_nodes(start.clone()).await.unwrap();
    let conflicting = HistoryBranchRequest {
        data: event(1, EventType::WorkflowExecutionFailed),
        ..start.clone()
    };
    assert!(matches!(
        history.append_history_nodes(conflicting).await,
        Err(PersistenceError::ConditionFailed(_))
    ));
    history
        .append_history_nodes(HistoryBranchRequest {
            is_new_branch: false,
            transaction_id: 4,
            data: event(1, EventType::WorkflowExecutionFailed),
            ..start
        })
        .await
        .unwrap();
    history
        .append_history_nodes(HistoryBranchRequest {
            node_id: 2,
            transaction_id: 7,
            data: event(2, EventType::WorkflowExecutionCompleted),
            ..history_request()
        })
        .await
        .unwrap();
    let fork = history
        .fork_history_branch(history_request(), 2, FORK.into())
        .await
        .unwrap();
    assert_eq!(fork.ancestors[0].end_node_id, 2);
    assert!(matches!(
        history
            .append_history_nodes(HistoryBranchRequest {
                node_id: 1,
                ..fork.clone()
            })
            .await,
        Err(PersistenceError::InvalidPersistenceRequest(_))
    ));
    history
        .append_history_nodes(HistoryBranchRequest {
            node_id: 2,
            transaction_id: 8,
            data: event(2, EventType::WorkflowExecutionFailed),
            ..fork
        })
        .await
        .unwrap();
}

async fn read_history(history: &dyn GoHistoryV2Store) {
    let mut request = history_request();
    let branches = history.get_history_tree(request.clone()).await.unwrap();
    assert_eq!(branches.len(), 2);
    assert_eq!(branches[1].branch_id, FORK);
    assert_eq!(branches[1].ancestors[0].branch_id, BETA);
    let mut events = Vec::new();
    let mut skipped_page = false;
    for _ in 0..4 {
        let page = history.read_history_branch(request.clone()).await.unwrap();
        if page.nodes.is_empty() && !page.next_page_token.is_empty() {
            skipped_page = true;
        }
        for blob in page.nodes {
            assert_eq!(blob.encoding, "thriftrw");
            events.extend(
                cadence_thrift::history_blob::decode(&cadence_api::types::DataBlob {
                    data: blob.data,
                    encoding_type: Some(EncodingType::ThriftRW),
                    checksum: Vec::new(),
                })
                .unwrap(),
            );
        }
        if page.next_page_token.is_empty() {
            break;
        }
        request.last_node_id = page.last_node_id;
        request.last_transaction_id = page.last_transaction_id;
        request.next_page_token = page.next_page_token;
    }
    assert!(skipped_page);
    assert_eq!(
        events
            .iter()
            .map(|event| (event.event_id, event.event_type))
            .collect::<Vec<_>>(),
        vec![
            (1, Some(EventType::WorkflowExecutionStarted)),
            (2, Some(EventType::WorkflowExecutionCompleted)),
        ]
    );
    let fork = history
        .read_history_branch(HistoryBranchRequest {
            branch_id: FORK.into(),
            min_node_id: 2,
            ..history_request()
        })
        .await
        .unwrap();
    assert_eq!(
        fork.nodes,
        vec![event(2, EventType::WorkflowExecutionFailed)]
    );
}

const OTHER_TREE: &str = "00000000-0000-4000-8000-000000000004";

async fn interrupt_history_delete(history: &dyn GoHistoryV2Store, client: &Client) {
    let other = HistoryBranchRequest {
        shard_id: 18,
        tree_id: OTHER_TREE.into(),
        node_id: 1,
        transaction_id: 1,
        data: event(1, EventType::WorkflowExecutionStarted),
        is_new_branch: true,
        ..history_request()
    };
    let large_event = cadence_thrift::history_blob::encode(vec![HistoryEvent {
        event_id: 2,
        event_type: Some(EventType::WorkflowExecutionCompleted),
        workflow_execution_completed_event_attributes: Some(
            WorkflowExecutionCompletedEventAttributes {
                result: vec![255; 1_100_000],
                ..Default::default()
            },
        ),
        ..Default::default()
    }]);
    let large_node = HistoryBranchRequest {
        node_id: 2,
        transaction_id: 2,
        is_new_branch: false,
        data: DataBlob {
            data: large_event.data,
            encoding: "thriftrw".into(),
        },
        ..other.clone()
    };
    history.append_history_nodes(other).await.unwrap();
    history
        .append_history_nodes(large_node.clone())
        .await
        .unwrap();
    history.append_history_nodes(large_node).await.unwrap();

    // Including the existing node 2, cleanup needs two deletion batches.
    for node_id in 3..=101 {
        history
            .append_history_nodes(HistoryBranchRequest {
                node_id,
                transaction_id: node_id + 6,
                data: event(node_id, EventType::WorkflowExecutionCompleted),
                ..history_request()
            })
            .await
            .unwrap();
    }

    // Stop after the durable intent commits but before its first delete batch.
    let pk = format!("history#17#{ALPHA}");
    client
        .put_item()
        .table_name(TEST_TABLE)
        .item("pk", AttributeValue::S(pk))
        .item("sk", AttributeValue::S("delete-intent".into()))
        .item("branch", AttributeValue::S(format!("branch#{BETA}")))
        .item("generation", AttributeValue::S("interrupted-delete".into()))
        .send()
        .await
        .unwrap();
}

async fn recover_history_delete(history: &dyn GoHistoryV2Store, nodes: &dyn HistoryNodeStore) {
    let mut token = Vec::new();
    let mut branches = Vec::new();
    loop {
        let page = history
            .get_all_history_tree_branches(0, 1, token)
            .await
            .unwrap();
        assert!(page.branches.len() <= 1);
        branches.extend(page.branches);
        token = page.next_page_token;
        if token.is_empty() {
            break;
        }
    }
    branches.sort_unstable_by(|a, b| (a.shard_id, &a.branch_id).cmp(&(b.shard_id, &b.branch_id)));
    assert_eq!(branches.len(), 3);
    assert_eq!(branches[1].branch_id, FORK);
    assert_eq!(branches[1].ancestors[0].end_node_id, 2);
    assert_eq!(branches[2].tree_id, OTHER_TREE);
    assert_eq!(branches[2].shard_id, 18);
    assert!(matches!(
        history.get_all_history_tree_branches(0, 1, vec![0]).await,
        Err(PersistenceError::InvalidArgument(_))
    ));

    let root = HistoryBranchRequest {
        page_size: 10,
        ..history_request()
    };
    let survivor = HistoryBranchRequest {
        branch_id: FORK.into(),
        ancestors: branches[1].ancestors.clone(),
        ..root.clone()
    };
    let append = HistoryBranchRequest {
        node_id: 3,
        transaction_id: 9,
        data: event(3, EventType::WorkflowExecutionCompleted),
        ..survivor.clone()
    };
    // A write helps one physical batch, and stays fenced until cleanup commits.
    assert!(matches!(
        history
            .fork_history_branch(survivor.clone(), 4, OTHER_TREE.into())
            .await,
        Err(PersistenceError::ServiceBusy(_))
    ));
    assert_eq!(
        history.get_history_tree(root.clone()).await.unwrap().len(),
        2
    );
    let (appended, forked) = tokio::join!(
        history.append_history_nodes(append),
        history.fork_history_branch(survivor.clone(), 4, OTHER_TREE.into()),
    );
    appended.unwrap();
    let forked = forked.unwrap();
    let branches = history.get_history_tree(root.clone()).await.unwrap();
    assert_eq!(branches.len(), 2);
    assert_eq!(branches[0].branch_id, FORK);
    assert_eq!(branches[1].branch_id, OTHER_TREE);

    let mut request = ReadHistoryBranchRequest {
        branch_token: cadence_persistence::history_branch::encode(
            &cadence_api::types::HistoryBranch {
                tree_id: forked.tree_id.clone(),
                branch_id: forked.branch_id.clone(),
                ancestors: forked
                    .ancestors
                    .iter()
                    .map(|range| cadence_api::types::HistoryBranchRange {
                        branch_id: range.branch_id.clone(),
                        begin_node_id: range.begin_node_id,
                        end_node_id: range.end_node_id,
                    })
                    .collect(),
            },
        ),
        shard_id: forked.shard_id,
        min_event_id: 1,
        max_event_id: 4,
        page_size: 10,
        next_page_token: Vec::new(),
    };
    let mut events = Vec::new();
    loop {
        let page = read_history_branch(nodes, &request).unwrap();
        events.extend(page.events());
        request.next_page_token = page.next_page_token;
        if request.next_page_token.is_empty() {
            break;
        }
    }
    assert_eq!(
        events
            .iter()
            .map(|event| (event.event_id, event.event_type))
            .collect::<Vec<_>>(),
        vec![
            (1, Some(EventType::WorkflowExecutionStarted)),
            (2, Some(EventType::WorkflowExecutionFailed)),
            (3, Some(EventType::WorkflowExecutionCompleted)),
        ]
    );
    assert_eq!(
        history
            .read_history_branch(HistoryBranchRequest {
                max_node_id: 102,
                ..root.clone()
            })
            .await
            .unwrap()
            .nodes,
        vec![event(1, EventType::WorkflowExecutionStarted)]
    );
    assert!(matches!(
        history
            .fork_history_branch(root.clone(), 2, OTHER_TREE.into())
            .await,
        Err(PersistenceError::EntityNotExists(_))
    ));
    history.delete_history_branch(forked).await.unwrap();
    let (first, second) = tokio::join!(
        history.delete_history_branch(survivor.clone()),
        history.delete_history_branch(survivor),
    );
    first.unwrap();
    second.unwrap();
    assert!(history
        .get_history_tree(root.clone())
        .await
        .unwrap()
        .is_empty());
    assert!(history
        .read_history_branch(root)
        .await
        .unwrap()
        .nodes
        .is_empty());
    let remaining = history
        .get_all_history_tree_branches(0, 10, Vec::new())
        .await
        .unwrap();
    assert_eq!(remaining.branches.len(), 1);
    assert_eq!(remaining.branches[0].tree_id, OTHER_TREE);
}

fn read_production_history(nodes: &dyn HistoryNodeStore) {
    let current = nodes
        .select_current_execution(17, Uuid::parse_str(ALPHA).unwrap().into_bytes(), WORKFLOW)
        .unwrap()
        .unwrap();
    assert_eq!(current.run_id, Uuid::parse_str(FORK).unwrap().into_bytes());
    let mut request = ReadHistoryBranchRequest {
        branch_token: cadence_persistence::history_branch::new_token(OTHER_TREE, BETA),
        min_event_id: 1,
        max_event_id: 3,
        page_size: 1,
        next_page_token: Vec::new(),
        shard_id: 18,
    };
    let mut events = Vec::new();
    loop {
        let page = read_history_branch(nodes, &request).unwrap();
        events.extend(page.events());
        request.next_page_token = page.next_page_token;
        if request.next_page_token.is_empty() {
            break;
        }
    }
    assert_eq!(events.len(), 2);
    assert_eq!(
        events[0].event_type,
        Some(EventType::WorkflowExecutionStarted)
    );
    assert_eq!(
        events[1].event_type,
        Some(EventType::WorkflowExecutionCompleted)
    );
    assert_eq!(
        events[1]
            .workflow_execution_completed_event_attributes
            .as_ref()
            .unwrap()
            .result,
        vec![255; 1_100_000]
    );
}

const WORKFLOW: &str = "durable-workflow";
const TRANSFER: HistoryTaskCategory = HistoryTaskCategory {
    category_type: 1,
    category_id: 1,
};
const TIMER: HistoryTaskCategory = HistoryTaskCategory {
    category_type: 2,
    category_id: 2,
};

fn execution(run: &str, next_event_id: i64) -> WorkflowExecutionInfo {
    WorkflowExecutionInfo {
        domain_id: ALPHA.into(),
        workflow_id: WORKFLOW.into(),
        run_id: run.into(),
        create_request_id: format!("create-{run}"),
        next_event_id,
        state: 1,
        ..Default::default()
    }
}

fn task(id: i64) -> Task {
    Task {
        task_id: id,
        visibility_timestamp_unix_nanos: 11,
        task_type: 2,
        data: event(id, EventType::WorkflowExecutionStarted),
    }
}

fn transfer_page(page_size: i32) -> HistoryTaskQuery {
    HistoryTaskQuery {
        shard_id: 17,
        category: TRANSFER,
        min_task_id: 1,
        max_task_id: 500,
        page_size,
        ..Default::default()
    }
}

fn workflow_request() -> WorkflowRequest {
    WorkflowRequest {
        request_id: ALPHA.into(),
        request_type: WORKFLOW_REQUEST_TYPE_SIGNAL,
        ..Default::default()
    }
}

fn create_request() -> CreateWorkflowExecutionRequest {
    CreateWorkflowExecutionRequest {
        shard_id: 17,
        range_id: 2,
        mode: CreateWorkflowMode::BrandNew,
        previous_run_id: String::new(),
        previous_last_write_version: 0,
        new_workflow_snapshot: WorkflowSnapshot {
            execution_info: execution(BETA, 2),
            activity_infos: vec![KeyedBlob {
                key: 1,
                value: event(1, EventType::WorkflowExecutionStarted),
            }],
            activity_heartbeats: [(
                1,
                ActivityHeartbeat {
                    details: vec![7],
                    updated_time_unix_nanos: 11,
                },
            )]
            .into(),
            tasks_by_category: [(TRANSFER, vec![task(1)])].into(),
            workflow_requests: vec![workflow_request()],
            ..Default::default()
        },
        workflow_request_mode: WorkflowRequestMode::New,
        current_timestamp_unix_nanos: 100,
    }
}

#[derive(Debug)]
struct LoseMutationCommitReply {
    receipt_key: String,
    publishing: AtomicBool,
    lost_reply: AtomicBool,
}

impl Intercept for LoseMutationCommitReply {
    fn name(&self) -> &'static str {
        "LoseMutationCommitReply"
    }

    fn read_before_transmit(
        &self,
        context: &BeforeTransmitInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let request = context.request();
        let receipt = self.receipt_key.as_bytes();
        if request
            .body()
            .bytes()
            .is_some_and(|body| body.windows(receipt.len()).any(|window| window == receipt))
        {
            match request.headers().get("x-amz-target") {
                Some("DynamoDB_20120810.TransactWriteItems") => {
                    self.publishing.store(true, Ordering::Relaxed);
                }
                Some("DynamoDB_20120810.GetItem") if self.lost_reply.load(Ordering::Relaxed) => {
                    return Err("injected receipt read failure".into());
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn modify_before_deserialization(
        &self,
        context: &mut BeforeDeserializationInterceptorContextMut<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        if self.publishing.swap(false, Ordering::Relaxed)
            && context.response().status().is_success()
        {
            self.lost_reply.store(true, Ordering::Relaxed);
            return Err("injected lost reply after DynamoDB committed".into());
        }
        Ok(())
    }
}

fn lose_mutation_commit_reply(client: &Client, receipt_key: String) -> DynamoExecutionStore {
    let config = client
        .config()
        .to_builder()
        .retry_config(RetryConfig::standard().with_max_attempts(1))
        .interceptor(LoseMutationCommitReply {
            receipt_key,
            publishing: AtomicBool::new(false),
            lost_reply: AtomicBool::new(false),
        })
        .build();
    DynamoExecutionStore::new(DynamoTable::new(Client::from_conf(config), TEST_TABLE))
}

async fn write_legacy_receipt(client: &Client, shard: i32, request: impl serde::Serialize) {
    let digest: String = openssl::sha::sha256(&serde_json::to_vec(&request).unwrap())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    client
        .put_item()
        .table_name(TEST_TABLE)
        .item("pk", AttributeValue::S(format!("history-write#{shard}")))
        .item("sk", AttributeValue::S(format!("v1#{digest}")))
        .send()
        .await
        .unwrap();
}

async fn verify_mutation_receipts(client: &Client, store: &DynamoExecutionStore) {
    const SHARD: i32 = 18;
    let table = DynamoTable::new(client.clone(), TEST_TABLE);
    let shards = DynamoShardStore::new(table);
    let mut shard_row = ShardRow {
        shard_id: SHARD,
        ..shard(2)
    };
    shards.create_shard(shard_row.clone()).await.unwrap();
    let mut create = create_request();
    create.shard_id = SHARD;
    create.new_workflow_snapshot.tasks_by_category.clear();
    store.create_workflow_execution(create).await.unwrap();

    let mut a = UpdateWorkflowExecutionRequest {
        mutation_id: Uuid::new_v4(),
        shard_id: SHARD,
        range_id: 2,
        mode: UpdateWorkflowMode::UpdateCurrent,
        update_workflow_mutation: WorkflowMutation {
            execution_info: WorkflowExecutionInfo {
                execution_context: vec![1],
                ..execution(BETA, 2)
            },
            condition: 2,
            ..Default::default()
        },
        new_workflow_snapshot: None,
        workflow_request_mode: WorkflowRequestMode::New,
        current_timestamp_unix_nanos: 101,
    };
    let load = || store.get_workflow_execution(SHARD, ALPHA, WORKFLOW, BETA);
    store.update_workflow_execution(a.clone()).await.unwrap();
    assert_eq!(load().await.unwrap().execution_info.execution_context, [1]);

    let mut b = a.clone();
    b.mutation_id = Uuid::new_v4();
    b.update_workflow_mutation.execution_info.execution_context = vec![2];
    store.update_workflow_execution(b.clone()).await.unwrap();
    // Retrying the first operation after B must leave B in place.
    store.update_workflow_execution(a.clone()).await.unwrap();
    assert_eq!(load().await.unwrap().execution_info.execution_context, [2]);
    b.mutation_id = a.mutation_id;
    assert!(matches!(
        store.update_workflow_execution(b).await,
        Err(PersistenceError::InvalidPersistenceRequest(detail))
            if detail.contains("different payload")
    ));

    // Model a pre-upgrade receipt for A, using the v1 request encoding.
    #[derive(serde::Serialize)]
    enum LegacyWrite<'a> {
        Update(&'a UpdateWorkflowExecutionRequest),
    }
    let legacy_request = UpdateWorkflowExecutionRequest {
        current_timestamp_unix_nanos: 0,
        ..a.clone()
    };
    write_legacy_receipt(client, SHARD, LegacyWrite::Update(&legacy_request)).await;
    // The second A is a new operation with identical state, timestamp and condition.
    a.mutation_id = Uuid::new_v4();
    store.update_workflow_execution(a.clone()).await.unwrap();
    let state = load().await.unwrap();
    assert_eq!(state.execution_info.execution_context, [1]);
    assert_eq!(state.execution_info.next_event_id, 2);

    let mut ambiguous = a;
    ambiguous.mutation_id = Uuid::new_v4();
    let buffered = event(2, EventType::WorkflowExecutionSignaled);
    ambiguous.update_workflow_mutation.new_buffered_events = Some(buffered.clone());
    ambiguous.update_workflow_mutation.tasks_by_category = [(TRANSFER, vec![task(5)])].into();
    let fault_store =
        lose_mutation_commit_reply(client, format!("v2#update#{}", ambiguous.mutation_id));
    let error = fault_store
        .update_workflow_execution(ambiguous.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, PersistenceError::Internal(detail) if detail.contains("injected lost reply")),
        "{error:?}"
    );
    assert_eq!(
        load().await.unwrap().buffered_events,
        vec![buffered.clone()]
    );

    shard_row.range_id = 3;
    shards.update_shard(shard_row, 2).await.unwrap();
    assert!(matches!(
        store.update_workflow_execution(ambiguous.clone()).await,
        Err(PersistenceError::ShardOwnershipLost {
            actual_range_id: 3,
            ..
        })
    ));
    ambiguous.range_id = 3;
    ambiguous.current_timestamp_unix_nanos += 1;
    store.update_workflow_execution(ambiguous).await.unwrap();
    assert_eq!(load().await.unwrap().buffered_events, vec![buffered]);
    assert_eq!(
        store
            .get_history_task_page(HistoryTaskQuery {
                shard_id: SHARD,
                ..transfer_page(10)
            })
            .await
            .unwrap()
            .tasks,
        vec![task(5)]
    );
    let pending = client
        .query()
        .table_name(TEST_TABLE)
        .key_condition_expression("pk = :pk")
        .expression_attribute_values(
            ":pk",
            AttributeValue::S(format!("history-task-pending#{SHARD}#1#1")),
        )
        .consistent_read(true)
        .send()
        .await
        .unwrap();
    assert_eq!(pending.items().len(), 1);
}

async fn verify_conflict_reset_receipts(client: &Client, store: &DynamoExecutionStore) {
    const SHARD: i32 = 19;
    let shards = DynamoShardStore::new(DynamoTable::new(client.clone(), TEST_TABLE));
    let mut shard_row = ShardRow {
        shard_id: SHARD,
        ..shard(2)
    };
    shards.create_shard(shard_row.clone()).await.unwrap();
    let mut create = create_request();
    create.shard_id = SHARD;
    create.new_workflow_snapshot.tasks_by_category.clear();
    store.create_workflow_execution(create).await.unwrap();

    let mut a = ConflictResolveWorkflowExecutionRequest {
        mutation_id: Uuid::new_v4(),
        shard_id: SHARD,
        range_id: 2,
        mode: ConflictResolveWorkflowMode::UpdateCurrent,
        reset_workflow_snapshot: WorkflowSnapshot {
            execution_info: WorkflowExecutionInfo {
                execution_context: vec![1],
                ..execution(BETA, 2)
            },
            condition: 2,
            ..Default::default()
        },
        new_workflow_snapshot: None,
        current_workflow_mutation: None,
        workflow_request_mode: WorkflowRequestMode::New,
        current_timestamp_unix_nanos: 101,
    };
    let load = || store.get_workflow_execution(SHARD, ALPHA, WORKFLOW, BETA);
    store
        .conflict_resolve_workflow_execution(a.clone())
        .await
        .unwrap();
    assert_eq!(load().await.unwrap().execution_info.execution_context, [1]);

    let mut b = a.clone();
    b.mutation_id = Uuid::new_v4();
    b.reset_workflow_snapshot.execution_info.execution_context = vec![2];
    store
        .conflict_resolve_workflow_execution(b.clone())
        .await
        .unwrap();
    store
        .conflict_resolve_workflow_execution(a.clone())
        .await
        .unwrap();
    assert_eq!(load().await.unwrap().execution_info.execution_context, [2]);

    #[derive(serde::Serialize)]
    enum LegacyWrite<'a> {
        Resolve(&'a ConflictResolveWorkflowExecutionRequest),
    }
    let legacy_request = ConflictResolveWorkflowExecutionRequest {
        current_timestamp_unix_nanos: 0,
        ..a.clone()
    };
    write_legacy_receipt(client, SHARD, LegacyWrite::Resolve(&legacy_request)).await;

    // A new reset with the exact same snapshot and condition must still apply.
    a.mutation_id = Uuid::new_v4();
    let fault_store = lose_mutation_commit_reply(client, format!("v2#resolve#{}", a.mutation_id));
    let error = fault_store
        .conflict_resolve_workflow_execution(a.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, PersistenceError::Internal(detail) if detail.contains("injected lost reply")),
        "{error:?}"
    );
    let state = load().await.unwrap();
    assert_eq!(state.execution_info.execution_context, [1]);
    assert_eq!(state.execution_info.next_event_id, 2);

    b.mutation_id = Uuid::new_v4();
    store.conflict_resolve_workflow_execution(b).await.unwrap();
    shard_row.range_id = 3;
    shards.update_shard(shard_row, 2).await.unwrap();
    assert!(matches!(
        store.conflict_resolve_workflow_execution(a.clone()).await,
        Err(PersistenceError::ShardOwnershipLost {
            actual_range_id: 3,
            ..
        })
    ));
    a.range_id = 3;
    a.current_timestamp_unix_nanos += 1;
    store.conflict_resolve_workflow_execution(a).await.unwrap();
    assert_eq!(load().await.unwrap().execution_info.execution_context, [2]);
}

async fn write_executions(store: &DynamoExecutionStore) {
    let create = create_request();
    let (first, replay) = tokio::join!(
        store.create_workflow_execution(create.clone()),
        store.create_workflow_execution(create.clone())
    );
    assert_eq!(first.unwrap(), replay.unwrap());
    let mut competing_create = create.clone();
    competing_create
        .new_workflow_snapshot
        .workflow_requests
        .clear();
    competing_create.new_workflow_snapshot.execution_info = execution(FORK, 2);
    assert!(matches!(
        store.create_workflow_execution(competing_create).await,
        Err(PersistenceError::WorkflowAlreadyStarted { run_id, .. }) if run_id == BETA
    ));

    let mut update = UpdateWorkflowExecutionRequest {
        mutation_id: Uuid::new_v4(),
        shard_id: 17,
        range_id: 2,
        mode: UpdateWorkflowMode::UpdateCurrent,
        update_workflow_mutation: WorkflowMutation {
            execution_info: execution(BETA, 3),
            condition: 2,
            delete_activity_infos: vec![1],
            new_buffered_events: Some(event(2, EventType::WorkflowExecutionSignaled)),
            tasks_by_category: [
                (TRANSFER, (2..=131).map(task).collect()),
                (TIMER, vec![task(132), task(133)]),
            ]
            .into(),
            ..Default::default()
        },
        new_workflow_snapshot: None,
        workflow_request_mode: WorkflowRequestMode::New,
        current_timestamp_unix_nanos: 101,
    };
    // JSON represents each byte as three digits plus a separator, so this
    // payload exceeds 4 MiB before staging. It also exceeds one item as raw bytes.
    update
        .update_workflow_mutation
        .execution_info
        .execution_context = vec![255; 1_300_000];
    let mut stale = update.clone();
    stale.range_id = 1;
    assert!(matches!(
        store.update_workflow_execution(stale).await,
        Err(PersistenceError::ShardOwnershipLost {
            actual_range_id: 2,
            ..
        })
    ));
    let mut duplicate = update.clone();
    duplicate.mutation_id = Uuid::new_v4();
    duplicate.update_workflow_mutation.workflow_requests = vec![workflow_request()];
    assert_eq!(
        store.update_workflow_execution(duplicate).await,
        Err(PersistenceError::DuplicateRequest {
            request_type: WORKFLOW_REQUEST_TYPE_SIGNAL,
            run_id: BETA.into(),
        })
    );
    assert_eq!(
        store
            .get_history_task_page(transfer_page(200))
            .await
            .unwrap()
            .tasks,
        vec![task(1)]
    );
    assert_eq!(
        store
            .get_workflow_execution(17, ALPHA, WORKFLOW, BETA)
            .await
            .unwrap()
            .execution_info
            .next_event_id,
        2
    );
    store
        .update_workflow_execution(update.clone())
        .await
        .unwrap();
    update.current_timestamp_unix_nanos += 1;
    store
        .update_workflow_execution(update.clone())
        .await
        .unwrap();

    let mut colliding_task = task(2);
    colliding_task.data.data.push(255);
    let mut task_conflict = update.clone();
    task_conflict.mutation_id = Uuid::new_v4();
    task_conflict.update_workflow_mutation.condition = 3;
    task_conflict.update_workflow_mutation.execution_info = execution(BETA, 4);
    task_conflict.update_workflow_mutation.tasks_by_category =
        [(TRANSFER, vec![colliding_task, task(200)])].into();
    assert!(matches!(
        store.update_workflow_execution(task_conflict).await,
        Err(PersistenceError::ConditionFailed(detail)) if detail.contains("share key")
    ));
    assert_eq!(
        store
            .get_workflow_execution(17, ALPHA, WORKFLOW, BETA)
            .await
            .unwrap()
            .execution_info
            .next_event_id,
        3
    );

    let mut conflict = update;
    conflict.mutation_id = Uuid::new_v4();
    conflict.update_workflow_mutation.execution_info = execution(BETA, 4);
    conflict.update_workflow_mutation.tasks_by_category = [(TRANSFER, vec![task(200)])].into();
    assert!(matches!(
        store.update_workflow_execution(conflict).await,
        Err(PersistenceError::ConditionFailed(_))
    ));

    let mut closed = execution(BETA, 4);
    closed.state = 2;
    closed.close_status = 5;
    closed.execution_context = vec![255; 1_300_000];
    let continue_as_new = UpdateWorkflowExecutionRequest {
        mutation_id: Uuid::new_v4(),
        shard_id: 17,
        range_id: 2,
        mode: UpdateWorkflowMode::UpdateCurrent,
        update_workflow_mutation: WorkflowMutation {
            execution_info: closed,
            condition: 3,
            ..Default::default()
        },
        new_workflow_snapshot: Some(WorkflowSnapshot {
            execution_info: execution(FORK, 2),
            tasks_by_category: [(TRANSFER, vec![task(134)])].into(),
            ..Default::default()
        }),
        workflow_request_mode: WorkflowRequestMode::New,
        current_timestamp_unix_nanos: 103,
    };
    store
        .update_workflow_execution(continue_as_new)
        .await
        .unwrap();
    store
        .complete_history_task(17, TRANSFER, 0, 1)
        .await
        .unwrap();
    let tasks = standalone_tasks();
    store.create_history_tasks(tasks).await.unwrap();
}

fn standalone_tasks() -> CreateHistoryTasksRequest {
    CreateHistoryTasksRequest {
        shard_id: 17,
        range_id: 2,
        current_timestamp_unix_nanos: 104,
        tasks_by_category: [(TIMER, vec![task(135)])].into(),
    }
}

async fn read_executions(store: &DynamoExecutionStore) {
    let replay = store
        .create_workflow_execution(create_request())
        .await
        .unwrap();
    assert_eq!(replay.run_id, BETA);
    assert_eq!(
        store
            .get_current_execution(17, ALPHA, WORKFLOW)
            .await
            .unwrap()
            .run_id,
        FORK
    );
    let state = store
        .get_workflow_execution(17, ALPHA, WORKFLOW, BETA)
        .await
        .unwrap();
    assert_eq!(state.execution_info.next_event_id, 4);
    assert_eq!(state.execution_info.close_status, 5);
    assert_eq!(state.execution_info.execution_context, vec![255; 1_300_000]);
    assert_eq!(
        state.buffered_events,
        vec![event(2, EventType::WorkflowExecutionSignaled)]
    );
    assert!(state.activity_infos.is_empty());
    assert!(state.activity_heartbeats.is_empty());
    assert!(state.tasks_by_category.is_empty());

    let first = store
        .get_history_task_page(transfer_page(100))
        .await
        .unwrap();
    assert_eq!(first.tasks, (2..=101).map(task).collect::<Vec<_>>());
    let second = store
        .get_history_task_page(HistoryTaskQuery {
            next_page_token: first.next_page_token,
            ..transfer_page(100)
        })
        .await
        .unwrap();
    assert_eq!(
        second.tasks,
        (102..=131).chain([134]).map(task).collect::<Vec<_>>()
    );
    assert!(second.next_page_token.is_empty());
    let timers = store
        .get_history_task_page(HistoryTaskQuery {
            category: TIMER,
            min_timestamp_unix_nanos: 11,
            max_timestamp_unix_nanos: 12,
            ..transfer_page(100)
        })
        .await
        .unwrap();
    assert_eq!(timers.tasks, vec![task(132), task(133), task(135)]);
    let tasks = standalone_tasks();
    store.create_history_tasks(tasks).await.unwrap();

    let reset = ConflictResolveWorkflowExecutionRequest {
        mutation_id: Uuid::new_v4(),
        shard_id: 17,
        range_id: 2,
        mode: ConflictResolveWorkflowMode::UpdateCurrent,
        reset_workflow_snapshot: WorkflowSnapshot {
            execution_info: execution(FORK, 3),
            condition: 2,
            ..Default::default()
        },
        new_workflow_snapshot: None,
        current_workflow_mutation: None,
        workflow_request_mode: WorkflowRequestMode::Replicated,
        current_timestamp_unix_nanos: 104,
    };
    store
        .conflict_resolve_workflow_execution(reset.clone())
        .await
        .unwrap();
    store
        .conflict_resolve_workflow_execution(reset)
        .await
        .unwrap();
    assert_eq!(
        store
            .get_workflow_execution(17, ALPHA, WORKFLOW, FORK)
            .await
            .unwrap()
            .execution_info
            .next_event_id,
        3
    );
}

const TYPED_TASK_ID: i64 = 600;
const TIMER_TIME: i64 = 1_000_000_000;

fn typed_transfer() -> TransferTask {
    TransferTask {
        domain_id: ALPHA.into(),
        workflow_id: WORKFLOW.into(),
        run_id: FORK.into(),
        task_id: TYPED_TASK_ID,
        task_type: 2,
        target_domain_id: ALPHA.into(),
        target_run_id: FORK.into(),
        task_list: "durable".into(),
        ..Default::default()
    }
}

fn typed_replication(id: i64) -> ReplicationTask {
    ReplicationTask {
        domain_id: ALPHA.into(),
        workflow_id: WORKFLOW.into(),
        run_id: FORK.into(),
        task_id: id,
        task_type: 1,
        event_store_version: 2,
        new_run_event_store_version: 2,
        branch_token: vec![19; 24],
        ..Default::default()
    }
}

async fn write_production_tasks(store: &dyn GoExecutionStore) {
    let transfer = typed_transfer();
    store
        .create_transfer_tasks(17, vec![transfer.clone()])
        .await
        .unwrap();
    for target in ["active", "standby"] {
        store
            .create_cross_cluster_tasks(
                17,
                vec![CrossClusterTask {
                    transfer_task: transfer.clone(),
                    target_cluster: target.into(),
                }],
            )
            .await
            .unwrap();
    }
    let timers = [TYPED_TASK_ID, TYPED_TASK_ID + 1, TYPED_TASK_ID + 2].map(|task_id| TimerTask {
        domain_id: ALPHA.into(),
        workflow_id: WORKFLOW.into(),
        run_id: FORK.into(),
        visibility_timestamp_unix_nanos: TIMER_TIME,
        task_id,
        task_type: 3,
        ..Default::default()
    });
    store.create_timer_tasks(17, timers.to_vec()).await.unwrap();
    store
        .complete_timer_task(17, TIMER_TIME, TYPED_TASK_ID)
        .await
        .unwrap();
    store
        .create_replication_tasks(17, vec![typed_replication(TYPED_TASK_ID)])
        .await
        .unwrap();
    for id in [TYPED_TASK_ID, TYPED_TASK_ID + 1] {
        store
            .put_replication_task_to_dlq(17, "standby".into(), typed_replication(id))
            .await
            .unwrap();
    }
    store
        .delete_current_workflow_execution(17, ALPHA.into(), WORKFLOW.into(), BETA.into())
        .await
        .unwrap();
    assert_eq!(
        store
            .get_current_execution(17, ALPHA.into(), WORKFLOW.into())
            .await
            .unwrap()
            .run_id,
        FORK
    );
}

async fn read_production_tasks(store: &dyn GoExecutionStore) {
    let transfer = typed_transfer();
    let tasks = store
        .get_transfer_tasks(17, TYPED_TASK_ID, TYPED_TASK_ID + 1, 10)
        .await
        .unwrap();
    assert_eq!(tasks, vec![transfer.clone()]);
    assert_eq!(
        store
            .get_cross_cluster_tasks(17, TYPED_TASK_ID, TYPED_TASK_ID + 1, 10)
            .await
            .unwrap(),
        vec![CrossClusterTask {
            transfer_task: transfer.clone(),
            target_cluster: "standby".into()
        }]
    );
    store
        .complete_cross_cluster_task(17, TYPED_TASK_ID)
        .await
        .unwrap();
    assert!(store
        .get_cross_cluster_tasks(17, TYPED_TASK_ID, TYPED_TASK_ID + 1, 10)
        .await
        .unwrap()
        .is_empty());

    let (first, token) = store
        .select_timer_tasks_page(17, TIMER_TIME, TIMER_TIME + 1, 1, Vec::new())
        .await
        .unwrap();
    assert_eq!(first[0].task_id, TYPED_TASK_ID + 1);
    assert_eq!(first[0].visibility_timestamp_unix_nanos, TIMER_TIME);
    assert!(!token.is_empty());
    let (second, _) = store
        .select_timer_tasks_page(17, TIMER_TIME, TIMER_TIME + 1, 1, token)
        .await
        .unwrap();
    assert_eq!(second[0].task_id, TYPED_TASK_ID + 2);
    store
        .complete_history_task_batch(17, TIMER, vec![(TYPED_TASK_ID + 1, TIMER_TIME); 2])
        .await
        .unwrap();
    assert_eq!(
        store
            .range_complete_history_task_page(HistoryTaskQuery {
                shard_id: 17,
                category: TIMER,
                min_timestamp_unix_nanos: TIMER_TIME,
                max_timestamp_unix_nanos: TIMER_TIME + 1,
                page_size: 1,
                ..Default::default()
            })
            .await
            .unwrap(),
        1
    );
    assert!(store
        .select_timer_tasks(17, TIMER_TIME, TIMER_TIME + 1, 10)
        .await
        .unwrap()
        .is_empty());
    store
        .complete_transfer_task(17, TYPED_TASK_ID)
        .await
        .unwrap();
    store
        .create_transfer_tasks(17, vec![transfer])
        .await
        .unwrap();
    assert!(store
        .get_transfer_tasks(17, TYPED_TASK_ID, TYPED_TASK_ID + 1, 10)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .get_replication_tasks(17, TYPED_TASK_ID, TYPED_TASK_ID + 1, 10)
            .await
            .unwrap(),
        vec![typed_replication(TYPED_TASK_ID)]
    );
    store
        .complete_replication_task(17, TYPED_TASK_ID)
        .await
        .unwrap();

    let query = ReplicationDlqQuery {
        shard_id: 17,
        source_cluster: "standby".into(),
        read_level: TYPED_TASK_ID,
        max_read_level: TYPED_TASK_ID + 2,
        page_size: 1,
        ..Default::default()
    };
    assert_eq!(
        store
            .get_replication_dlq_size(17, "standby".into())
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .get_replication_dlq_size(17, "active".into())
            .await
            .unwrap(),
        0
    );
    let first = store.get_replication_dlq_page(query.clone()).await.unwrap();
    assert_eq!(first.tasks, vec![typed_replication(TYPED_TASK_ID)]);
    let second = store
        .get_replication_dlq_page(ReplicationDlqQuery {
            next_page_token: first.next_page_token,
            ..query
        })
        .await
        .unwrap();
    assert_eq!(second.tasks, vec![typed_replication(TYPED_TASK_ID + 1)]);
    assert_eq!(
        store
            .range_delete_replication_dlq_page(
                17,
                "standby".into(),
                TYPED_TASK_ID,
                TYPED_TASK_ID + 1,
                1
            )
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .get_replication_dlq_size(17, "standby".into())
            .await
            .unwrap(),
        1
    );
}

async fn read_and_delete_production_executions(store: &dyn GoExecutionStore) {
    let mut filter = ExecutionListFilter {
        shard_id: 17,
        domain_id: ALPHA.into(),
        workflow_id: Some(WORKFLOW.into()),
        page_size: 1,
        ..Default::default()
    };
    let mut runs = Vec::new();
    loop {
        let page = store
            .list_concrete_executions(filter.clone())
            .await
            .unwrap();
        assert!(page.executions.len() <= 1);
        runs.extend(
            page.executions
                .into_iter()
                .map(|state| state.execution_info.run_id),
        );
        filter.next_page_token = page.next_page_token;
        if filter.next_page_token.is_empty() {
            break;
        }
    }
    runs.sort_unstable();
    assert_eq!(runs, vec![BETA, FORK]);
    store
        .delete_workflow_execution(17, ALPHA.into(), WORKFLOW.into(), FORK.into())
        .await
        .unwrap();
    assert!(!store
        .is_workflow_execution_exists(17, ALPHA.into(), WORKFLOW.into(), FORK.into())
        .await
        .unwrap());
    let page = store.list_current_executions(filter).await.unwrap();
    assert_eq!(page.executions[0].execution_info.run_id, FORK);
    assert_eq!(page.executions[0].execution_info.workflow_id, WORKFLOW);
    assert_eq!(page.executions[0].execution_info.domain_id, ALPHA);
    store
        .delete_current_workflow_execution(17, ALPHA.into(), WORKFLOW.into(), FORK.into())
        .await
        .unwrap();
    assert!(matches!(
        store
            .get_current_execution(17, ALPHA.into(), WORKFLOW.into())
            .await,
        Err(PersistenceError::EntityNotExists(_))
    ));
}

const TEST_TABLE: &str = "cadence-rust-restart";
const INTERRUPTED_STAGE: &str = "history-stage#interrupted-test";

async fn leave_interrupted_stage(client: &Client) {
    let stage = || AttributeValue::S(INTERRUPTED_STAGE.into());
    client
        .put_item()
        .table_name(TEST_TABLE)
        .item("pk", stage())
        .item("sk", AttributeValue::S("guard".into()))
        .item("phase", AttributeValue::S("staging".into()))
        .item("opened", AttributeValue::N("1".into()))
        .send()
        .await
        .unwrap();
    client
        .put_item()
        .table_name(TEST_TABLE)
        .item("pk", stage())
        .item("sk", AttributeValue::S("chunk#0000#0000".into()))
        .item(
            "data",
            AttributeValue::B(aws_sdk_dynamodb::primitives::Blob::new(b"orphan")),
        )
        .send()
        .await
        .unwrap();
}

async fn reap_interrupted_stage(store: &DynamoExecutionStore, client: &Client) {
    store.reap_expired_stages(2).await.unwrap();
    store.reap_expired_stages(2).await.unwrap();
    for sk in ["guard", "chunk#0000#0000"] {
        assert!(client
            .get_item()
            .table_name(TEST_TABLE)
            .consistent_read(true)
            .key("pk", AttributeValue::S(INTERRUPTED_STAGE.into()))
            .key("sk", AttributeValue::S(sk.into()))
            .send()
            .await
            .unwrap()
            .item()
            .is_none());
    }
}

fn matching_key() -> TaskListKeyBytes {
    TaskListKeyBytes {
        domain_id: ALPHA.parse().unwrap(),
        name: b"matching-\xff".as_slice().into(),
        task_type: 0,
    }
}

fn matching_task(id: i64, size: usize) -> AllocatedTaskBytes {
    let mut workflow_id = vec![0xff; size + 1];
    workflow_id.extend_from_slice(&id.to_be_bytes());
    AllocatedTaskBytes {
        task_id: id,
        data: TaskDataBytes {
            workflow_id: workflow_id.into(),
            run_id: Some(Uuid::nil().as_bytes().to_vec()),
            schedule_id: id,
            expiry_nanos: 1,
            created_nanos: 2,
            ..Default::default()
        },
    }
}

async fn leave_matching_stage(client: &Client) {
    let string = |value: &str| AttributeValue::S(value.into());
    let number = |value: i64| AttributeValue::N(value.to_string());
    let keys = |pk: &str, sk: &str| {
        std::collections::HashMap::from([("pk".into(), string(pk)), ("sk".into(), string(sk))])
    };
    let queue = matching_key();
    let mut identity = queue.domain_id.as_bytes().to_vec();
    identity.extend_from_slice(&queue.task_type.to_be_bytes());
    identity.extend_from_slice(queue.name.as_bytes());
    let digest: String = openssl::sha::sha256(&identity)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let task = keys(&format!("matching#{digest}"), "task#8000000000000079");
    let mut row = task.clone();
    row.insert("stage".into(), string("interrupted-fixture"));
    row.insert("task_id".into(), number(121));
    let mut guard = keys("matching-stages", "interrupted-fixture");
    guard.insert("phase".into(), string("pending"));
    guard.insert("created".into(), number(1));
    let mut refs = keys("matching-stage#interrupted-fixture", "0000000000000000");
    refs.insert(
        "rows".into(),
        AttributeValue::L(vec![AttributeValue::M(task)]),
    );
    for item in [guard, row, refs] {
        client
            .put_item()
            .table_name(TEST_TABLE)
            .set_item(Some(item))
            .send()
            .await
            .unwrap();
    }
}

async fn write_matching(store: &DynamoMatchingTaskStore) {
    let key = matching_key();
    assert_eq!(
        MatchingTaskStoreBytes::lease(store, &key, 0, 0, 1)
            .unwrap()
            .range_id,
        1
    );
    let (a, b) = tokio::join!(
        tokio::task::spawn_blocking({
            let (store, key) = (store.clone(), key.clone());
            move || MatchingTaskStoreBytes::lease(&store, &key, 0, 1, 2)
        }),
        tokio::task::spawn_blocking({
            let (store, key) = (store.clone(), key.clone());
            move || MatchingTaskStoreBytes::lease(&store, &key, 0, 1, 2)
        }),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_ne!(a.is_ok(), b.is_ok());
    assert!(matches!(
        a.and(b),
        Err(MatchingTaskStoreBytesError::ConditionFailed { .. })
    ));
    let inputs = (1..=105)
        .map(|id| matching_task(id, if id <= 15 { 300_000 } else { 0 }))
        .collect::<Vec<_>>();
    let batch = inputs
        .iter()
        .map(|task| (key.domain_id, task))
        .collect::<Vec<_>>();
    assert!(matches!(
        MatchingTaskStoreBytes::create_tasks_with_domains(store, &key, 1, 4, &batch[..1]),
        Err(MatchingTaskStoreBytesError::ConditionFailed { .. })
    ));
    MatchingTaskStoreBytes::create_tasks_with_domains(store, &key, 2, 4, &batch).unwrap();
    let first = MatchingTaskStoreBytes::get_tasks(store, &key, 0, 105, 10).unwrap();
    assert_eq!(first, inputs[..10]);
    let other = matching_task(120, 0);
    let (a, b) = tokio::join!(
        tokio::task::spawn_blocking({
            let (store, key, other) = (store.clone(), key.clone(), other.clone());
            move || {
                MatchingTaskStoreBytes::create_tasks_with_domains(
                    &store,
                    &key,
                    2,
                    5,
                    &[(key.domain_id, &other)],
                )
            }
        }),
        tokio::task::spawn_blocking({
            let (store, key, other) = (store.clone(), key.clone(), other.clone());
            move || {
                MatchingTaskStoreBytes::create_tasks_with_domains(
                    &store,
                    &key,
                    2,
                    7,
                    &[(key.domain_id, &other)],
                )
            }
        }),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert!(a.is_ok() || b.is_ok());
    for error in [a, b].into_iter().filter_map(Result::err) {
        assert!(error.is_transient(), "{error}");
    }
    MatchingTaskStoreBytes::create_tasks_with_domains(
        store,
        &key,
        2,
        9,
        &[(key.domain_id, &other)],
    )
    .unwrap();
    let conflict = matching_task(105, 1);
    let other_domain = Uuid::max();
    let lower = TaskListKeyBytes {
        domain_id: other_domain,
        ..key.clone()
    };
    let negative = (-16..0).map(|id| matching_task(id, 0)).collect::<Vec<_>>();
    let mut conflicting = negative
        .iter()
        .map(|task| (key.domain_id, task))
        .collect::<Vec<_>>();
    conflicting.push((key.domain_id, &conflict));
    assert!(
        MatchingTaskStoreBytes::create_tasks_with_domains(store, &key, 2, 9, &conflicting).is_err()
    );
    assert_eq!(
        MatchingTaskStoreBytes::task_list_size(store, &key, i64::MIN).unwrap(),
        106
    );
    assert_eq!(
        MatchingTaskStoreBytes::task_list_size(store, &lower, i64::MIN).unwrap(),
        0
    );
    assert_eq!(
        MatchingTaskStoreBytes::complete_tasks_less_than(store, &key, 50, 5).unwrap(),
        5
    );
    MatchingTaskStoreBytes::complete_task(store, &key, 6).unwrap();
    MatchingTaskStoreBytes::create_tasks_with_domains(store, &key, 2, 12, &batch).unwrap();
    assert_eq!(
        MatchingTaskStoreBytes::task_list_size(store, &key, i64::MIN).unwrap(),
        100
    );

    let legacy_key = TaskListKey {
        domain_id: key.domain_id,
        name: "matching-utf8".into(),
        task_type: 1,
    };
    let lease = MatchingTaskStore::lease(store, &legacy_key, 1, 0, 1).unwrap();
    MatchingTaskStore::update_task_list(
        store,
        &legacy_key,
        lease.range_id,
        TaskListData {
            ack_level: 49,
            kind: 1,
            ..Default::default()
        },
        19,
    )
    .unwrap();
    let task = AllocatedTask {
        task_id: 50,
        data: TaskData {
            workflow_id: "cross-domain".into(),
            ..Default::default()
        },
    };
    MatchingTaskStore::create_tasks_with_domains(
        store,
        &legacy_key,
        1,
        20,
        &[(other_domain, &task)],
    )
    .unwrap();
    assert!(MatchingTaskStore::get_tasks(store, &legacy_key, 0, 100, 10)
        .unwrap()
        .is_empty());
    let orphan_key = TaskListKey {
        domain_id: other_domain,
        ..legacy_key.clone()
    };
    assert_eq!(
        MatchingTaskStore::get_tasks(store, &orphan_key, 0, 100, 10).unwrap(),
        vec![task]
    );
    let orphans = MatchingTaskStore::get_orphan_tasks(store, 2).unwrap();
    assert_eq!(orphans.len(), 1);
    assert_eq!(orphans[0].key, orphan_key);
    assert_eq!(orphans[0].task_id, 50);
}

fn read_matching(store: &DynamoMatchingTaskStore) {
    let key = matching_key();
    let rows = MatchingTaskStoreBytes::get_tasks(store, &key, 0, 200, 200).unwrap();
    assert_eq!(
        rows.iter().map(|task| task.task_id).collect::<Vec<_>>(),
        (7..=105).chain([120]).collect::<Vec<_>>()
    );
    assert_eq!(rows[0], matching_task(7, 300_000));
    assert_eq!(
        MatchingTaskStoreBytes::lease(store, &key, 0, 0, 21)
            .unwrap()
            .range_id,
        3
    );
    let task = matching_task(121, 0);
    assert!(matches!(
        MatchingTaskStoreBytes::create_tasks_with_domains(
            store,
            &key,
            2,
            21,
            &[(key.domain_id, &task)]
        ),
        Err(MatchingTaskStoreBytesError::ConditionFailed { .. })
    ));
    assert!(MatchingTaskStoreBytes::delete_task_list(store, &key, 2).is_err());
    MatchingTaskStoreBytes::delete_task_list(store, &key, 3).unwrap();
    assert_eq!(
        MatchingTaskStoreBytes::lease(store, &key, 0, 0, 22)
            .unwrap()
            .range_id,
        4
    );
    assert!(
        MatchingTaskStoreBytes::update_task_list(store, &key, 3, Default::default(), 23).is_err()
    );
    store.reap_expired_stages(2).unwrap();
    store.reap_expired_stages(2).unwrap();
    MatchingTaskStoreBytes::create_tasks_with_domains(
        store,
        &key,
        4,
        23,
        &[(key.domain_id, &task)],
    )
    .unwrap();
    assert_eq!(
        MatchingTaskStoreBytes::get_tasks(store, &key, 120, 200, 2).unwrap(),
        vec![task]
    );
    let legacy_key = TaskListKey {
        domain_id: key.domain_id,
        name: "matching-utf8".into(),
        task_type: 1,
    };
    let list = MatchingTaskStore::get_task_list(store, &legacy_key).unwrap();
    assert_eq!(list.data.ack_level, 49);
    assert_eq!(list.data.last_updated_nanos, 19);
    assert_eq!(list.data.expiry_nanos, 86_400_000_000_019);
    let page = MatchingTaskStore::list_task_list(store, 1, None).unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].key, legacy_key);
    let orphan_key = TaskListKey {
        domain_id: Uuid::max(),
        ..legacy_key
    };
    MatchingTaskStore::complete_task(store, &orphan_key, 50).unwrap();
    MatchingTaskStore::complete_task(store, &orphan_key, 50).unwrap();
    assert!(MatchingTaskStore::get_orphan_tasks(store, 2)
        .unwrap()
        .is_empty());
    assert!(matches!(
        MatchingTaskStore::get_task_list(store, &orphan_key),
        Err(MatchingTaskStoreError::NotFound)
    ));
}

fn audit_log(event: &str, nanos: i64) -> DomainAuditLog {
    DomainAuditLog {
        event_id: event.into(),
        domain_id: BETA.into(),
        operation_type: 5,
        created_time_nanos: nanos,
        last_updated_time_nanos: nanos,
        identity: "fixture".into(),
        identity_type: "service".into(),
        comment: "persisted failover".into(),
        state_before: GoDomainBlob {
            data: vec![0, 255],
            encoding: "thriftrw".into(),
        },
        state_after: GoDomainBlob {
            data: vec![255, 0],
            encoding: "thriftrw".into(),
        },
    }
}

fn write_audit(domains: &DynamoDomainStore) {
    assert!(domains.supports_domain_audit_log());
    let log = audit_log(ALPHA, 12);
    domains.create_domain_audit_log(&log, 0).unwrap();
    domains
        .create_domain_audit_log(&audit_log(BETA, 12), 600)
        .unwrap();
    let mut changed = log;
    changed.comment = "updated".into();
    domains.create_domain_audit_log(&changed, 0).unwrap();
    domains
        .create_domain_audit_log(&audit_log(FORK, 6), 0)
        .unwrap();
}

fn read_audit(domains: &DynamoDomainStore) {
    let page = domains.get_domain_audit_logs(BETA, 5, 1, None).unwrap();
    assert_eq!(page.logs[0].event_id, ALPHA);
    assert_eq!(page.logs[0].comment, "updated");
    assert_eq!(page.logs[0].state_before.data, vec![0, 255]);
    let page = domains
        .get_domain_audit_logs(BETA, 5, 2, page.next_page_token.as_deref())
        .unwrap();
    assert_eq!(page.logs, vec![audit_log(BETA, 12), audit_log(FORK, 6)]);
}

async fn write_semaphore(table: &DynamoTable) {
    let store = DynamoSemaphoreStore::new(table.clone());
    let (domain, name, owner) = semaphore_identity();
    store.create_semaphore(&domain, &name, 2, 2).await.unwrap();
    let (one, two) = tokio::join!(
        store.grant_semaphore_token(&domain, &name, 0, 1, &owner),
        store.grant_semaphore_token(&domain, &name, 0, 2, &owner),
    );
    assert!(matches!(
        (one.unwrap(), two.unwrap()),
        (GrantOutcome::Applied, GrantOutcome::AlreadyHeld(1))
            | (GrantOutcome::AlreadyHeld(2), GrantOutcome::Applied)
    ));
}

async fn read_semaphore(table: &DynamoTable) {
    let store = DynamoSemaphoreStore::new(table.clone());
    let (domain, name, owner) = semaphore_identity();
    let token = store
        .get_semaphore_ownership_by_owner(&domain, &name, 0, &owner)
        .await
        .unwrap();
    assert_eq!(
        store
            .get_semaphore_ownership_by_token(&domain, &name, 0, token)
            .await
            .unwrap(),
        owner
    );
    let page = store
        .scan_semaphore_bucket(&domain, &name, 0, 2, None)
        .await
        .unwrap();
    let page = store
        .scan_semaphore_bucket(&domain, &name, 0, 2, page.next_page_token.as_deref())
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 1);
    assert!(!store
        .release_semaphore_token(&domain, &name, 0, token, &"other".into())
        .await
        .unwrap());
    assert!(store
        .release_semaphore_token(&domain, &name, 0, token, &owner)
        .await
        .unwrap());
    assert!(store
        .get_semaphore_ownership_by_token(&domain, &name, 0, token)
        .await
        .unwrap()
        .as_bytes()
        .is_empty());
}

fn waiter_bucket() -> SemaphoreTaskBucket {
    SemaphoreTaskBucket {
        domain_id: ALPHA.into(),
        semaphore_name: "waiter".into(),
        bucket: 0,
    }
}

fn waiter(task_id: i64) -> SemaphoreTask {
    SemaphoreTask {
        task_id,
        workflow_id: "workflow".into(),
        run_id: BETA.into(),
        hold_id: 9,
        acquire_deadline: None,
        created_time: None,
    }
}

async fn write_waiters(table: &DynamoTable) {
    let store = DynamoSemaphoreTaskStore::new(table.clone());
    let bucket = waiter_bucket();
    let (one, two) = tokio::join!(
        store.claim_bucket(&bucket, 0),
        store.claim_bucket(&bucket, 0)
    );
    assert!(one.is_ok() || two.is_ok());
    let current = store.get_bucket_state(&bucket).await.unwrap().range_id;
    let current = store.claim_bucket(&bucket, current).await.unwrap().range_id;
    let tasks: Vec<_> = (1..=100).map(waiter).collect();
    assert!(matches!(
        store.create_tasks(&bucket, current - 1, &tasks).await,
        Err(SemaphoreTaskError::ConditionFailed(_))
    ));
    assert_eq!(store.get_tasks_count(&bucket, 0).await.unwrap(), 0);
    store.create_tasks(&bucket, current, &tasks).await.unwrap();
    store
        .update_bucket_state(&bucket, current, 31)
        .await
        .unwrap();
    store.range_complete_tasks(&bucket, 0, 31).await.unwrap();
}

async fn read_waiters(table: &DynamoTable) {
    let store = DynamoSemaphoreTaskStore::new(table.clone());
    let bucket = waiter_bucket();
    assert_eq!(store.get_bucket_state(&bucket).await.unwrap().ack_level, 31);
    assert_eq!(store.get_tasks_count(&bucket, 0).await.unwrap(), 69);
    assert_eq!(
        store.get_tasks(&bucket, 31, 40, 3).await.unwrap(),
        (32..=34).map(waiter).collect::<Vec<_>>()
    );
    assert_eq!(
        store.get_tasks(&bucket, 99, 100, 10).await.unwrap(),
        vec![waiter(100)]
    );
}

fn semaphore_identity() -> (GoString, GoString, GoString) {
    (ALPHA.into(), vec![0, 255].into(), vec![255, 0].into())
}

async fn write_domain_replication(domains: &DynamoDomainStore) {
    let mut pending = tokio::task::JoinSet::new();
    for payload in [vec![0, 255], vec![255, 0], vec![1], vec![2]] {
        let domains = domains.clone();
        pending.spawn_blocking(move || domains.enqueue_domain_replication_message(payload));
    }
    let mut ids = Vec::new();
    while let Some(result) = pending.join_next().await {
        ids.push(result.unwrap().unwrap());
    }
    ids.sort_unstable();
    assert_eq!(ids, vec![0, 1, 2, 3]);
    domains
        .update_domain_replication_ack_level("remote".into(), 3)
        .unwrap();
    domains
        .update_domain_replication_ack_level("remote".into(), 1)
        .unwrap();
    domains
        .delete_domain_replication_messages_before(3)
        .unwrap();

    assert_eq!(
        domains
            .enqueue_domain_replication_dlq_message(vec![0, 255])
            .unwrap(),
        0
    );
    assert_eq!(
        domains
            .enqueue_domain_replication_dlq_message(vec![255, 0])
            .unwrap(),
        1
    );
    domains
        .update_domain_replication_dlq_ack_level("remote".into(), 0)
        .unwrap();
}

fn read_domain_replication(domains: &DynamoDomainStore) {
    let rows = domains.read_domain_replication_messages(-1, 20).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, 3);
    assert_eq!(
        domains.get_domain_replication_ack_levels().unwrap()["remote"],
        3
    );
    assert_eq!(
        domains.enqueue_domain_replication_message(vec![1]).unwrap(),
        4
    );
    assert_eq!(
        domains.get_domain_replication_dlq_ack_levels().unwrap()["remote"],
        0
    );
    let (page, token) = domains
        .read_domain_replication_dlq_page(-1, 1, 1, &[])
        .unwrap();
    assert_eq!(page[0].payload, vec![0, 255]);
    let (page, _) = domains
        .read_domain_replication_dlq_page(-1, 1, 1, &token)
        .unwrap();
    assert_eq!(page[0].payload, vec![255, 0]);
    assert_eq!(domains.domain_replication_dlq_size().unwrap(), 2);
    domains.delete_domain_replication_dlq_range(0, 1).unwrap();
    assert_eq!(domains.domain_replication_dlq_size().unwrap(), 1);
    assert_eq!(
        domains
            .enqueue_domain_replication_dlq_message(vec![1])
            .unwrap(),
        1
    );
}

async fn write_visibility(table: &DynamoTable) {
    let visibility = DynamoVisibilityStore::new(table.clone()).unwrap();
    let row = VisibilityRow {
        run_id: ALPHA.into(),
        workflow_id: "visibility-workflow".into(),
        start_time_us: 12,
        memo: vec![0, 255],
        encoding: "thriftrw".into(),
        ..Default::default()
    };
    let ttl = Duration::from_secs(600);
    visibility
        .record_started(BETA, row.clone(), ttl)
        .await
        .unwrap();
    let closed = VisibilityRow {
        close_time_us: Some(15),
        close_status: Some(0),
        history_length: Some(6),
        ..row.clone()
    };
    visibility
        .record_closed(BETA, closed.clone(), ttl)
        .await
        .unwrap();
    visibility.record_started(BETA, row, ttl).await.unwrap();
    visibility
        .record_closed(
            BETA,
            VisibilityRow {
                run_id: BETA.into(),
                ..closed.clone()
            },
            ttl,
        )
        .await
        .unwrap();
    visibility
        .record_closed(
            BETA,
            VisibilityRow {
                run_id: FORK.into(),
                ..closed
            },
            Duration::ZERO,
        )
        .await
        .unwrap();
}

fn read_visibility(table: &DynamoTable) {
    let visibility = DynamoVisibilityStore::new(table.clone()).unwrap();
    let filter = VisibilityFilter {
        domain_id: BETA.into(),
        closed: true,
        max_start_time_us: 12,
        min_start_time_us: 0,
        page_size: 1,
        ..Default::default()
    };
    let first = visibility.select(&filter).unwrap();
    assert_eq!(first[0].run_id, ALPHA);
    assert_eq!(first[0].memo, vec![0, 255]);
    let second = visibility
        .select(&VisibilityFilter {
            run_id: ALPHA.into(),
            ..filter.clone()
        })
        .unwrap();
    assert_eq!(second[0].run_id, BETA);
    assert!(visibility
        .select(&VisibilityFilter {
            run_id: BETA.into(),
            ..filter.clone()
        })
        .unwrap()
        .is_empty());
    assert!(visibility
        .select(&VisibilityFilter {
            closed: false,
            ..filter
        })
        .unwrap()
        .is_empty());
    assert_eq!(
        visibility.get_closed(BETA, ALPHA).unwrap().unwrap(),
        first[0]
    );
    visibility.admin_delete(BETA, ALPHA).unwrap();
    assert!(visibility.get_closed(BETA, ALPHA).unwrap().is_none());
}

const DLQ_PARTITION: DlqPartition<'static> = DlqPartition {
    shard_id: 17,
    domain_id: BETA,
    scope: "zone",
    name: "west",
    category: 1,
};
const GO_ZERO: DlqKey = DlqKey {
    scheduled_nanos: None,
    task_id: 5,
};
const EPOCH: DlqKey = DlqKey {
    scheduled_nanos: Some(0),
    task_id: 5,
};

async fn write_history_dlq(table: &DynamoTable) {
    let store = DynamoHistoryTaskDlqStore::new(table.clone());
    for key in [EPOCH, GO_ZERO] {
        store
            .insert_task(
                DLQ_PARTITION,
                DlqTaskWrite {
                    task: DlqTask {
                        key,
                        payload: DataBlob {
                            data: vec![255, 0],
                            encoding: "thriftrw".into(),
                        },
                    },
                    workflow_id: "dlq-workflow",
                    run_id: ALPHA,
                    version: 1,
                },
            )
            .await
            .unwrap();
    }
    store.write_ack(DLQ_PARTITION, GO_ZERO, true).await.unwrap();
    store.write_ack(DLQ_PARTITION, EPOCH, true).await.unwrap();
}

async fn read_history_dlq(table: &DynamoTable) {
    let store = DynamoHistoryTaskDlqStore::new(table.clone());
    let max = DlqKey {
        task_id: 6,
        ..EPOCH
    };
    let (first, token) = store
        .read_tasks(DLQ_PARTITION, GO_ZERO, max, 1, &[])
        .await
        .unwrap();
    assert_eq!(first[0].key, GO_ZERO);
    let (second, _) = store
        .read_tasks(DLQ_PARTITION, GO_ZERO, max, 1, &token)
        .await
        .unwrap();
    assert_eq!(second[0].key, EPOCH);
    assert_eq!(second[0].payload.data, vec![255, 0]);
    let acks = store.read_acks(17, BETA, "zone", "west").await.unwrap();
    assert_eq!(acks[0].key, GO_ZERO);
    store.write_ack(DLQ_PARTITION, EPOCH, false).await.unwrap();
    store.delete_tasks(DLQ_PARTITION, EPOCH).await.unwrap();
    let (remaining, _) = store
        .read_tasks(DLQ_PARTITION, GO_ZERO, max, 10, &[])
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].key, EPOCH);
}

const INDEX_SHARD: i32 = 71;
const BACKLOG: i64 = 1024;
const LEGACY_STAGE: &str = "history-stage#queue-legacy-fixture";
const INDEX_PENDING: &str = "history-task-pending#71#1#1";
const INDEX_OWNERS: &str = "history-task-owner#71#1#1";
const INDEX_ACKS: &str = "history-task-completed#71#1#1";

fn text(value: impl Into<String>) -> AttributeValue {
    AttributeValue::S(value.into())
}

fn bytes(value: impl Into<aws_sdk_dynamodb::primitives::Blob>) -> AttributeValue {
    AttributeValue::B(value.into())
}

fn index_tasks(tasks: Vec<Task>) -> CreateHistoryTasksRequest {
    CreateHistoryTasksRequest {
        shard_id: INDEX_SHARD,
        range_id: 2,
        tasks_by_category: [(TRANSFER, tasks)].into(),
        ..Default::default()
    }
}

fn backlog_query() -> HistoryTaskQuery {
    HistoryTaskQuery {
        shard_id: INDEX_SHARD,
        min_task_id: 1,
        max_task_id: BACKLOG + 4,
        ..transfer_page(1)
    }
}

async fn write_queue_index_fixture(
    shards: &DynamoShardStore,
    store: &DynamoExecutionStore,
    client: &Client,
) {
    use aws_sdk_dynamodb::types::{PutRequest, WriteRequest};

    shards
        .create_shard(ShardRow {
            shard_id: INDEX_SHARD,
            ..shard(2)
        })
        .await
        .unwrap();
    // Reproduce the pre-index batch layout, with one live task and a long
    // prefix that has already been acknowledged.
    let payload =
        serde_json::to_vec(&[(TRANSFER, (1..=BACKLOG + 1).map(task).collect::<Vec<_>>())]).unwrap();
    let reference = serde_json::to_vec(&serde_json::json!({
        "stage": LEGACY_STAGE,
        "slot": 0,
        "bytes": payload.len(),
        "checksum": openssl::sha::sha256(&payload),
    }))
    .unwrap();
    for (part, chunk) in payload.chunks(256 * 1024).enumerate() {
        client
            .put_item()
            .table_name(TEST_TABLE)
            .item("pk", text(LEGACY_STAGE))
            .item("sk", text(format!("chunk#0000#{part:04x}")))
            .item(
                "data",
                bytes(aws_sdk_dynamodb::primitives::Blob::new(chunk)),
            )
            .send()
            .await
            .unwrap();
    }
    let legacy_batch = || {
        client
            .put_item()
            .table_name(TEST_TABLE)
            .item("pk", text("history-task-batches#71"))
            .item("sk", text("v1#legacy-fixture"))
            .item("revision", text(LEGACY_STAGE))
    };
    legacy_batch()
        .item(
            "payload",
            bytes(aws_sdk_dynamodb::primitives::Blob::new(reference)),
        )
        .send()
        .await
        .unwrap();
    let acks: Vec<_> = (1..=BACKLOG)
        .map(|id| {
            WriteRequest::builder()
                .put_request(
                    PutRequest::builder()
                        .item("pk", text(INDEX_ACKS))
                        .item("sk", text(format!("0#{id}")))
                        .build()
                        .unwrap(),
                )
                .build()
        })
        .collect();
    for chunk in acks.chunks(25) {
        let output = client
            .batch_write_item()
            .request_items(TEST_TABLE, chunk.to_vec())
            .send()
            .await
            .unwrap();
        assert!(output
            .unprocessed_items()
            .is_none_or(|items| items.values().all(Vec::is_empty)));
    }

    let migrated = store.get_history_task_page(backlog_query()).await.unwrap();
    assert_eq!(migrated.tasks, vec![task(BACKLOG + 1)]);
    assert!(migrated.next_page_token.is_empty());
    // Any access to the legacy payload after the import now fails decoding.
    legacy_batch()
        .item(
            "payload",
            bytes(aws_sdk_dynamodb::primitives::Blob::new(
                b"legacy batch must not be decoded again",
            )),
        )
        .send()
        .await
        .unwrap();

    // Simulate process loss after reservation but before shard publication.
    let staged_key = format!(
        "8000000000000000#{:016x}",
        (BACKLOG + 2) as u64 ^ (1_u64 << 63)
    );
    const LOST_STAGE: &str = "history-stage#interrupted-queue";
    client
        .put_item()
        .table_name(TEST_TABLE)
        .item("pk", text(LOST_STAGE))
        .item("sk", text("guard"))
        .item("phase", text("staging"))
        .item("opened", AttributeValue::N("1".into()))
        .send()
        .await
        .unwrap();
    for pk in [INDEX_OWNERS, INDEX_PENDING] {
        client
            .put_item()
            .table_name(TEST_TABLE)
            .item("pk", text(pk))
            .item("sk", text(&staged_key))
            .item("revision", text(LOST_STAGE))
            .send()
            .await
            .unwrap();
    }
    let pending = store.get_history_task_page(backlog_query()).await.unwrap();
    assert_eq!(pending.tasks, vec![task(BACKLOG + 1)]);
    assert!(pending.next_page_token.is_empty());
}

async fn read_queue_index_fixture(store: &DynamoExecutionStore, client: &Client) {
    // These are new operation receipts, including an acknowledged legacy
    // task, a duplicate live legacy task, and the interrupted reservation.
    let replay = index_tasks(vec![task(1), task(BACKLOG + 1), task(BACKLOG + 2)]);
    store.create_history_tasks(replay.clone()).await.unwrap();

    let first = store.get_history_task_page(backlog_query()).await.unwrap();
    assert_eq!(first.tasks, vec![task(BACKLOG + 1)]);
    store
        .complete_history_task(INDEX_SHARD, TRANSFER, 0, BACKLOG + 1)
        .await
        .unwrap();
    let second = store
        .get_history_task_page(HistoryTaskQuery {
            next_page_token: first.next_page_token,
            ..backlog_query()
        })
        .await
        .unwrap();
    assert_eq!(second.tasks, vec![task(BACKLOG + 2)]);
    assert!(second.next_page_token.is_empty());

    // Exercise both the receipt fast path and a distinct receipt with one
    // acknowledged task and one newly appended task.
    store.create_history_tasks(replay).await.unwrap();
    store
        .create_history_tasks(index_tasks(vec![task(BACKLOG + 1), task(BACKLOG + 3)]))
        .await
        .unwrap();
    let mut conflict = task(1);
    conflict.data.data.push(0xff);
    assert!(matches!(
        store
            .create_history_tasks(index_tasks(vec![conflict]))
            .await,
        Err(PersistenceError::ConditionFailed(_))
    ));
    let pending = client
        .query()
        .table_name(TEST_TABLE)
        .consistent_read(true)
        .key_condition_expression("pk = :pk")
        .expression_attribute_values(":pk", text(INDEX_PENDING))
        .select(aws_sdk_dynamodb::types::Select::Count)
        .send()
        .await
        .unwrap();
    assert_eq!(pending.scanned_count(), 2);
    let live = store
        .get_history_task_page(HistoryTaskQuery {
            page_size: 10,
            ..backlog_query()
        })
        .await
        .unwrap();
    assert_eq!(live.tasks, vec![task(BACKLOG + 2), task(BACKLOG + 3)]);
    assert!(live.next_page_token.is_empty());
    eprintln!("History ordered index: {BACKLOG} acknowledged legacy tasks, 2 pending rows, late replay stayed acknowledged");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "run via rust-ci dynamodb_local after provisioning DynamoDB Local"]
async fn dynamodb_local_restart() {
    let config = aws_sdk_dynamodb::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new(
            "localaccess",
            "localsecret",
            None,
            None,
            "local",
        ))
        .endpoint_url(std::env::var("CADENCE_DYNAMODB_TEST_ENDPOINT").unwrap())
        .build();
    let client = Client::from_conf(config);
    let table = DynamoTable::new(client.clone(), TEST_TABLE);
    let shards = DynamoShardStore::new(table.clone());
    let executions = DynamoExecutionStore::new(table.clone());
    let domains = DynamoDomainStore::new(table.clone(), "active").unwrap();
    let configs = DynamoConfigStore::new(table.clone());
    let limiter =
        PersistenceLimiter::build(Arc::new(|| 10_000), Arc::new(|| 0), Arc::new(|| Ok(1)));
    let history = RateLimitedHistoryV2Store::wrap(
        Arc::new(DynamoHistoryEvents::new(table.clone(), Encoding::ThriftRW)),
        limiter.clone(),
    );
    let store = RateLimitedExecutionStore::wrap(
        Arc::new(executions.clone().with_queue_scope(17, "standby".into())),
        limiter.clone(),
    );
    let reader = RateLimitedNodeStore::wrap(
        Arc::new(DynamoHistoryReader::new(table.clone(), Encoding::ThriftRW).unwrap()),
        limiter,
    );
    match std::env::var("CADENCE_DYNAMODB_TEST_PHASE").as_deref() {
        Ok("write") => {
            assert!(table.verify().await.is_err());
            table.bootstrap().await.unwrap();
            table.bootstrap().await.unwrap();
            write_domain_replication(&domains).await;
            write_audit(&domains);
            write_semaphore(&table).await;
            write_waiters(&table).await;
            write_visibility(&table).await;
            write_history_dlq(&table).await;
            assert_eq!(domains.metadata_version().unwrap(), 0);
            domains.create_domain(&domain(ALPHA, "alpha"), 0).unwrap();
            assert!(domains.create_domain(&domain(BETA, "alpha"), 1).is_err());
            assert!(domains
                .create_domain(&domain(ALPHA, "duplicate-id"), 1)
                .is_err());
            assert!(domains
                .create_domain(&large_domain(BETA, "stale-version"), 0)
                .is_err());
            assert_eq!(domains.metadata_version().unwrap(), 1);
            for name in ["duplicate-id", "stale-version"] {
                assert!(matches!(
                    domains.get_domain_typed(Some(name), None),
                    Err(DomainReadError::NotFound(_))
                ));
            }
            assert!(matches!(
                domains.get_domain_typed(None, Some(BETA)),
                Err(DomainReadError::NotFound(_))
            ));
            domains.create_domain(&domain(BETA, "beta"), 1).unwrap();
            let mut alpha = large_domain(ALPHA, "alpha-renamed");
            alpha.notification_version = 2;
            domains.update_domain(&alpha, 2).unwrap();
            let conflict = large_domain(ALPHA, "beta");
            assert!(domains
                .update_domain(&conflict, 3)
                .unwrap_err()
                .contains("already exists"));
            assert_eq!(domains.metadata_version().unwrap(), 3);
            assert!(matches!(
                domains.get_domain_typed(Some("alpha"), None),
                Err(DomainReadError::NotFound(_))
            ));

            assert!(matches!(
                shards.get_shard(17).await,
                Err(HistoryPersistenceError::EntityNotExists(_))
            ));
            shards.create_shard(shard(1)).await.unwrap();
            assert!(matches!(
                shards.create_shard(shard(11)).await,
                Err(HistoryPersistenceError::AlreadyExists(_))
            ));
            let (first, second) = tokio::join!(
                shards.update_shard(shard(2), 1),
                shards.update_shard(shard(2), 1)
            );
            assert_ne!(first.is_ok(), second.is_ok());
            assert_eq!(
                first.and(second),
                Err(HistoryPersistenceError::ShardOwnershipLost {
                    shard_id: 17,
                    previous_range_id: 1,
                    current_range_id: 2,
                })
            );
            let matching = DynamoMatchingTaskStore::new(table.clone()).unwrap();
            write_matching(&matching).await;
            matching_catalog::write(&client).await;
            leave_matching_stage(&client).await;
            write_history(history.as_ref()).await;
            interrupt_history_delete(history.as_ref(), &client).await;
            write_executions(&executions).await;
            verify_mutation_receipts(&client, &executions).await;
            verify_conflict_reset_receipts(&client, &executions).await;
            write_queue_index_fixture(&shards, &executions, &client).await;
            cross_cluster::write(&executions, &client).await;
            write_production_tasks(store.as_ref()).await;
            leave_interrupted_stage(&client).await;
            assert!(configs.fetch_latest_config(0).await.unwrap().is_none());
            configs.insert_config(0, &config_row(2)).await.unwrap();
            configs
                .insert_config(0, &large_config_row(-1))
                .await
                .unwrap();
            configs
                .insert_config(2, &large_config_row(9))
                .await
                .unwrap();
            let mut conflicting_config = large_config_row(9);
            conflicting_config.data[0] = 1;
            assert!(matches!(
                configs.insert_config(2, &conflicting_config).await,
                Err(ConfigWriteError::ConditionFailed(_))
            ));
            assert!(matches!(
                configs.insert_config(0, &config_row(2)).await,
                Err(ConfigWriteError::ConditionFailed(_))
            ));
        }
        Ok("read") => {
            table.verify().await.unwrap();
            read_domain_replication(&domains);
            read_audit(&domains);
            read_semaphore(&table).await;
            read_waiters(&table).await;
            read_visibility(&table);
            read_history_dlq(&table).await;
            assert_eq!(domains.metadata_version().unwrap(), 3);
            let alpha = domains.get_domain(Some("alpha-renamed"), None).unwrap();
            assert_eq!(alpha.info.uuid, ALPHA);
            assert_eq!(
                alpha.info.description,
                large_domain(ALPHA, "alpha-renamed").info.description
            );
            assert_eq!(alpha.notification_version, 2);
            assert_eq!(domains.get_domain(None, Some(ALPHA)).unwrap(), alpha);
            let first = domains.list_domains(1, None).unwrap();
            assert_eq!(first.domains, vec![alpha]);
            let second = domains
                .list_domains(1, first.next_page_token.as_deref())
                .unwrap();
            assert_eq!(second.domains[0].info.uuid, BETA);
            assert_eq!(second.domains[0].info.name, "beta");
            assert!(second.domains[0].info.description.is_empty());
            assert!(domains
                .list_domains(1, second.next_page_token.as_deref())
                .unwrap()
                .domains
                .is_empty());
            assert_eq!(shards.get_shard(17).await.unwrap(), shard(2));
            let matching = DynamoMatchingTaskStore::new(table.clone()).unwrap();
            read_matching(&matching);
            matching_catalog::read(&client).await;
            read_history(history.as_ref()).await;
            recover_history_delete(history.as_ref(), reader.as_ref()).await;
            read_queue_index_fixture(&executions, &client).await;
            cross_cluster::read(&executions, &client).await;
            reap_interrupted_stage(&executions, &client).await;
            read_executions(&executions).await;
            read_production_history(reader.as_ref());
            read_production_tasks(store.as_ref()).await;
            read_and_delete_production_executions(store.as_ref()).await;
            assert_eq!(
                configs.fetch_latest_config(0).await.unwrap(),
                Some(config_row(2))
            );
            assert_eq!(
                configs.fetch_latest_config(2).await.unwrap(),
                Some(large_config_row(9))
            );

            domains.delete_domain(ALPHA).unwrap();
            domains.delete_domain(ALPHA).unwrap();
            assert!(matches!(
                domains.get_domain_typed(Some("alpha-renamed"), None),
                Err(DomainReadError::NotFound(_))
            ));
            assert_eq!(domains.metadata_version().unwrap(), 3);
            let large = large_domain(ALPHA, "alpha-renamed");
            domains.create_domain(&large, 3).unwrap();
            assert_eq!(
                domains
                    .get_domain(Some("alpha-renamed"), None)
                    .unwrap()
                    .info
                    .description,
                large.info.description
            );
            let inline = domain(ALPHA, "alpha-renamed");
            domains.update_domain(&inline, 4).unwrap();
            assert!(domains
                .get_domain(None, Some(ALPHA))
                .unwrap()
                .info
                .description
                .is_empty());
            shards.update_shard(shard(3), 2).await.unwrap();
        }
        _ => panic!("set CADENCE_DYNAMODB_TEST_PHASE to write or read"),
    }
}
