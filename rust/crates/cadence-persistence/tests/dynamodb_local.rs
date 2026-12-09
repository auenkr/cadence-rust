use aws_sdk_dynamodb::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;
use cadence_api::enums::{EncodingType, EventType};
use cadence_api::service_types::HistoryEvent;
use cadence_api::types::{DomainConfiguration, DomainInfo, DomainReplicationConfiguration};
use cadence_persistence::config_store::{ConfigStoreRow, ConfigWriteError};
use cadence_persistence::dynamodb::{
    DynamoConfigStore, DynamoDomainStore, DynamoExecutionStore, DynamoHistoryEvents,
    DynamoMatchingTaskStore, DynamoShardStore, DynamoTable,
};
use cadence_persistence::history_contract::*;
use cadence_persistence::history_sql::{HistoryPersistenceError, ShardRow, ShardStore};
use cadence_persistence::history_task_sql::HistoryTaskQuery;
use cadence_persistence::matching_domain_metadata::{
    DomainMetadataPersistence, DomainReadError, MatchingDomainMetadata,
};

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
    history.append_history_nodes(other).await.unwrap();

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
    assert!(matches!(
        history
            .fork_history_branch(history_request(), 2, OTHER_TREE.into())
            .await,
        Err(PersistenceError::ServiceBusy(_))
    ));
    assert!(matches!(
        history
            .append_history_nodes(HistoryBranchRequest {
                node_id: 3,
                data: event(3, EventType::WorkflowExecutionCompleted),
                ..history_request()
            })
            .await,
        Err(PersistenceError::ServiceBusy(_))
    ));
}

async fn recover_history_delete(history: &dyn GoHistoryV2Store) {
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
    let (first, second) = tokio::join!(
        history.delete_history_branch(root.clone()),
        history.delete_history_branch(root.clone()),
    );
    first.unwrap();
    second.unwrap();
    let branches = history.get_history_tree(root.clone()).await.unwrap();
    assert_eq!(branches.len(), 1);
    assert_eq!(branches[0].branch_id, FORK);
    assert_eq!(
        history
            .read_history_branch(root.clone())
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
    history
        .delete_history_branch(HistoryBranchRequest {
            branch_id: FORK.into(),
            ..root.clone()
        })
        .await
        .unwrap();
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
    let history = DynamoHistoryEvents::new(
        table.clone(),
        cadence_persistence::sqlblobs::Encoding::ThriftRW,
    );
    match std::env::var("CADENCE_DYNAMODB_TEST_PHASE").as_deref() {
        Ok("write") => {
            assert!(table.verify().await.is_err());
            table.bootstrap().await.unwrap();
            table.bootstrap().await.unwrap();
            assert_eq!(domains.metadata_version().unwrap(), 0);
            domains.create_domain(&domain(ALPHA, "alpha"), 0).unwrap();
            assert!(domains.create_domain(&domain(BETA, "alpha"), 1).is_err());
            assert!(domains
                .create_domain(&domain(ALPHA, "duplicate-id"), 1)
                .is_err());
            assert!(domains
                .create_domain(&domain(BETA, "stale-version"), 0)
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
            assert!(domains.update_domain(&domain(ALPHA, "beta"), 2).is_err());
            assert_eq!(domains.metadata_version().unwrap(), 2);
            let mut alpha = domain(ALPHA, "alpha-renamed");
            alpha.info.description = "durable".into();
            alpha.notification_version = 2;
            domains.update_domain(&alpha, 2).unwrap();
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
            leave_matching_stage(&client).await;
            write_history(&history).await;
            interrupt_history_delete(&history, &client).await;
            write_executions(&executions).await;
            leave_interrupted_stage(&client).await;
            assert!(configs.fetch_latest_config(0).await.unwrap().is_none());
            configs.insert_config(0, &config_row(2)).await.unwrap();
            configs.insert_config(0, &config_row(1)).await.unwrap();
            configs.insert_config(2, &config_row(9)).await.unwrap();
            assert!(matches!(
                configs.insert_config(0, &config_row(2)).await,
                Err(ConfigWriteError::ConditionFailed(_))
            ));
        }
        Ok("read") => {
            table.verify().await.unwrap();
            assert_eq!(domains.metadata_version().unwrap(), 3);
            let alpha = domains.get_domain(Some("alpha-renamed"), None).unwrap();
            assert_eq!(alpha.info.uuid, ALPHA);
            assert_eq!(alpha.info.description, "durable");
            assert_eq!(alpha.notification_version, 2);
            assert_eq!(domains.get_domain(None, Some(ALPHA)).unwrap(), alpha);
            let first = domains.list_domains(1, None).unwrap();
            assert_eq!(first.domains, vec![alpha]);
            let second = domains
                .list_domains(1, first.next_page_token.as_deref())
                .unwrap();
            assert_eq!(second.domains[0].info.uuid, BETA);
            assert!(domains
                .list_domains(1, second.next_page_token.as_deref())
                .unwrap()
                .domains
                .is_empty());
            assert_eq!(shards.get_shard(17).await.unwrap(), shard(2));
            let matching = DynamoMatchingTaskStore::new(table.clone()).unwrap();
            read_matching(&matching);
            read_history(&history).await;
            recover_history_delete(&history).await;
            reap_interrupted_stage(&executions, &client).await;
            read_executions(&executions).await;
            assert_eq!(
                configs.fetch_latest_config(0).await.unwrap(),
                Some(config_row(2))
            );
            assert_eq!(
                configs.fetch_latest_config(2).await.unwrap(),
                Some(config_row(9))
            );

            domains.delete_domain(ALPHA).unwrap();
            domains.delete_domain(ALPHA).unwrap();
            assert!(matches!(
                domains.get_domain_typed(Some("alpha-renamed"), None),
                Err(DomainReadError::NotFound(_))
            ));
            assert_eq!(domains.metadata_version().unwrap(), 3);
            domains
                .create_domain(&domain(ALPHA, "alpha-renamed"), 3)
                .unwrap();
            shards.update_shard(shard(3), 2).await.unwrap();
        }
        _ => panic!("set CADENCE_DYNAMODB_TEST_PHASE to write or read"),
    }
}
