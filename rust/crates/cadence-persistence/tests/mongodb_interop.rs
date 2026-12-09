use std::{fs, path::PathBuf};

use cadence_api::{
    admin::{DynamicConfigEntry, DynamicConfigValue},
    enums::EncodingType,
    types::DataBlob,
};
use cadence_persistence::{
    config_store::{decode_snapshot, encode_snapshot, ConfigStoreRow, ConfigWriteError},
    mongodb::{MongoConfigEntry, MongoDb},
};
use serde_json::{json, Value};

fn entry(row_type: i32, version: i64) -> MongoConfigEntry {
    MongoConfigEntry {
        row_type,
        unix_timestamp_seconds: -100 + version,
        row: ConfigStoreRow {
            version,
            data: vec![0x59, version as u8, 0xff],
            encoding: "thriftrw".into(),
        },
    }
}

fn connect(database: &str) -> MongoDb {
    MongoDb::connect("127.0.0.1", 27017, "root", "cadence", database).unwrap()
}

#[test]
#[ignore = "requires standalone MongoDB"]
fn mongodb_standalone_rejects_workflow_persistence() {
    use cadence_persistence::mongodb::{MongoMatchingTaskStore, MongoTopologyError};

    let (read, write) = connect("cadence_standalone").config_bindings().unwrap();
    let row = entry(1, 1).row;
    write(1, &row).unwrap();
    assert_eq!(read(1).unwrap(), Some(row));

    let db = connect("cadence_standalone");
    let Err(error) = MongoMatchingTaskStore::open(
        &db,
        cadence_persistence::matching_blob::BlobEncoding::ThriftRW,
    ) else {
        panic!("expected standalone workflow storage to fail at startup");
    };
    assert!(matches!(
        error.downcast_ref::<MongoTopologyError>(),
        Some(MongoTopologyError::ReplicaSetRequired)
    ));
}

#[test]
#[ignore = "requires MongoDB"]
fn mongodb_config_bindings_preserve_versions_across_clients() {
    let database = "cadence_config_bindings";
    let (read, write) = connect(database).config_bindings().unwrap();
    let (other_read, other_write) = connect(database).config_bindings().unwrap();
    let first = entry(1, 1).row;
    assert_eq!(read(1).unwrap(), None);
    let results = std::thread::scope(|scope| {
        let one = scope.spawn(|| write(1, &first));
        let two = scope.spawn(|| other_write(1, &first));
        [one.join().unwrap(), two.join().unwrap()]
    });
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|result| matches!(result, Err(ConfigWriteError::ConditionFailed(_))))
            .count(),
        1
    );
    assert_eq!(other_read(1).unwrap(), Some(first));
    drop((read, write, other_read, other_write));
    let (read, _) = connect(database).config_bindings().unwrap();
    assert_eq!(read(1).unwrap(), Some(entry(1, 1).row));
    connect(database).teardown_test_database().unwrap();
}

#[test]
#[ignore = "requires MongoDB and the pinned Go config-store oracle"]
fn mongodb_go_interop() {
    let out = PathBuf::from(std::env::var_os("MONGODB_EVIDENCE_DIR").unwrap());
    let entries = vec![DynamicConfigEntry {
        name: "test_parameter".into(),
        values: vec![DynamicConfigValue {
            value: Some(DataBlob {
                checksum: Vec::new(),
                encoding_type: Some(EncodingType::JSON),
                data: br#""test_value""#.to_vec(),
            }),
            filters: Vec::new(),
        }],
    }];
    let go = connect("cadence_go_oracle");
    assert_eq!(go.select_latest_config(4).unwrap(), entry(4, 3));
    assert!(go.fetch_latest_config(0).unwrap().is_none());
    let go_config = go.fetch_latest_config(6).unwrap().unwrap();
    let decoded = decode_snapshot(&go_config).unwrap();
    assert_eq!((decoded.version, decoded.schema_version), (7, 1));
    assert_eq!(decoded.entries.as_ref(), Some(&entries));
    go.teardown_test_database().unwrap();
    go.close();

    let rust = connect("cadence_rust_oracle");
    rust.setup_test_database(None).unwrap();
    assert!(rust.select_latest_config(0).unwrap_err().is_not_found());
    assert!(rust.fetch_latest_config(0).unwrap().is_none());

    rust.update_config(1, &entry(1, 1).row).unwrap();
    let simple = rust.fetch_latest_config(1).unwrap().unwrap();
    assert_eq!(simple, entry(1, 1).row);

    rust.update_config(2, &entry(2, 1).row).unwrap();
    let Err(ConfigWriteError::ConditionFailed(collision)) = rust.update_config(2, &entry(2, 1).row)
    else {
        panic!("expected duplicate version condition failure");
    };
    let raw_collision = rust.insert_config(&entry(2, 1)).unwrap_err();
    assert!(matches!(
        raw_collision,
        cadence_persistence::mongodb::MongoConfigError::ConditionFailure
    ));

    rust.insert_config(&entry(3, 2)).unwrap();
    rust.insert_config(&entry(3, 3)).unwrap();
    rust.insert_config(&entry(4, 3)).unwrap();
    rust.insert_config(&entry(4, 2)).unwrap();
    // A later write to another row type must not affect the latest result.
    rust.insert_config(&entry(5, 9)).unwrap();
    let rust_config = ConfigStoreRow {
        version: 7,
        data: encode_snapshot(1, &entries),
        encoding: "thriftrw".into(),
    };
    assert_eq!(rust_config, go_config);
    rust.update_config(6, &rust_config).unwrap();
    rust.close();
    let latest = connect("cadence_rust_oracle")
        .select_latest_config(4)
        .unwrap();
    assert_eq!(latest, entry(4, 3));
    let data: String = latest
        .row
        .data
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let actual = json!({
        "empty": null,
        "simple": simple.version,
        "collision": collision,
        "rawCollision": raw_collision.to_string(),
        "latest": latest.row.version,
        "rowType": latest.row_type,
        "timestamp": latest.unix_timestamp_seconds,
        "data": data,
        "encoding": latest.row.encoding,
    });
    let expected: Value =
        serde_json::from_str(&fs::read_to_string(out.join("go-result.json")).unwrap()).unwrap();
    fs::write(out.join("rust-result.json"), actual.to_string()).unwrap();
    assert_eq!(actual, expected);
}

const WORKFLOW_DB: &str = "cadence_workflow_stores";
const ROOT_BRANCH: &str = "668cfe4d-72ae-48e2-8290-90ef7ee8bac0";
const CHILD_BRANCH: &str = "756f195c-d887-46e5-a913-2161effbeb53";

fn shard(range_id: i64) -> cadence_persistence::history_sql::ShardRow {
    cadence_persistence::history_sql::ShardRow {
        shard_id: 3,
        range_id,
        data: range_id.to_be_bytes().to_vec(),
        data_encoding: "thriftrw".into(),
    }
}

fn history_request() -> cadence_persistence::history_contract::HistoryBranchRequest {
    cadence_persistence::history_contract::HistoryBranchRequest {
        shard_id: 3,
        tree_id: ROOT_BRANCH.into(),
        branch_id: ROOT_BRANCH.into(),
        min_node_id: 1,
        max_node_id: 100,
        page_size: 1,
        current_timestamp_unix_nanos: 1_234_567_890,
        info: "persisted history".into(),
        ..Default::default()
    }
}

fn history_node(
    request: &cadence_persistence::history_contract::HistoryBranchRequest,
    node_id: i64,
    transaction_id: i64,
    is_new_branch: bool,
) -> cadence_persistence::history_contract::HistoryBranchRequest {
    cadence_persistence::history_contract::HistoryBranchRequest {
        node_id,
        transaction_id,
        is_new_branch,
        data: cadence_persistence::history_contract::DataBlob {
            data: transaction_id.to_be_bytes().to_vec(),
            encoding: "thriftrw".into(),
        },
        ..request.clone()
    }
}

#[tokio::test]
#[ignore = "requires a MongoDB replica set"]
async fn mongodb_workflow_stores() {
    use cadence_persistence::{
        history_contract::{GoHistoryV2Store, PersistenceError},
        history_sql::{HistoryPersistenceError, ShardStore},
        mongodb::{MongoHistoryV2Store, MongoShardStore},
        sqlblobs::Encoding,
    };
    let db = connect(WORKFLOW_DB);
    let shards = MongoShardStore::new(&db);
    let history = MongoHistoryV2Store::open(&db, Encoding::ThriftRW).unwrap();
    assert!(matches!(
        shards.get_shard(3).await,
        Err(HistoryPersistenceError::EntityNotExists(_))
    ));
    shards.create_shard(shard(1)).await.unwrap();
    assert!(matches!(
        shards.create_shard(shard(5)).await,
        Err(HistoryPersistenceError::AlreadyExists(_))
    ));
    let concurrent_connection = connect(WORKFLOW_DB);
    let concurrent_shards = MongoShardStore::new(&concurrent_connection);
    let (one, two) = tokio::join!(
        shards.update_shard(shard(2), 1),
        concurrent_shards.update_shard(shard(2), 1)
    );
    assert_eq!(
        [&one, &two]
            .into_iter()
            .filter(|result| result.is_ok())
            .count(),
        1
    );
    assert_eq!(
        one.and(two).unwrap_err(),
        HistoryPersistenceError::ShardOwnershipLost {
            shard_id: 3,
            previous_range_id: 1,
            current_range_id: 2
        }
    );
    assert_eq!(shards.get_shard(3).await.unwrap(), shard(2));

    let root = history_request();
    history
        .append_history_nodes(history_node(&root, 1, 1, true))
        .await
        .unwrap();
    let duplicate_branch = history_node(&root, 50, 50, true);
    assert!(history
        .append_history_nodes(duplicate_branch)
        .await
        .is_err());
    // The duplicate branch insert fails after the node insert in the same
    // transaction. Reading that node verifies the server rolled it back.
    let absent = history
        .read_history_branch(
            cadence_persistence::history_contract::HistoryBranchRequest {
                min_node_id: 50,
                ..root.clone()
            },
        )
        .await
        .unwrap();
    assert!(absent.nodes.is_empty());

    history
        .append_history_nodes(history_node(&root, 1, 2, false))
        .await
        .unwrap();
    history
        .append_history_nodes(history_node(&root, 2, 3, false))
        .await
        .unwrap();
    let first = history.read_history_branch(root.clone()).await.unwrap();
    assert_eq!(first.nodes, vec![history_node(&root, 1, 2, false).data]);
    let second = history
        .read_history_branch(
            cadence_persistence::history_contract::HistoryBranchRequest {
                next_page_token: first.next_page_token,
                last_node_id: first.last_node_id,
                last_transaction_id: first.last_transaction_id,
                ..root.clone()
            },
        )
        .await
        .unwrap();
    assert_eq!(second.nodes, vec![history_node(&root, 2, 3, false).data]);

    let child = history
        .fork_history_branch(root.clone(), 2, CHILD_BRANCH.into())
        .await
        .unwrap();
    assert!(matches!(
        history
            .append_history_nodes(history_node(&child, 1, 4, false))
            .await,
        Err(PersistenceError::InvalidPersistenceRequest(_))
    ));
    history
        .append_history_nodes(history_node(&child, 2, 4, false))
        .await
        .unwrap();
    let first_tree_page = history
        .get_all_history_tree_branches(0, 1, Vec::new())
        .await
        .unwrap();
    assert_eq!(first_tree_page.branches[0].branch_id, ROOT_BRANCH);
    let second_tree_page = history
        .get_all_history_tree_branches(0, 1, first_tree_page.next_page_token)
        .await
        .unwrap();
    assert_eq!(second_tree_page.branches[0].branch_id, CHILD_BRANCH);

    history.delete_history_branch(root.clone()).await.unwrap();
    let retained = history.read_history_branch(root.clone()).await.unwrap();
    assert_eq!(retained.nodes, vec![history_node(&root, 1, 2, false).data]);
    let tail = history
        .read_history_branch(
            cadence_persistence::history_contract::HistoryBranchRequest {
                min_node_id: 2,
                ..root
            },
        )
        .await
        .unwrap();
    assert!(tail.nodes.is_empty());
    exercise_history_tasks(&db).await;
    exercise_workflow_mutations(&db).await;
    exercise_execution_contract(&db).await;
    exercise_visibility(&db);
    exercise_replication_dlq(&db).await;
    exercise_history_dlq(&db).await;
    exercise_semaphore(&db).await;
    exercise_semaphore_waiters(&db).await;
}

fn semaphore_waiter_bucket() -> cadence_persistence::semaphore_tasks::SemaphoreTaskBucket {
    cadence_persistence::semaphore_tasks::SemaphoreTaskBucket {
        domain_id: WORKFLOW_DOMAIN_ID.into(),
        semaphore_name: "waiters".into(),
        bucket: 0,
    }
}

async fn exercise_semaphore_waiters(db: &MongoDb) {
    use cadence_persistence::{
        mongodb::MongoSemaphoreTaskStore,
        semaphore_tasks::{
            SemaphoreTask, SemaphoreTaskError, SemaphoreTaskManager, SemaphoreTaskStore,
        },
    };
    let store = SemaphoreTaskManager::new(MongoSemaphoreTaskStore::open(db).unwrap());
    let bucket = semaphore_waiter_bucket();
    let initial = store.claim_bucket(&bucket, 0).await.unwrap();
    assert_eq!((initial.range_id, initial.ack_level), (1, 0));
    let task = SemaphoreTask {
        task_id: 4,
        workflow_id: WORKFLOW_ID.into(),
        run_id: WORKFLOW_RUN_ID.into(),
        hold_id: 12,
        acquire_deadline: None,
        created_time: None,
    };
    let (one, two) = tokio::join!(
        store.claim_bucket(&bucket, 1),
        store.claim_bucket(&bucket, 1)
    );
    assert_eq!(usize::from(one.is_ok()) + usize::from(two.is_ok()), 1);
    assert!(matches!(
        store
            .create_tasks(&bucket, 1, std::slice::from_ref(&task))
            .await,
        Err(SemaphoreTaskError::ConditionFailed(_))
    ));
    assert_eq!(store.get_tasks_count(&bucket, 0).await.unwrap(), 0);
    store.create_tasks(&bucket, 2, &[task]).await.unwrap();
    store.update_bucket_state(&bucket, 2, 3).await.unwrap();
}

async fn exercise_semaphore(db: &MongoDb) {
    use cadence_persistence::{
        mongodb::MongoSemaphoreStore, semaphores::GrantOutcome,
        semaphores_native::SemaphorePersistenceBytes,
    };
    let store = MongoSemaphoreStore::open(db).unwrap();
    let domain = cadence_common::go_string::GoString::from(WORKFLOW_DOMAIN_ID);
    let name = cadence_common::go_string::GoString::from(&b"slots\xff"[..]);
    let owner = cadence_common::go_string::GoString::from(&b"owner\xff"[..]);
    let other = cadence_common::go_string::GoString::from("other");
    store.create_semaphore(&domain, &name, 2, 2).await.unwrap();
    let (one, two) = tokio::join!(
        store.grant_semaphore_token(&domain, &name, 0, 1, &owner),
        store.grant_semaphore_token(&domain, &name, 0, 2, &owner),
    );
    let outcomes = [one.unwrap(), two.unwrap()];
    assert_eq!(
        outcomes
            .iter()
            .filter(|&&outcome| outcome == GrantOutcome::Applied)
            .count(),
        1
    );
    let held = store
        .get_semaphore_ownership_by_owner(&domain, &name, 0, &owner)
        .await
        .unwrap();
    assert!(outcomes.contains(&GrantOutcome::AlreadyHeld(held)));
    assert_eq!(
        store
            .grant_semaphore_token(&domain, &name, 0, held, &other)
            .await
            .unwrap(),
        GrantOutcome::SlotTaken
    );
    assert!(!store
        .release_semaphore_token(&domain, &name, 0, held, &other)
        .await
        .unwrap());
}

fn history_dlq_partition() -> cadence_persistence::history_task_dlq_cassandra::DlqPartition<'static>
{
    cadence_persistence::history_task_dlq_cassandra::DlqPartition {
        shard_id: 3,
        domain_id: WORKFLOW_DOMAIN_ID,
        scope: "region",
        name: "remote",
        category: 2,
    }
}

async fn exercise_history_dlq(db: &MongoDb) {
    use cadence_persistence::{
        history_contract::DataBlob,
        history_task_dlq_cassandra::{DlqKey, DlqTask, DlqTaskWrite},
        mongodb::MongoHistoryTaskDlqStore,
    };
    let store = MongoHistoryTaskDlqStore::open(db).unwrap();
    let partition = history_dlq_partition();
    let min = DlqKey::MINIMUM;
    let epoch = DlqKey {
        scheduled_nanos: Some(0),
        task_id: 1,
    };
    let max = DlqKey {
        scheduled_nanos: Some(1),
        task_id: 1,
    };
    for key in [min, epoch, max] {
        store
            .insert_task(
                partition,
                DlqTaskWrite {
                    task: DlqTask {
                        key,
                        payload: DataBlob {
                            data: vec![0, 255],
                            encoding: "thriftrw".into(),
                        },
                    },
                    workflow_id: WORKFLOW_ID,
                    run_id: WORKFLOW_RUN_ID,
                    version: 1,
                },
            )
            .await
            .unwrap();
    }
    let (rows, next) = store.read_tasks(partition, min, max, 1, &[]).await.unwrap();
    assert_eq!(rows[0].key, min);
    let (rows, next) = store
        .read_tasks(partition, min, max, 1, &next)
        .await
        .unwrap();
    assert_eq!(rows[0].key, epoch);
    assert!(next.is_empty());
    store.write_ack(partition, epoch, false).await.unwrap();
    store.write_ack(partition, min, true).await.unwrap();
    store.delete_tasks(partition, epoch).await.unwrap();
}

async fn exercise_execution_contract(db: &MongoDb) {
    use cadence_persistence::{
        history_contract::{CrossClusterTask, GoExecutionStore, TimerTask, TransferTask},
        mongodb::MongoExecutionStore,
        sqlblobs::Encoding,
    };
    let first = MongoExecutionStore::open(db, Encoding::ThriftRW)
        .unwrap()
        .with_shard(3, 2)
        .with_target_cluster("remote");
    let second = first.clone().with_target_cluster("another");
    let task = TransferTask {
        domain_id: WORKFLOW_DOMAIN_ID.into(),
        run_id: WORKFLOW_RUN_ID.into(),
        target_domain_id: WORKFLOW_DOMAIN_ID.into(),
        target_run_id: WORKFLOW_RUN_ID.into(),
        workflow_id: WORKFLOW_ID.into(),
        task_id: 60,
        visibility_time_unix_nanos: 40,
        ..Default::default()
    };
    first
        .create_transfer_tasks(3, vec![task.clone()])
        .await
        .unwrap();
    assert_eq!(
        first.get_transfer_tasks(3, 60, 61, 1).await.unwrap(),
        std::slice::from_ref(&task)
    );
    assert!(first
        .get_transfer_tasks(3, 59, 60, 1)
        .await
        .unwrap()
        .is_empty());
    first.complete_transfer_task(3, 60).await.unwrap();
    let tasks = ["remote", "another"].map(|cluster| CrossClusterTask {
        transfer_task: task.clone(),
        target_cluster: cluster.into(),
    });
    first
        .create_cross_cluster_tasks(3, tasks.to_vec())
        .await
        .unwrap();
    assert_eq!(
        first.get_cross_cluster_tasks(3, 60, 61, 1).await.unwrap(),
        std::slice::from_ref(&tasks[0])
    );
    assert_eq!(
        second.get_cross_cluster_tasks(3, 60, 61, 1).await.unwrap(),
        std::slice::from_ref(&tasks[1])
    );
    second.complete_cross_cluster_task(3, 60).await.unwrap();
    assert!(second
        .get_cross_cluster_tasks(3, 60, 61, 1)
        .await
        .unwrap()
        .is_empty());
    let timer = TimerTask {
        domain_id: WORKFLOW_DOMAIN_ID.into(),
        run_id: WORKFLOW_RUN_ID.into(),
        workflow_id: WORKFLOW_ID.into(),
        task_id: 60,
        visibility_timestamp_unix_nanos: 2000,
        ..Default::default()
    };
    first
        .create_timer_tasks(3, vec![timer.clone()])
        .await
        .unwrap();
    assert_eq!(
        first.select_timer_tasks(3, 2000, 2001, 1).await.unwrap(),
        [timer]
    );
    first.complete_timer_task(3, 2000, 60).await.unwrap();
}

fn dlq_query() -> cadence_persistence::history_task_sql::ReplicationDlqQuery {
    cadence_persistence::history_task_sql::ReplicationDlqQuery {
        shard_id: 3,
        source_cluster: "remote".into(),
        read_level: 10,
        max_read_level: 15,
        page_size: 1,
        next_page_token: Vec::new(),
    }
}

async fn exercise_replication_dlq(db: &MongoDb) {
    use cadence_persistence::{
        history_contract::ReplicationTask, mongodb::MongoReplicationDlqStore, sqlblobs::Encoding,
    };
    let dlq = MongoReplicationDlqStore::open(db, Encoding::ThriftRW).unwrap();
    let query = dlq_query();
    for (shard, cluster, id) in [
        (3, "remote", 10),
        (3, "remote", 14),
        (3, "remote", 15),
        (3, "another", 11),
        (4, "remote", 11),
    ] {
        dlq.put(
            shard,
            cluster.into(),
            ReplicationTask {
                domain_id: WORKFLOW_DOMAIN_ID.into(),
                run_id: WORKFLOW_RUN_ID.into(),
                workflow_id: WORKFLOW_ID.into(),
                task_id: id,
                version: 3,
                branch_token: vec![0, 255],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    dlq.put(
        3,
        "remote".into(),
        ReplicationTask {
            domain_id: WORKFLOW_DOMAIN_ID.into(),
            run_id: WORKFLOW_RUN_ID.into(),
            task_id: 10,
            version: 4,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let first = dlq.get_page(query.clone()).await.unwrap();
    assert_eq!(first.tasks[0].task_id, 10);
    assert_eq!(first.tasks[0].version, 3);
    assert_eq!(first.tasks[0].event_store_version, 2);
    let second = dlq
        .get_page(cadence_persistence::history_task_sql::ReplicationDlqQuery {
            next_page_token: first.next_page_token,
            ..query
        })
        .await
        .unwrap();
    assert_eq!(second.tasks[0].task_id, 14);
    assert!(second.next_page_token.is_empty());
    assert_eq!(
        dlq.range_delete(3, "remote".into(), 10, 15, 1)
            .await
            .unwrap(),
        1
    );
}

const VISIBILITY_RUN_A: &str = "00000000-0000-0000-0000-000000000001";
const VISIBILITY_RUN_B: &str = "00000000-0000-0000-0000-000000000002";

fn exercise_visibility(db: &MongoDb) {
    use cadence_persistence::{
        mongodb::MongoVisibilityStore,
        visibility_reader::{VisibilityFilter, VisibilityRow, VisibilityStore},
    };
    let store = MongoVisibilityStore::open(db).unwrap();
    let first = VisibilityRow {
        workflow_id: "visibility".into(),
        run_id: VISIBILITY_RUN_A.into(),
        start_time_us: 10,
        workflow_type_name: "sample".into(),
        memo: vec![0, 255],
        ..Default::default()
    };
    let second = VisibilityRow {
        run_id: VISIBILITY_RUN_B.into(),
        ..first.clone()
    };
    for row in [&first, &second] {
        store
            .record_started(WORKFLOW_DOMAIN_ID, row.clone(), None)
            .unwrap();
    }
    let mut query = VisibilityFilter {
        domain_id: WORKFLOW_DOMAIN_ID.into(),
        min_start_time_us: 10,
        max_start_time_us: 10,
        workflow_type_name: Some("sample".into()),
        page_size: 1,
        ..Default::default()
    };
    assert_eq!(store.select(&query).unwrap(), std::slice::from_ref(&first));
    query.run_id = VISIBILITY_RUN_A.into();
    assert_eq!(store.select(&query).unwrap(), [second]);

    let closed = VisibilityRow {
        close_time_us: Some(20),
        close_status: Some(1),
        history_length: Some(4),
        ..first.clone()
    };
    store
        .record_closed(WORKFLOW_DOMAIN_ID, closed.clone(), None)
        .unwrap();
    store
        .record_started(WORKFLOW_DOMAIN_ID, first, None)
        .unwrap();
    query.run_id.clear();
    assert_eq!(store.select(&query).unwrap()[0].run_id, VISIBILITY_RUN_B);
    query.closed = true;
    query.close_status = Some(1);
    assert_eq!(store.select(&query).unwrap(), [closed]);
    query.close_status = Some(2);
    assert!(store.select(&query).unwrap().is_empty());
}

#[tokio::test]
#[ignore = "run after the MongoDB store tests and a database restart"]
async fn mongodb_workflow_stores_after_restart() {
    use cadence_persistence::{
        history_contract::GoHistoryV2Store,
        history_sql::ShardStore,
        mongodb::{MongoHistoryV2Store, MongoShardStore},
        sqlblobs::Encoding,
    };
    use cadence_persistence::{
        matching_blob::BlobEncoding, matching_native_task_store::MatchingTaskStoreBytes,
        mongodb::MongoMatchingTaskStore,
    };
    let db = connect(WORKFLOW_DB);
    let shards = MongoShardStore::new(&db);
    let history = MongoHistoryV2Store::open(&db, Encoding::ThriftRW).unwrap();
    assert_eq!(shards.get_shard(3).await.unwrap(), shard(2));
    let root = history_request();
    let branches = history.get_history_tree(root.clone()).await.unwrap();
    assert_eq!(branches.len(), 1);
    assert_eq!(branches[0].branch_id, CHILD_BRANCH);
    assert_eq!(
        branches[0].fork_time_unix_nanos,
        root.current_timestamp_unix_nanos
    );
    assert_eq!(branches[0].info, root.info);
    assert_eq!(branches[0].ancestors[0].branch_id, ROOT_BRANCH);
    assert_eq!(branches[0].ancestors[0].end_node_id, 2);
    let child = cadence_persistence::history_contract::HistoryBranchRequest {
        branch_id: CHILD_BRANCH.into(),
        min_node_id: 2,
        ancestors: branches[0].ancestors.clone(),
        ..root.clone()
    };
    assert_eq!(
        history
            .read_history_branch(child.clone())
            .await
            .unwrap()
            .nodes,
        vec![history_node(&child, 2, 4, false).data]
    );
    let reader = cadence_persistence::mongodb::MongoHistoryNodeStore::new(
        history.clone(),
        cadence_persistence::mongodb::MongoWorkflowStore::open(&db, Encoding::ThriftRW).unwrap(),
    );
    use cadence_persistence::history_reader::HistoryNodeStore;
    let tree_id = *uuid::Uuid::parse_str(ROOT_BRANCH).unwrap().as_bytes();
    let root_nodes = reader.select_nodes(3, tree_id, tree_id, 1, 2, 2).unwrap();
    assert_eq!(
        root_nodes
            .iter()
            .map(|node| node.txn_id)
            .collect::<Vec<_>>(),
        [2, 1]
    );
    history.delete_history_branch(child).await.unwrap();
    assert!(history
        .read_history_branch(root.clone())
        .await
        .unwrap()
        .nodes
        .is_empty());
    assert!(history.get_history_tree(root).await.unwrap().is_empty());
    let tasks = MongoMatchingTaskStore::open(&db, BlobEncoding::ThriftRW).unwrap();
    let key = matching_queue();
    let persisted = tasks.get_task_list(&key).unwrap();
    assert_eq!((persisted.range_id, persisted.data.ack_level), (2, 12));
    assert_eq!(tasks.get_tasks(&key, 12, 14, 10).unwrap()[0].task_id, 14);
    tasks.complete_task(&key, 14).unwrap();
    assert!(tasks.get_tasks(&key, 12, 14, 10).unwrap().is_empty());
    tasks.delete_task_list(&key, 2).unwrap();
    use cadence_persistence::{
        matching_domain_metadata::{DomainMetadataPersistence, GoSqlDomainPersistence},
        mongodb::MongoDomainStore,
    };
    let domains = MongoDomainStore::open(&db, "active").unwrap();
    let domain = GoSqlDomainPersistence::get_domain(&domains, Some("updated"), None).unwrap();
    assert_eq!(domain.info.description, "durable");
    assert_eq!(domains.get_metadata_version().unwrap(), 4);
    check_audit_pages(&domains);
    GoSqlDomainPersistence::delete_domain(&domains, &domain.info.uuid).unwrap();
    assert!(GoSqlDomainPersistence::get_domain(&domains, Some("updated"), None).is_err());
    assert_eq!(domains.get_metadata_version().unwrap(), 4);
    let queue = domains.read_domain_replication_messages(20, 5).unwrap();
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].id, 22);
    assert_eq!(
        domains.get_domain_replication_ack_levels().unwrap()["remote"],
        20
    );
    let (messages, token) = domains
        .read_domain_replication_dlq_page(-1, 1, 1, &[])
        .unwrap();
    assert_eq!(messages[0].payload, [0, 255]);
    let (messages, _) = domains
        .read_domain_replication_dlq_page(-1, 1, 1, &token)
        .unwrap();
    assert_eq!(messages[0].id, 1);
    domains.delete_domain_replication_dlq_range(0, 1).unwrap();
    assert_eq!(domains.domain_replication_dlq_size().unwrap(), 1);
    assert_eq!(
        domains.get_domain_replication_dlq_ack_levels().unwrap()["remote"],
        40
    );
    use cadence_persistence::{
        history_contract::VISIBILITY_TASK_CATEGORY, history_task_sql::HistoryTaskQuery,
        mongodb::MongoHistoryTaskStore,
    };
    let history_tasks = MongoHistoryTaskStore::open(&db).unwrap();
    let query = HistoryTaskQuery {
        shard_id: 3,
        category: VISIBILITY_TASK_CATEGORY,
        min_task_id: 11,
        max_task_id: 13,
        page_size: 1,
        ..Default::default()
    };
    assert_eq!(
        history_tasks.get_page(query.clone()).await.unwrap().tasks[0].task_id,
        11
    );
    assert_eq!(
        history_tasks.range_complete(query.clone()).await.unwrap(),
        1
    );
    assert_eq!(
        history_tasks.get_page(query).await.unwrap().tasks[0].task_id,
        12
    );
    use cadence_persistence::mongodb::MongoWorkflowStore;
    let executions = MongoWorkflowStore::open(&db, Encoding::ThriftRW).unwrap();
    let execution = executions
        .get_workflow_execution(3, WORKFLOW_DOMAIN_ID, WORKFLOW_ID, WORKFLOW_RUN_ID)
        .await
        .unwrap();
    assert_eq!(execution.execution_info.next_event_id, 4);
    assert_eq!(execution.buffered_events[0].data, vec![0x59, 0xff]);
    assert_eq!(
        executions
            .get_current_execution(3, WORKFLOW_DOMAIN_ID, WORKFLOW_ID)
            .await
            .unwrap()
            .run_id,
        WORKFLOW_RUN_ID
    );
    assert!(executions
        .get_active_cluster_selection_policy(3, WORKFLOW_DOMAIN_ID, WORKFLOW_ID, WORKFLOW_RUN_ID,)
        .await
        .unwrap()
        .is_none());
    use cadence_persistence::mongodb::MongoHistoryNodeStore;
    let reader = MongoHistoryNodeStore::new(history, executions);
    let domain = uuid::Uuid::parse_str(WORKFLOW_DOMAIN_ID).unwrap();
    let current = reader
        .select_current_execution(3, *domain.as_bytes(), WORKFLOW_ID)
        .unwrap()
        .unwrap();
    assert_eq!(
        uuid::Uuid::from_bytes(current.run_id).to_string(),
        WORKFLOW_RUN_ID
    );
    assert_eq!(current.state, 1);
    exercise_execution_pages(&db).await;
    use cadence_persistence::{mongodb::MongoVisibilityStore, visibility_reader::VisibilityStore};
    let visibility = MongoVisibilityStore::open(&db).unwrap();
    let closed = visibility
        .get_closed(WORKFLOW_DOMAIN_ID, VISIBILITY_RUN_A)
        .unwrap()
        .unwrap();
    assert_eq!(closed.memo, [0, 255]);
    assert_eq!(closed.history_length, Some(4));
    visibility
        .admin_delete(WORKFLOW_DOMAIN_ID, VISIBILITY_RUN_A)
        .unwrap();
    assert!(visibility
        .get_closed(WORKFLOW_DOMAIN_ID, VISIBILITY_RUN_A)
        .unwrap()
        .is_none());
    let dlq = cadence_persistence::mongodb::MongoReplicationDlqStore::open(&db, Encoding::ThriftRW)
        .unwrap();
    let query = dlq_query();
    let page = dlq.get_page(query.clone()).await.unwrap();
    assert_eq!(page.tasks[0].task_id, 14);
    assert_eq!(page.tasks[0].branch_token, [0, 255]);
    assert_eq!(dlq.count(3, "remote".into()).await.unwrap(), 2);
    dlq.delete(3, "remote".into(), 14).await.unwrap();
    assert!(dlq.get_page(query).await.unwrap().tasks.is_empty());
    use cadence_persistence::{
        history_task_dlq_cassandra::DlqKey, mongodb::MongoHistoryTaskDlqStore,
    };
    let history_dlq = MongoHistoryTaskDlqStore::open(&db).unwrap();
    let partition = history_dlq_partition();
    let checks = history_dlq
        .read_acks(3, partition.domain_id, partition.scope, partition.name)
        .await
        .unwrap();
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].key.scheduled_nanos, Some(0));
    let (rows, _) = history_dlq
        .read_tasks(
            partition,
            DlqKey::MINIMUM,
            DlqKey {
                scheduled_nanos: Some(1),
                task_id: 1,
            },
            2,
            &[],
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key, checks[0].key);
    use cadence_persistence::{
        mongodb::MongoSemaphoreStore, semaphores_native::SemaphorePersistenceBytes,
    };
    let semaphores = MongoSemaphoreStore::open(&db).unwrap();
    let domain = cadence_common::go_string::GoString::from(WORKFLOW_DOMAIN_ID);
    let name = cadence_common::go_string::GoString::from(&b"slots\xff"[..]);
    let owner = cadence_common::go_string::GoString::from(&b"owner\xff"[..]);
    let token = semaphores
        .get_semaphore_ownership_by_owner(&domain, &name, 0, &owner)
        .await
        .unwrap();
    assert_eq!(
        semaphores
            .get_semaphore_ownership_by_token(&domain, &name, 0, token)
            .await
            .unwrap(),
        owner
    );
    let page = semaphores
        .scan_semaphore_bucket(&domain, &name, 0, 1, None)
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 1);
    assert!(page.next_page_token.is_some());
    assert!(semaphores
        .release_semaphore_token(&domain, &name, 0, token, &owner)
        .await
        .unwrap());
    assert!(semaphores
        .get_semaphore_ownership_by_owner(&domain, &name, 0, &owner)
        .await
        .is_err());
    use cadence_persistence::{
        mongodb::MongoSemaphoreTaskStore, semaphore_tasks::SemaphoreTaskStore,
    };
    let waiters = MongoSemaphoreTaskStore::open(&db).unwrap();
    let bucket = semaphore_waiter_bucket();
    assert_eq!(
        waiters.get_bucket_state(&bucket).await.unwrap().ack_level,
        3
    );
    let tasks = waiters.get_tasks(&bucket, 3, 4, 1).await.unwrap();
    assert_eq!((tasks[0].task_id, tasks[0].hold_id), (4, 12));
    assert!(tasks[0].created_time.is_some());
    waiters.range_complete_tasks(&bucket, 3, 4).await.unwrap();
    assert_eq!(waiters.get_tasks_count(&bucket, 3).await.unwrap(), 0);
    db.teardown_test_database().unwrap();
}

fn matching_queue() -> cadence_persistence::matching_native_task_store::TaskListKeyBytes {
    cadence_persistence::matching_native_task_store::TaskListKeyBytes {
        domain_id: uuid::Uuid::nil(),
        name: cadence_common::go_string::GoString::from(&b"queue\xff"[..]),
        task_type: 0,
    }
}

#[test]
#[ignore = "requires a MongoDB replica set"]
fn mongodb_matching_tasks() {
    use cadence_persistence::{
        matching_blob::{BlobEncoding, TaskDataBytes, TaskListDataBytes},
        matching_native_task_store::{
            AllocatedTaskBytes, MatchingTaskStoreBytes, MatchingTaskStoreBytesError,
        },
        matching_task_store::MatchingTaskStoreError,
        mongodb::MongoMatchingTaskStore,
    };
    let db = connect(WORKFLOW_DB);
    let store = MongoMatchingTaskStore::open(&db, BlobEncoding::ThriftRW).unwrap();
    let key = matching_queue();
    let other_domain = uuid::Uuid::max();
    let cross_domain_queue = cadence_persistence::matching_native_task_store::TaskListKeyBytes {
        domain_id: other_domain,
        ..key.clone()
    };
    let task = |id| AllocatedTaskBytes {
        task_id: id,
        data: TaskDataBytes {
            workflow_id: cadence_common::go_string::GoString::from(&b"workflow\xfe"[..]),
            schedule_id: id,
            ..Default::default()
        },
    };

    assert_eq!(store.lease(&key, 0, 0, 10).unwrap().range_id, 1);
    store
        .update_task_list(
            &key,
            1,
            TaskListDataBytes {
                ack_level: 12,
                ..Default::default()
            },
            11,
        )
        .unwrap();
    let other_db = connect(WORKFLOW_DB);
    let other = MongoMatchingTaskStore::open(&other_db, BlobEncoding::ThriftRW).unwrap();
    let (one, two) = std::thread::scope(|scope| {
        let first = scope.spawn(|| store.lease(&key, 0, 1, 12));
        let second = scope.spawn(|| other.lease(&key, 0, 1, 12));
        (first.join().unwrap(), second.join().unwrap())
    });
    assert_eq!(
        [&one, &two]
            .into_iter()
            .filter(|result| result.is_ok())
            .count(),
        1
    );
    let leased = store.get_task_list(&key).unwrap();
    assert_eq!((leased.range_id, leased.data.ack_level), (2, 12));
    assert!(matches!(
        store.create_tasks_with_domains(&key, 1, 20, &[(key.domain_id, &task(13))]),
        Err(MatchingTaskStoreBytesError::Legacy(
            MatchingTaskStoreError::ConditionFailed(_)
        ))
    ));
    assert!(store.get_tasks(&key, 12, 15, 10).unwrap().is_empty());
    store
        .create_tasks_with_domains(
            &key,
            2,
            21,
            &[
                (key.domain_id, &task(13)),
                (key.domain_id, &task(14)),
                (other_domain, &task(15)),
            ],
        )
        .unwrap();
    assert!(store
        .create_tasks_with_domains(
            &key,
            2,
            25,
            &[(key.domain_id, &task(16)), (key.domain_id, &task(13))],
        )
        .is_err());
    assert_eq!(store.task_list_size(&key, 12).unwrap(), 2);
    let page = store.get_tasks(&key, 12, 14, 1).unwrap();
    assert_eq!(page[0].task_id, 13);
    assert_eq!(page[0].data.workflow_id, task(13).data.workflow_id);
    assert_eq!(page[0].data.created_nanos, 21);
    assert_eq!(store.get_tasks(&key, 13, 14, 10).unwrap()[0].task_id, 14);
    assert_eq!(
        store.get_tasks(&cross_domain_queue, 0, 15, 10).unwrap()[0].task_id,
        15
    );
    assert!(matches!(
        store.delete_task_list(&key, 1),
        Err(MatchingTaskStoreBytesError::Legacy(
            MatchingTaskStoreError::DeleteCount(0)
        ))
    ));
    assert_eq!(store.complete_tasks_less_than(&key, 14, 1).unwrap(), 1);
    assert_eq!(store.get_tasks(&key, 12, 14, 10).unwrap()[0].task_id, 14);
    exercise_matching_scanner(&store);
}

fn exercise_matching_scanner(store: &cadence_persistence::mongodb::MongoMatchingTaskStore) {
    use cadence_persistence::matching_task_store::{AllocatedTask, MatchingTaskStore, TaskListKey};
    let source = TaskListKey {
        domain_id: uuid::Uuid::nil(),
        name: "valid".into(),
        task_type: 0,
    };
    let second = TaskListKey {
        name: "valid-two".into(),
        ..source.clone()
    };
    MatchingTaskStore::lease(store, &source, 0, 0, 10).unwrap();
    MatchingTaskStore::lease(store, &second, 0, 0, 10).unwrap();
    let first = store.list_task_list(1, None).unwrap();
    assert_eq!(first.items[0].key, source);
    let page = store.list_task_list(1, first.next.as_ref()).unwrap();
    assert_eq!(page.items[0].key, second);
    assert!(page.next.is_none());
    let task = AllocatedTask {
        task_id: 1,
        data: Default::default(),
    };
    MatchingTaskStore::create_tasks_with_domains(
        store,
        &source,
        1,
        11,
        &[(source.domain_id, &task)],
    )
    .unwrap();
    assert_eq!(
        MatchingTaskStore::get_tasks(store, &source, 0, 1, 1).unwrap()[0].task_id,
        1
    );
    assert!(store.get_orphan_tasks(10).unwrap().is_empty());
    MatchingTaskStore::delete_task_list(store, &source, 1).unwrap();
    let orphans = store.get_orphan_tasks(10).unwrap();
    assert_eq!(orphans[0].key, source);
    assert_eq!(orphans[0].task_id, 1);
    MatchingTaskStore::complete_task(store, &source, 1).unwrap();
    assert!(store.get_orphan_tasks(10).unwrap().is_empty());
}

fn domain_metadata(
    id: u128,
    name: &str,
) -> cadence_persistence::matching_domain_metadata::MatchingDomainMetadata {
    use cadence_api::types::{DomainConfiguration, DomainInfo, DomainReplicationConfiguration};
    cadence_persistence::matching_domain_metadata::MatchingDomainMetadata {
        info: DomainInfo {
            uuid: uuid::Uuid::from_u128(id).to_string(),
            name: name.into(),
            description: "initial".into(),
            ..Default::default()
        },
        configuration: DomainConfiguration {
            workflow_execution_retention_period_in_days: 2,
            ..Default::default()
        },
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
        previous_failover_version: 0,
        failover_end_time_nanos: None,
        last_updated_time_nanos: 0,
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

#[test]
#[ignore = "requires a MongoDB replica set"]
fn mongodb_domain_notifications() {
    use cadence_persistence::{
        matching_domain_metadata::{
            DomainMetadataPersistence, GoSqlDomainPersistence, MatchingDomainMetadataError,
        },
        mongodb::MongoDomainStore,
    };
    let db = connect(WORKFLOW_DB);
    let store = MongoDomainStore::open(&db, "active").unwrap();
    let original = domain_metadata(1, "initial");
    let second = domain_metadata(2, "second");
    let duplicate_name = domain_metadata(3, "initial");
    assert_eq!(
        GoSqlDomainPersistence::create_domain(&store, &original).unwrap(),
        1
    );
    assert!(GoSqlDomainPersistence::create_domain(&store, &duplicate_name).is_err());
    assert_eq!(store.get_metadata_version().unwrap(), 2);

    // The stale create inserts its domain before checking the version. The
    // missing row below proves the transaction rolled back that insert.
    assert!(DomainMetadataPersistence::create_domain(&store, &second, 1).is_err());
    assert!(matches!(
        GoSqlDomainPersistence::get_domain(&store, Some("second"), None),
        Err(MatchingDomainMetadataError::NotFound(_))
    ));
    assert_eq!(
        GoSqlDomainPersistence::create_domain(&store, &second).unwrap(),
        2
    );

    let mut update = original.clone();
    update.notification_version = 3;
    update.info.name = "updated".into();
    update.info.description = "durable".into();
    let other_db = connect(WORKFLOW_DB);
    let other = MongoDomainStore::open(&other_db, "active").unwrap();
    let (one, two) = std::thread::scope(|scope| {
        let first = scope.spawn(|| GoSqlDomainPersistence::update_domain(&store, &update, 3));
        let second = scope.spawn(|| GoSqlDomainPersistence::update_domain(&other, &update, 3));
        (first.join().unwrap(), second.join().unwrap())
    });
    assert_eq!(
        [&one, &two]
            .into_iter()
            .filter(|result| result.is_ok())
            .count(),
        1
    );
    assert_eq!(store.get_metadata_version().unwrap(), 4);
    assert!(matches!(
        GoSqlDomainPersistence::get_domain(&store, Some("initial"), None),
        Err(MatchingDomainMetadataError::NotFound(_))
    ));
    let first = GoSqlDomainPersistence::list_domains(&store, 1, None).unwrap();
    assert_eq!(first.domains[0].info.name, "updated");
    assert_eq!(first.domains[0].notification_version, 3);
    let second =
        GoSqlDomainPersistence::list_domains(&store, 1, first.next_page_token.as_deref()).unwrap();
    assert_eq!(second.domains[0].info.name, "second");

    store
        .update_domain_replication_ack_level("remote".into(), 20)
        .unwrap();
    other
        .update_domain_replication_ack_level("remote".into(), 18)
        .unwrap();
    let (one, two) = std::thread::scope(|scope| {
        let first = scope.spawn(|| store.enqueue_domain_replication_message(vec![1]));
        let second = scope.spawn(|| other.enqueue_domain_replication_message(vec![2]));
        (
            first.join().unwrap().unwrap(),
            second.join().unwrap().unwrap(),
        )
    });
    assert_eq!((one.min(two), one.max(two)), (21, 22));
    store.delete_domain_replication_messages_before(22).unwrap();
    store
        .update_domain_replication_dlq_ack_level("remote".into(), 40)
        .unwrap();
    assert_eq!(
        store
            .enqueue_domain_replication_dlq_message(vec![0, 255])
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .enqueue_domain_replication_dlq_message(vec![2])
            .unwrap(),
        1
    );
    use cadence_persistence::{
        domain_audit::{DomainAuditLog, DOMAIN_AUDIT_OPERATION_TYPE_FAILOVER},
        matching_domain_metadata::GoDomainBlob,
    };
    for (event_id, bytes) in [(VISIBILITY_RUN_A, vec![0]), (VISIBILITY_RUN_B, vec![255])] {
        let blob = GoDomainBlob {
            data: bytes,
            encoding: "thriftrw".into(),
        };
        store
            .create_domain_audit_log(
                &DomainAuditLog {
                    event_id: event_id.into(),
                    domain_id: WORKFLOW_DOMAIN_ID.into(),
                    operation_type: DOMAIN_AUDIT_OPERATION_TYPE_FAILOVER,
                    created_time_nanos: 1_234_567_890,
                    last_updated_time_nanos: 1_234_567_891,
                    identity: "admin".into(),
                    identity_type: "user".into(),
                    comment: "operator request".into(),
                    state_before: blob.clone(),
                    state_after: blob,
                },
                0,
            )
            .unwrap();
    }
    check_audit_pages(&store);
}

fn check_audit_pages(store: &cadence_persistence::mongodb::MongoDomainStore) {
    use cadence_persistence::{
        domain_audit::DOMAIN_AUDIT_OPERATION_TYPE_FAILOVER,
        matching_domain_metadata::DomainMetadataPersistence,
    };
    let first = store
        .get_domain_audit_logs(
            WORKFLOW_DOMAIN_ID,
            DOMAIN_AUDIT_OPERATION_TYPE_FAILOVER,
            1,
            None,
        )
        .unwrap();
    assert_eq!(first.logs[0].event_id, VISIBILITY_RUN_A);
    assert_eq!(first.logs[0].state_before.data, [0]);
    let second = store
        .get_domain_audit_logs(
            WORKFLOW_DOMAIN_ID,
            DOMAIN_AUDIT_OPERATION_TYPE_FAILOVER,
            2,
            first.next_page_token.as_deref(),
        )
        .unwrap();
    assert_eq!(second.logs.len(), 1);
    assert_eq!(second.logs[0].event_id, VISIBILITY_RUN_B);
    assert_eq!(second.logs[0].state_after.data, [255]);
    assert!(second.next_page_token.is_none());
}

async fn exercise_history_tasks(db: &MongoDb) {
    use cadence_persistence::{
        history_contract::{
            CreateHistoryTasksRequest, DataBlob, HistoryTaskCategory, PersistenceError, Task,
            VISIBILITY_TASK_CATEGORY,
        },
        history_task_sql::HistoryTaskQuery,
        mongodb::MongoHistoryTaskStore,
    };
    let tasks = MongoHistoryTaskStore::open(db).unwrap();
    let timer = HistoryTaskCategory {
        category_type: 2,
        category_id: 2,
    };
    let task = |id: i64, timestamp| Task {
        task_id: id,
        task_type: 1,
        visibility_timestamp_unix_nanos: timestamp,
        data: DataBlob {
            data: id.to_be_bytes().to_vec(),
            encoding: "thriftrw".into(),
        },
    };
    let batch = CreateHistoryTasksRequest {
        shard_id: 3,
        range_id: 1,
        tasks_by_category: std::collections::BTreeMap::from([
            (VISIBILITY_TASK_CATEGORY, vec![task(11, 100), task(12, 110)]),
            (
                timer.clone(),
                vec![task(21, 1000), task(22, 1000), task(23, 1001)],
            ),
        ]),
        ..Default::default()
    };
    assert_eq!(
        tasks.create_history_tasks(batch.clone()).await.unwrap_err(),
        PersistenceError::ShardOwnershipLost {
            shard_id: 3,
            expected_range_id: 1,
            actual_range_id: 2
        }
    );
    let query = HistoryTaskQuery {
        shard_id: 3,
        category: timer.clone(),
        min_timestamp_unix_nanos: 1000,
        max_timestamp_unix_nanos: 1001,
        page_size: 1,
        ..Default::default()
    };
    assert!(tasks
        .get_page(query.clone())
        .await
        .unwrap()
        .tasks
        .is_empty());
    let current = CreateHistoryTasksRequest {
        range_id: 2,
        ..batch
    };
    tasks.create_history_tasks(current.clone()).await.unwrap();
    tasks.create_history_tasks(current).await.unwrap();
    let first = tasks.get_page(query.clone()).await.unwrap();
    assert_eq!(first.tasks, vec![task(21, 1000)]);
    let second = tasks
        .get_page(HistoryTaskQuery {
            next_page_token: first.next_page_token,
            ..query.clone()
        })
        .await
        .unwrap();
    assert_eq!(second.tasks, vec![task(22, 1000)]);
    assert!(second.next_page_token.is_empty());
    tasks.complete(3, timer, 21, 1000).await.unwrap();
    assert_eq!(
        tasks.get_page(query.clone()).await.unwrap().tasks,
        vec![task(22, 1000)]
    );
    tasks
        .complete_batch(3, query.category.clone(), vec![(22, 1001), (21, 1000)])
        .await
        .unwrap();
    assert_eq!(
        tasks.get_page(query.clone()).await.unwrap().tasks,
        vec![task(22, 1000)]
    );
    tasks
        .complete_batch(3, query.category.clone(), vec![(22, 1000)])
        .await
        .unwrap();
    assert!(tasks.get_page(query).await.unwrap().tasks.is_empty());
}

const WORKFLOW_DOMAIN_ID: &str = "74b29dbc-4b59-4d94-bd7a-060b60a8e290";
const WORKFLOW_RUN_ID: &str = "9ef813e8-f012-4e8a-94ec-4ccf7a204bab";
const WORKFLOW_ID: &str = "mongo-persisted-workflow";
const WORKFLOW_ID_SECOND: &str = "mongo-persisted-workflow-second";

async fn exercise_execution_pages(db: &MongoDb) {
    use cadence_persistence::{
        history_contract::ExecutionListFilter, mongodb::MongoWorkflowStore, sqlblobs::Encoding,
    };
    let store = MongoWorkflowStore::open(db, Encoding::ThriftRW).unwrap();
    let filter = ExecutionListFilter {
        shard_id: 3,
        domain_id: WORKFLOW_DOMAIN_ID.into(),
        page_size: 1,
        ..Default::default()
    };
    let first = store
        .list_concrete_executions(filter.clone())
        .await
        .unwrap();
    let info = &first.executions[0].execution_info;
    assert_eq!(info.workflow_id, WORKFLOW_ID);
    assert_eq!(info.next_event_id, 4);
    let second = store
        .list_concrete_executions(ExecutionListFilter {
            next_page_token: first.next_page_token,
            ..filter.clone()
        })
        .await
        .unwrap();
    let info = &second.executions[0].execution_info;
    assert_eq!(info.workflow_id, WORKFLOW_ID_SECOND);
    assert_eq!(info.next_event_id, 2);
    assert!(second.next_page_token.is_empty());
    let current = store
        .list_current_executions(ExecutionListFilter {
            workflow_id: Some(WORKFLOW_ID_SECOND.into()),
            ..filter
        })
        .await
        .unwrap();
    assert_eq!(
        current.executions[0].execution_info.workflow_id,
        WORKFLOW_ID_SECOND
    );
    assert_eq!(current.executions[0].execution_info.run_id, WORKFLOW_RUN_ID);
    assert!(current.next_page_token.is_empty());
    assert!(store
        .is_workflow_execution_exists(3, WORKFLOW_DOMAIN_ID, WORKFLOW_ID_SECOND, WORKFLOW_RUN_ID)
        .await
        .unwrap());
    assert!(!store
        .is_workflow_execution_exists(4, WORKFLOW_DOMAIN_ID, WORKFLOW_ID_SECOND, WORKFLOW_RUN_ID)
        .await
        .unwrap());
}

async fn exercise_workflow_mutations(db: &MongoDb) {
    use cadence_persistence::{
        history_contract::{
            CreateWorkflowExecutionRequest, CreateWorkflowMode, DataBlob, HistoryTaskCategory,
            HistoryTaskKey, KeyedBlob, PersistenceError, SelectWorkflowTimerTasksRequest, Task,
            UpdateWorkflowExecutionRequest, UpdateWorkflowMode, WorkflowExecutionInfo,
            WorkflowMutation, WorkflowRequest, WorkflowRequestMode, WorkflowSnapshot,
        },
        history_task_sql::HistoryTaskQuery,
        mongodb::{MongoHistoryTaskStore, MongoWorkflowStore},
        sqlblobs::Encoding,
    };
    let store = MongoWorkflowStore::open(db, Encoding::ThriftRW).unwrap();
    let task_store = MongoHistoryTaskStore::open(db).unwrap();
    let blob = DataBlob {
        data: vec![0x59, 0xff],
        encoding: "thriftrw".into(),
    };
    let info = WorkflowExecutionInfo {
        domain_id: WORKFLOW_DOMAIN_ID.into(),
        workflow_id: WORKFLOW_ID.into(),
        run_id: WORKFLOW_RUN_ID.into(),
        state: 1,
        next_event_id: 2,
        start_time_unix_nanos: 1_234_567_890,
        active_cluster_selection_policy: Some(blob.clone()),
        ..Default::default()
    };
    let create = CreateWorkflowExecutionRequest {
        shard_id: 3,
        range_id: 2,
        mode: CreateWorkflowMode::BrandNew,
        previous_run_id: String::new(),
        previous_last_write_version: 0,
        new_workflow_snapshot: WorkflowSnapshot {
            execution_info: info.clone(),
            activity_infos: vec![KeyedBlob {
                key: 5,
                value: blob.clone(),
            }],
            workflow_timer_tasks: vec![HistoryTaskKey {
                task_id: 8,
                version: 5,
            }],
            ..Default::default()
        },
        workflow_request_mode: WorkflowRequestMode::New,
        current_timestamp_unix_nanos: 0,
    };
    assert_eq!(
        store
            .create_workflow_execution(create.clone())
            .await
            .unwrap()
            .run_id,
        WORKFLOW_RUN_ID
    );
    assert!(matches!(
        store.create_workflow_execution(create.clone()).await,
        Err(PersistenceError::WorkflowAlreadyStarted { .. })
    ));
    let mut second = create;
    second.new_workflow_snapshot.execution_info.workflow_id = WORKFLOW_ID_SECOND.into();
    store.create_workflow_execution(second).await.unwrap();
    assert_eq!(
        store
            .get_active_cluster_selection_policy(
                3,
                WORKFLOW_DOMAIN_ID,
                WORKFLOW_ID,
                WORKFLOW_RUN_ID,
            )
            .await
            .unwrap(),
        Some(blob.clone())
    );
    store
        .delete_active_cluster_selection_policy(3, WORKFLOW_DOMAIN_ID, WORKFLOW_ID, WORKFLOW_RUN_ID)
        .await
        .unwrap();
    assert_eq!(
        store
            .select_workflow_timer_tasks(SelectWorkflowTimerTasksRequest {
                shard_id: 3,
                domain_id: WORKFLOW_DOMAIN_ID.into(),
                workflow_id: WORKFLOW_ID.into(),
                run_id: WORKFLOW_RUN_ID.into(),
            })
            .await
            .unwrap(),
        [HistoryTaskKey {
            task_id: 8,
            version: 5
        }]
    );
    let mut update = UpdateWorkflowExecutionRequest {
        mutation_id: uuid::Uuid::new_v4(),
        shard_id: 3,
        range_id: 2,
        mode: UpdateWorkflowMode::UpdateCurrent,
        update_workflow_mutation: WorkflowMutation {
            execution_info: WorkflowExecutionInfo {
                next_event_id: 4,
                ..info
            },
            condition: 2,
            delete_activity_infos: vec![5],
            new_buffered_events: Some(blob.clone()),
            workflow_requests: vec![WorkflowRequest {
                request_id: "802c07df-6fe9-4411-a646-a25928486184".into(),
                request_type: 1,
                ..Default::default()
            }],
            tasks_by_category: std::collections::BTreeMap::from([(
                HistoryTaskCategory {
                    category_type: -1,
                    category_id: -1,
                },
                vec![Task {
                    task_id: 31,
                    data: blob.clone(),
                    ..Default::default()
                }],
            )]),
            ..Default::default()
        },
        new_workflow_snapshot: None,
        workflow_request_mode: WorkflowRequestMode::New,
        current_timestamp_unix_nanos: 0,
    };
    assert!(matches!(
        store.update_workflow_execution(update.clone()).await,
        Err(PersistenceError::InvalidArgument(_))
    ));
    let unchanged = store
        .get_workflow_execution(3, WORKFLOW_DOMAIN_ID, WORKFLOW_ID, WORKFLOW_RUN_ID)
        .await
        .unwrap();
    assert_eq!(unchanged.execution_info.next_event_id, 2);
    assert_eq!(unchanged.activity_infos[0].value, blob);

    let transfer = HistoryTaskCategory {
        category_type: 1,
        category_id: 1,
    };
    update.update_workflow_mutation.tasks_by_category = std::collections::BTreeMap::from([(
        transfer.clone(),
        vec![Task {
            task_id: 31,
            data: blob.clone(),
            ..Default::default()
        }],
    )]);
    store
        .update_workflow_execution(update.clone())
        .await
        .unwrap();
    assert!(matches!(
        store.update_workflow_execution(update.clone()).await,
        Err(PersistenceError::DuplicateRequest { .. })
    ));
    update.update_workflow_mutation.workflow_requests.clear();
    assert!(matches!(
        store.update_workflow_execution(update).await,
        Err(PersistenceError::ConditionFailed(_))
    ));
    let changed = store
        .get_workflow_execution(3, WORKFLOW_DOMAIN_ID, WORKFLOW_ID, WORKFLOW_RUN_ID)
        .await
        .unwrap();
    assert_eq!(changed.execution_info.next_event_id, 4);
    assert!(changed.activity_infos.is_empty());
    assert_eq!(changed.buffered_events, vec![blob.clone()]);
    let tasks = task_store
        .get_page(HistoryTaskQuery {
            shard_id: 3,
            category: transfer,
            max_task_id: 32,
            page_size: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(tasks.tasks.len(), 1);
    assert_eq!(tasks.tasks[0].data, blob);
}
