use aws_sdk_dynamodb::primitives::Blob;
use aws_sdk_dynamodb::types::{PutRequest, Select, WriteRequest};
use cadence_persistence::sqlblobs::cross_cluster_task_to_struct;

use super::{bytes, text, typed_transfer, TEST_TABLE};
use super::{AttributeValue, Client, CrossClusterTask, DataBlob, DynamoExecutionStore};
use super::{Encoding, GoExecutionStore, PersistenceError, Task};

const SHARD: i32 = 72;
const OTHER_SHARD: i32 = 73;
const BACKLOG: i64 = 1024;
const FIRST: i64 = BACKLOG + 1;
const SECOND: i64 = BACKLOG + 2;
const THIRD: i64 = BACKLOG + 3;
const LATE: i64 = BACKLOG + 4;
const END: i64 = BACKLOG + 5;
const EAST: &str = "east";
const WEST: &str = "west";
const LEGACY_STAGE: &str = "history-stage#legacy-cross-cluster-fixture";
const LOST_STAGE: &str = "history-stage#interrupted-cross-cluster-fixture";

fn cross_task(target: &str, id: i64) -> CrossClusterTask {
    let mut transfer_task = typed_transfer();
    transfer_task.task_id = id;
    transfer_task.task_list = target.into();
    CrossClusterTask {
        target_cluster: target.into(),
        transfer_task,
    }
}

fn legacy_task(task: CrossClusterTask) -> (String, Task) {
    let data = Encoding::ThriftRW
        .encode(&cross_cluster_task_to_struct(&task).unwrap())
        .unwrap();
    (
        task.target_cluster,
        Task {
            task_id: task.transfer_task.task_id,
            task_type: task.transfer_task.task_type,
            visibility_timestamp_unix_nanos: 0,
            data: DataBlob {
                data,
                encoding: Encoding::ThriftRW.as_str().into(),
            },
        },
    )
}

fn partition(kind: &str, target: &str) -> String {
    let hash: String = openssl::sha::sha256(target.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("history-cross-{kind}#{SHARD}#{hash}")
}

fn ordered_id(id: i64) -> String {
    format!("{:016x}", id as u64 ^ (1_u64 << 63))
}

async fn seed_legacy(client: &Client) {
    let mut batch: Vec<_> = (1..=FIRST)
        .map(|id| legacy_task(cross_task(EAST, id)))
        .collect();
    batch.push(legacy_task(cross_task(WEST, -5)));
    batch.push(legacy_task(cross_task(WEST, FIRST)));
    let payload = serde_json::to_vec(&batch).unwrap();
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
            .item("data", bytes(Blob::new(chunk)))
            .send()
            .await
            .unwrap();
    }
    put_legacy_batch(client, bytes(Blob::new(reference))).await;
    client
        .put_item()
        .table_name(TEST_TABLE)
        .item("pk", text(format!("history-cross-batches#{SHARD}")))
        .item("sk", text("revision"))
        .item("revision", text(LEGACY_STAGE))
        .send()
        .await
        .unwrap();

    let pk = partition("ack", EAST);
    let acks: Vec<_> = (1..=BACKLOG)
        .map(|id| {
            WriteRequest::builder()
                .put_request(
                    PutRequest::builder()
                        .item("pk", text(&pk))
                        .item("sk", text(ordered_id(id)))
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
}

async fn put_legacy_batch(client: &Client, payload: AttributeValue) {
    client
        .put_item()
        .table_name(TEST_TABLE)
        .item("pk", text(format!("history-cross-batches#{SHARD}")))
        .item("sk", text("batch#legacy-cross-cluster-fixture"))
        .item("revision", text(LEGACY_STAGE))
        .item("payload", payload)
        .send()
        .await
        .unwrap();
}

pub(super) async fn write(store: &DynamoExecutionStore, client: &Client) {
    let east = store.clone().with_queue_scope(SHARD, EAST.into());
    let west = store.clone().with_queue_scope(SHARD, WEST.into());
    seed_legacy(client).await;
    east.complete_cross_cluster_task(SHARD, LATE).await.unwrap();
    assert_eq!(
        east.get_cross_cluster_tasks(SHARD, 1, END, 10)
            .await
            .unwrap(),
        vec![cross_task(EAST, FIRST)]
    );
    put_legacy_batch(
        client,
        bytes(Blob::new(b"legacy cross batch may not be decoded again")),
    )
    .await;
    assert_eq!(
        west.get_cross_cluster_tasks(SHARD, -5, FIRST, 10)
            .await
            .unwrap(),
        vec![cross_task(WEST, -5)]
    );
    store
        .create_cross_cluster_tasks(OTHER_SHARD, vec![cross_task(EAST, FIRST)])
        .await
        .unwrap();

    // Simulate a process dying after reserving the second task.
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
    let sk = format!("8000000000000000#{}", ordered_id(SECOND));
    for kind in ["owner", "pending"] {
        client
            .put_item()
            .table_name(TEST_TABLE)
            .item("pk", text(partition(kind, EAST)))
            .item("sk", text(&sk))
            .item("revision", text(LOST_STAGE))
            .send()
            .await
            .unwrap();
    }
    assert_eq!(
        east.get_cross_cluster_tasks(SHARD, FIRST, END, 2)
            .await
            .unwrap(),
        vec![cross_task(EAST, FIRST)]
    );
}

pub(super) async fn read(store: &DynamoExecutionStore, client: &Client) {
    let east = store.clone().with_queue_scope(SHARD, EAST.into());
    let west = store.clone().with_queue_scope(SHARD, WEST.into());
    let replay = vec![
        cross_task(EAST, THIRD),
        cross_task(WEST, FIRST),
        cross_task(EAST, BACKLOG),
        cross_task(EAST, LATE),
        cross_task(EAST, SECOND),
    ];
    store
        .create_cross_cluster_tasks(SHARD, replay.clone())
        .await
        .unwrap();
    let first = east
        .get_cross_cluster_tasks(SHARD, 1, END, 1)
        .await
        .unwrap();
    assert_eq!(first, vec![cross_task(EAST, FIRST)]);
    for _ in 0..2 {
        east.complete_cross_cluster_task(SHARD, FIRST)
            .await
            .unwrap();
    }
    let second = east
        .get_cross_cluster_tasks(SHARD, first[0].transfer_task.task_id + 1, END, 1)
        .await
        .unwrap();
    assert_eq!(second, vec![cross_task(EAST, SECOND)]);

    store
        .create_cross_cluster_tasks(SHARD, replay)
        .await
        .unwrap();
    store
        .create_cross_cluster_tasks(SHARD, vec![cross_task(EAST, FIRST)])
        .await
        .unwrap();
    let mut conflict = cross_task(EAST, BACKLOG);
    conflict.transfer_task.task_list = "different".into();
    assert!(matches!(
        store
            .create_cross_cluster_tasks(SHARD, vec![conflict])
            .await,
        Err(PersistenceError::ConditionFailed(_))
    ));
    for (target, scoped, expected) in [
        (
            EAST,
            &east,
            vec![cross_task(EAST, SECOND), cross_task(EAST, THIRD)],
        ),
        (
            WEST,
            &west,
            vec![cross_task(WEST, -5), cross_task(WEST, FIRST)],
        ),
    ] {
        let pending = client
            .query()
            .table_name(TEST_TABLE)
            .consistent_read(true)
            .key_condition_expression("pk = :pk")
            .expression_attribute_values(":pk", text(partition("pending", target)))
            .select(Select::Count)
            .send()
            .await
            .unwrap();
        assert_eq!(pending.scanned_count(), 2);
        assert_eq!(
            scoped
                .get_cross_cluster_tasks(SHARD, -5, END, 10)
                .await
                .unwrap(),
            expected
        );
    }
    assert_eq!(
        east.get_cross_cluster_tasks(OTHER_SHARD, -5, END, 10)
            .await
            .unwrap(),
        vec![cross_task(EAST, FIRST)]
    );
    eprintln!("History cross-cluster index: {BACKLOG} acknowledged tasks and two pending rows per target after restart and replay");
}
