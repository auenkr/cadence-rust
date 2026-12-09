use std::sync::Arc;

use aws_sdk_dynamodb::primitives::Blob;
use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;
use cadence_persistence::dynamodb::{DynamoMatchingTaskStore, DynamoTable};
use cadence_persistence::matching_blob::{encode_task_list, TaskListData};
use cadence_persistence::matching_native_task_store::TaskListKeyBytes;
use cadence_persistence::matching_task_store::{
    MatchingTaskStore, MatchingTaskStoreError, TaskListKey, TaskListPageToken,
};
use uuid::Uuid;

const TABLE: &str = "cadence-matching-catalog";

fn queue(domain: u128, name: impl Into<String>, task_type: i32) -> TaskListKey {
    TaskListKey {
        domain_id: Uuid::from_u128(domain),
        name: name.into(),
        task_type,
    }
}

fn queues() -> Vec<TaskListKey> {
    let prefix = "a".repeat(452);
    vec![
        queue(0, "", i32::MIN),
        queue(0, "a\0", 0),
        queue(0, &prefix, 0),
        queue(0, format!("{prefix}a"), -1),
        queue(0, format!("{prefix}a"), 2),
        queue(0, format!("{prefix}z"), 0),
        queue(0, "é".repeat(4096), 0),
        queue(1, "legacy", 0),
    ]
}

fn token(key: &TaskListKey) -> TaskListPageToken {
    TaskListPageToken {
        shard_id: 0,
        domain_id: key.domain_id,
        name: key.name.clone(),
        task_type: key.task_type,
    }
}

async fn put_old_list(client: &Client, queue: &TaskListKey, active: bool) {
    let mut bytes = queue.domain_id.as_bytes().to_vec();
    bytes.extend_from_slice(&queue.task_type.to_be_bytes());
    bytes.extend_from_slice(queue.name.as_bytes());
    let digest = openssl::sha::sha256(&bytes)
        .map(|byte| format!("{byte:02x}"))
        .join("");
    let mut put = client
        .put_item()
        .table_name(TABLE)
        .item("pk", AttributeValue::S(format!("matching#{digest}")))
        .item("sk", AttributeValue::S("list".into()))
        .item("matching_kind", AttributeValue::S("list".into()))
        .item(
            "domain_id",
            AttributeValue::B(Blob::new(queue.domain_id.as_bytes().to_vec())),
        )
        .item(
            "queue_name",
            AttributeValue::B(Blob::new(queue.name.as_bytes())),
        )
        .item("task_type", AttributeValue::N(queue.task_type.to_string()))
        .item("range_id", AttributeValue::N("7".into()))
        .item("revision", AttributeValue::S(Uuid::new_v4().to_string()));
    if active {
        put = put.item(
            "data",
            AttributeValue::B(Blob::new(encode_task_list(&TaskListData {
                ack_level: 42,
                ..Default::default()
            }))),
        );
    }
    put.send().await.unwrap();
}

fn verify_pages(store: &DynamoMatchingTaskStore, expected: &[TaskListKey]) {
    for size in [1, 2, 5, expected.len(), usize::MAX] {
        let mut cursor = None;
        for (index, keys) in expected.chunks(size).enumerate() {
            let page = store.list_task_list(size, cursor.as_ref()).unwrap();
            assert_eq!(
                page.items.iter().map(|item| &item.key).collect::<Vec<_>>(),
                keys.iter().collect::<Vec<_>>()
            );
            let expected_next = ((index + 1).saturating_mul(size) < expected.len())
                .then(|| token(keys.last().unwrap()));
            assert_eq!(page.next, expected_next);
            cursor = page.next;
        }
    }
    let page = store
        .list_task_list(2, Some(&token(expected.last().unwrap())))
        .unwrap();
    assert!(page.items.is_empty());
    assert!(page.next.is_none());
}

pub async fn write(client: &Client) {
    let table = DynamoTable::new(client.clone(), TABLE);
    table.bootstrap().await.unwrap();
    let store = DynamoMatchingTaskStore::new(table.clone()).unwrap();
    assert!(matches!(
        store.list_task_list(0, None),
        Err(MatchingTaskStoreError::MissingLimit)
    ));

    let expected = queues();
    put_old_list(client, &expected[7], true).await;
    put_old_list(client, &queue(2, "old tombstone", 0), false).await;
    for i in 0..8 {
        client
            .put_item()
            .table_name(TABLE)
            .item("pk", AttributeValue::S(format!("unrelated#{i}")))
            .item("sk", AttributeValue::S("task".into()))
            .item("data", AttributeValue::B(Blob::new(vec![0; 300_000])))
            .send()
            .await
            .unwrap();
    }
    cadence_persistence::matching_native_task_store::MatchingTaskStoreBytes::lease(
        &store,
        &TaskListKeyBytes {
            domain_id: Uuid::nil(),
            name: b"a\xff".as_slice().into(),
            task_type: 0,
        },
        0,
        0,
        0,
    )
    .unwrap();
    for key in &expected[..7] {
        store.lease(key, 0, 0, 1).unwrap();
    }
    verify_pages(&store, &expected);
    let legacy = store.list_task_list(1, Some(&token(&expected[6]))).unwrap();
    assert_eq!(
        (legacy.items[0].range_id, legacy.items[0].data.ack_level),
        (7, 42)
    );

    let competing = DynamoMatchingTaskStore::new(table).unwrap();
    let key = expected[3].clone();
    let delete_key = key.clone();
    let deleting = store.clone();
    let start = Arc::new(std::sync::Barrier::new(2));
    let waiting = start.clone();
    let delete = tokio::task::spawn_blocking(move || {
        waiting.wait();
        deleting.delete_task_list(&delete_key, 1)
    });
    let lease_key = key.clone();
    let lease = tokio::task::spawn_blocking(move || {
        start.wait();
        competing.lease(&lease_key, 0, 1, 2)
    });
    let deleted = delete.await.unwrap().is_ok();
    let leased = lease.await.unwrap().is_ok();
    assert_ne!(deleted, leased);
    if leased {
        store.delete_task_list(&key, 2).unwrap();
    }
    assert!(matches!(
        store.get_task_list(&key),
        Err(MatchingTaskStoreError::NotFound)
    ));
    let mut without = expected.clone();
    without.remove(3);
    verify_pages(&store, &without);
    let continuation = store.list_task_list(1, Some(&token(&key))).unwrap();
    assert_eq!(continuation.items[0].key, expected[4]);
    let recreated = store.lease(&key, 0, 0, 3).unwrap();
    assert_eq!(recreated.range_id, if deleted { 2 } else { 3 });
    assert!(store.delete_task_list(&key, 1).is_err());
    verify_pages(&store, &expected);
    println!(
        "Matching catalog migrated legacy rows and paginated across fenced delete and recreation"
    );
}

pub async fn read(client: &Client) {
    let table = DynamoTable::new(client.clone(), TABLE);
    table.verify().await.unwrap();
    let store = DynamoMatchingTaskStore::new(table).unwrap();
    verify_pages(&store, &queues());
    let empty = store
        .list_task_list(1, Some(&token(&queue(u128::MAX, "after", 0))))
        .unwrap();
    assert!(empty.items.is_empty());
    assert!(empty.next.is_none());
    println!("Matching catalog resumed ordered pagination after DynamoDB and client restart");
}
