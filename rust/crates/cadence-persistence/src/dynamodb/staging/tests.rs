use super::super::{binary, get_str, publish, Item};
use super::*;

const TABLE: &str = "cadence-staging-restart";
const HISTORY_EXPIRED: &str = "history-stage#expired";
const HISTORY_ACTIVE: &str = "history-stage#active";
const CHUNK: &str = "chunk#0000#0000";
const MATCHING_GUARDS: &str = "matching-stages";
const MATCHING_REFS: &str = "matching-stage#interrupted";
const MATCHING_TASKS: &str = "matching-test-rows";

async fn insert(table: &DynamoTable, rows: Vec<Item>) {
    let writes = rows
        .into_iter()
        .map(|row| table.insert(row).unwrap())
        .collect();
    table.transact(writes).await.unwrap();
}

fn guard(pk: &str, sk: &str, phase: &str, opened: &str, lease_until: Option<i64>) -> Item {
    let mut row = key(pk, sk);
    row.insert("phase".into(), string(phase));
    row.insert(opened.into(), number(1));
    if let Some(expiry) = lease_until {
        row.insert("lease_until".into(), number(expiry));
    }
    row
}

async fn seed(table: &DynamoTable) {
    let mut expired = guard(HISTORY_EXPIRED, "guard", "staging", "opened", Some(1));
    expired.insert("opened".into(), number(now() - 600));
    let mut rows = vec![
        expired,
        guard(
            HISTORY_ACTIVE,
            "guard",
            "staging",
            "opened",
            Some(now() + 600),
        ),
        guard(MATCHING_GUARDS, "interrupted", "pending", "created", None),
        guard(
            MATCHING_GUARDS,
            "active",
            "pending",
            "created",
            Some(now() + 600),
        ),
        guard(
            MATCHING_GUARDS,
            "committed",
            "committed",
            "created",
            Some(1),
        ),
        guard(
            MATCHING_GUARDS,
            "partly-cleaned",
            "abandoned",
            "created",
            Some(now() + 600),
        ),
        key("matching-receipts", "durable"),
    ];
    for pk in [HISTORY_EXPIRED, HISTORY_ACTIVE] {
        let mut chunk = key(pk, CHUNK);
        chunk.insert("data".into(), binary(b"staged bytes".to_vec()));
        rows.push(chunk);
    }
    let orphan = key(MATCHING_TASKS, "orphan");
    let committed = key(MATCHING_TASKS, "committed");
    for (mut row, stage) in [
        (orphan.clone(), "interrupted"),
        (committed.clone(), "committed"),
    ] {
        row.insert("stage".into(), string(stage));
        rows.push(row);
    }
    let mut reference = key(MATCHING_REFS, "0");
    reference.insert(
        "rows".into(),
        super::super::AttributeValue::L(vec![
            super::super::AttributeValue::M(orphan),
            super::super::AttributeValue::M(committed),
        ]),
    );
    rows.push(reference);
    for i in 0..5 {
        let mut reference = key("matching-stage#partly-cleaned", &i.to_string());
        reference.insert("rows".into(), super::super::AttributeValue::L(Vec::new()));
        rows.push(reference);
    }
    insert(table, rows).await;

    // Force filtered pagination in the Matching guard partition.
    insert(
        table,
        (0..40)
            .map(|i| {
                guard(
                    MATCHING_GUARDS,
                    &format!("committed#{i:02}"),
                    "committed",
                    "created",
                    None,
                )
            })
            .collect(),
    )
    .await;

    let mut publication = publish::Publication::unfenced(table);
    publication
        .save("record", "current", None, &"published History payload")
        .unwrap();
    assert!(publication
        .commit(key("history-write#1", "durable"))
        .await
        .unwrap());
    let row = table.get("record", "current").await.unwrap().unwrap();
    let committed_stage = get_str(&row, "revision").unwrap();
    table
        .client
        .update_item()
        .table_name(TABLE)
        .set_key(Some(key(committed_stage, "guard")))
        .update_expression("SET lease_until = :old, opened = :old")
        .expression_attribute_values(":old", number(1))
        .send()
        .await
        .unwrap();
}

async fn assert_retained(table: &DynamoTable) {
    for (pk, sk) in [
        (HISTORY_ACTIVE, "guard"),
        (HISTORY_ACTIVE, CHUNK),
        (MATCHING_GUARDS, "active"),
        (MATCHING_GUARDS, "committed"),
        (MATCHING_TASKS, "committed"),
        ("matching-receipts", "durable"),
        ("history-write#1", "durable"),
    ] {
        assert!(
            table.get(pk, sk).await.unwrap().is_some(),
            "missing {pk}/{sk}"
        );
    }
    let row = table.get("record", "current").await.unwrap().unwrap();
    assert!(table
        .get(get_str(&row, "revision").unwrap(), "guard")
        .await
        .unwrap()
        .is_some());
    assert_eq!(
        publish::load::<String>(table, row).await.unwrap(),
        "published History payload"
    );
}

async fn wait_for_recovery(table: &DynamoTable) {
    let abandoned = [
        (HISTORY_EXPIRED, "guard"),
        (HISTORY_EXPIRED, CHUNK),
        (MATCHING_GUARDS, "interrupted"),
        (MATCHING_REFS, "0"),
        (MATCHING_TASKS, "orphan"),
        (MATCHING_GUARDS, "partly-cleaned"),
        ("matching-stage#partly-cleaned", "4"),
    ];
    tokio::time::timeout(Duration::from_secs(65), async {
        loop {
            let mut remaining = false;
            for (pk, sk) in abandoned {
                remaining |= table.get(pk, sk).await.unwrap().is_some();
            }
            if !remaining {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("startup recovery did not drain the interrupted stages");
    assert_retained(table).await;
}

async fn check_stale_candidate_fences(table: &DynamoTable) {
    // Use the same stale snapshot for both contenders, modeling a candidate
    // obtained by the scan immediately before the writer renewed its lease.
    let cutoffs = Cutoffs::current();
    let kind = Guard {
        pending: "staging",
        opened: "opened",
    };
    let pk = "history-stage#renewal-race";
    insert(
        table,
        vec![guard(pk, "guard", kind.pending, kind.opened, Some(1))],
    )
    .await;
    let chunk = key(pk, CHUNK);
    table
        .transact(vec![
            kind.renew(table, pk, "guard").unwrap(),
            table.insert(chunk).unwrap(),
        ])
        .await
        .unwrap();
    assert!(!kind.claim(table, pk, "guard", cutoffs).await.unwrap());
    assert!(table.get(pk, CHUNK).await.unwrap().is_some());

    // When recovery wins, a late chunk transaction must fail in its entirety.
    let pk = "history-stage#abandon-race";
    insert(
        table,
        vec![guard(pk, "guard", kind.pending, kind.opened, Some(1))],
    )
    .await;
    assert!(kind.claim(table, pk, "guard", cutoffs).await.unwrap());
    let result = table
        .transact(vec![
            kind.renew(table, pk, "guard").unwrap(),
            table.insert(key(pk, CHUNK)).unwrap(),
        ])
        .await;
    assert!(result.unwrap_err().canceled_at(0));
    assert!(table.get(pk, CHUNK).await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "run via rust-ci dynamodb_local"]
async fn dynamodb_staging_restart() {
    let table = DynamoTable::from_aws_environment(TABLE).await;
    match std::env::var("CADENCE_DYNAMODB_TEST_PHASE").as_deref() {
        Ok("write") => {
            table.bootstrap().await.unwrap();
            seed(&table).await;
        }
        Ok("read") => {
            let service = DynamoTable::connect(TABLE, false).unwrap();
            wait_for_recovery(&service).await;
            drop(service);
            // An additional orphan makes the second pass observable.
            let sentinel = "history-stage#second-restart";
            insert(
                &table,
                vec![guard(sentinel, "guard", "abandoned", "opened", None)],
            )
            .await;
            let service = DynamoTable::connect(TABLE, false).unwrap();
            tokio::time::timeout(Duration::from_secs(15), async {
                while service.get(sentinel, "guard").await.unwrap().is_some() {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .expect("second startup did not finish abandoned cleanup");
            wait_for_recovery(&service).await;
            drop(service);
            check_stale_candidate_fences(&table).await;
        }
        _ => panic!("set CADENCE_DYNAMODB_TEST_PHASE to write or read"),
    }
}
