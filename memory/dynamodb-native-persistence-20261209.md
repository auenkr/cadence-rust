# Native DynamoDB persistence

Branch `t3/native-dynamodb-backend`. This is a new schema using the AWS Rust SDK. The Go source pinned at `1942827eb` does not register DynamoDB and its DynamoDB package has placeholder database methods. Cassandra and SQL are the behavioral references.

## Runtime inventory

| Entry point | Dependencies needed for DynamoDB |
| --- | --- |
| Matching and shared datastore factory, `cadence-matching/src/matching_task_store.rs::open_configured_default_store` | Legacy and byte-preserving task queue stores, lease fencing, write/scan/cleanup behavior, domain cache reader and config store. The default NoSQL factory currently recognizes Cassandra. |
| Consolidated launch and Frontend wiring in `cadence-matching/src/launcher.rs` | Domain CRUD/list, audit, replication queues and DLQ, dynamic config, visibility and the selected history read path. |
| Standalone History in `cadence-history/src/wiring/assembly/env.rs` | Shards, execution/current-run state, history trees and nodes, atomic state/task writes, queues and DLQ, visibility, semaphores, and domain reads. The Cassandra bundle currently includes concrete Cassandra visibility and History DLQ types. |
| Worker in `cadence-worker/src/persistence.rs` | The shared datastore factory, execution and history readers, domain replication and DLQ, visibility, task-list scan/cleanup and stores used by enabled Worker features. |

## Checkpoint

- `DynamoTable` provisions an on-demand table with string `pk` and `sk` keys and atomically initializes the schema marker and domain notification counter. Runtime verification checks the table design and schema version with no provisioning writes. The SDK supplies AWS credentials and region resolution, signing, and transport retries. Transaction conflicts also receive bounded retries using one request token per operation.
- `DynamoDomainStore` implements the domain CRUD/list subset of `DomainMetadataPersistence` using existing domain ThriftRW encoding. Domain ID, unique name and notification counter changes commit together. UUID pagination follows the SQL store's UUID order and cursor. Deleting a domain also deletes its name index.
- `DynamoShardStore` implements `ShardStore`. Shard creation is conditional, updates fence on the previous range ID, and reads preserve the incoming blob and encoding.
- `DynamoHistoryEvents` atomically publishes new branch metadata and its first node, appends nodes, forks, pages nodes in node-ID/descending transaction order, and lists branches within a tree. Nodes store the existing opaque Cadence event blobs. Physical branch deletion, cluster-wide branch scans, and the complete `GoHistoryV2Store` implementation remain open.
- `DynamoConfigStore` supports conditional inserts and latest-version reads for each dynamic or operational config row type. Its payload and encoding are preserved.
- Cargo feature `cadence-persistence/dynamodb` enables the Rust adapters. Service startup registration is gated. The mutable-state and task transactions, matching task stores, replication and audit stores, visibility, semaphores, and backend-aware service wiring are still required for an SDK workflow gate.
- Before production registration, address DynamoDB's 400 KiB item and 4 MiB transaction limits. The History manager defaults to a 14 MiB append limit. Go's default Matching write batch size is 100, which reaches DynamoDB's 100-action transaction limit before adding a lease condition as a separate action. A staged payload needs an atomic publication record fenced by the shard or queue revision, plus retry and orphan cleanup coverage.

## CI

Reproduce the clean crate and database restart gate with:

```sh
gh workflow run rust-ci.yml --ref t3/native-dynamodb-backend -f package=cadence-persistence -f clean_target=true -f dynamodb_local=true
```

The gate uses DynamoDB Local 2.6.1 with a persistent container filesystem, and a fresh Rust test process after restarting the container. Evidence records the exact Git SHA, pinned image, Rust test binary SHA256, and write/read phase exit codes. Its test covers stale notification versions, duplicate domain names and IDs, atomic rename rollback, UUID paging, stale shard ownership, event append replay and conflicting retry, fork ancestry, decoding WorkflowExecutionStarted and WorkflowExecutionCompleted event blobs after restart, and independent latest-version config reads. It exercises adapter contracts directly. Service startup, SDK workflows, and real AWS behavior require separate validation.

The existing `.github/workflows/matching-mixed-gate.yml` and `tests/gates/run-history-restartgate.py` are references for SDK and failure/recovery coverage. A mixed Matching test needs explicit datastore placement so Go can keep serving domains and workflow state from its supported store while Rust owns the DynamoDB Matching queues. The full DynamoDB SDK gate needs Rust services for every store the workflow exercises. Include a task or workflow that remains pending across a database and service restart, and verify completion and history through an existing SDK.

| Run | Head | Conclusion |
| --- | --- | --- |
| [AWS SDK lock generation](https://github.com/auenkr/cadence-rust/actions/runs/48190375292) | `fedbb8cca114c2163824e180800c1e7016c11bda` | Success |
| [Initial domain/shard CI](https://github.com/auenkr/cadence-rust/actions/runs/48191217358) | `5ff84388061bda6085dd056b9f88b6ea0975bda7` | Failed at clippy compilation because the generic SDK error display needed a static lifetime bound. Fixed in `8d4f1a566`. |
| [History checkpoint crate CI](https://github.com/auenkr/cadence-rust/actions/runs/48192097306) | `8d4f1a56611d78ed3d4c3ae0dfcbc6b9ebd0a1fd` | Clippy and crate tests passed. The database container failed before the write phase because the Java entrypoint required explicit `-jar DynamoDBLocal.jar`. Fixed in `a325db046`. The unexecuted test binary SHA256 was `3ad6f539d5d8f7fb58e86748d2fdf9a8a66c8580b028f2fdb45826c792cc27f8`. |
| [Clean persistence crate and DynamoDB restart](https://github.com/auenkr/cadence-rust/actions/runs/48193519367) | `a325db04647d0310a0296478fe1611bb488ae41e` | Success. Clippy, crate tests and both DynamoDB phases passed. Rust test binary SHA256 `787fccffdfe4f7b62ef02e8fe948c766f8b194dc99d3dc62eeacc636481a8101`. |
| [Clean workspace and DynamoDB restart](https://github.com/auenkr/cadence-rust/actions/runs/48192725696) | `a325db04647d0310a0296478fe1611bb488ae41e` | Success. Formatting, workspace Clippy followed by workspace tests, and both DynamoDB phases passed. Rust test binary SHA256 `787fccffdfe4f7b62ef02e8fe948c766f8b194dc99d3dc62eeacc636481a8101`. |
