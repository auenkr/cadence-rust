# Native DynamoDB workflow topology

Integration branch `t3/native-dynamodb-topology` starts at `0fcddf0c3176dbc8c022161273e6f54a189f09dc`, which includes the validated MongoDB integration. It merges `origin/t3/history-dynamodb-store` through `ac0dab61e`, including the Matching and History checkpoint implementations and the standalone History override evidence. The merge retains both lockfile dependencies and both History configuration paths. The Go source pinned at `1942827eb` contains an unregistered DynamoDB plugin stub. Production DynamoDB interoperability here uses the Go SDK as a client of the four Rust services.

## Configuration

Build the service binaries with `cadence-server/dynamodb,cadence-history/dynamodb,cadence-worker/dynamodb`. Run standalone `cadence-history`, standalone `cadence-worker`, and `cadence-server` for Frontend and Matching. Select the native DynamoDB datastore in every service configuration:

```yaml
persistence:
  defaultStore: dynamodb-workflow
  visibilityStore: dynamodb-workflow
  datastores:
    dynamodb-workflow:
      nosql:
        pluginName: dynamodb
        keyspace: cadence_workflow
```

The AWS SDK supplies credentials, region, endpoint configuration, and request signing. Runtime verifies the existing table and schema marker. For explicit startup provisioning, add `dynamodbBootstrap: true` to the NoSQL stanza. This creates the table with string `pk` and `sk` keys and initializes the schema marker and domain metadata counter. AWS deployments can enable table TTL on `expires_at` to reclaim expired basic visibility and domain audit rows. Their read paths enforce expiration independently of physical TTL reclamation.

Basic visibility shares the workflow table. Elasticsearch or Pinot can still be configured through the existing advanced visibility wiring. The existing standalone Matching queue and History execution overrides are available for their mixed-cluster configurations. Native workflow selection and a standalone override are mutually exclusive.

## Native storage paths

- The shared factory opens the existing shard, execution and task, history branch, history node reader, Matching queue, domain, and config adapters. Frontend admin workflow deletion uses the selected execution and branch stores. Worker scanners use the same native data.
- Basic visibility changes its run pointer and ordered row together in one transaction. It supports bounded listing by start time and a time/run cursor, closed reads, and deletion. A delayed start leaves an existing closed row intact.
- Domain replication and its DLQ use separate metadata revision fences. They preserve Go queue payload bytes, ID allocation, monotonic acknowledgements, bounded reads and purge. Domain audit uses the existing Go time/event page token and opaque state snapshot bytes.
- History's per-domain transfer and timer task DLQ stores acknowledgements by shard and preserves the ordering distinction between Go's zero time and Unix epoch. History replication DLQ continues to use the execution adapter from the checkpoint.
- Semaphore grants and releases update token and owner records atomically and preserve raw Go strings. Waiter writes are fenced by the bucket range, with neighboring IDs grouped to fit the Go writer's 100-task batch in one transaction.

## Known limits and open validation

The native DynamoDB gates target a single-cluster configuration. Multi-cluster replication and failover, managed AWS IAM and TTL setup, advanced visibility, and production-scale workload behavior require separate validation. DynamoDB basic visibility, audit and queue rows use the native item limits. Semaphore waiter writes that cross more than 99 nonempty task groups are rejected atomically. The existing async-workflow queue remains unsupported for this topology, as with the MongoDB workflow factory. DynamoDB deployments use the standalone `cadence-history` binary.

## Hosted gates

```sh
gh workflow run rust-ci.yml --ref t3/native-dynamodb-topology -f clean_target=true -f dynamodb_local=true
gh workflow run sqlite-e2e.yml --ref t3/native-dynamodb-topology -f dynamodb_workflow_store=true
gh workflow run sqlite-e2e.yml --ref t3/native-dynamodb-topology -f mongodb_workflow_store=true
```

The DynamoDB SDK input provisions the native table through the service startup path. It builds and starts the four Rust services, runs the pinned SDK samples for workflows, activities, timers, child workflows, and signals, and verifies a queued signal progresses on the same run after the SDK worker, database, and all services restart. It records the service hashes and DynamoDB row-family counts before and after the database restart. It checks that no SQLite files were created in the working directory.

| Run | Head | Result |
| --- | --- | --- |
| [Standalone History checkpoint workspace](https://github.com/auenkr/cadence-rust/actions/runs/48213447797) | `a4a09f0afd6c826e90ebb72764384c71a56b7f28` | Success. Checkpoint evidence is in [the standalone History report](evidence/history-dynamodb-store-20261209.md). |
| [DynamoDB SDK first wiring build](https://github.com/auenkr/cadence-rust/actions/runs/48217069589) | `31154ae6d43768c99e02214b6893ab34092215aa` | Superseded during SDK sample setup. The four Rust services and SDK workers started, and the worker's system domain and task-list scanner were visible. The sample domain registered durably, but the response returned an error because the domain replication queue was missing at that head. The later branch implements that queue. |
| [Visibility and replication/DLQ checkpoint](https://github.com/auenkr/cadence-rust/actions/runs/48217751149) | `768d48969dd331db0b5010f42e018de324313ce6` | Success. Clean-target Clippy and workspace tests passed, followed by DynamoDB Local write and restart/read. [Storage evidence](evidence/dynamodb-workflow-topology/visibility-and-queues.txt) |
| [Initial all-Rust DynamoDB SDK and restart](https://github.com/auenkr/cadence-rust/actions/runs/48218824727) | `d44d7dce84e03e7111842b2ec81191edb9494f02` | Success. The activity completed, the timer fired, and the queued signal advanced its decision task after restart. Execution, history, Matching, and visibility records survived the database restart. The SQLite file count was zero. [SDK evidence](evidence/dynamodb-workflow-topology/dynamodb-sdk-checkpoint.txt) |
| [All-Rust MongoDB SDK regression](https://github.com/auenkr/cadence-rust/actions/runs/48218732983) | `d44d7dce84e03e7111842b2ec81191edb9494f02` | Success. The SDK samples and in-flight restart passed on MongoDB. |
| [First clean workspace with audit and semaphore waiters](https://github.com/auenkr/cadence-rust/actions/runs/48218650492) | `d44d7dce84e03e7111842b2ec81191edb9494f02` | Clippy rejected two immutable loop conditions. The bound checks moved ahead of the loops in the next code head. |
| [Run-pinned MongoDB regression](https://github.com/auenkr/cadence-rust/actions/runs/48220071409) | `ea8c481504de3a4534bebc0570e8af47f46af7f8` | Success. Recovery was checked against the exact SDK run ID. [Regression evidence](evidence/dynamodb-workflow-topology/mongodb-sdk-regression.txt) |
| [DynamoDB SDK early timer-history probe](https://github.com/auenkr/cadence-rust/actions/runs/48220033898) | `ea8c481504de3a4534bebc0570e8af47f46af7f8` | The workflows, activity, and signal ran. The timer assertion read an open run before its activity finished. The gate now waits for closed visibility before reading activity and timer history. [Run evidence](evidence/dynamodb-workflow-topology/sdk-early-history-probe.txt) |
| [Final all-Rust DynamoDB SDK gate](https://github.com/auenkr/cadence-rust/actions/runs/48221391411) | `8d03ad5ee5f0ca5ba7485e0838c35edb0cf959bb` | Success. The Go SDK completed the Hello World, timer, and child workflows. The timer fired and the activity completed in recorded history. Two signals remained on the exact run across database, service, and SDK-worker restarts, followed by a new decision completion. The DynamoDB checkpoint counts matched and the SQLite file count was zero. [Final SDK evidence and binary hashes](evidence/dynamodb-workflow-topology/final-sdk.txt) |
| [Final clean-target workspace and DynamoDB storage gate](https://github.com/auenkr/cadence-rust/actions/runs/48219477618) | `2bf8bc2282409538b1748b51c54af54d8fa6b42e` | Success. Formatting, uncached workspace Clippy, workspace tests, and both DynamoDB Local phases passed. The fixture covered domain replication and audit, visibility, History DLQ, concurrent semaphore ownership, a fenced 100-task waiter batch, and restart. This head has identical Rust sources and Rust CI workflow to the final SDK gate head. [Final workspace evidence and binary hash](evidence/dynamodb-workflow-topology/final-workspace.txt) |
