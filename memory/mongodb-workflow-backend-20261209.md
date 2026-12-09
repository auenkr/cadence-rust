# MongoDB persistence development

Branch `t3/mongodb-workflow-backend` is based on `57212e2abc8727dc13ce08b1c181a6e102592d79` (see the exact checkpoint heads below). Go reference `1942827eba428917911824b8b701d0ff9861fb73`. The pinned MongoDB plugin implements cluster configuration. Its workflow factory contains unimplemented methods and successful stub operations. This branch reuses the driver, Go BSON schema and config interop oracle from `origin/t3/mongodb-persistence-20261209`. The Go MongoDB workflow stubs are not registered in Rust.

## Service configuration

Dynamic configuration can use a dedicated MongoDB datastore. For example, an overlay on a working deployment can contain:

```yaml
persistence:
  datastores:
    mongo-config:
      nosql:
        pluginName: mongodb
        hosts: 127.0.0.1
        port: 27017
        user: cadence
        password: ${CADENCE_MONGODB_PASSWORD}
        keyspace: cadence_config
dynamicconfig:
  client: configstore
  configstore:
    datastore: mongo-config
    pollInterval: 10s
    updateRetryAttempts: 2
    FetchTimeout: 2s
    UpdateTimeout: 2s
```

Frontend, Matching, History and Worker resolve the dedicated client. The startup connection creates or verifies the unique `cluster_config` index on `(rowtype, version)`. MongoDB users need index creation and normal collection read/write privileges. The driver uses its default SCRAM authentication database (admin) when credentials are supplied. The datastore name is a Rust configuration extension. Existing Go-compatible configstore deployments without the selector still resolve their default store. Operational dynamic config and isolation-group config continue to use the existing workflow persistence factory.

Basic visibility can use a separate MongoDB datastore by setting `persistence.visibilityStore` to its name. History writes visibility rows and Frontend reads them. The SDK visibility gate uses SQLite for workflow state and tests both MongoDB roles together. Set `persistence.defaultStore` to a MongoDB datastore to use it for workflow state. Workflow storage requires a writable replica set. Configure credentials when the replica set requires authentication. MongoDB is unsupported for `advancedVisibilityStore`. The dedicated dynamic configuration datastore selector must name a datastore distinct from the workflow and visibility stores.

For an all-MongoDB deployment, set both persistence roles in the service configuration:

```yaml
persistence:
  defaultStore: mongo-workflow
  visibilityStore: mongo-workflow
  datastores:
    mongo-workflow:
      nosql:
        pluginName: mongodb
        hosts: mongo-1.example.net,mongo-2.example.net,mongo-3.example.net
        port: 27017
        user: cadence
        password: ${CADENCE_MONGODB_PASSWORD}
        keyspace: cadence_workflow
```

Retain the deployment's History shard count, cluster metadata, and service addresses. Every configured seed and every host advertised by the replica set must resolve from the Rust services. Startup creates collections and verifies indexes, including uniqueness and TTL indexes. Give the service identity collection and index creation privileges in the database in addition to read and write access. The SQLite workflow schema is unnecessary for this configuration. The checked-in `schema/mongodb/schema.json` is the schema used by the Go-compatible config oracle. The workflows' collections and indexes are declared alongside their Rust store implementations.

## Native storage checkpoints

- `MongoShardStore` implements `ShardStore` using the shard ID as the collection key and an atomic predicate on the persisted range ID. Writes use majority acknowledgment, and lost ownership returns the persisted range.
- `MongoHistoryV2Store` implements `GoHistoryV2Store`, including bounded node reads, ordered tree pages, forks and deletion. It uses the Go SQL blob and page encodings and the Go NoSQL ancestor cleanup rules. One per-tree transaction write lock serializes new nodes, forks and deletion. A duplicate tree row after a node insert exercises server-side rollback.
- `MongoMatchingTaskStore` implements the native byte-preserving Matching contract. Queue and task identities use BSON binary for Go string bytes and domain UUIDs. A transaction writes both the lease fence and the cross-domain task batch. Reads and completion are ordered and bounded.
- `MongoDomainStore` supports domain CRUD and listing through the domain metadata contracts. The global notification-version CAS rolls back the metadata write on conflict. Domain replication queue and DLQ changes serialize on their respective metadata rows, retain byte payloads, and keep acknowledgements monotonic. Domain audit uses the Go snapshot blobs and cursor with a TTL index.
- `MongoHistoryTaskStore` supports immediate transfer, replication and visibility categories plus scheduled timers. Batches take a write lock on the shard range record in the transaction. Bounded reads and completion use the stored category, timestamp and task ID keys.
- `MongoWorkflowStore` provides concrete execution and current-run persistence with create, update, conflict resolution, deletion and indexed scans. It stores the Go execution blob and separates mutable-state entries into individual documents. The driver commits workflow state, current-run pointers, request deduplication and queued History tasks in one shard-fenced transaction. `MongoExecutionStore` implements the History execution contract with transfer, timer, visibility, replication, cross-cluster, and dead-letter task operations. Active-cluster selection policies have a separate deletion lifecycle.
- `MongoHistoryNodeStore` provides Frontend history and current execution reads through the persisted node, branch and workflow rows.
- `MongoVisibilityStore` implements basic visibility writes, paged reads and deletion. A close replaces the open row by domain and run ID. Duplicate starts leave the committed row intact. TTL values, when provided, apply to both the MongoDB index and read predicates.
- `MongoReplicationDlqStore` implements first-write-wins delivery for replication tasks, per-shard and per-source counts and reads, and transactional bounded deletion.
- `MongoHistoryTaskDlqStore` implements per-domain task partitions and acknowledgement records. Its ordered key distinguishes Go zero time from Unix epoch.
- `MongoSemaphoreStore` uses unique indexes to enforce one hold per token and owner in a bucket. `MongoSemaphoreTaskStore` fences waiter creates in a transaction with the bucket lease.

The workflow adapters require a MongoDB replica set. The CI lane starts an authenticated, resource-capped MongoDB 7.0 instance, runs the pinned Go config oracle and the Rust test binary, and restarts MongoDB before verifying persisted rows. It records the full head SHA, Go source SHA, exit codes and Rust test hash. The SQLite SDK gate separately exercises the configured MongoDB config role through production service entry points and the existing Go SDK.

## CI evidence

| Run | Head | Result |
| --- | --- | --- |
| [Config interoperability and concurrent version writes](https://github.com/auenkr/cadence-rust/actions/runs/48196120415) | `1fbed01f4fd38d2e1eed9863d6d5f08b16704421` | MongoDB job passed both Rust cases and Go verification. Workspace formatting failed on this pre-format head. Rust binary SHA256 `ea3299f25df940cd965a8a456456d53d996ed4d7219e3423c27654b544979575`. |
| [Fresh-target workspace gate for the config slice](https://github.com/auenkr/cadence-rust/actions/runs/48196327248) | `b18d720d3fb8da806598e76ad0e69b70beaa5f0a` | Success. Format, clean-target Clippy and workspace tests passed. |
| [Replica gate before ancestor cleanup correction](https://github.com/auenkr/cadence-rust/actions/runs/48198128672) | `56a3508f835f31e980bb39143d6c85bdd44e224f` | Clippy and all five pre-restart tests passed. The restart test exposed that SQL-style last-branch deletion left nodes from a previously deleted ancestor. The MongoDB backend now follows the Go NoSQL cleanup rules. Rust binary SHA256 `a8cd5a6674d4f0e43a5bd0049e2a5668c8601ab54bacd84327885d30577dee50`. |
| [SDK with MongoDB config and SQLite workflows](https://github.com/auenkr/cadence-rust/actions/runs/48198410708) | `47a208af7ba8c1ab80dc8121204097043520726b` | Success. Frontend wrote version 1 to MongoDB and read it after restarting the database and services. Hello World, timer, child workflow and signal samples passed. Hello World also completed after restart. See [binary hashes and outcomes](evidence/mongodb-workflow-backend/sqlite-sdk.txt). |
| [Replica set CAS, atomic rollback and restart](https://github.com/auenkr/cadence-rust/actions/runs/48199197788) | `89966139503679fa211826515d016fd1aa971555` | Success. Config interop, concurrent domain notification and task-list lease writes, shard CAS, history rollback and fork retention, and History task range/paging checks passed. Data survived restart. See [binary hash and exit codes](evidence/mongodb-workflow-backend/replica-set.txt). |
| [Workflow mutation replica gate](https://github.com/auenkr/cadence-rust/actions/runs/48199975028) | `d3d3d805267e7e948e02796d1b4c8a5f178f4127` | Clippy failed on the workflow module's unit expression and collection type bounds. Fixed in the next tested head. |
| [Workflow mutations and Frontend history reads on a replica set](https://github.com/auenkr/cadence-rust/actions/runs/48200720822) | `bc018d2e13045154bcd343b2feec4f8cb02efd22` | Success. Verified rejected mutations roll back, request deduplication, next-event CAS, task creation with the workflow mutation, and execution and history reads after restart. See [binary hash and exit codes](evidence/mongodb-workflow-backend/workflow-mutations.txt). |
| [Visibility replica gate before lint correction](https://github.com/auenkr/cadence-rust/actions/runs/48201289203) | `2e605c19737151579f24c4372deceb45ad0a1f86` | Clippy failed on a cloned test value. Fixed in the next tested head. |
| [Visibility, replication DLQ and execution scans](https://github.com/auenkr/cadence-rust/actions/runs/48201918033) | `93ded007b3b0d6941d0e3b21eacd5fb3b268372a` | Success. See [binary hash and exit codes](evidence/mongodb-workflow-backend/visibility-execution-pages.txt). |
| [Fresh-target workspace gate](https://github.com/auenkr/cadence-rust/actions/runs/48201923220) | `93ded007b3b0d6941d0e3b21eacd5fb3b268372a` | Success. |
| [Domain replication queue replica gate](https://github.com/auenkr/cadence-rust/actions/runs/48202491798) | `e24d66f0db042f165a6a6db21e6eb7b546dff2d6` | Clippy failed on the BSON v2 serialization import. The adapter now builds the acknowledgement document directly. |
| [SDK with MongoDB basic visibility and config, SQLite workflow state](https://github.com/auenkr/cadence-rust/actions/runs/48205122456) | `6e77935824ad749359eb4f55bd9e8ea56c94b4dd` | Success. SDK Hello World, timer, child workflow, and signal samples passed. The first Hello World visibility row remained readable after restart, and a second Hello World completed. See [binary hashes and database results](evidence/mongodb-workflow-backend/sqlite-visibility-sdk.txt). |
| [Execution contract and History task DLQ on a replica set](https://github.com/auenkr/cadence-rust/actions/runs/48205257982) | `d61d19eec2f932c049819997baee09adcf57364f` | Success. Includes strict task range bounds, cross-cluster partition isolation, domain queue and audit, and Matching scanner coverage. See [binary hash and exit codes](evidence/mongodb-workflow-backend/execution-contract.txt). |
| [Semaphore ownership and waiters on a replica set](https://github.com/auenkr/cadence-rust/actions/runs/48206060298) | `3d4229d32c577593c920562b9571e8b7e1bcffb1` | Success. Includes concurrent bucket claims, owner uniqueness, stale batch rollback, and release after restart. See [binary hash and exit codes](evidence/mongodb-workflow-backend/semaphores-replica-set.txt). |
| [Full MongoDB SDK gate](https://github.com/auenkr/cadence-rust/actions/runs/48206669004) | `731b0254be40f4b8e03c72e24a27e16470baac33` | Success. Go SDK Hello World, timer, child workflow and signal samples ran using the Rust services. The execution checkpoint survived restart and a new Hello World completed. See [binary hashes and outcomes](evidence/mongodb-workflow-backend/workflow-sdk.txt). |
| [Fresh-target workspace gate for runtime wiring](https://github.com/auenkr/cadence-rust/actions/runs/48206846051) | `4b95740d404ee5ac96e1da9b92a0532c0a8c4a92` | Success. Format, clean-target workspace Clippy and tests passed. |
| [Queued signal recovery before harness fixes](https://github.com/auenkr/cadence-rust/actions/runs/48207248384) | `51e8f3db854b84b598bca77d955d31b2335f2236` | SDK samples passed. The signal-recovery setup exited before restart without identifying the failing command. The harness now uses the workflow ID from the SDK client and the PID recorded when the SDK worker starts. |
| [Queued signal recovery without a SQLite schema](https://github.com/auenkr/cadence-rust/actions/runs/48207543289) | `069ae12cdef7d5b2c8bb134649921da791c38f1f` | SQLite setup was skipped, the SDK samples passed, and the recovery setup enqueued the signal with its SDK worker stopped. The follow-up dispatch cancelled this run during restart. |
| [Replica-set and standalone gate before test fix](https://github.com/auenkr/cadence-rust/actions/runs/48207721110) | `32012fd6791f4cb8fb4fa879a1f6d94ea382894c` | Clippy rejected the standalone test because it reused a client consumed by the config binding. The test now opens its workflow client independently. |
| [Fresh-target workspace gate before test fix](https://github.com/auenkr/cadence-rust/actions/runs/48207861376) | `32012fd6791f4cb8fb4fa879a1f6d94ea382894c` | Superseded by the fixed test. |
| [Replica-set storage and standalone startup rejection](https://github.com/auenkr/cadence-rust/actions/runs/48208343588) | `8a0926479a90b5ffa173c3010ecf4a5986bf13e0` | Success. Replica-set transactions, restart, Go config interop, and typed rejection of standalone workflow storage passed. See [binary hash and results](evidence/mongodb-workflow-backend/topology-and-transactions.txt). |
| [Fresh-target workspace gate after typed topology errors](https://github.com/auenkr/cadence-rust/actions/runs/48208344839) | `8a0926479a90b5ffa173c3010ecf4a5986bf13e0` | Success. Format, workspace Clippy and workspace tests passed with a fresh dedicated target and no Rust cache. The remaining cross-backend checks also passed. |
| [MongoDB SDK gate tracking the exact workflow and worker](https://github.com/auenkr/cadence-rust/actions/runs/48208589965) | `3860d4bf1120fa4d010c84992f6ac59f3ef08767` | Success. The deployment needed no SQLite database. Signals enqueued with the SDK worker stopped remained in history and the same workflow completed its next decision after restart. A new Hello World also completed. See [service binary hashes and results](evidence/mongodb-workflow-backend/workflow-sdk-recovery.txt). |

## Integration validation

Combined commit `e15bb8de64cb5761d781819271bbe608c1a5fbe0` retains Cassandra's explicit writer-fencing requirement and typed purge metrics. Worker enables the same cleanup and task-list scanner for native MongoDB.

| Gate | Run | Result |
| --- | --- | --- |
| Fresh target, formatting, workspace Clippy and tests | [48212357306](https://github.com/auenkr/cadence-rust/actions/runs/48212357306) | Success. Formatting passed. The runner skipped the Rust cache and ran Clippy before workspace tests in a fresh dedicated target directory. The ancillary compatibility checks also passed. |
| MongoDB persistence and pinned Go config interoperability | [48212357263](https://github.com/auenkr/cadence-rust/actions/runs/48212357263) | Passed all seven cases, including replica-set restart and typed standalone rejection. Rust test binary SHA256 `24a87629344668d63ba48ace692d0e94ebe1fa84403254f86b91421ed3033425`. |
| All-Rust services with the Go SDK and MongoDB workflow storage | [48212357289](https://github.com/auenkr/cadence-rust/actions/runs/48212357289) | Passed Hello World, timer, child workflow, and signal. The execution checkpoint matched after restart. The signaled workflow progressed on its existing run after restart of MongoDB, the Rust services, and the SDK worker. The gate verified that no SQLite database was created. |

The SDK gate built and launched the following service binaries from the same target directory.

| Binary | SHA256 |
| --- | --- |
| `cadence-server` (Frontend and Matching) | `f1567e13514cd4b0ae57e5104dbda01d51a47ad9292b55f108d61a6a19449649` |
| `cadence-history` | `bb065b3e88082949bb9a2c7b8a40e073beae13f6ddcff96f5679b6b5ab841575` |
| `cadence-worker` | `397c0052279909903de3825f8536f73e9d72da19315ae5eeb3cf9323da979f14` |

The [integration evidence](evidence/mongodb-workflow-backend/integration.txt) records dispatch inputs, exit codes, and the recovery history event IDs from the hosted artifacts.

## Reproduce

```sh
gh workflow run rust-ci.yml --ref master -f mongodb_persistence=true
gh workflow run rust-ci.yml --ref master -f clean_target=true
gh workflow run sqlite-e2e.yml --ref master -f mongodb_config_store=true
gh workflow run sqlite-e2e.yml --ref master -f mongodb_visibility_store=true
gh workflow run sqlite-e2e.yml --ref master -f mongodb_workflow_store=true
```

The Go MongoDB plugin implements cluster configuration only, so original Go services cannot share a MongoDB workflow datastore. The all-Rust cluster passed the SDK workflows and restart case above. Broader workflow parity, multi-node replica-set failover, and large-scale workload comparisons remain unaudited.
