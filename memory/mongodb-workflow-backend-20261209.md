# MongoDB persistence development

Branch `t3/mongodb-workflow-backend` is based on `57212e2abc8727dc13ce08b1c181a6e102592d79` (see the exact checkpoint heads below). Go reference `1942827eba428917911824b8b701d0ff9861fb73`. The pinned MongoDB plugin implements cluster configuration. Its workflow factory contains unimplemented methods and successful stub operations. This branch reuses the driver, Go BSON schema and config interop oracle from `origin/t3/mongodb-persistence-20261209`. The Go MongoDB workflow stubs are not registered in Rust.

## Service configuration

The supported runtime role is dynamic configuration. Keep the normal workflow and visibility datastore settings, and add a dedicated MongoDB entry. For example, an overlay on a working deployment can contain:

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

The configuration rejects MongoDB in `defaultStore`, `visibilityStore` and `advancedVisibilityStore` with `MongoDatastoreError::UnsupportedRole` at startup. The standalone storage implementations below are exercised through persistence contracts. No workflow service routes requests to them.

## Native storage checkpoints

- `MongoShardStore` implements `ShardStore` using the shard ID as the collection key and an atomic predicate on the persisted range ID. Writes use majority acknowledgment, and lost ownership returns the persisted range.
- `MongoHistoryV2Store` implements `GoHistoryV2Store`, including bounded node reads, ordered tree pages, forks and deletion. It uses the Go SQL blob and page encodings and the Go NoSQL ancestor cleanup rules. One per-tree transaction write lock serializes new nodes, forks and deletion. A duplicate tree row after a node insert exercises server-side rollback.
- `MongoMatchingTaskStore` implements the native byte-preserving Matching contract. Queue and task identities use BSON binary for Go string bytes and domain UUIDs. A transaction writes both the lease fence and the cross-domain task batch. Reads and completion are ordered and bounded.
- `MongoDomainStore` supports domain CRUD and listing through the domain metadata contracts. The global notification-version CAS rolls back the metadata write on conflict. Domain replication queue and DLQ changes serialize on their respective metadata rows, retain byte payloads, and keep acknowledgements monotonic. Domain audit is pending.
- `MongoHistoryTaskStore` supports immediate transfer, replication and visibility categories plus scheduled timers. Batches take a write lock on the shard range record in the transaction. Bounded reads and completion use the stored category, timestamp and task ID keys.
- `MongoWorkflowStore` provides concrete execution and current-run persistence with create, update, conflict-resolution and deletion methods. It stores the Go execution blob and separates mutable-state entries into individual documents. The driver commits workflow state, current-run pointers, request deduplication and queued History tasks in one shard-fenced transaction. Indexed scans use the domain, workflow and run IDs for continuation. Full `GoExecutionStore` integration and retry/condition parity remain pending.
- `MongoHistoryNodeStore` provides Frontend history and current execution reads through the persisted node, branch and workflow rows.
- `MongoVisibilityStore` implements basic visibility writes, paged reads and deletion. A close replaces the open row by domain and run ID. Duplicate starts leave the committed row intact. TTL values, when provided, apply to both the MongoDB index and read predicates.
- `MongoReplicationDlqStore` implements first-write-wins delivery for replication tasks, per-shard and per-source counts and reads, and transactional bounded deletion.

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
| [Visibility, replication DLQ and execution scans](https://github.com/auenkr/cadence-rust/actions/runs/48201918033) | `93ded007b3b0d6941d0e3b21eacd5fb3b268372a` | In progress. |
| [Fresh-target workspace gate](https://github.com/auenkr/cadence-rust/actions/runs/48201923220) | `93ded007b3b0d6941d0e3b21eacd5fb3b268372a` | In progress. |
| [Domain replication queue replica gate](https://github.com/auenkr/cadence-rust/actions/runs/48202491798) | `e24d66f0db042f165a6a6db21e6eb7b546dff2d6` | In progress. |

## Reproduce

```sh
gh workflow run rust-ci.yml --ref t3/mongodb-workflow-backend -f mongodb_persistence=true
gh workflow run rust-ci.yml --ref t3/mongodb-workflow-backend -f clean_target=true
gh workflow run sqlite-e2e.yml --ref t3/mongodb-workflow-backend -f mongodb_config_store=true
```

Remaining production work includes wiring MongoDB into the complete execution-store, cross-cluster and History task DLQ, Frontend history and visibility, domain audit, semaphore, and Worker integrations, with schema and operational configuration for them. Use the supported SQLite SDK gate as a config-role check. The completion gate for workflow persistence needs a fresh SDK cluster using MongoDB for concrete executions, history and matching, including worker failure and database restart, with no workflow fallback datastore.
