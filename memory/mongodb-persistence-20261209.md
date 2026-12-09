# MongoDB persistence parity, 2026-12-09

Go reference is submodule commit `1942827eba428917911824b8b701d0ff9861fb73`. The Rust branch starts from `c5d440b5b70793a9dc71c2f114b2c78c0fbbbddb`.

The Go plugin registers itself when imported. The pinned Go server does not import MongoDB and the MongoDB host suite is commented out. The `cluster_config` collection supports inserts, duplicate detection, and latest-version lookup by row type. Test setup executes the checked-in schema commands and teardown drops the selected database. The Go schema version is 0.1. Shard insert and queue metadata insert are successful no-ops, and queue metadata read returns no row. Other operations panic with `TODO` or return explicit unimplemented errors. Consequently, the plugin does not provide a workflow-capable MongoDB datastore in either implementation.

Rust selects the connection from a Go-style `nosql` mapping with `pluginName: mongodb`, `hosts`, `port`, `user`, `password`, and `keyspace`. It opens the connection lazily, using the pinned Go URI construction. The synchronous Rust persistence boundary uses the MongoDB driver's runtime outside the server's Tokio runtime. The schema is embedded in the Rust crate so runtime setup does not need the Go checkout. A unit test checks the embedded schema against both Go schema files.

## Port table

Go entries below are relative to `go/common/persistence/nosql/nosqlplugin/mongodb/` unless prefixed with `go/`. Rust persistence entries are relative to `rust/crates/cadence-persistence/`.

| Go source | Rust source | Behavior |
|---|---|---|
| `plugin.go:37`, `:46`, `:51`, `:65` | `src/mongodb.rs:22`, `:160`; `rust/crates/cadence-matching/src/matching_task_store.rs:167`, `:202`, `:289` | Plugin name, config routing, lazy client, required database name |
| `plugin.go:55`, `:60` | Test admin entry points in `src/mongodb.rs:242` | Go production setup and versioned schema factory methods panic with `implement me`. Go ships no MongoDB schema CLI integration. |
| `db.go:34`, `:43`, `:47` | `src/mongodb.rs:153`, `:175`, `:179` | Logical connection, identifier, explicit disconnect |
| `configStore.go:37`, `:53` | `src/mongodb.rs:108`, `:183`, `:196`; `src/mongodb/task.rs:14`, `:114` | BSON layout, positive versions, newest version, second-resolution timestamp and manager error conversion |
| `error.go:25` | `src/mongodb.rs:38` | Not found, driver timeouts/network errors, false for throttled and DB unavailable |
| `admin.go:37`, `:65` | `src/mongodb.rs:242`, `:257` | Ordered commands and dropDatabase |
| `go/schema/mongodb/cadence/collectionSchema.go:24`, `go/schema/mongodb/cadence/schema.json:1`, `go/schema/mongodb/cadence/versioned/v0.1/base.json:1`, `go/schema/mongodb/version.go:26` | `src/mongodb.rs:23`, `:98`, `:266`; `schema/mongodb/schema.json:1` | BSON field names and types, unique row type/version index and schema version |
| `task.go:31` | `src/mongodb/task.rs:14` | Matching operations retain Go `TODO` panics. The NoSQL manager's list/orphan endpoints retain their separate errors. |
| `domain.go:31` | `src/mongodb/domain.rs:11`, `:66`; `rust/crates/cadence-matching/src/matching_domain_cache.rs:195` | Domain CRUD and cache operations retain Go `TODO` panics |
| `domain_audit_log.go:31`, `:36` | `src/mongodb/domain.rs:192`, `:203` | Explicit Go insert/select errors with NoSQL manager wording |
| `queue.go:33`, `:95`, `:111` | `src/mongodb/domain.rs:53`, `:105` | Queue operations retain Go `TODO` panics; ack metadata returns the Go no-row behavior |
| `workflow.go:34` | `src/mongodb/history.rs:16` | Workflow/task execution operations retain Go `TODO` panics |
| `events.go:30` | `src/mongodb/history.rs:389`, `:437` | History tree/node operations retain Go `TODO` panics |
| `shard.go:32` | `src/mongodb/history.rs:483` | Shard insert succeeds without persistence; shard reads and updates retain Go `TODO` panics |
| `visibility.go:29` | `src/mongodb/history.rs:502`; `rust/crates/cadence-history/src/wiring/persistence/visibility.rs:137` | Basic DB visibility retains Go `TODO` panics; NoSQL visibility manager preserves its separate uninitialized/upsert behavior |
| `semaphore_metadata.go:30`, `semaphore_tokens.go:30` | `src/mongodb/semaphore.rs:19`, `:113` | Explicit Go semaphore metadata/token errors at existing Rust manager entry points |
| `semaphore_tasks.go:30` | `src/mongodb/semaphore.rs:207` | Explicit Go semaphore task errors |
| `history_dlq.go:31` | `rust/crates/cadence-history/src/wiring/persistence/task_dlq.rs:73` | Exact pinned Go plugin errors with NoSQL manager wording |

## Reproduction and evidence

From the branch, use `scripts/ci/gh-run.sh dispatch rust-ci.yml t3/mongodb-persistence-20261209 clean_target=true` for full workspace validation or `scripts/ci/gh-run.sh dispatch rust-ci.yml t3/mongodb-persistence-20261209 mongodb_persistence=true` for the MongoDB lane. Both use standard GitHub-hosted Ubuntu runners. The MongoDB lane starts a resource-limited authenticated MongoDB 7.0 container and uses its own uncached target directory.

The Go oracle in `tests/mongodb-config-store-oracle.go` and the Rust integration test in `rust/crates/cadence-persistence/tests/mongodb_interop.rs` exercise the shared Go config-store cases for empty lookups, writes and reads, duplicate versions, increments, and highest-version reads. The lane compares normalized outcomes and checks byte and timestamp compatibility in both directions, including a ThriftRW snapshot encoded by one language and decoded by the other.

| Run | Source SHA | Conclusion |
|---|---|---|
| [MongoDB baseline](https://github.com/auenkr/cadence-rust/actions/runs/48186616885) | `cd5d57bf4e34a4f76845d49bd1bc1d4ff62ecd25` | Success. All five process exit codes were 0. Rust test binary SHA256 `9b65380dfd498cd7b38b5951049c5742cb90c9954fcfc864427c0760e42cdbbf`. |
| [Workspace clean target](https://github.com/auenkr/cadence-rust/actions/runs/48187477099) | `15b9cb97b6c7f3eb7fe9a1c3b25e52bb0adaf2c8` | Failed in Clippy with a History DLQ limiter type mismatch. The MongoDB constructor now accepts the same optional limiter as the Cassandra constructor. |
| [MongoDB parity](https://github.com/auenkr/cadence-rust/actions/runs/48187482928) | `15b9cb97b6c7f3eb7fe9a1c3b25e52bb0adaf2c8` | Success. All five process exit codes were 0. Go and Rust outcome JSON matched, and both decoded the other implementation’s ThriftRW snapshot. Rust test binary SHA256 `aab24e070c0fd59537e67421edd6b9d99e1e7c64d8d51569f2dceefe56da59d4`. |
| [MongoDB parity after History wiring correction](https://github.com/auenkr/cadence-rust/actions/runs/48188607207) | `4b13b31fe9bc7e6483a22e3a9e3eadd49403ac74` | Success. Workspace format and all five MongoDB process exit codes were 0. Rust test binary SHA256 `aab24e070c0fd59537e67421edd6b9d99e1e7c64d8d51569f2dceefe56da59d4`. |
| [Workspace clean target after History wiring correction](https://github.com/auenkr/cadence-rust/actions/runs/48188602359) | `4b13b31fe9bc7e6483a22e3a9e3eadd49403ac74` | Format and Clippy passed. Workspace tests found a BSON 2 dependency side effect. Its serde_json preserve_order feature changed the Worker Elasticsearch bulk request bytes. Switching to BSON 3 preserves the previous workspace-wide serializer settings. |
| [MongoDB parity with BSON 3](https://github.com/auenkr/cadence-rust/actions/runs/48191619947) | `07d847dba53961c545a51c1de117a427d8b36bae` | Success. Workspace format and all five MongoDB process exit codes were 0. Rust test binary SHA256 `0d9fa163724a75afadb9bb85467d99a2fa5fa8339678be3c5c2c950152f002f6`. |
| [Workspace clean target with BSON 3](https://github.com/auenkr/cadence-rust/actions/runs/48191647594) | `07d847dba53961c545a51c1de117a427d8b36bae` | Success. Workspace formatting, fresh-target Clippy with warnings denied, workspace tests, SQL queue and pool checks, Frontend wire decode, and Matching metrics comparison passed. |
