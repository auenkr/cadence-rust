# DynamoDB persistence at the pinned Go revision

The Go reference is `1942827eba428917911824b8b701d0ff9861fb73`. Its server does not register `dynamodb` and its standalone constructor returns `TODO`. There is no DynamoDB schema, client, migration tool, or plugin-specific test in the reference. The package has 103 operation and lifecycle stubs (95 panic, eight return errors), plus two methods with successful results (the plugin name and the sentinel error classifier). No database operation is implemented.

The Rust server accepts the existing `nosql.pluginName` YAML spelling and rejects `dynamodb` when opening the selected datastore. The registry diagnostic keeps Go's error prefix and names the supported plugin. Go includes a process-dependent registry map dump in the diagnostic. In the Rust stub, Go's input parameters are omitted because no method reads them. Error-only calls return `Result<Infallible, DynamoDbError>` and panic-only calls diverge with the original payload.

| Go reference | Rust port | Outcome |
|---|---|---|
| [configStore.go:30](../go/common/persistence/nosql/nosqlplugin/dynamodb/configStore.go#L30) | [dynamodb.rs:87](../rust/crates/cadence-persistence/src/dynamodb.rs#L87) | Both calls return `TODO` errors. |
| [db.go:34](../go/common/persistence/nosql/nosqlplugin/dynamodb/db.go#L34) | [dynamodb.rs:9](../rust/crates/cadence-persistence/src/dynamodb.rs#L9), [dynamodb.rs:27](../rust/crates/cadence-persistence/src/dynamodb.rs#L27), [dynamodb.rs:91](../rust/crates/cadence-persistence/src/dynamodb.rs#L91) | Name and condition sentinel classification, constructor error, close and four classifier panics. |
| [domain.go:31](../go/common/persistence/nosql/nosqlplugin/dynamodb/domain.go#L31) | [dynamodb.rs:98](../rust/crates/cadence-persistence/src/dynamodb.rs#L98) | Six panics. |
| [domain_audit_log.go:30](../go/common/persistence/nosql/nosqlplugin/dynamodb/domain_audit_log.go#L30) | [dynamodb.rs:106](../rust/crates/cadence-persistence/src/dynamodb.rs#L106) | Two operation-specific panics. |
| [events.go:30](../go/common/persistence/nosql/nosqlplugin/dynamodb/events.go#L30) | [dynamodb.rs:110](../rust/crates/cadence-persistence/src/dynamodb.rs#L110) | Five panics. |
| [history_dlq.go:31](../go/common/persistence/nosql/nosqlplugin/dynamodb/history_dlq.go#L31) | [dynamodb.rs:117](../rust/crates/cadence-persistence/src/dynamodb.rs#L117) | Six operation-specific errors. |
| [queue.go:32](../go/common/persistence/nosql/nosqlplugin/dynamodb/queue.go#L32) | [dynamodb.rs:125](../rust/crates/cadence-persistence/src/dynamodb.rs#L125) | Eleven panics. |
| [semaphore_metadata.go:29](../go/common/persistence/nosql/nosqlplugin/dynamodb/semaphore_metadata.go#L29) | [dynamodb.rs:138](../rust/crates/cadence-persistence/src/dynamodb.rs#L138) | Three operation-specific panics. |
| [semaphore_tasks.go:29](../go/common/persistence/nosql/nosqlplugin/dynamodb/semaphore_tasks.go#L29) | [dynamodb.rs:143](../rust/crates/cadence-persistence/src/dynamodb.rs#L143) | Seven operation-specific panics. |
| [semaphore_tokens.go:29](../go/common/persistence/nosql/nosqlplugin/dynamodb/semaphore_tokens.go#L29) | [dynamodb.rs:152](../rust/crates/cadence-persistence/src/dynamodb.rs#L152) | Five operation-specific panics. |
| [shard.go:31](../go/common/persistence/nosql/nosqlplugin/dynamodb/shard.go#L31) | [dynamodb.rs:159](../rust/crates/cadence-persistence/src/dynamodb.rs#L159) | Four panics. |
| [task.go:31](../go/common/persistence/nosql/nosqlplugin/dynamodb/task.go#L31) | [dynamodb.rs:165](../rust/crates/cadence-persistence/src/dynamodb.rs#L165) | Ten panics. |
| [visibility.go:29](../go/common/persistence/nosql/nosqlplugin/dynamodb/visibility.go#L29) | [dynamodb.rs:177](../rust/crates/cadence-persistence/src/dynamodb.rs#L177) | Five panics. |
| [workflow.go:34](../go/common/persistence/nosql/nosqlplugin/dynamodb/workflow.go#L34) | [dynamodb.rs:184](../rust/crates/cadence-persistence/src/dynamodb.rs#L184) | Thirty-two panics. |
| [plugin.go:75](../go/common/persistence/nosql/plugin.go#L75) | [matching_task_store.rs:46](../rust/crates/cadence-matching/src/matching_task_store.rs#L46) | The configured plugin is unregistered. |

## Validation

Dispatch the workspace clippy and tests with a fresh target and the DynamoDB Local lane together.

```sh
scripts/ci/gh-run.sh dispatch rust-ci.yml t3/dynamodb-persistence-20261209 clean_target=true dynamodb_plugin_oracle=true
```

The lane compares all 108 direct plugin observations, including returned errors, recovered panics, the name, and three sentinel cases. It also compares registry rejection for the same YAML fixture, probes DynamoDB Local before and after the oracle, and records the Go pin, source head, container image digest, and both Rust test binary SHA256 values. The local database checks exercise endpoint availability and confirm an empty database before and after the probes. The pinned plugin has no CRUD or workflow behavior for the lane to exercise.

| Check | Tested head | Conclusion |
|---|---|---|
| [DynamoDB Local comparison](https://github.com/auenkr/cadence-rust/actions/runs/48186381719/job/147902412891) | `8a394368c5cb4edb79a58f1b27523a75b1f705fa` | Success. All 108 outcomes matched. The shared YAML selected an unregistered plugin and DynamoDB Local remained empty. |
| [Workspace formatting, clean clippy and tests](https://github.com/auenkr/cadence-rust/actions/runs/48186381719) | `8a394368c5cb4edb79a58f1b27523a75b1f705fa` | Success. Formatting, clippy, workspace tests, and the workflow's integration checks passed. |

| Oracle artifact | SHA256 |
|---|---|
| Rust `cadence-persistence` test binary | `8a6e0df123d3ab267a1f0d072c5f72c59668973098a2591dbb860dad871d309e` |
| Rust `cadence-matching` test binary | `344fd19418116207b78b5068e422156ca7f0abddba5d4feb8beb2a260cc6e7a6` |
| `amazon/dynamodb-local` image digest | `6ada631ec7aa5fc83446855eb17233e3dad184fec47477e8140c6c569cfe0c86` |
