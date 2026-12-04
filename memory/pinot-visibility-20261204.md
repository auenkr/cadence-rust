# Pinot visibility port (2026-12-04, branch pinot-visibility)

## Done
- service-core `sql_clause.rs`: the SQL clause parser was moved out of frontend `es_query.rs` and is now shared.
- service-core `pinot/` ports Go `common/pinot` and `common/persistence/pinot`:
  - `go_json`: Go json.Marshal semantics (sorted keys, HTML escaping, float64)
  - `page_token`, `validator` (all branches of the Go test were mirrored), `query` (Go SQL text)
  - `response`, `client` (HTTP POST `/query/sql` to the broker, `PinotTransport` seam)
  - `message` (Kafka PinotMessage payload), `store` (read ops plus the uninitialized count)
- config: `DatastoreConfig.pinot` (cluster, broker, table, serviceName, migration.enabled) and `PersistenceConfig::pinot_visibility()`.
- `es_mapping::es_store_key`: with pinot-visibility, ES is used only when `pinot.migration.enabled`.
- history:
  - `wiring/persistence/pinot_visibility.rs` `PinotVisibilityWriter` publishes to producer target `pinot-visibility`, keyed by workflow ID.
  - `build_visibility_writer` accepts `pinot-visibility`. The hybrid writer gets mode `pinot`, plus `es` when migration is on (Go triple write: db + pinot + es).
  - `delete_async` runs the Go DeleteUninitialized count check before it publishes the delete.
- frontend:
  - `pinot_visibility.rs` `PinotBinding` handles List/Scan/Count and ListOpen/ListClosed (ByType/ByWorkflowID/ByStatus).
  - It is selected when the first entry of `system.readVisibilityStoreName` is `pinot`.
  - It uses `frontend.pinotOptimizedQueryColumns` (map keys) and the valid search attributes.
  - Records are converted like Go `convertVisibilityWorkflowExecutionInfo`: an empty memo becomes Some(empty), ScheduledExecutionTime is the zero-time UnixNano, and TaskList is the Pinot TaskList.

## Deliberate deviations
- Go panics on an empty `Rows[0][0]` (CountByQuery) and on an empty `Executions[0]` (GetClosedWorkflowExecution). Rust returns Internal errors instead.

## Gaps / worker hooks (cadence-worker NOT edited, per brief)
- Worker ES analyzer has a Pinot mode (Go service/worker/scanner/... analyzer uses Pinot queries when the store is pinot); not ported.
- Go `service/worker/service.go:584`: the ES indexer is NOT started when the advanced store is pinot and migration is off. Rust worker must mirror this.
- Frontend `ProductionBackend::get_closed_execution` has no callers and stays on DB visibility (no domain name is available for read-store selection).
- No Pinot-container integration test. Pinot needs its own controller, broker and server, plus ZooKeeper and Kafka, which comes to well over 4GB of JVM heap. A Cadence cluster also has to run next to it. That does not fit on an ubuntu-latest runner within the gate memory limits (<=1800m per container, one DB container). Coverage comes from unit tests on the exact SQL and JSON payloads, copied from the Go tests.
- Note: the go_json escape test was edited externally to expect unescaped output. It was restored to the Go-correct `<` form.

## CI
- service-core run 47236422063: failure, 2 test expectation bugs (not escaping `<`, range constant). Fixed.
- service-core rerun 47237466458
- history 47236602894: success
- frontend 47237689823: cancelled externally
- workspace 47238446989, 47238909447: both cancelled externally (no failing step, not the concurrency group); still needs a green workspace run

## 2026-12-04 fmt fix + green CI
- 5dc201d8c applied rustfmt diffs (pinot_visibility.rs, workflow_visibility.rs), formatting only.
- Full-workspace rust-ci GREEN: https://github.com/auenkr/cadence-rust/actions/runs/47240515661 (head 5dc201d8c): fmt=0, clippy=0, test=0, job clippy-test success. (query/tls/workspace-format.exit=1 are informational sub-checks; fmt gate passed.)
