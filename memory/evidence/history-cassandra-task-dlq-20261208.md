# Cassandra History task DLQ

This ports the per-domain transfer and timer task DLQ from the pinned Go submodule at
`1a6c60a635692bcf024483204b2e339f09aef7be`. The source paths are
`go/common/persistence/history_task_dlq_manager.go`,
`go/common/persistence/nosql/nosql_history_dlq_task_store.go`,
`go/common/persistence/nosql/nosqlplugin/cassandra/history_task_dlq*.go`, and
`go/schema/cassandra/cadence/versioned/v0.49/history_task_dlq.cql`.

The Cassandra manager shares the configured default-store Cassandra session and the History
persistence rate limiter. The shard processor reads through the manager. Transfer, transfer
standby, and timer standby share one writer per shard's queues, with successful ack initialization
cached by domain, cluster attribute, and category. The SQL factory still exposes the existing
unsupported implementation. This slice exercises the per-domain DLQ for category IDs 1 and 2.
The existing outbound domain replication purge setting was left disabled.

* Cassandra key order is `(visibility_ts, task_id)` within the partition and category. Reads use
  inclusive lower and exclusive upper bounds and Cassandra paging state. Range deletes use a
  strict upper bound.
* Transfer rows use Unix epoch. Timer rows use Go's scheduled key at Cassandra millisecond
  precision. gocql encodes Go's year-one zero time as an empty Cassandra timestamp for the
  initial ack. Rust preserves that representation and uses `IF NOT EXISTS` to preserve progress.
* Rust uses existing task codecs with the configured `history.serializationEncoding`, accepting
  both Go ThriftRW encodings. The row key restores timestamp and task ID after decoding. The
  standby adapter preserves the full queue task through the DLQ write. Reinjection preserves
  task fields and uses the current cluster for timer queue v2, or the active cluster selection
  rules for queue v1.

## Reproduce

Run from public `auenkr/cadence-rust` on standard GitHub runners. The focused Rust validation
runs clippy and the History tests using a fresh target directory.

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust \
  --ref t3/cassandra-history-task-dlq -f package=cadence-history -f clean_target=true
gh workflow run history-mixed-gate.yml --repo auenkr/cadence-rust \
  --ref t3/cassandra-history-task-dlq -f history_task_dlq=true \
  -f database=cassandra -f two_history=false -f fresh=true
```

The second workflow's dedicated job loads the pinned Cassandra schema. The Go oracle writes
a transfer payload and an empty ack timestamp. The Rust History test reads that fixture, writes
a transfer and timer, follows a native paging token, advances and reseeds an ack, deletes a
strict range, and reconnects to check recovery. The Go oracle then checks the surviving Rust
rows and decodes their payloads. The job records checksums for the Rust test executable and
source SHAs, and operation results.

The gate covers persistence, two-way Go/Rust payload compatibility, and manager reconnect.
Service-level SDK failover, live task reinjection through the background processor in a mixed
cluster, and the rest of History service parity require separate validation. The pinned Go
serializer's replication and visibility categories, error-injection wrapper, and persistence
metrics wrapper are outside the transfer/timer slice.

## CI evidence

| Run | Head SHA | Result |
| --- | --- | --- |
| [47973620871](https://github.com/auenkr/cadence-rust/actions/runs/47973620871) | `c2de2efaad50aa6642dc5fafe4caf391098e4875` | Failed Clippy. The driver returns a reference to an Arc for Cassandra paging state. Updated the conversion in `785aa0b5b`. |
| [47973959482](https://github.com/auenkr/cadence-rust/actions/runs/47973959482) | `f5813d9a98470c1454d062e036e3c1512ea4b427` | Built the Go oracle and stopped at the same Rust paging-state compile error. |
| [47974252609](https://github.com/auenkr/cadence-rust/actions/runs/47974252609) | `785aa0b5bad5dc7681e9b1bfa26796ef8df63d67` | Passed fresh-target History Clippy and tests. CI supplied Rust formatting for the new files. |
| [47974576460](https://github.com/auenkr/cadence-rust/actions/runs/47974576460) | `6c066d5314a7022960eeae5a3acf04e722148f0b` | Passed fresh-target History Clippy and the Cassandra contract. Go seed, Rust Cassandra test, and Go verification all exited 0. Rust test executable SHA256 `9713075f2ec0e83594cc183e265ec4cb4105f56e84712e61fb20c386db9bd245`. CI supplied Go oracle formatting. |
| [47974928455](https://github.com/auenkr/cadence-rust/actions/runs/47974928455) | `f1e805879cf06fb3422e4a4fdb3c603c03cb4760` | Passed fresh-target History Clippy and 996 tests. The Cassandra-only test was reserved for the dedicated gate. |
| [47975008580](https://github.com/auenkr/cadence-rust/actions/runs/47975008580) | `f1e805879cf06fb3422e4a4fdb3c603c03cb4760` | Passed fresh-target History Clippy and the Cassandra contract, including task-list preservation for the Go-written transfer. Go seed, Rust Cassandra test, and Go verification all exited 0. Rust test executable SHA256 `5bd1197c21d6ff83f740fb4bcc4280653487a3d736e29296d62bd743b477a115`. |

The evidence commit applies only CI-provided whitespace changes to the validated code and
Go fixture, plus this note. Validation here was focused on the History crate and Cassandra
contract. Workspace-wide and mixed-cluster SDK validation remain open.
