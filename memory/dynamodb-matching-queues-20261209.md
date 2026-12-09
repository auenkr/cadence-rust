# DynamoDB Matching queues

The branch `t3/dynamodb-matching-queues` integrates the tested History checkpoint
`04bf99417`. Matching queue operations use an independent item namespace in the
native DynamoDB table. The production launcher exposes the narrow queue override
in the standalone Rust Matching process when built with the `dynamodb` feature.

```yaml
persistence:
  matchingQueueDynamoDB:
    table: cadence-matching
    bootstrap: false
```

The AWS SDK supplies region, credentials and optional endpoint. `bootstrap:
true` creates and initializes the table. `bootstrap: false` validates existing
keys and schema. Keep the supported default and visibility stores in the same
configuration. Domain reads, operational config, dynamic config and semaphore
stores remain on the Go-compatible backend. Deployments changing storage need
a queue migration or a drained source queue before cutover. The override
applies to legacy and byte-preserving queue operations through the same adapter.

## Storage and behavior

- The queue partition hashes the domain UUID, task type, and untouched Go name
  bytes. Rows retain the original identity. Fixed-width sort keys order signed
  task IDs. Payloads use the existing Matching byte-preserving Thrift codecs
  and SQL RunID parsing. Each task row uses its source domain. The owner
  partition is the authority for leases and writes.
- The list record retains a monotonic range across fenced deletion and
  recreation. A revision condition serializes owner changes with concurrent
  ack or configuration updates. Completion removes only a committed task
  generation it observed. Range completion respects the caller's limit and
  physical reclamation is retry-safe.
- Appends reserve task IDs in staging transactions of up to eight tasks, each
  with a lease and stage condition. A later transaction validates the lease and
  atomically commits the stage plus a content-addressed receipt. Readers
  exclude pending or abandoned stage rows. A same-range replay of the
  identical logical batch succeeds without recreating acknowledged tasks.
  Conflicting task IDs roll back the attempt. A receipt lookup reconciles
  ambiguous publication responses.
- Stage references and a conditional abandon transition allow resumable
  cleanup. An append that encounters a reservation more than five minutes old
  attempts to reclaim it. The explicit `reap_expired_stages` operation can also
  sweep abandoned attempts. Configure the sweep cutoff conservatively when
  running it independently.
- An encoded task or task-list blob is bounded to 380 KiB and a queue name is
  bounded to 8 KiB. A batch can span multiple transactions without publishing
  partially. The latter bound exceeds Go's default 1,000-byte limit. Legacy
  maintenance listings page in logical key order and scan the table. The
  legacy interface can address only valid UTF-8 task-list names. Native
  queue reads use strongly consistent ordered DynamoDB queries.

## Remaining work

- Committed guards, receipts and deleted list tombstones are retained. Define
  reclamation from queue watermarks, client retry windows and lease retention
  before enabling TTL. Add a periodic sweep for untouched abandoned stages and
  scale maintenance scans with a dedicated index. A Go Worker on a separate
  default store cannot run its scavenger against DynamoDB queues.
- The mixed workflow gate covers a workflow decision persisted before Rust
  Matching and DynamoDB Local restart, followed by activity and workflow
  completion through the existing Go SDK. Further qualification needs wider
  SDK cases, two Matching hosts and cloud DynamoDB fault and throughput tests.
- Full-service DynamoDB registration stays gated. History, Frontend, visibility,
  semaphore, worker persistence and all-Rust SDK coverage remain outside this
  Matching-only checkpoint. See [History follow-up](dynamodb-history-mutable-state-20261209.md).

## Reproduction

Run through the standard public GitHub Actions runners.

```sh
gh workflow run rust-ci.yml --ref t3/dynamodb-matching-queues -f clean_target=true -f dynamodb_local=true
gh workflow run matching-dynamodb-mixed-gate.yml --ref t3/dynamodb-matching-queues
```

The persistence gate runs write and read in separate Rust processes with a
database restart in between. It exercises concurrent acquisition and exact
append, a 105-task batch with more than 4 MiB of data, rejected late-chunk
collision, ordered pagination, byte-preserving reads, cross-domain writes,
ack deletion, replay without resurrection, abandoned-stage cleanup and
old-owner fencing. The mixed gate uses Go Frontend, History and Worker on
SQLite, with the original Ringpop peer provider and no Go Matching.

## CI evidence

| Run | Tested head | Conclusion and evidence |
| --- | --- | --- |
| [Mixed SDK restart](https://github.com/auenkr/cadence-rust/actions/runs/48204265385) | `3d13777cddd884a1c28d95f7152e8a2924759ae2` | Passed. Go SDK `v1.4.0-rc.3` completed the workflow and activity after Rust Matching SIGKILL and DynamoDB Local restart. The persisted decision task was ID 1 at range 1 before and after the database restart, then the queue emptied at range 2. Original Go Frontend, History and Worker were still alive, with no Go Matching. Rust Matching binary SHA256 `efd5e5e1e9cf7d1e71dd93f724f22d18957ec7ac71061ec4be9d1ffb7aec62c6`. |
| [Clean workspace preflight](https://github.com/auenkr/cadence-rust/actions/runs/48204491279) | `1c6e5012c7a471479effc1f55d488037aaca6f06` | Formatting passed. Clippy rejected an unused import, removed in `9e32f73cd`. Workspace tests and the DynamoDB Local restart were skipped. |
| [Final mixed SDK restart](https://github.com/auenkr/cadence-rust/actions/runs/48205473998) | `9e32f73cd84a45f389cfd7d25fc1dc8a9bd27e14` | Passed. Same decision ID 1 at range 1 across the database restart, empty queue at range 2 and exactly one Go History completion for run `f2e48bc3-fc5d-49fe-873e-ba7c9ee6813c`. Go peers on SQLite remained alive and the probe exited 0. Rust Matching binary SHA256 `3612b2cc150c6c133da9a5b0fd4fc3c5b60be7f6b519250cf5cc119b151e9262`. Go SDK fixture SHA256 `85d3fe9e43ae30c8b71a75d1a42479b9685a9704aca7442c5e4e9b691dc4656e`. |
| [Clean workspace and DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/48205247440) | `9e32f73cd84a45f389cfd7d25fc1dc8a9bd27e14` | Passed. Formatting, clean workspace Clippy, workspace tests and both DynamoDB phases passed. Build, write and read exit codes were 0. The test covered concurrent exact append and lease acquisition, multi-transaction atomic batches, ordered reads, cross-domain tasks, acknowledgement, abandoned-stage cleanup, replay and fencing. Rust integration-test binary SHA256 `4ac78f128387134f38facac96bc2f2f7351491fea776ae269b11547902e63542`. |

Go source is pinned at `1942827eba428917911824b8b701d0ff9861fb73`. Both
gates use `amazon/dynamodb-local:2.6.1@sha256:1856c05cc66a0e49dc1099e483ad2851477eeebe2135250ac11a1d1227db54b1`.
