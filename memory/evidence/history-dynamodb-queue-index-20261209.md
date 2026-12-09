# DynamoDB History ordered task index

The implementation branch is `t3/dynamodb-queue-scalability`. It starts at
topology commit `202281d72216c4cf84bdb14ce86fb961aa96e9d1` and reapplies the
topology branch's hosted formatting in `712368dce`.

## Publication and completion

The native transfer, timer and replication queues use a DynamoDB sort key
ordered by signed `(visibility timestamp, task ID)`. Immediate categories use
zero as the timestamp. Pending partitions isolate shard and category. A
strongly consistent range query uses the existing Cadence token and
half-open caller bounds. A page loads payloads only for its returned tasks.

A compact owner row preserves uniqueness per task key. Small staging
transactions put the owner and pending pointer together and check the previous
completion state. The existing final transaction commits the guard, workflow
state, shard fence and operation receipt together. A reader checks the guard
before loading a task payload. Concurrent publications of distinct keys no
longer update a shared task-revision row. Identical committed tasks can be
reused across operation receipts. A different payload at the same key still
fails, including after completion.

Acknowledgement atomically writes the legacy completion marker and deletes
the pending pointer. The durable owner and completion rows allow late retries
and completion before publication. A retry can reclaim a stage whose reservation has been open for ten minutes.
The existing conditional guard update arbitrates recovery against a commit. The index can replace an abandoned owner or prune its
pending pointer. Committed payload chunks remain available to in-flight
readers. Reclaiming committed payload chunks and compact receipts needs a
separate retention design.

## Upgrade and integration

Drain pre-index History writers before deploying this change. The first
indexed use of each shard imports the retained batches, preserving completion
markers and committed task fingerprints. The compatibility import is the
one-time operation that scans retained batches. Its ready marker checks the
legacy revision, so a legacy write during the import prevents activation for
that attempt. Import retries use the durable owners. Keep all History writers
on the indexed implementation after activation.

Cross-cluster queues still use their separate retained-batch implementation.
Replication DLQ already uses its own DynamoDB sort-key range. Native queue
qualification still needs cross-cluster indexing and committed-payload
reclamation.

The operation receipt collaborator can retain their receipt implementation
and call `plan_indexed_tasks(&mut publication, shard, &tasks)` from their
producer. Keep both restart fixture calls after `write_executions`. The
payload-size collaborator's byte-reference builder can supply the reference
in `Publication::payload_row`. The staging recovery collaborator's lease
renewal needs to apply to both reservation transactions and chunk
transactions. Renew it separately for each transaction and use the
lease-aware abandonment path when integrating the periodic reaper.

## Hosted validation

```sh
gh workflow run rust-ci.yml --ref t3/dynamodb-queue-scalability -f clean_target=true -f dynamodb_local=true
```

The DynamoDB Local restart fixture seeds 1,024 acknowledged legacy tasks and
one live task. After import it replaces the legacy payload pointer with an
unreadable value. It leaves a staged reservation, restarts DynamoDB Local,
replays known tasks with a different receipt, resumes paging from a completed
key and verifies that only two pending rows are scanned. The existing restart
fixture also exercises a fenced workflow update with 130 transfer tasks and
two timer tasks.

The synchronous first activation may need to read all retained legacy batches
on a shard. A failed import can repeat the legacy scan. A shard with the
durable ready marker uses the ordered paths immediately after restart.

| CI run | Exact code head | Result |
| --- | --- | --- |
| [Workspace preflight](https://github.com/auenkr/cadence-rust/actions/runs/48218665498) | `4f0631a430d9bad732bb942eb109642a14082df8` | Failure in Clippy due to stale imports and a mutable borrow in the chunk writer. DynamoDB Local was skipped. |
| [First focused preflight](https://github.com/auenkr/cadence-rust/actions/runs/48219501873) | `9ea4ed56ada7b1b570ac443eca243f4ec7c8a050` | Failure in Clippy due to the chunk iterator closure lifetime across an async trait call. Replaced the closure with bounded loops. DynamoDB Local was skipped. |
| [Clean persistence and DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/48220162592) | `f7a66d623e9373e9150c3dfedb6e3df681dbbd78` | Persistence Clippy, tests and DynamoDB Local restart passed. DynamoDB build, write, and read exited 0. Rust test binary SHA256 `4f5b651a7ce95c23a687f9b3dc1fad0ffc842bb1d56588b6239c13a37376da2b`. |
| [Final clean workspace and DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/48220166474) | `f7a66d623e9373e9150c3dfedb6e3df681dbbd78` | Success. Formatting, uncached workspace Clippy followed by workspace tests, DynamoDB Local restart and the remaining workflow checks passed. DynamoDB build, write, and read exited 0. Rust test binary SHA256 `4f5b651a7ce95c23a687f9b3dc1fad0ffc842bb1d56588b6239c13a37376da2b`. |
