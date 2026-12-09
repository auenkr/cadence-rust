# DynamoDB History mutable state

Branch `t3/dynamodb-history-mutable-state` incorporates `origin/t3/native-dynamodb-backend` at `a520b31a5`. The original runtime inventory and adapter evidence are in [dynamodb-native-persistence-20261209.md](dynamodb-native-persistence-20261209.md).

## Adapter scope

- `DynamoExecutionStore` accepts the existing History create, update, conflict-resolution and task-write request types. It exposes strongly consistent concrete and current-run reads, paged immediate and scheduled task reads, and idempotent per-task completion.
- Create modes use the shared SQL current-run transition checks. Update and conflict-resolution modes use the SQL state/mode checks. The mutable-state merge follows the Cassandra handling of rewritten activity and timer maps, heartbeat details, Cassandra's clear-over-append rule for buffered events, workflow timer keys, semaphore entries and signal-request IDs. Cassandra's sentinel rows are unnecessary because native DynamoDB writes publish a complete snapshot.
- New workflow requests reserve the request type and UUID across the workflow's runs. A conflicting request reports the owning run, and replicated requests can update the owner. Entries use Cassandra's three-hour lifetime. The version-specific request records and their readers are a follow-up.
- The task identity is the category and task ID for immediate tasks, or the category, timestamp and task ID for scheduled tasks. Cadence assigns distinct task IDs within the queue. Identical data at an existing key is safe to replay, and a different payload at that key fails before publication. A per-shard task revision serializes this uniqueness check against concurrent writers. Completion rows suppress already completed tasks, including after duplicate publications.

## Atomic publication and recovery

1. Compute a versioned receipt key from the operation, including the shard range, mode, event conditions, and payload. The caller clock is excluded so a retry can supply a new timestamp. Ordered maps give stable encoding for the same request. Check the shard and read the receipt before planning. A replay of a committed operation succeeds within the original shard range.
2. Read the relevant run, current-run, request and task revisions. Build the next snapshots and task batch. Encode each value as JSON containing the existing opaque Cadence blobs and encodings, then split it into 256 KiB binary chunks. Each staging transaction writes up to 12 chunks, below the 400 KiB item and 4 MiB transaction limits. Each logical payload has a 64 MiB encoded size limit.
3. Use one small transaction to condition-check the shard range, compare each touched revision, insert the receipt and task-batch pointer, change the run/current-run/request pointers, and mark the staging guard committed. Readers only follow published pointers and validate the assembled payload's size and SHA256. Conditional races are replanned up to four times so the caller sees a typed shard, workflow, request, or task conflict where applicable.
4. Each attempt has a fresh stage ID and every chunk write checks its staging guard. An ambiguous result is reconciled through a strongly consistent receipt lookup. A definite conditional failure can abandon the attempt. An interrupted attempt can be reclaimed by `DynamoExecutionStore::reap_expired_stages` with a caller-supplied cutoff older than the longest expected write. Cleanup conditionally changes the phase to abandoned before deleting chunks, which makes it safe to resume and prevents a concurrent late write from publishing a partial value.
5. Committed chunks and task completion rows are retained. Safe reclamation needs retention for readers holding prior pointers, durable replay receipts, and queue ack levels. Apply no DynamoDB TTL to these records until that policy is implemented. The queue adapter scans committed batch records for uniqueness and paging and checks completion rows per candidate. An ordered index can stage entries by shard, category, task position and generation, then expose them through the same committed guard. Each staged index write would need a reverse reference in its stage so abandoning a generation removes its index rows. Keep the shard revision check for collisions until indexed key ownership is independently fenced.

## Remaining integration

- Keep service registration gated. History still needs the remaining `GoExecutionStore` methods, concrete/current-run deletion and listing, the typed queue and DLQ surfaces, visibility, semaphores, service wiring and an existing SDK lifecycle through database and service restart. The event store still needs branch deletion, cross-tree branch paging, the full `GoHistoryV2Store` implementation and large-event payload handling. Branch deletion needs a durable intent or a versioned tree manifest so concurrent forks cannot start referencing nodes selected for deletion. Preserve the Go ancestor-reference cutoff when deciding which physical nodes can be reclaimed. A filtered table scan can page the existing branch rows using DynamoDB's continuation key. Verify continuation across empty filtered pages and preserve ancestor metadata for consumers that need it.
- Matching still needs both task store interfaces, task-list lease fencing, atomic batched writes, scans and cleanup. In mixed validation, Go Frontend and History need a supported datastore for their state while Rust Matching owns its queues. Resolve shared domain and config-store placement before running an SDK gate.
- The common factory is `cadence-matching/src/matching_task_store.rs::open_configured_default_store`. Its `HistoryCassandraStores` has portable execution and event interfaces but concrete Cassandra visibility and History DLQ fields. The consumers are `cadence-history/src/wiring/assembly/env.rs` and `cadence-worker/src/persistence.rs`. A DynamoDB backend needs its own implementation of those dependencies and adapters for the consumer interfaces before those consumers can open it.

## CI evidence

Reproduce on the public repository with a clean runner target.

```sh
gh workflow run rust-ci.yml --ref t3/dynamodb-history-mutable-state -f clean_target=true -f dynamodb_local=true
```

| Run | Tested head | Evidence |
| --- | --- | --- |
| [Clean persistence crate and restart](https://github.com/auenkr/cadence-rust/actions/runs/48197420954) | `9280cb05dd981516dc06ad4d81186c328b392fd5` | Success. Workspace formatting, persistence Clippy and crate tests passed. DynamoDB Local write and fresh-process read both exited 0. Test binary SHA256 `63f7e338c5a255857cba7181aacfead4b2e0f93cb4bff5a9c8b6d2e42c8e3c0d`. This preceded the cross-publication task conflict check and interrupted-stage cleanup fixture. |
| [Workspace and restart fixture preflight](https://github.com/auenkr/cadence-rust/actions/runs/48197711372) | `0b48488b5181a622c40d8df27f22df15c683c961` | Formatting, workspace Clippy and workspace tests passed. The write phase exited 0 and the read phase exited 101 after expecting timer 135 without seeding it. The run reached that assertion after orphan cleanup and mutable-state recovery. Test binary SHA256 `bda85d8c5fe48265160e7ef0d4d88f7ff35c2e343b888739052c07c75758c18c`. |
| [Timer fixture formatting check](https://github.com/auenkr/cadence-rust/actions/runs/48199874989) | `2e424360f` | Formatting failed on the new chained calls in the integration test. The build and database gate were skipped. Fixed in `09880c5fc`. |
