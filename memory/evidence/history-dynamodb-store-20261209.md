# DynamoDB History stores and mixed execution recovery

Branch `t3/history-dynamodb-store` applies the DynamoDB checkpoint from
`origin/t3/dynamodb-matching-queues` at `bcfe027a6` in `0464c634c`. The prepared
branch also contains the active-active child failover work. See the original
[Matching gate](../dynamodb-matching-queues-20261209.md) and
[mutable-state checkpoint](../dynamodb-history-mutable-state-20261209.md).

## History persistence

- `DynamoExecutionStore` implements `GoExecutionStore`. Concrete runs delete
  independently of the current pointer. Current-run deletion compares the
  requested run and the observed pointer revision, so an old close cannot
  remove a newer run. Current pointers retain the workflow ID for listing even
  when the concrete row has been deleted. Pointers from the checkpoint can
  recover the workflow ID from the concrete snapshot.
- Typed transfer, timer, replication and cross-cluster queues use the existing
  Thrift task codecs. Transfer, timer, failover markers, replication and atomic
  workflow task publication keep the shard range and receipt protocol. Batch ack
  records keep already completed tasks out of a replay. Replication DLQ items
  are paged in task ID order within shard and source cluster. Cross-cluster
  queue keys include the destination and use stage publication for a full batch.
- `DynamoHistoryEvents` implements `GoHistoryV2Store`. The durable per-tree
  deletion intent fences append and fork while recovery deletes physical nodes
  in bounded transactions. Cassandra's cutoff rule retains shared ancestor
  ranges and leaves a live ancestor to clean up its own rows. A generation
  condition fences late recovery attempts. When cleanup finishes, the final
  transaction hides the branch and releases the intent. A tombstone prevents
  reuse of the branch ID. Retry the same branch deletion after an interruption.
  Cross-tree paging preserves shard and ancestor information and continues
  through filtered DynamoDB pages.
- Large event nodes use the existing staged-payload machinery. The branch and
  node pointer become visible after the chunks are durable. The synchronous
  `DynamoHistoryReader` reads the same persisted rows for the existing
  `HistoryNodeStore` consumers. The restart fixture reads through
  `history_reader::read_history_branch` and the production rate-limit wrappers.

## Opt-in standalone topology

Build `cadence-history` with the `dynamodb` feature. For a fresh History
deployment, place this in the **Rust History** configuration:

```yaml
persistence:
  historyExecutionDynamoDB:
    table: cadence-history
    bootstrap: false
```

Provision once with `bootstrap: true` or create the table and schema marker
through the DynamoDB provisioning API. The AWS SDK uses its normal credential,
region and endpoint resolution. Shard leases, execution state, History queues
and replication DLQ state reside on the DynamoDB table. Keep the Go-compatible
default and visibility stores configured for events, domain metadata, dynamic
configuration, visibility and other shared components. The shared launcher
rejects the override if asked to run its embedded History endpoint. A live
cutover requires migrating the shard, execution and queue state before
starting standalone Rust History.

Native default-store registration remains gated. Go Frontend's
`WorkflowHandler.getHistory` and `getRawHistory` in
`go/service/frontend/api/handler.go` call the Go History persistence manager
directly. Decision polling uses this path too. Go Frontend on SQLite cannot
serve nodes written solely to DynamoDB. Worker scanners on the shared backend
also cannot inspect DynamoDB execution rows. Native event-store registration
needs a compatible Frontend and Worker read path as well as shared-store
wiring for their dependencies. The completion rows, receipts, committed chunks
and deleted-branch tombstones are retained. Long-running qualification needs a
reclamation policy and indexed scans. An interrupted tree deletion fences
writes until the same branch deletion is retried.

## Reproduction

```sh
gh workflow run rust-ci.yml --ref t3/history-dynamodb-store -f clean_target=true -f dynamodb_local=true
gh workflow run history-restartgate.yml --ref t3/history-dynamodb-store -f dynamodb_execution_sdk=true
```

The mixed gate starts the original Go Frontend, Matching and Worker on SQLite
and standalone Rust History with the execution override. The Go SDK creates a
workflow before polling workers start. The harness inspects the DynamoDB
current-run pointer and shard range, kills History with SIGKILL, restarts
DynamoDB Local and checks those durable records before restarting History with
table verification. The SDK then runs the workflow and activity. The gate
requires one activity completion and one workflow completion for the seeded run.

Both gates use
`amazon/dynamodb-local:2.6.1@sha256:1856c05cc66a0e49dc1099e483ad2851477eeebe2135250ac11a1d1227db54b1`.

| Run | Exact head | Conclusion |
| --- | --- | --- |
| [Branch store and DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/48208984646) | `06546366a4eb7339fcecc698f5c3eeefef96bb73` | Success. Clean persistence Clippy and tests passed. Both DynamoDB processes exited 0. The write process left a deletion intent and verified that fork and append were fenced. After the database restart the read process recovered the deletion, preserved the shared node, then reclaimed it when the last branch was removed. Rust test binary SHA256 `c40343586cc5c3d7075dece766c9963c47f0864397befd0b44605df38fa401a1`. |
| [Execution contracts workspace preflight](https://github.com/auenkr/cadence-rust/actions/runs/48210072534) | `63b876d5e20bd47bd250fc9d55cabd61d2a87da5` | Formatting, workspace Clippy and workspace tests passed. The DynamoDB write process exited 101 at the new typed transfer fixture because its target UUIDs were empty. Fixed the fixture to supply the required target UUIDs. Rust test binary SHA256 `0134a2234913f136a23cb8212d28dbb2eea049fa422117051405e78522324945`. |
| [First mixed SDK preflight](https://github.com/auenkr/cadence-rust/actions/runs/48210784910) | `c7760b287cc3ba08b25281e61993b4b19f5d34b6` | Failed during Rust History startup with an AWS SDK connection-not-ready error before the SDK seed. Go initialized its SQLite schema. The retry waits for a signed ListTables response before starting the services. Rust History SHA256 `d702289808b65f9bf5e3cc28616a5b6b5d0aec31d97f6d9365b9f819c6b88076`. Go SDK SHA256 `5c0e1cc00427ea5e2394022065cfaa2b953c5d2fab68f44f07f6589de54f2ddd`. |
| [Mixed SDK execution restart](https://github.com/auenkr/cadence-rust/actions/runs/48211981266) | `e706ba9fb1d0c0fbdcfe05ceb471b6cfc5010de5` | Success. Seed, recovery and gate exited 0. Go SDK `v1.4.0-rc.3` resumed run `6f1fa0bf-4f6a-4595-b7aa-5717a051a6e0` after Rust History SIGKILL and DynamoDB Local restart. The same current pointer and shard range were present after database restart. History renewed shard 1 from range 2 to 3 and the same run recorded exactly one activity and one workflow completion. Original Go Frontend, Matching and Worker remained alive on SQLite. Rust History SHA256 `8c26bca465af340e83540cf166cd7198da5b9d5a01fdbbd8d1a5caabbf5863cc`. Go peer SHA256 `66a1cedb2e587e9ef6effe55e70fbf447d5719435d37f70bc9432c6dd779c909` from Go source `1942827eba428917911824b8b701d0ff9861fb73`. Go SDK SHA256 `5c0e1cc00427ea5e2394022065cfaa2b953c5d2fab68f44f07f6589de54f2ddd`. |
| [Clean persistence crate and DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/48212292742) | `438d6440133945eae4ac2379d68e87e425f5a09e` | Success. Formatting, clean persistence Clippy, crate tests and both DynamoDB phases passed. Build, write and read exited 0. Verified 1.1 MB event decode through the production reader, current and concrete execution cleanup, typed task paging and acknowledgement, cross-cluster scope and replication DLQ paging across restart. Rust test binary SHA256 `edd04698d4fc913ed3295ce59059857007137fb4b1646bc94910cbafbf014f6e`. |
| [Final mixed SDK execution restart](https://github.com/auenkr/cadence-rust/actions/runs/48213483297) | `a4a09f0afd6c826e90ebb72764384c71a56b7f28` | Success. Seed, recovery and gate exited 0. The current pointer and shard range survived the DynamoDB Local restart. Standalone Rust History renewed shard 0 from range 2 to 3. The original Go SDK resumed run `6946a77f-785e-42e8-b5bd-e02b6b095fc3` and recorded one activity and one workflow completion. Original Go Frontend, Matching and Worker remained alive. Rust History SHA256 `cd90a0903a5012803b33c545530565075cac79b57ec44b68a05d4c937ddce9f8`. Go peer and SDK SHA256s matched the earlier successful run. |
| [Final clean workspace and DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/48213447797) | `a4a09f0afd6c826e90ebb72764384c71a56b7f28` | Success. Workspace formatting, clean workspace Clippy followed by workspace tests, DynamoDB Local and the additional repository checks passed. Build, write and read exited 0. Rust test binary SHA256 `edd04698d4fc913ed3295ce59059857007137fb4b1646bc94910cbafbf014f6e`. |
