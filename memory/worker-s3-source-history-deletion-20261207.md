# Worker S3 source history deletion, 2026-12-07

Go is pinned at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. In `go/service/history/task/timer_task_executor_base.go`, `executeDeleteHistoryEventTask` handles retention. It deletes source history through `deleteWorkflow` when history archival is disabled, and through `archiveWorkflow` when the archiver client reports `HistoryArchivedInline`. On the signaled path, the same timer cleans up the execution and visibility records and leaves the source history branch for the Worker. The timer's archival request carries the branch token and shard ID.

In `go/service/worker/archiver/handler.go`, `handleHistoryRequest` waits for the upload activity result before running the `deleteHistoryActivity` local activity. This follows both a successful upload and a terminal upload failure. `go/service/worker/archiver/activities.go` calls `HistoryV2Manager.DeleteHistoryBranch` using the request's token and shard. The Rust equivalents are `handle_history_request` in `rust/crates/cadence-worker/src/archiver/workflow.rs` and `delete_history` in `rust/crates/cadence-worker/src/archiver/activities.rs`.

The existing MySQL/MinIO redelivery fixture forces the signaled path with a zero inline limit and turns off the history scanner. Before termination, pinned Go's admin CLI gives the exact source shard, branch token, tree ID, and branch ID. The gate matches that branch to the scheduled upload, verifies its metadata and event rows are still present while the PUT is blocked, then kills Go Worker. After the same upload completes on a later Rust attempt, it requires a successful `deleteHistoryActivity` marker on that archival workflow run. It checks that MySQL `history_tree` and `history_node` both have zero rows for the exact branch before using the pinned Go S3 reader to verify every source event through termination. The fixture is an unforked branch. This covers deletion after successful signaled archival. Inline retention, shared ancestor preservation and deletion after terminal upload failure are separate paths.

The multipart path still requires the Go History database heartbeat, unchanged part 0 bytes, no Rust S3 requests for part 0, resumption at the checkpoint boundary, and matching signal inputs. The preceding multipart-only [run 47779330599](https://github.com/auenkr/cadence-rust/actions/runs/47779330599) passed at `07d89e3c812b185d4de9788fb9c55985d003c101` with Rust Worker SHA256 `1c6c69170708dba54f3400f4fe8f69b7938148962cfa9d9f24bbb96e75e9e880`. That run predates the deletion checks.

```sh
gh workflow run frontend-mixed-gate.yml -R auenkr/cadence-rust \
  --ref worker-archive-history-deletion-20261207 \
  -f worker_s3_redelivery=true -f worker_s3_multipart_checkpoint=true
```

The `worker-s3-redelivery` artifact retains the source branch description, MySQL counts, archival histories and marker, S3 request trace, and Go reader output. The job uses an uncached dedicated target directory and compares the running executable hashes to the build outputs. Local verification covered Python syntax, argument parsing, workflow YAML parsing and `git diff --check`.

[Focused run 47793346223](https://github.com/auenkr/cadence-rust/actions/runs/47793346223) started at `bf62c31f002ed52693fb2c898368b6a7ea5c2eab`. The conclusion and Rust Worker SHA256 were pending at handoff.
