# Live Go-to-Rust Worker S3 activity redelivery, 2026-12-07

The implementation base is `e523be0a27e8ad10737bac18de60720ad44cb59a`. The Go submodule stays at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. The MySQL and S3 launchers are shared with the Frontend mixed gate. Go Frontend, Matching and History run in one process, with a separate Go Worker process that is killed before the Rust replacement starts.

The fixture sets `history.timerProcessorHistoryArchivalSizeLimit=0` to force the archival signal from the Go History retention task and `history.numArchiveSystemWorkflows=1` to make the archival workflow ID predictable. It uses the Go CLI to start and terminate a source execution in a retention-zero S3 archival domain. The Go-side S3 endpoint forwards requests to the real backend while holding and discarding the first history object PUT for that execution. A direct signed HEAD requires that key to be absent before the swap. The Rust Worker uses the same backend directly.

Go History must report a started `uploadHistoryActivity` whose scheduled input names the source workflow and run IDs. The gate checks the exact archival workflow run and scheduled event after killing Go Worker with SIGKILL. It requires the next attempt to have a start-to-close timeout as its prior failure and both the start and completion identities to match the Rust Worker process. The object from the held key must then exist, and the pinned Go S3 reader must return the source history event IDs and types through termination. The same Go core process must still be running.

Relevant Go sources are `service/history/task/timer_task_executor_base.go` (inline size check and signal), `service/worker/archiver/{client,handler,activities}.go` (workflow selection, upload timeout and retry policy), `service/history/engine/engineimpl/describe_workflow_execution.go` (pending activity fields), and `common/archiver/s3store/historyArchiver.go` (PUT before checkpoint). This gate holds the first PUT before storage writes it. Live checkpoint heartbeat persistence in History, cross-Worker multipart resume and live history deletion remain open.

## Prior multipart checkpoint fixture

These MinIO-backed runs succeeded using test executables and a checkpoint file as described in `worker-archiver-multipart-restart-gate-20261207.md`. The artifact hashes below identify those executables.

| Actions run | Head | Go test SHA256 | Rust test SHA256 |
| --- | --- | --- | --- |
| [47770751341](https://github.com/auenkr/cadence-rust/actions/runs/47770751341) | `bcb0dda99a286896b9788b1bca7708a0ce0bff5d` | `1cd8e4926ed0d1f1179ee956eba21ea4afac1580d0bb5508434b9f2a658862f9` | `bc232e7456a97b7ccf9244eed330d06708c03ce5faf2f30ed25d31f977c28341` |
| [47772912365](https://github.com/auenkr/cadence-rust/actions/runs/47772912365) | `f1387c0d7cbc2a523b744d5abc0e33660c87914e` | `1cd8e4926ed0d1f1179ee956eba21ea4afac1580d0bb5508434b9f2a658862f9` | `fb6d700f23bf1964c0cd2b6f6b7223fc09ed3f2b3a0fe639abf6aeb0864787ae` |

## First live dispatch

```sh
gh workflow run frontend-mixed-gate.yml -R auenkr/cadence-rust \
  --ref worker-live-s3-redelivery-20261207 -f worker_s3_redelivery=true
```

On the standard GitHub runner, the three-day `worker-s3-redelivery` artifact records the exact source SHAs, run URL, build and gate exit codes, backend, build hashes and hashes of the live Go core, Go Worker, and Rust Worker processes. It also retains the held path, pending activity state, linked history events and Go reader result. Local validation was limited to Python and workflow parsing and `git diff --check`.

[First live run 47776101984](https://github.com/auenkr/cadence-rust/actions/runs/47776101984) passed at `0e6ffd3324e60ae48ae793d6f91dbe395fc4c130`. The built and launched Rust Worker SHA256 was `68e346e2b7efc84335d9042f61e4938710bf6bdfe0c6a9e1cf2fc787a934b516`.

## Live multipart checkpoint gate

The opt-in multipart mode builds on `b363e55baded2d315943f8c60b45651ea82a2a1d`. It grows real workflow history beyond the Go S3 iterator's 2 MiB JSON threshold with eight separate signals. The shared S3 proxy lets Go write part 0 and holds its PUT for part 1 without forwarding it. Before killing Go Worker, the gate checks that part 1 is absent and uses Go's admin DescribeWorkflowExecution API to read the exact activity's heartbeat from `mutableStateInDatabase`. The decoded checkpoint must have `BatchIdx=1` and a nonfinal iterator pointing to the first event after part 0. The database path is in pinned Go's `service/history/engine/engineimpl/describe_mutable_state.go`. Activity retries preserve heartbeat details in `service/history/execution/mutable_state_builder_methods_activity.go`, and `record_activity_task_started.go` returns those details to the new poller via Matching and Frontend.

After SIGKILL, the existing activity attempt and identity assertions apply. Rust uses the same proxy, which records the HEAD and PUT for part 1 and detects any Rust request for part 0. This distinguishes iterator resume from a fresh traversal followed by an existing-key skip. The gate compares part 0's SHA256 across the swap, verifies the final part starts at the checkpoint boundary, compares all archived signal inputs and requires Go's reader to return every source event through termination.

```sh
gh workflow run frontend-mixed-gate.yml -R auenkr/cadence-rust \
  --ref worker-s3-multipart-checkpoint-20261207 \
  -f worker_s3_redelivery=true -f worker_s3_multipart_checkpoint=true
```

The existing three-day artifact contains the live activity and checkpoint, S3 request trace, object hashes and headers, build and running executable SHA256s, and the Go reader output. Live history deletion is outside this gate.

[Focused multipart run 47779330599](https://github.com/auenkr/cadence-rust/actions/runs/47779330599) started on `07d89e3c812b185d4de9788fb9c55985d003c101`. Its conclusion and Rust Worker SHA256 are pending at dispatch. Local verification covered Python syntax, CLI argument validation, workflow YAML, embedded shell syntax, and `git diff --check`.
