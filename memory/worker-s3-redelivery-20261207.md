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

[First live run 47776101984](https://github.com/auenkr/cadence-rust/actions/runs/47776101984) was dispatched for `0e6ffd3324e60ae48ae793d6f91dbe395fc4c130`. At handoff the live conclusion and executable hashes are pending.
