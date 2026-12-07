# Rust worker lanes (replication-simulation, history-es-visibility), 2026-12-05 (WIP, paused)

Branch `rust-worker-lanes`. Both lanes run the all-Rust images (history, matching, frontend, worker). Go is used only by the simulation drivers.

## Done
| Lane | Run | Head SHA | Result |
|---|---|---|---|
| history-es-visibility | https://github.com/auenkr/cadence-rust/actions/runs/47392361329 | 2cbed8455 | success |
| docker-dropin-e2e archival mysql | .../runs/47390960851 | 0b9d376f3 | success |
| docker-dropin-e2e archival cassandra | .../runs/47390966167 | 0b9d376f3 | success |
| replication-sim `default` (before diag cleanup) | .../runs/47475136082 | 68c6fc983 | success |
| replication-sim all 5 scenarios | .../runs/47480459679 | ca8e3734d | default, activeactive, activepassive_to_activeactive, activityretryfailover success; clusterredirection FAILURE |
| rust-ci full workspace | .../runs/47480462245 | ca8e3734d | success |
| rust-ci cadence-frontend | .../runs/47485138103 | 911f7b1ef | success |
| rust-ci cadence-persistence | .../runs/47446797642 | a6c9b7219 | success |

Rust binary SHA256 for run 47480459679 (ca8e3734d):
- cadence-server 6279acaa1205e48e3eca345a6c617205f71f7da3126284e399f0c919da52eecc
- cadence-history 9fd86ef2b2cb4a8196baa035903f7f94ca40e7ad67801690077674afbfc98e09
- cadence-worker c77994093f404ed5c8ef5c6729587392b521cc43d817f80da33a291a18fd70a1

Binary SHA256 for run 47475136082 (68c6fc983) default: cadence-server f2ad7cc401136e59b502b20ab1ea720b18a7f2df96820cca77300915f5b48bc6, cadence-history 9391476affa705afadfc79d186006f9074aa94606a50bd3296bb2963e44e1fe4, cadence-worker f9a1a1c1ddd2abda7746a39cf26fdf479660a0184faec2d5f7e8d70dfb1b6d1c.

## Rust port bugs found and fixed (each with a Go reference)
1. History reader: 0x59 preamble strip on stored batches (cadence-persistence history_reader.rs).
2. Active-cluster-selection policy blob was not persisted on close (engine_close.rs).
3. Passive replication apply generated no standby transfer/timer tasks. Go StateBuilder calls the replicate functions with bypassTaskGeneration=false. Fixed through the `generate_tasks_on_replicate` flag, set only in the ndc_adapters passive path. The rebuild path still suppresses, because RefreshTasks regenerates.
4. Passive close did not generate activity/user timer tasks. Go `prepareCloseTransaction` calls `closeTransactionHandleActivityUserTimerTasks` for both active and passive, and only the buffered-event flush is active-only (mutable_state_builder.rs).
5. Frontend RespondQueryTaskCompleted did not set `WorkerVersionInfo` from the client-implementation and feature-version headers (Go handler.go:1583). A strong-consistency query on a standby cluster, forwarded to the active one, failed with "Client version not supported" (deadline-exceeded in the sim). Fixed in handler_workflow.rs `set_query_worker_version_info`, with a unit test. Commit 911f7b1ef.

## Redirection rerun diagnosis (2026-12-07)

[Replication simulation run 47485140916](https://github.com/auenkr/cadence-rust/actions/runs/47485140916) failed at `911f7b1ef06de0b001fad0e7386117bda733a6fe`. The first two eventual queries returned their local cluster names. Operation 3, a strong query issued to cluster1, reached cluster0. Its History log repeatedly reported `Client version not supported` for the sticky Matching query between 06:41:51.250 and 06:41:52.689 UTC. The Go simulation surfaced `unexpected HTTP status code received from server: 200 (OK); malformed header: missing HTTP content-type` at 06:41:53.246 UTC. See `test.log` and lines 932–949 of `clusters.log` in the `replication-clusterredirection` artifact.

The prior fix copied the parsed caller version into `completedRequest.workerVersionInfo` in Rust Frontend. Its unit test built the parsed metadata directly. The SDK actually sends `cadence-client-name` (Go SDK v1.4.0-rc.3, `internal/internal_utils.go`), as read by Go `common/headers.go` and `service/frontend/api/handler.go` in `RespondQueryTaskCompleted`. Rust was looking up `cadence-client-implementation`, leaving Matching without the SDK name required by its strong-query check. The Rust lookup now uses the SDK header, and the regression test takes those headers through the Frontend dispatcher to the Matching completion envelope. The same header is used by Rust History's buffered decision-query version check, matching `go/service/history/decision/handler.go`.

SHA256 from the failed rerun's `rust-binary.sha256`:

- cadence-server `b3d866aa8ba9c8e4180e60c2d01ec7f51b3a72d05a14f6b03e06dd4de94976d7`
- cadence-history `9fd86ef2b2cb4a8196baa035903f7f94ca40e7ad67801690077674afbfc98e09`
- cadence-worker `c77994093f404ed5c8ef5c6729587392b521cc43d817f80da33a291a18fd70a1`

The integration uses the lane's net changes on top of `origin/master` at `2b772606c`, omitting the remaining temporary History logging and its associated describe refactor. The replication workflow hashes the three executable files in the all-Rust auto-setup image used by both clusters, writes the values to the log and artifact, and captures the source SHA.

## Left
- Check the targeted `clusterredirection` simulation and clean workspace Clippy/test runs for the integration head. If redirection passes, dispatch the full five-scenario matrix on that same revision and record the retained evidence.
- Re-run all 5 replication scenarios on the final head and record the binary SHA256 from the `rust-binary.sha256` artifact.
- Run rust-ci for the full workspace on the final head (the last full-workspace run was on ca8e3734d, before the frontend fix).
- Optionally re-run history-es-visibility and docker-dropin-e2e archival (mysql and cassandra) on the final head.
- Diagnostics already removed (history_reader DIAG eprintln, executor_wrapper debug fields). RUST_LOG in tests/replication/rust-override.yml is `warn`.
- One earlier `default` run (47470387662) failed with "corrupted history event batch, eventID is not continuous". It has not reproduced in runs 47475136082 and 47480459679, so it looks flaky. Root cause was not found.
