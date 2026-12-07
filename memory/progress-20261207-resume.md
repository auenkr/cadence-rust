# Cadence parity resumed 2026-12-07

- Baseline `origin/master`: `2b772606c`. The resumed work has two GPT-6.2 Sol lanes. Workers hand back the branch, head and run links as soon as their only remaining work is waiting for Actions. The orchestrator tracks those runs and assigns the next independent task to the free slot.
- Cross-cluster replication: the [cluster-redirection rerun](https://github.com/auenkr/cadence-rust/actions/runs/47485140916) failed at **Run simulation** on `911f7b1ef06de0b001fad0e7386117bda733a6fe`. The follow-up worker owns its diagnosis and the retained `rust-worker-lanes` changes. A separate worker owns task-list scavenger concurrency and shard scanner internals.

## Cross-cluster replication follow-up

- The failing strong query reached the active cluster, where Matching rejected the worker version. The fix reads the Go SDK's `cadence-client-name` header in Rust Frontend and History. The regression test covers the Frontend-to-Matching request. The integration retains the lane changes, removes the temporary diagnostics and records the binaries' SHA256 from the simulation image.
- Pending on `t3/fix-redirection-rerun` at `681d37fe06520db6bf71a9ebdb996036a5ec1d4d`: [targeted redirection](https://github.com/auenkr/cadence-rust/actions/runs/47756395214), [clean workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/47756395251), [Elasticsearch and Kafka](https://github.com/auenkr/cadence-rust/actions/runs/47756492239), [MySQL archival](https://github.com/auenkr/cadence-rust/actions/runs/47756492097) and [Cassandra archival](https://github.com/auenkr/cadence-rust/actions/runs/47756492103). Dispatch the five-scenario matrix after the targeted simulation succeeds because the same branch's simulation runs share a cancel-in-progress group.
- The free worker slot moved to the failover manager parity audit while these runs execute.
- The initial clean workspace run was cancelled before validation completed. The replacement [clean workspace run](https://github.com/auenkr/cadence-rust/actions/runs/47756649139) was dispatched against the same branch and head.

## Worker scanner follow-up

- `t3/worker-scanner-parity` at `ca4494d3c06a3effc24f363d5620dcc48661c30c` adds Go's scanner task execution limits, sparse pagination edge cases and decoding of Go's empty scanner payloads. [Fresh-target cadence-worker CI](https://github.com/auenkr/cadence-rust/actions/runs/47756555184) is pending. The branch records that idle poll traffic and shutdown with active scanner jobs still need validation against Go.
- The execution-check audit took the freed slot. It covers invariant bodies, timer persistence and data-corruption behavior. Review the overlap in `scanner/executions.rs` and `reconciliation/store.rs` when integrating the two branches.

## Advanced canary visibility failure

- [Failed run](https://github.com/auenkr/cadence-rust/actions/runs/47471871072), head `fd24063b9f8bbd30717153a422fa2df7da9599f6`. Only the Rust advanced arm failed. Artifact `canary-advanced-rust` separates two errors. At 04:11:03.872 UTC, `activity.visibility` for run `5ed66b1c-f189-4fd4-b8aa-a0e2e01aed1d` received zero open executions for its own workflow ID. It failed the sanity parent and the gate. A separate `workflow.archival.visibility` run hit `START_TO_CLOSE`, which the gate counted under its existing archival tolerance.
- [Passing run](https://github.com/auenkr/cadence-rust/actions/runs/47478338799), head `6cb8c6446feb3e325e54dd6b90d18a4bd6520dbe`. The heads differ only in a memory note. All 23 ordinary visibility executions completed. Two archival visibility timeouts and their sanity parents fell within the existing tolerance.
- Both `rust-binary.sha256` artifacts report the same release binaries: server `f8406f7ebbf31aca92a92aa58d5e1adf414c934877ca04fa2eb0f519dec07bde`, history `89538bb39680ff2f306967ca3aa762c89016f9a7793bc5607b8c51330e8a09bf`, worker `de17a884d2b5f93df3dda1fea8fc51b04b025eb39ffdbb284024f7517f247b4f`.
- The pinned Go canary sleeps two seconds before making one `ListOpenWorkflow` request with its workflow ID. Go and Rust both default to a one-second Elasticsearch bulk flush interval. The artifacts establish an intermittent visibility miss. They do not show where the visibility record was delayed or whether Go can miss the same window. Follow-up should compare transfer-task publication, indexer flush and Elasticsearch refresh timing on both arms before changing production behavior or the gate.
