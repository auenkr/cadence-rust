# Release qualification in progress, 22 December 2026

[Workflow ledger](runs.csv) records dispatch inputs, exact source revisions and hosted run links. Rows marked queued, pending or in progress need a fresh status check. Runs cover several revisions and do not certify a single release binary.

The first Go advanced canary reported one failed visibility archival execution on [MySQL](https://github.com/auenkr/cadence-rust/actions/runs/51008743205) and six on [PostgreSQL](https://github.com/auenkr/cadence-rust/actions/runs/51008867291). The parent failed in each case. [Cassandra](https://github.com/auenkr/cadence-rust/actions/runs/51008873239) completed all 23 visibility archival executions. The three basic Go jobs passed their original sanity checks. Commit `9583c285c` changes cleanup jitter for a separate comparison. The upstream timeout and required completion criteria remain in force.

The [standalone TLS probe](https://github.com/auenkr/cadence-rust/actions/runs/51009727376) failed during negative startup testing because the staged dynamic configuration was missing from its lookup path. Commit `bf86bb1cd` corrects the path. [Rerun](https://github.com/auenkr/cadence-rust/actions/runs/51012447845).

[Executable hashes](hashes.csv) come from the named artifact manifests, including baseline binaries. Join the run number to the final path component of each workflow link. A recorded hash by itself says nothing about the result.

The [SQL writer oracle](https://github.com/auenkr/cadence-rust/actions/runs/51009735608) failed to compile the test-only Go registry overlay. The pinned registry takes a shard count. The fix uses 1,000 shards as in the adjacent upstream tests and checks the verbose output for both oracle names.

The corrected standalone TLS run passed. All three initial Docker sample and restart jobs and six basic canary jobs passed. The [Rust MySQL advanced job](https://github.com/auenkr/cadence-rust/actions/runs/51008743205) had three visibility archival timeouts and three failed sanity parents. The Cassandra run passed both advanced jobs, with 23 visibility archival completions per implementation. The three queued standalone jitter comparisons were superseded by full runs on `cbca8b65c` that include the same jitter setting and both suites with stronger assertions.

The [Matching fixed-arrival sample](https://github.com/auenkr/cadence-rust/actions/runs/51010877258) measured 5 starts and 5 completions per second on each implementation, with zero outstanding at arrival end. Go and Rust completion p99 were 47.681 and 48.451 ms respectively. Activity schedule-to-start p99 was 0.083 and 0.034 ms. This verifies the measurement pipeline at low load. It does not establish capacity.

The initial PostgreSQL Rust advanced job had two visibility archival timeouts and two failed sanity parents. The [History soak](https://github.com/auenkr/cadence-rust/actions/runs/51009151272) completed all 10,800 workflows, signals and queries over 45 minutes at four starts per second, including a restart at 1,350 seconds. The final sample recorded zero failures and zero in flight, with 16,542 retried calls.

The [paired echo benchmark](https://github.com/auenkr/cadence-rust/actions/runs/51010903347) used 1,000 measured workflows per run, five runs per arm, a 1 KiB payload and TChannel. The mixed arm used Rust Frontend and Matching with Go History and Worker.

| Concurrency | Go median workflows/s | Mixed median workflows/s | Go median p99 ms | Mixed median p99 ms |
| --- | ---: | ---: | ---: | ---: |
| 1 | 23.261 | 24.197 | 109.238 | 113.387 |
| 16 | 47.354 | 49.041 | 504.106 | 458.858 |
| 64 | 23.439 | 23.041 | 4607.133 | 4482.005 |

The [Frontend](https://github.com/auenkr/cadence-rust/actions/runs/51010884014) and [History](https://github.com/auenkr/cadence-rust/actions/runs/51010889946) fixed-arrival samples each completed five workflows per second with no outstanding work at arrival end. Go and Rust completion p99 were 77.943 and 80.936 ms for Frontend and 84.888 and 58.338 ms for History.

[Live Matching](https://github.com/auenkr/cadence-rust/actions/runs/51010701112) passed SQLite. MySQL tested reuse with no async pool budget, the Go peer startup timed out downloading its toolchain, and Cassandra failed readiness. [Docker admin smoke](https://github.com/auenkr/cadence-rust/actions/runs/51009823395) failed both DLQ counts when Frontend dialed loopback. [Worker recovery](https://github.com/auenkr/cadence-rust/actions/runs/51009816480) hit its job timeout after a 73-minute Rust image build.

The stricter [MySQL](https://github.com/auenkr/cadence-rust/actions/runs/51021637436) and [PostgreSQL](https://github.com/auenkr/cadence-rust/actions/runs/51021643685) jobs passed all five jobs per backend, including both implementations of the basic and advanced canaries. On MySQL both implementations completed 23 visibility archival and 20 history archival cases with no failed required cases. [The updated SQL writer and registry tests](https://github.com/auenkr/cadence-rust/actions/runs/51021615817) passed.

[Push CI](https://github.com/auenkr/cadence-rust/actions/runs/51037286848) at `976c3d34c2aa1547d699aefde8c409e14a395155` passed formatting, Clippy and workspace tests. The workspace test log recorded 4,102 passed, zero failed and 38 ignored, including a successful stale-lease failure assertion. This was a push run. Final clean-target validation is separate. The Rust Thrift dispatcher test already asserts the exact internal error payload with no success field across pinned Matching methods, so the obsolete ignored stub was removed.

[Cassandra live tests](https://github.com/auenkr/cadence-rust/actions/runs/51036842503) reached Go verification of the Rust restart write, then failed to start the mixed cluster. The harness pre-applied unversioned schema before automatic setup. The working mixed-cluster harness documents this conflict and starts with empty keyspaces.
