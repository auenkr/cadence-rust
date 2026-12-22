# Release qualification, 22 December 2026

[Workflow ledger](runs.csv) records dispatch inputs, exact source revisions and hosted run links. The 130 recorded runs include failed attempts, cancellations and superseding checks. Runs cover several revisions and do not certify a single release binary.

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

## Strict canary results

[Case counts](canaries.csv) cover all 12 basic and advanced Go and Rust jobs on MySQL, PostgreSQL and Cassandra at `cbca8b65c66ebe70eadc9bb301adff83831c8a92`. There were 247 completed sanity parents and 3,512 completions counting both parents and required direct children. No required case failed, timed out, was cancelled or was terminated. Each job required a completion for every enabled case. This measures closed executions during the sample and excludes cross-cluster workloads. All six Rust jobs reported the same hashes for the server, History and Worker. The [Cassandra run](https://github.com/auenkr/cadence-rust/actions/runs/51021649545) had a separate image build failure when Docker Hub returned HTTP 502. Its four canary jobs succeeded.

[Uncached workspace](https://github.com/auenkr/cadence-rust/actions/runs/51044749275) and [DynamoDB-enabled workspace](https://github.com/auenkr/cadence-rust/actions/runs/51044755049) passed on `5258fc1ff44f7bbffb2e471a148dd5d314656d83`. Each had 4,101 passing tests and zero failures. The default run ignored 38 and the feature run ignored 40. Live dependencies are exercised separately. Three Matching gaps remain outside those live fixtures.

- The non-durable queue path lacks the durable acknowledgement manager that supplies task ID blocks and empty status. The ignored assertion expects Go-style values.
- Rust reads configuration across modules. The full Go configuration table lacks an equivalent aggregate test.
- Go checks typed and wrapped error identity in its generic handler. Rust tests RPC-specific conversions and wire errors, with no equivalent general identity check.

The [live MySQL](https://github.com/auenkr/cadence-rust/actions/runs/51044761220), [Cassandra](https://github.com/auenkr/cadence-rust/actions/runs/51044781340), [scheduler](https://github.com/auenkr/cadence-rust/actions/runs/51044774618) and [Worker-only recovery](https://github.com/auenkr/cadence-rust/actions/runs/51036854838) reruns succeeded. The [Go peer and History delivery](https://github.com/auenkr/cadence-rust/actions/runs/51052176003) run passed after setting explicit long-poll deadlines. The Docker smoke fixture now enables raw history for its client capability test. The split Frontend uses the History service hostname for admin RPCs.

## Final source checks and performance limits

[Clean workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/51052189220) on `f63469def641e45ac8e5242137b3f835ed176a80` used `/home/runner/work/_temp/cargo-target-final`, with Clippy and test exit codes both zero. The workspace totals were 4,101 passed, zero failed and 38 ignored. [Combined live Matching](https://github.com/auenkr/cadence-rust/actions/runs/51054208084) passed all four lanes on that same revision. [Split Docker SDK and admin smoke](https://github.com/auenkr/cadence-rust/actions/runs/51048377516) and the [Cassandra sample and restart retry](https://github.com/auenkr/cadence-rust/actions/runs/51048385189) passed on `2c8395ec2`.

Five repetitions per backend covered fresh startup, Frontend, Matching and History kills and cold restart. All started workflows completed. The Cassandra rerun validates both keyspaces after database setup and after each fault.

| Backend | Go completed | Rust core services completed | Lost |
| --- | ---: | ---: | ---: |
| [MySQL](https://github.com/auenkr/cadence-rust/actions/runs/51013594102) | 2,233 | 1,926 | 0 |
| [PostgreSQL](https://github.com/auenkr/cadence-rust/actions/runs/51022559251) | 2,050 | 1,888 | 0 |
| [Cassandra](https://github.com/auenkr/cadence-rust/actions/runs/51052183023) | 2,624 | 2,429 | 0 |

The [SDK client comparison](https://github.com/auenkr/cadence-rust/actions/runs/51048086851) passed. The [three-repetition suite](https://github.com/auenkr/cadence-rust/actions/runs/51048094368) passed fixed load and recovery. Both arms completed 450 of 450 measured workflows in each stage. Each recovered in the first five-second window after MySQL connectivity returned. Both passed 25 starts/s in every repetition. At 100 starts/s Go completed only 22 of 9,000 correctly within the client budget. Rust completed all 9,000 after draining, but its p99 completion latency ranged from 50.1 to 53.3 seconds against a one-second target. Neither passed that step.

## Poller comparison and release decision

[Per-repetition results](capacity.csv) use the same source `a5d69426405e45f206b14820af54e5e363ff01f7` and identical Rust server and History hashes. Poller count 0 selects the SDK default of two. Both arms used the same poller count in each job, four History shards and two CPU cores shared by services and MySQL. Each repetition measured 30 seconds after a 10-second warmup. The Rust arm still used the Go system Worker. MySQL used relaxed flush settings for this benchmark.

[With 16 pollers](https://github.com/auenkr/cadence-rust/actions/runs/51069410577) both arms passed 25 starts/s. At 100 starts/s, Rust completed all 9,000 measured workflows but only one repetition met the one-second p99 target. The three p99 values were 9.08 s, 15.51 s and 0.235 s. Go completed 611 of 9,000 within the client budget. The comparison failed. [At 50 starts/s](https://github.com/auenkr/cadence-rust/actions/runs/51069481609) both arms met the target in all three repetitions. Rust completed 4,500 of 4,500 and recorded p99 of 113–130 ms. This is the highest passing rate tested in this configuration. It is a short sample, with no production capacity guarantee.

**Release held.** The 100 starts/s target and the three Matching parity gaps above remain open. No new image, stable tag or release was published. The quickstart still pins v0.5.1.
