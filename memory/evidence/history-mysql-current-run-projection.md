# History MySQL current-run guard experiment

Base is `cd06e5e55` from `origin/master`. The previous worker's unpublished draft remains in its original worktree. This branch recovers the idle-20 comparison mode from the prior two-arm benchmark, with a narrower set of dispatch options. See [the prior benchmark](history-mysql-sql-20261209.md).

## START and shard-lock draft audit

- The pinned synchronous `mysql` 26.0.1 driver advertises `CLIENT_MULTI_STATEMENTS` and `CLIENT_MULTI_RESULTS` by default and intersects these flags with the server at handshake. Its public `Conn` API exposes neither the negotiated capability nor a per-command multi-statement toggle. The draft relies on those pre-existing defaults, and has no verified single-command fallback for proxies or servers that reject batching.
- `query_iter` handles the initial result before producing a `QueryResult`. Dropping the first result advances to the lock result and caches an error there for iteration. The draft assumes the first result is the START OK without verifying its shape. The driver also discards unobserved errors on result drop, so a complete protocol audit would need to consume and classify every response through the final boundary.
- The draft marks the lease active only after `query_iter` succeeds. Returning a non-connectivity error at that boundary can return an uncertain session to the pool without a rollback. The draft tries to poison the connection on observed lock-result I/O errors and rollback errors. Those guards do not cover failures the driver discards while draining results. Changing leases after an unacknowledged START can repeat a locking read already sent to the server. It is no longer the same retry boundary as the existing START-only command.
- The SQL literal was rendered from an `i32`, with signed decimal characters only. The shared lock and validation order were structurally consistent with the Rust and pinned Go paths, and the draft reused the missing and stale shard mapping after successful decode. The synchronous transaction closure cannot be interrupted mid-command by Tokio task cancellation. Closing a broken lease causes the server to release its transaction once it observes the disconnect, so a safe design must verify driver state and lease disposal even when rollback cannot be acknowledged. No hosted protocol, pool-reuse, or fault result exists for the abandoned implementation.

## Candidate and benchmark

The prior idle-20 cell measured 10,671 current-execution lock lookups across 2,100 measured and warmup workflows. The prepared-statement snapshot is a lower bound. The Rust write guard compares only the decoded `run_id`, but the previous MySQL query sent nine columns back to the client. The candidate projects just `run_id` from the same row on synchronous MySQL. It keeps typed prepared parameters, the same primary-key predicates, and `FOR UPDATE`. The shard range check still runs first. The write guard uses the same UUID conversion and missing-row, mismatch, and bypass outcomes. The surrounding writes, transaction API, retry boundaries, error mapper, pool lifecycle and durability are the existing paths. The full current execution reads still serve callers that need all fields. PostgreSQL and SQLite continue using their existing guards. The expected gain is fewer result bytes and less decoding and allocation per guard. The number of SQL round trips should stay comparable. The candidate stops decoding unused fields on this path, including if a nonstandard schema supplies invalid values in those fields. [Guard](../../rust/crates/cadence-persistence/src/sql_workflow_store.rs) · [Stock schema](../../go/schema/mysql/v8/cadence/schema.sql)

Both arms use fresh thin-LTO / 16-codegen-unit builds, idle 20 for History's default store, default max-open, and stock MySQL durability. Only the History binary varies. Frontend, Matching and Worker come from the candidate build in both arms. The paired workflow verifies runner resource limits, alternates arm order across fresh databases, checks workload results and records binary hashes, stock MySQL counters and live prepared-statement snapshots. The branch changes exclude release, deployment and master.

```sh
gh workflow run rust-ci.yml -R auenkr/cadence-rust --ref t3/reduce-history-query-roundtrips-1 -f package=cadence-persistence -f clean_target=true
gh workflow run frontend-matching-benchmark.yml -R auenkr/cadence-rust --ref t3/reduce-history-query-roundtrips-1 \
  -f trace_decision=mysql-history-sql -f service=all -f rust_services=frontend,matching,history,worker \
  -f requests=3000 -f warmup=100 -f repetitions=2 -f concurrency=128 -f mysql_args=none \
  -f fresh_build=true -f control_ref=cd06e5e55
```

## Hosted dispatches

Both runs use candidate head `5e9ecf65ac2792e670b233330bffd58fe4e7f21c`.

| Run | Scope | Conclusion |
| --- | --- | --- |
| [48371418066](https://github.com/auenkr/cadence-rust/actions/runs/48371418066) | Fresh targeted formatting, Clippy and cadence-persistence tests | Success |
| [48371417330](https://github.com/auenkr/cadence-rust/actions/runs/48371417330) | Same-run alternating MySQL History benchmark | Success |

The 37 existing Python benchmark-tool unit tests passed before dispatch. No Cargo, Go or Docker commands ran locally.

The targeted run passed hosted formatting and clean-target Clippy with warnings denied. The persistence tests passed with 526 tests run and 25 ignored across the library and integration suites. The [CI logs](https://github.com/auenkr/cadence-rust/actions/runs/48371418066/artifacts/16317842196) record the test counts. The paired analyzer also reproduced the prior experiment's hosted JSON byte for byte when replayed against its small raw evidence artifact. That replay tested evidence extraction only.

To read the candidate benchmark, first confirm zero failed workflows, the old and new lock projections in their respective prepared-statement snapshots, matching runtime hashes for the peer services, and the same pool and durability settings. Compare MySQL bytes sent per workflow as a mechanism check, and History CPU, full-window rate and p95/p99 as the performance decision. A repeatable gain across both pairs with comparable tails would justify broader validation. A change confined to fewer response bytes, or latency regressions in either pair that outweigh the gain, would leave the experiment on this branch.

The paired run's control build passed. Its 51.9 MB [artifact](https://github.com/auenkr/cadence-rust/actions/runs/48371417330/artifacts/16324363504) contains the History executable and compiler version, with the full control head `cd06e5e554c5053c65112eba2f975d2d798106ea` recorded alongside. The extracted binary SHA256 is `48e6a8366b2bbc74146e91dd70e99156a609d195eb81f127b1f53a151c430ca0`, identical to the prior thin-LTO control build. The next job builds the candidate and runs the workloads.

## Paired result

The four cells ran on one AMD EPYC 9V45 standard runner, at c128 with 100 warmup and 3,000 measured echo workflows in each cell. Each cell completed all 3,000 measured workflows with zero errors. A fresh MySQL container was used in every cell. Each reported MySQL 8.0.46 with durability settings `1/1/1`, and History's rendered default store had idle 20 and max-open unset in all cells. The prepared snapshots showed the full-row lock in both control cells and the `run_id` lock in both candidate cells, with 15,600–15,741 observed executions and zero statement errors. Snapshot counts cover surviving prepared statements only. Global byte counts include warmup, follow-up and background traffic. [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48371417330/artifacts/16332765431) · [Verified extraction](v051-throughput/history-current-run-projection-paired.json)

| Pair and execution order | Full / middle-half workflows/s | p95 / p99 ms | MySQL / History / total CPU-s per 1,000 | MySQL bytes sent | Prepared executes / prepares / explicit commits |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 control | 116.62 / 115.65 | 1,553 / 1,644 | 9.62 / 5.92 / 20.28 | 77,324,289 | 212,517 / 3,170 / 24,827 |
| 1 candidate | 122.97 / 122.38 | 1,520 / 1,585 | 9.33 / 5.68 / 19.55 | 63,602,585 | 210,980 / 3,454 / 24,372 |
| 2 candidate | 118.31 / 121.34 | 1,755 / 1,869 | 9.59 / 6.00 / 20.39 | 63,952,303 | 211,190 / 3,651 / 24,433 |
| 2 control | 80.68 / 84.03 | 2,888 / 2,970 | 17.11 / 6.41 / 28.52 | 79,135,512 | 213,125 / 5,430 / 24,481 |

MySQL bytes sent fell 17.75% and 19.19%. History CPU per 1,000 fell 3.93% and 6.36%. In pair 1, full-window throughput rose 5.44%, middle-half throughput rose 5.82%, and p95/p99 fell 2.14%/3.56%. The second control was MySQL CPU-throttled for 234 of its 372 observed cgroup periods, totaling 25.48 throttle seconds, versus 0 of 255 in the matching candidate. Each cell in the first pair had no more than two throttle periods. The second pair's +46.65% full-window increase is confounded by the unusual control. The repeatable byte and History CPU reductions and the first pair's favorable throughput and tails support proceeding to compatibility and recovery validation.

| Runtime | SHA256 |
| --- | --- |
| Control History | `48e6a8366b2bbc74146e91dd70e99156a609d195eb81f127b1f53a151c430ca0` |
| Candidate History | `174d6236b7cf2af6c442ee091b95c695a92839f464c390cc2197fe826b645a81` |
| Shared Frontend and Matching | `5ca95c7d93eb691e07c72eb79260c1515f99b85a088f02336cc5bd297a90084a` |
| Shared Worker | `213f457606b16fcda50245b965c630ea146542b73be311957997dfc060833385` |
| SDK driver | `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7` |
| Re-extracted evidence JSON | `aa38407247653fe336cbf2ab3b421403176be1c6d04adfa6b83abc5dc3f498b6` |

Total CPU combines MySQL and the four service containers. The paired verifier confirmed alternating order, workload outcomes, pool config, resource limits and image identity. Independently re-extracted JSON matched the hosted summary byte for byte.

## Compatibility and recovery validation

The runs below use `ed6efe0eff5f2704bd5c08e47ba05a3c80cff297` with the same Rust tree as the paired benchmark. The two compatibility and recovery workflows reuse the prior idle-20 gate's History-only pool override.

| Run | Scope | Conclusion |
| --- | --- | --- |
| [48397203553](https://github.com/auenkr/cadence-rust/actions/runs/48397203553) | Fresh uncached Clippy followed by workspace tests | Success |
| [48397204659](https://github.com/auenkr/cadence-rust/actions/runs/48397204659) | MySQL mixed SDK and two-host History recovery, Go Worker, idle 20 | Success |
| [48397203499](https://github.com/auenkr/cadence-rust/actions/runs/48397203499) | MySQL 900-second restart/fault soak, Go Worker, idle 20 | Success |

[48397363499](https://github.com/auenkr/cadence-rust/actions/runs/48397363499) was dispatched at `a29eb89ac7003e4719fe3c2db250b3aa6b38af3b`, also with the same Rust tree. It runs the stock MySQL open-loop interoperability smoke with Go Frontend, Matching and Worker in both arms. The Rust arm has standalone Rust History and no running Go History. It uses the stock pool settings and is separate from the idle-20 recovery gates. The workflow bypasses the already full repository Actions cache for fresh builds.

The clean workspace run passed formatting, Clippy with warnings denied, and 4,092 tests across 59 suites, with zero failures and 45 ignored. [Workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48397203553/artifacts/16333995037)

The mixed MySQL lane passed all 434 checks. Two standalone Rust History hosts used the idle-20, max-open-unset default-store configuration. The Go SDK exercised workflow decisions, activities, timers and signals across database restart and loss of the primary History host. Both built and launched binary hashes match the [gate artifact](https://github.com/auenkr/cadence-rust/actions/runs/48397204659/artifacts/16330854864).

| Runtime | Mixed gate SHA256 |
| --- | --- |
| History | `11b1b7989d16a97869a0f7f52397425f0668ae6e72458a06b125a45faedf79b3` |
| Frontend and Matching | `38d513aba70ce79a105f851f1e17b12de811f6b93b7d9d373036470bbf164467` |

The isolated Go-peer SDK smoke passed. Each arm started and correctly completed 50 warmup and 150 measured workflows at 5 starts/s. Container identities match the manifest and show only History replaced in the Rust arm. Rust History SHA256 is `ec72f4129b170a703ecac8472d91114f99c553c155ad4439d73e4012234e0834`. The Go peers use `81ecf7bb947dbd268eed6cf76e7007f12288900a4552824e9d46568acba53d8b` and the SDK driver uses `0fb13a91209cef0d1922bf19119404a9e55c829bdc60d1084270c0c097731c42`. This run exercises interoperability at a fixed smoke load. [Go-peer artifact](https://github.com/auenkr/cadence-rust/actions/runs/48397363499/artifacts/16335820492)

The restart soak passed all 52 checks. All 2,700 workflows completed with zero failures and zero in-flight workflows after drain. The gate killed both History hosts individually, restarted both gracefully, paused MySQL for 30 seconds, and killed and recovered Matching while SDK traffic continued. End-to-end p95 and p99 over the full fault window were 12.49 s and 36.48 s. The gate used idle 20 with max-open unset, and the built and launched binary hashes agree. [Restart artifact](https://github.com/auenkr/cadence-rust/actions/runs/48397203499/artifacts/16335622579)

| Runtime | Restart soak SHA256 |
| --- | --- |
| History | `d4355a1998aad6be210dd26049493f802c8c30922442caffafff27202a7bbefb` |
| Frontend and Matching | `a0e6accd3878040a6708d8aaf9233ff50907e848269aa95853b06d91cab551a9` |

The branch retains the projection candidate and the reproducible comparison. The combined START and shard-lock implementation was rejected in the source audit. Benchmark evidence supports the narrower candidate under the measured workload, with the second control's throttling limiting the throughput estimate.
