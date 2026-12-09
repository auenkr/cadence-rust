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
| [48371417330](https://github.com/auenkr/cadence-rust/actions/runs/48371417330) | Same-run alternating MySQL History benchmark | In progress |

The 37 existing Python benchmark-tool unit tests passed before dispatch. No Cargo, Go or Docker commands ran locally.

The targeted run passed hosted formatting and clean-target Clippy with warnings denied. The persistence tests passed with 526 tests run and 25 ignored across the library and integration suites. The [CI logs](https://github.com/auenkr/cadence-rust/actions/runs/48371418066/artifacts/16317842196) record the test counts. The paired analyzer also reproduced the prior experiment's hosted JSON byte for byte when replayed against its small raw evidence artifact. That replay tested evidence extraction only.

To read the candidate benchmark, first confirm zero failed workflows, the old and new lock projections in their respective prepared-statement snapshots, matching runtime hashes for the peer services, and the same pool and durability settings. Compare MySQL bytes sent per workflow as a mechanism check, and History CPU, full-window rate and p95/p99 as the performance decision. A repeatable gain across both pairs with comparable tails would justify broader validation. A change confined to fewer response bytes, or latency regressions in either pair that outweigh the gain, would leave the experiment on this branch.

The paired run's control build passed. Its 51.9 MB [artifact](https://github.com/auenkr/cadence-rust/actions/runs/48371417330/artifacts/16324363504) contains the History executable and compiler version, with the full control head `cd06e5e554c5053c65112eba2f975d2d798106ea` recorded alongside. The extracted binary SHA256 is `48e6a8366b2bbc74146e91dd70e99156a609d195eb81f127b1f53a151c430ca0`, identical to the prior thin-LTO control build. The next job builds the candidate and runs the workloads.
