# Worker final validation

Candidate `85b7c2c70e2ad11afa137e3426b2b5fdb9fe93e4` combines the previous all-Rust end-to-end candidate, the two-cluster Worker rebalance gate, task-list scanner daemon shutdown, and outbound queue housekeeping for MySQL and PostgreSQL. The preceding [candidate record](worker-full-e2e-20261207.md) includes its database, canary, replication, and storage-backend results and executable hashes.

| Gate on `85b7c2c70` | GitHub Actions | Status |
| --- | --- | --- |
| Fresh workspace Clippy and tests | [47837951977](https://github.com/auenkr/cadence-rust/actions/runs/47837951977) | Passed |
| MySQL drop-in, SDK, restart and canaries | [47837952492](https://github.com/auenkr/cadence-rust/actions/runs/47837952492) | Passed |
| PostgreSQL drop-in, SDK, restart and canaries | [47837951997](https://github.com/auenkr/cadence-rust/actions/runs/47837951997) | Passed |
| Cassandra drop-in, SDK, restart and canaries | [47837951910](https://github.com/auenkr/cadence-rust/actions/runs/47837951910) | Passed |
| All-Rust SQLite end-to-end | [47837952454](https://github.com/auenkr/cadence-rust/actions/runs/47837952454) | Passed |
| Go and Rust Worker-only MySQL SIGTERM recovery | [47837952453](https://github.com/auenkr/cadence-rust/actions/runs/47837952453) | Passed |
| Two-cluster MySQL Worker rebalance | [47837952440](https://github.com/auenkr/cadence-rust/actions/runs/47837952440) | Passed |
| Five all-Rust replication scenarios | [47840011574](https://github.com/auenkr/cadence-rust/actions/runs/47840011574) | Passed on the exact-SHA retry |

The SQL queue fixtures passed on `31991d2515d0b4479379066ebf0b76bba690de6b` in [fresh CI](https://github.com/auenkr/cadence-rust/actions/runs/47836437256). The focused shutdown [Worker CI](https://github.com/auenkr/cadence-rust/actions/runs/47837553229) and [mixed SIGTERM gate](https://github.com/auenkr/cadence-rust/actions/runs/47837592758) test `a17300416edddb12fcd71f7763b00b1a3642a0bf`. The old mixed run was cancelled after the integrated mixed SIGTERM gate passed. The mixed gate checks graceful process exit, Worker-only restart, SDK continuity, and same-run scanner redelivery. The scoped scavenger test covers draining an active cleanup operation.

Cassandra outbound queue purge remains disabled. The [audit](worker-domain-replication-queue-parity-20261207.md) records why immutable Go writers and Rust cannot share a safe purge protocol yet. This limitation is independent of the Cassandra SDK/drop-in gate.

## Passing checks immediately before integration

At `1b727efde2ec2c417a1e4c0c7aa86cd010c17117`, [workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/47835565516) recorded the exact commit, dedicated target `/home/runner/work/_temp/cargo-target-final`, and Clippy and test exits of `0`. The [offline Go-history replay](https://github.com/auenkr/cadence-rust/actions/runs/47835565449) passed with Rust test executable SHA256 `a62c211d3167a9fe5d47cf9e2a1e67caca2bc8b3ed91b1f8927563619512c92e`. The [single-cluster success-timer and failed-batch Worker handoffs](https://github.com/auenkr/cadence-rust/actions/runs/47835566270) and the [two-cluster Worker handoff](https://github.com/auenkr/cadence-rust/actions/runs/47835565601) passed with matching built and launched Rust Worker SHA256 `d62c9cdbc0f4514a1797a4baa1e24c42b9bb23f341f4254e944b5699e8b85364` in all three Rust arms.

At `31991d2515d0b4479379066ebf0b76bba690de6b`, the SQL fixture run recorded that full SHA, the same dedicated target, and exit `0` for Clippy and tests.

## Integrated run observations

- [Fresh workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/47837951977) passed at `85b7c2c70e2ad11afa137e3426b2b5fdb9fe93e4`. The artifact records the dedicated target `/home/runner/work/_temp/cargo-target-final` and exit `0` for both Clippy and workspace tests.

- [SQLite end-to-end](https://github.com/auenkr/cadence-rust/actions/runs/47837952454) passed at `85b7c2c70`. The artifact records Rust SHA256s of `17baff542bbe82506f95db197c5d32944fce6bae52acbbd230a128699ab6c1c7` for `cadence-server`, `53121c5f3e2a0d8e6a66d2b6cc6f7830ba84731cf31515fd41c1045f89c02481` for `cadence-history`, and `073a78dfbc69e6eb8de17fbe506461d19d5d959637421e3a3f056448d6073cc9` for `cadence-worker`.
- [Two-cluster Worker rebalance](https://github.com/auenkr/cadence-rust/actions/runs/47837952440) passed at `85b7c2c70`. The built and launched Rust Worker both hashed to `b8dfd08b8517434b9112a49aa9e7cb516875fdc9f306e2eca31e7098bf8de266`.
- [Focused scanner shutdown CI](https://github.com/auenkr/cadence-rust/actions/runs/47837553229) passed at `a17300416edddb12fcd71f7763b00b1a3642a0bf`. Its artifact records the dedicated target and exit `0` from Clippy and tests.
- [Original replication dispatch](https://github.com/auenkr/cadence-rust/actions/runs/47837997108) remained queued with no jobs. The cancel endpoint reported that it was already complete. The [exact-SHA replacement](https://github.com/auenkr/cadence-rust/actions/runs/47840011574) on `t3/worker-final-validation-exact-20261207` instantiated all five scenarios. The dispatch-only workflow was restored to its disabled state after the replacement acquired a runner.

The Go SQLite SQL plugin embeds MySQL's queue storage methods and overrides the reads that would use `FOR UPDATE`. Rust's SQLite domain metadata store still uses the queue trait's unavailable defaults on this candidate. Follow-up branch `t3/worker-sqlite-queue-20261207` adds this port against the pinned tables. That change needs its own CI and SQLite coverage.

## SQLite queue integration

Integrated the passing SQLite queue branch at `037d9596b27d1362ab141102f874f7b6fc26f758`. Its Rust, Go, test and workflow trees match the SQLite end-to-end SHA `ed7ccf2954b5d565b202ba7c39834e2c1e3078df` exactly. The [SQLite evidence](worker-sqlite-replication-queue-20261207.md) records successful fresh Worker and persistence gates and the all-Rust SQLite binary manifest. [Fresh workspace validation](https://github.com/auenkr/cadence-rust/actions/runs/47844804404) passed at the integration SHA with Clippy exit `0`, test exit `0`, and dedicated target `/home/runner/work/_temp/cargo-target-final`. The other end-to-end gates ran at `85b7c2c70`.

## Integrated drop-in, canary and SIGTERM evidence

All three split Docker drop-in, basic canary, and advanced canary suites at `85b7c2c70` passed. Their Rust release manifests match. All three basic and all three advanced Rust canaries report the same hashes:

| Binary | SHA256 |
| --- | --- |
| `cadence-server` | `19591a80a3cf74becf1f37cbc06859ef142dacd25714854922ce7f8e3f36a557` |
| `cadence-history` | `35273a02ddac0a7eab45ab93d1f33e5f7f4d514c1cfe95053bc996f4416cbd6e` |
| `cadence-worker` | `e0c1a73caa51fdfcdc3eed0653e94aa87386e2f4442272d7bfabdc514ba3e9aa` |

All advanced runs completed 23 ordinary visibility workflows per arm. Their existing tolerance covered archival visibility and corresponding sanity failures. The MySQL job reported one of each for Go and three of each for Rust. The PostgreSQL and Cassandra jobs each reported three of each for Go and zero for Rust. The MySQL artifacts contain the same `START_TO_CLOSE` archived-list timeout signature in both arms. They do not report an ordinary open visibility miss.

The [mixed SIGTERM gate](https://github.com/auenkr/cadence-rust/actions/runs/47837952453) passed. Go and Rust each handled SIGTERM at the Worker process and exited with code `0`. The SDK runs completed before, during and after the outage in both arms. Each scanner kept its original workflow run ID and advanced to attempt `1` with a fresh heartbeat. The Rust Worker binary in the image and both launched processes matched SHA256 `cd4fe1fba483572ec48180cc45f222ae858e0d0cb9ccb0dc4eba313704801cba`. This fresh mixed gate uses thin LTO and 16 codegen units, which produce a separate manifest from the drop-in and canary builds. The mixed gate establishes activity redelivery. The focused test establishes draining of an active persistence cleanup.

## All-Rust replication verdict

All five [replication scenarios](https://github.com/auenkr/cadence-rust/actions/runs/47840011574) passed on the exact SHA `85b7c2c70e2ad11afa137e3426b2b5fdb9fe93e4`. Each artifact contains that SHA, the release executable hashes in the table above, `sim.exit=0` and a passing simulation test. The scenarios covered default replication, active-active, active-passive to active-active, activity-retry failover and cluster redirection.

The combined code passed the fresh workspace gate and SQLite SDK runs. The earlier code SHA supplied the MySQL, PostgreSQL, Cassandra, mixed Worker, and all-Rust replication evidence. The intervening code changes are confined to the SQLite queue adapter and enabling the existing purger for SQLite.

Cassandra outbound queue cleanup and live cross-cluster SQLite evidence remain open. The mixed SIGTERM gate verifies recovery after daemon shutdown, and the focused Worker test verifies waiting for an active cleanup operation. The final release still needs the exact-master validation matrix and release checks.

## Master validation and cleanup

Fast-forwarded `master` to `e819c46afef9a258638f2dfe5a7fc1171f2dc975`. [Clean master validation](https://github.com/auenkr/cadence-rust/actions/runs/47854952781) passed on that SHA. Its artifact identifies `/home/runner/work/_temp/cargo-target-final` and exit `0` from both Clippy and workspace tests. The job also passed the pinned Go SQL schema checks for Worker queue cleanup and the live Matching metrics comparison. The ordinary cached push run was superseded by this clean dispatch.

Across the cleanup passes, removed 81 unused worktrees, 78 local branches and 62 remote branches after verifying their commits were contained in `origin/master`. The worktree checks included local and submodule changes and active processes. The evidence from removed worktrees is preserved in the landed history.
