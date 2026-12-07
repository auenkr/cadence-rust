# Worker final validation

Candidate `85b7c2c70e2ad11afa137e3426b2b5fdb9fe93e4` combines the previous all-Rust end-to-end candidate, the two-cluster Worker rebalance gate, task-list scanner daemon shutdown, and outbound queue housekeeping for MySQL and PostgreSQL. The preceding [candidate record](worker-full-e2e-20261207.md) includes its database, canary, replication, and storage-backend results and executable hashes.

| Gate on `85b7c2c70` | GitHub Actions | Result at dispatch |
| --- | --- | --- |
| Fresh workspace Clippy and tests | [47837951977](https://github.com/auenkr/cadence-rust/actions/runs/47837951977) | Pending |
| MySQL drop-in, SDK, restart and canaries | [47837952492](https://github.com/auenkr/cadence-rust/actions/runs/47837952492) | Pending |
| PostgreSQL drop-in, SDK, restart and canaries | [47837951997](https://github.com/auenkr/cadence-rust/actions/runs/47837951997) | Pending |
| Cassandra drop-in, SDK, restart and canaries | [47837951910](https://github.com/auenkr/cadence-rust/actions/runs/47837951910) | Pending |
| All-Rust SQLite end-to-end | [47837952454](https://github.com/auenkr/cadence-rust/actions/runs/47837952454) | Pending |
| Go and Rust Worker-only MySQL SIGTERM recovery | [47837952453](https://github.com/auenkr/cadence-rust/actions/runs/47837952453) | Pending |
| Two-cluster MySQL Worker rebalance | [47837952440](https://github.com/auenkr/cadence-rust/actions/runs/47837952440) | Pending |
| Five all-Rust replication scenarios | [47837997108](https://github.com/auenkr/cadence-rust/actions/runs/47837997108) | Pending |

The SQL queue fixtures passed on `31991d2515d0b4479379066ebf0b76bba690de6b` in [fresh CI](https://github.com/auenkr/cadence-rust/actions/runs/47836437256). The focused shutdown [Worker CI](https://github.com/auenkr/cadence-rust/actions/runs/47837553229) and [mixed SIGTERM gate](https://github.com/auenkr/cadence-rust/actions/runs/47837592758) test `a17300416edddb12fcd71f7763b00b1a3642a0bf`. The mixed gate checks graceful process exit, Worker-only restart, SDK continuity, and same-run scanner redelivery. The scoped scavenger test covers draining an active cleanup operation.

Cassandra outbound queue purge remains disabled. The [audit](worker-domain-replication-queue-parity-20261207.md) records why immutable Go writers and Rust cannot share a safe purge protocol yet. This limitation is independent of the Cassandra SDK/drop-in gate.

## Passing checks immediately before integration

At `1b727efde2ec2c417a1e4c0c7aa86cd010c17117`, [workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/47835565516) recorded the exact commit, dedicated target `/home/runner/work/_temp/cargo-target-final`, and Clippy and test exits of `0`. The [offline Go-history replay](https://github.com/auenkr/cadence-rust/actions/runs/47835565449) passed with Rust test executable SHA256 `a62c211d3167a9fe5d47cf9e2a1e67caca2bc8b3ed91b1f8927563619512c92e`. The [single-cluster success-timer and failed-batch Worker handoffs](https://github.com/auenkr/cadence-rust/actions/runs/47835566270) and the [two-cluster Worker handoff](https://github.com/auenkr/cadence-rust/actions/runs/47835565601) passed with matching built and launched Rust Worker SHA256 `d62c9cdbc0f4514a1797a4baa1e24c42b9bb23f341f4254e944b5699e8b85364` in all three Rust arms.

At `31991d2515d0b4479379066ebf0b76bba690de6b`, the SQL fixture run recorded that full SHA, the same dedicated target, and exit `0` for Clippy and tests.
