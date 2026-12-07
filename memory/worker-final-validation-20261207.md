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
