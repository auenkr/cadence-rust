# Native DynamoDB cross-cluster gate

Topology dependency: `cc77951a899c73e364a779be2fd35aff1ddaa9d9` on `t3/native-dynamodb-topology`. The independent gate branch is `t3/dynamodb-failover-gate`. It reuses the History replication harness and Go SDK driver. Its only database is the pinned DynamoDB Local image, with separate `cadence_cluster0` and `cadence_cluster1` tables. Each cluster runs Rust Frontend, Matching, History, and Worker with distinct ports and Ringpop membership. Cross-cluster traffic uses the configured gRPC endpoints. The Go SDK and CLI use the Cadence Thrift/TChannel endpoint.

The gate registers the global domain through the source and checks the same domain UUID, cluster membership, active cluster, and failover version at both endpoints. The SDK starts a signal-blocked workflow once on the source. The gate compares the parked history and version histories on both clusters, checks the run row in each native table, and stops the source SDK poller. After updating the active cluster, the destination SDK signals the original workflow/run IDs and checks the result. Both clusters must return the same final history with the original prefix and the destination failover version on the completion event.

The lane runs in `.github/workflows/dynamodb-failover.yml` on standard hosted Actions. Pushing a gate change to `t3/dynamodb-failover-gate` triggers it. The workflow builds into a fresh target, records the source and binary hashes, and verifies the executable hash of each launched process through `/proc`. The gate captures domain RPC responses, run-specific history and version histories, DynamoDB keys and queue metadata, and the SQLite file check. Evidence artifacts expire after three days.

| Run | Head | Conclusion |
| --- | --- | --- |
| [Workflow registration](https://github.com/auenkr/cadence-rust/actions/runs/48223637660) | `e1c65ea8b7663dd70274fe6762c69e2ecc184d90` | Workflow file validation failed before runner allocation. |
| [First build](https://github.com/auenkr/cadence-rust/actions/runs/48223714239) | `cc87f73f2b356fdac8b696ec0c68be267379148a` | Superseded by a correction assigning distinct Frontend HTTP listener ports. |
| [First two-cluster startup](https://github.com/auenkr/cadence-rust/actions/runs/48223816079) | `b92ee3c8f6198c26e1bd5f31c92fd902ae54d78d` | Failed before RPCs. History and Frontend each joined the other two core seeds, then hit the 30-second Ringpop timeout waiting for the Worker seed. |
| [Three-core-seed gate](https://github.com/auenkr/cadence-rust/actions/runs/48225021350) | `6c633a4ea96a14513279bff33ec6d9f9e0be0320` | In progress. |

The first startup built `cadence-server` SHA256 `445604a44ed6601808a108ee9569669c57129ab99ef8e788ad977a3138478ffb`, `cadence-history` SHA256 `5c28d2f2f733fb58552a9809ff9b7c598bc4f91256707c8bf5814deabc5095d1`, and `cadence-worker` SHA256 `6602883b41ef40dafc3cdf16c5bc350785fd14391a93fabf34a8db70742df917`. Source History and Matching process hashes matched their binaries. The source Frontend exited during bootstrap and neither Worker nor the destination cluster reached launch verification.

