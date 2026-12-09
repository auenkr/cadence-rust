# Native DynamoDB cross-cluster gate

Topology dependency: `cc77951a899c73e364a779be2fd35aff1ddaa9d9` on `t3/native-dynamodb-topology`. The independent gate branch is `t3/dynamodb-failover-gate`. It reuses the History replication harness and Go SDK driver. Its only database is the pinned DynamoDB Local image, with separate `cadence_cluster0` and `cadence_cluster1` tables. Each cluster runs Rust Frontend, Matching, History, and Worker with distinct ports and Ringpop membership. Cross-cluster traffic uses the configured gRPC endpoints. The Go SDK and CLI use the Cadence Thrift/TChannel endpoint.

The gate registers the global domain through the source and checks the same domain UUID, cluster membership, active cluster, and failover version at both endpoints. The SDK starts a signal-blocked workflow once on the source. The gate compares the parked history and version histories on both clusters, checks the run row in each native table, and stops the source SDK poller. After updating the active cluster, the destination SDK signals the original workflow/run IDs and checks the result. Both clusters must return the same final history with the original prefix and the destination failover version on the completion event.

The lane runs in `.github/workflows/dynamodb-failover.yml` on standard hosted Actions. Pushing a gate change to `t3/dynamodb-failover-gate` triggers it. The workflow builds into a fresh target, records the source and binary hashes, and verifies the executable hash of each launched process through `/proc`. The gate captures domain RPC responses, run-specific history and version histories, DynamoDB keys and queue metadata, and the SQLite file check. Evidence artifacts expire after three days.

| Run | Head | Conclusion |
| --- | --- | --- |
| [Workflow registration](https://github.com/auenkr/cadence-rust/actions/runs/48223637660) | `e1c65ea8b7663dd70274fe6762c69e2ecc184d90` | Workflow file validation failed before runner allocation. |
| [First build](https://github.com/auenkr/cadence-rust/actions/runs/48223714239) | `cc87f73f2b356fdac8b696ec0c68be267379148a` | Superseded by a correction assigning distinct Frontend HTTP listener ports. |
| [Two-cluster gate](https://github.com/auenkr/cadence-rust/actions/runs/48223816079) | `b92ee3c8f6198c26e1bd5f31c92fd902ae54d78d` | In progress. |
