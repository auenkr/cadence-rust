# Native DynamoDB cross-cluster gate

Topology dependency: `cc77951a899c73e364a779be2fd35aff1ddaa9d9` on `t3/native-dynamodb-topology`. The independent gate branch is `t3/dynamodb-failover-gate`. It reuses the History replication harness and Go SDK driver. Its only database is the pinned DynamoDB Local image, with separate `cadence_cluster0` and `cadence_cluster1` tables. Each cluster runs Rust Frontend, Matching, History, and Worker with distinct ports and Ringpop membership. Cross-cluster traffic uses the configured gRPC endpoints. The Go SDK and CLI use the Cadence Thrift/TChannel endpoint.

The gate registers the global domain through the source and checks the same domain UUID, cluster membership, active cluster, and failover version at both endpoints. The SDK starts a signal-blocked workflow once on the source. The gate compares the parked history and version histories on both clusters, checks the run row in each native table, and stops the source SDK poller. After updating the active cluster, the destination SDK signals the original workflow/run IDs and checks the result. Both clusters must return the same final history with the original prefix and the destination failover version on the completion event.

The lane runs in `.github/workflows/dynamodb-failover.yml` on standard hosted Actions. Pushing a gate change to `t3/dynamodb-failover-gate` triggers it. The workflow builds into a fresh target, records the source and binary hashes, and verifies the executable hash of each launched process through `/proc`. The gate captures domain RPC responses, run-specific history and version histories, DynamoDB keys and queue metadata, and the SQLite file check. Evidence artifacts expire after three days.

| Run | Head | Conclusion |
| --- | --- | --- |
| [Workflow registration](https://github.com/auenkr/cadence-rust/actions/runs/48223637660) | `e1c65ea8b7663dd70274fe6762c69e2ecc184d90` | Workflow file validation failed before runner allocation. |
| [First build](https://github.com/auenkr/cadence-rust/actions/runs/48223714239) | `cc87f73f2b356fdac8b696ec0c68be267379148a` | Superseded by a correction assigning distinct Frontend HTTP listener ports. |
| [First two-cluster startup](https://github.com/auenkr/cadence-rust/actions/runs/48223816079) | `b92ee3c8f6198c26e1bd5f31c92fd902ae54d78d` | Failed before RPCs. History and Frontend each joined the other two core seeds, then hit the 30-second Ringpop timeout waiting for the Worker seed. |
| [Three-core-seed gate](https://github.com/auenkr/cadence-rust/actions/runs/48225021350) | `6c633a4ea96a14513279bff33ec6d9f9e0be0320` | Success. All 48 checks passed. |

The first startup built `cadence-server` SHA256 `445604a44ed6601808a108ee9569669c57129ab99ef8e788ad977a3138478ffb`, `cadence-history` SHA256 `5c28d2f2f733fb58552a9809ff9b7c598bc4f91256707c8bf5814deabc5095d1`, and `cadence-worker` SHA256 `6602883b41ef40dafc3cdf16c5bc350785fd14391a93fabf34a8db70742df917`. Source History and Matching process hashes matched their binaries. The source Frontend exited during bootstrap and neither Worker nor the destination cluster reached launch verification.


## Passing run evidence

The source on `cluster1` registered global domain `tc-repl-b3569a` with UUID `01a258fb-7fa4-737a-851b-fd4fe7fd3014`. Both clusters returned that UUID and failover version 1. After the source handled the failover update, both clusters agreed on `cluster0` as active at version 10. The source DynamoDB domain-replication queue contained message 0 for registration and message 1 for the update. The acknowledgement for `cluster0` advanced from 0 to 1.

The Go SDK started workflow `repl-failover-5ff5a240-aee4-474c-82c4-f14a0761384d` with run ID `9fa5f776-2eb8-4ea8-96e9-827768feac3d`. Both clusters had the same four parked history events at version 1. The destination SDK sent the signal to that run and returned `resumed-on-destination`. Both clusters then showed the original four events followed by events 5–9 at version 10, ending in `WorkflowExecutionCompleted`. Both version histories ended at `(4, 1), (9, 10)`. Both independent DynamoDB tables contained the exact execution run key at both checkpoints. All eight Rust processes remained alive at the end, and the SQLite file count was zero.

All eight launched process hashes matched the clean build. Frontend and Matching use the same executable.

| Binary | SHA256 |
| --- | --- |
| `cadence-server` | `445604a44ed6601808a108ee9569669c57129ab99ef8e788ad977a3138478ffb` |
| `cadence-history` | `5c28d2f2f733fb58552a9809ff9b7c598bc4f91256707c8bf5814deabc5095d1` |
| `cadence-worker` | `6602883b41ef40dafc3cdf16c5bc350785fd14391a93fabf34a8db70742df917` |

The Rust sources match the topology dependency. Its clean-target workspace Clippy, workspace test, and DynamoDB storage results are recorded in the [native topology report](dynamodb-workflow-topology-20261209.md). The cross-cluster lane covers one planned global-domain failover between healthy clusters using DynamoDB Local. The gate does not cover managed AWS DynamoDB or cluster outage recovery.
