# Worker Cassandra queue purge probe

Candidate base `2c7f692f4dc98698cd03273b09ca2e3c120e0b1e` on `origin/worker-parity-integration-20261207`, with Go gitlink `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. This probe exercises the interleaving in the [Worker outbound domain replication purge audit](worker-domain-replication-queue-parity-20261207.md) on the Cassandra 4.1.7 image used by the Matching mixed lane.

```sh
gh workflow run matching-cassandra-mixed-gate.yml --repo auenkr/cadence-rust \
  --ref worker-cassandra-replication-purge-regression-20261207 \
  -f worker_purge_probe=true
```

The probe uses the pinned Go `queue` and `queue_metadata` DDL. Writer A, writer B, and the consumer/purger use separate client clusters and sessions. The runner orders the operations synchronously and holds A's allocated ID in memory until the purge completes. B publishes IDs 11 and 12, the consumer reads both before acknowledging 12, and B leaves ID 13 as an unacknowledged row above the boundary. The probe checks that the type 1 purge removes IDs 10 and 11 while keeping 12, 13, the matching type -1 rows, and the durable acknowledgment. The control uses a separate keyspace with no purge and requires the live row to reject A's conditional insert.

Read the run summary for the verdict and the `worker-cassandra-purge-probe` artifact for the raw CQL inputs and results, `[applied]` values, exit status, source head, Go gitlink, run URL, image ID and digest, and client version. A successful job means that the fixture and controls passed. `PAUSED_WRITER_RACE_REPRODUCED` means the stale write was accepted and visible in storage while the consumer window `message_id > 12` excluded it. `STALE_INSERT_ACCEPTED_BUT_ROW_INVISIBLE_AFTER_PURGE` means the conditional write returned success while the payload was absent from both reads. `STALE_INSERT_REJECTED_IN_THIS_SEQUENCE` means this specific replay rejected the stale write. That outcome alone cannot establish general safety.

This is a single-node, RF=1 CQL probe with LOCAL_QUORUM and SERIAL, coordinator-assigned mutation timestamps, and no query retries. It replays the source statements without Go or Rust writers, service clocks, or the Go ALL-to-LOCAL_QUORUM retry path. Production purge stays disabled. See the run artifact for Cassandra execution evidence.
