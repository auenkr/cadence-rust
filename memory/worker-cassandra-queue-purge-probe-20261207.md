# Worker Cassandra queue purge probe

Tested source `5b60bbf53c4b823dede6052b2bb37e47028b1c9a` with Go gitlink `1a6c60a635692bcf024483204b2e339f09aef7be`, the verified upstream master tip. This probe exercises the interleaving in the [Worker outbound domain replication purge audit](worker-domain-replication-queue-parity-20261207.md) on the Cassandra 4.1.7 image used by the Matching mixed lane.

```sh
gh workflow run matching-cassandra-mixed-gate.yml --repo auenkr/cadence-rust \
  --ref t3/cassandra-purge-probe-current-pin \
  -f worker_purge_probe=true
```

The probe uses the pinned Go `queue` and `queue_metadata` DDL. Writer A, writer B, and the consumer/purger use separate client clusters and sessions. The runner orders the operations synchronously and holds A's allocated ID in memory until the purge completes. B publishes IDs 11 and 12, the consumer reads both before acknowledging 12, and B leaves ID 13 as an unacknowledged row above the boundary. The probe checks that the type 1 purge removes IDs 10 and 11 while keeping 12, 13, the matching type -1 rows, and the durable acknowledgment. The control uses a separate keyspace with no purge and requires the live row to reject A's conditional insert.

Read the run summary for the verdict and the `worker-cassandra-purge-probe` artifact for the raw CQL inputs and results, `[applied]` values, exit status, source head, Go gitlink, run URL, image ID and digest, and client version. A successful job means that the fixture and controls passed. `PAUSED_WRITER_RACE_REPRODUCED` means the stale write was accepted and visible in storage while the consumer window `message_id > 12` excluded it. `STALE_INSERT_ACCEPTED_BUT_ROW_INVISIBLE_AFTER_PURGE` means the conditional write returned success while the payload was absent from both reads. `STALE_INSERT_REJECTED_IN_THIS_SEQUENCE` means this specific replay rejected the stale write. That outcome alone cannot establish general safety.

This is a single-node, RF=1 CQL probe with LOCAL_QUORUM and SERIAL, coordinator-assigned mutation timestamps, and no query retries. It replays the source statements without Go or Rust writers, service clocks, or the Go ALL-to-LOCAL_QUORUM retry path. Production purge stays disabled. See the run artifact for Cassandra execution evidence.

## Result

[GitHub Actions run 47987669163](https://github.com/auenkr/cadence-rust/actions/runs/47987669163) passed on attempt 1. The `worker-cassandra-purge-probe` artifact reports exit 0, Cassandra 4.1.7 at image digest `sha256:17850cb6e5f96a58bce0d9c7e3fbe470b6b73a554e1abe2b8d300552baa6cf43`, and `PAUSED_WRITER_RACE_REPRODUCED`.

- In the no-purge control, Cassandra rejected writer A’s delayed conditional insert for ID 11 because writer B’s row still existed.
- After the purge below acknowledgment 12, Cassandra accepted writer A’s unchanged insert for ID 11. A direct read saw writer A’s payload at ID 11, while the consumer’s normal read after acknowledgment 12 returned only ID 13. The ack and DLQ rows were preserved.

The earlier [jobless run](https://github.com/auenkr/cadence-rust/actions/runs/47772347455) used an unsupported `runner.temp` expression in job-level environment. The successful run sets the path in a job step.
