# Four-service benchmark qualification

The previous fixed-arrival harness at bcefbecf kept the Go system Worker even
for `service=all`. Its results remain historical mixed-cluster evidence.
The new benchmark builds cadence-worker alongside cadence-server and
cadence-history and checks the executable hashes in all four containers.
The external Go SDK workload stays identical across arms.

## Matching

[Workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/51103817573)
on `e6ab741731e6fb0d7d964b2d11ba27986ca582b7` passed Clippy and 4,105 workspace
tests with zero failures and 36 ignored. The separate Worker SQL check also passed.
[Live Matching](https://github.com/auenkr/cadence-rust/actions/runs/51106137310)
passed SQLite, MySQL, Cassandra and Go peer tests on that revision.
The [binary manifest](live-hashes.csv) retains the hashes from each lane.

- Local queues track the number of actual appends per domain, task list and task type.
  An untouched queue reports IDs 1–100,000. Draining it preserves the allocated range.
  Legacy snapshots lack counters, so restoration starts with the outstanding entry count.
  The durable queue path continues to use its existing leases and acknowledgement manager.
- The shared Matching request boundary preserved the typed details of 14 direct
  and 14 wrapped errors, including the wrapped source chain.
- The pinned Go TestNewConfig has 60 dynamic settings, two operational settings and
  seven constructor fields. Revision `597596240e7828c310bb02a5e63f88a1f997458a`
  replaces the last ignored placeholder. Live manager, reader and scaler tests
  exercise bound providers. Other checks use typed overlay readers and constructor
  defaults. They do not simulate every setting in a running cluster.

## Benchmark protocol

Each repetition starts a fresh MySQL database. The SDK sends a workflow with
one 10 ms activity and 1 KiB of payload for 30 seconds after a 10-second warmup.
All services and MySQL share two CPU cores. The SDK application worker and
generator each have their own core. Both arms use four History shards.
A passing capacity step requires three complete repetitions, a valid generator,
zero errors, p99 at most one second and at most max(2, 1% of arrivals) outstanding.
A workflow that drains late can be correct and still miss this target.

The [16-poller run](https://github.com/auenkr/cadence-rust/actions/runs/51097635947)
uses `e683bfd72b5d523e2d3054040171ea41e81ab2c0` at 25, 50 and 100 starts/s.
The [32-poller trial](https://github.com/auenkr/cadence-rust/actions/runs/51109412063)
uses `597596240e7828c310bb02a5e63f88a1f997458a` at 100 starts/s.
These runs use different revisions and runners. Any difference cannot be
attributed solely to the poller count.

## Canary diagnosis

The [PostgreSQL Go advanced canary](https://github.com/auenkr/cadence-rust/actions/runs/51106923204/job/157816698478)
on `e6ab741731e6fb0d7d964b2d11ba27986ca582b7` failed its strict gate.
One of 23 search-attribute workflows returned zero executions for the expected
workflow ID and keyword. The corresponding sanity parent also failed.
Artifact 17568647561 identifies child run `731dd4fc-6239-48a6-869f-5e87be8591c1`.
The [Go-only repeat](https://github.com/auenkr/cadence-rust/actions/runs/51111663689)
keeps the original query, timing and assertions.
