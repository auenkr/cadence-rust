# Four-service benchmark qualification

The previous fixed-arrival harness at bcefbecf kept the Go system Worker even
for `service=all`. Its results remain historical mixed-cluster evidence.
The new benchmark builds cadence-worker alongside cadence-server and
cadence-history and checks the executable hashes in all four containers.
The external Go SDK workload stays identical across arms.

Use the paired SDK suite with 16 pollers, 4 History shards, 3 repetitions
and 25, 50 and 100 starts/s. Keep the original latency and backlog limits.
Release remains on hold pending validation and Matching parity.
