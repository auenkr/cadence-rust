# Rust vs Go differences

The Rust port is meant to match Go behaviour and defaults exactly. Every intentional deviation is
listed here. Each one can be overridden through dynamic config, which restores the Go value.

| Key | Go value | Rust value | Reason | Evidence |
|--|--|--|--|--|
| `history.transferProcessorMaxPollRPS` | 20 | 40 | Rust's queue v2 poll loop runs every ~26 ms (~28 load permits/s per shard). At 20 rps it waits on the limiter for ~50 ms, so unpaced c1 p95 plateaus at ~100 ms (Go: ~59-73 ms). 40 is the smallest value tested where Rust c1 p90/p95 ≤ Go on MySQL and Cassandra, with no change to history CPU or c16/c64. Override with `history.transferProcessorMaxPollRPS: [{value: 20}]` to get Go's value. | [memory/evidence/perf-c1-pollrps-20261130.md](../memory/evidence/perf-c1-pollrps-20261130.md) |

`history.timerProcessorMaxPollRPS` stays at Go's 20: the c1 latency plateau was explained by the
transfer queue alone, so the timer default was not changed.
