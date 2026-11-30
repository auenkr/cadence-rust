# Rust vs Go differences

The Rust port matches Go behaviour and defaults. Intentional deviations are listed below; each can
be overridden through dynamic config.

| Key | Go value | Rust value | Reason | Evidence |
|--|--|--|--|--|
| _(none)_ | | | | |

## Investigated and rejected

| Key | Go value | Tried | Why rejected | Evidence |
|--|--|--|--|--|
| `history.transferProcessorMaxPollRPS` | 20 | 30, 40, 50, 60, 100 | 40 fixes unpaced c1 p95 (MySQL 100→38 ms, Cassandra 100→59 ms, both ≤ Go), but makes MySQL c16 p95 +10-18% and c64 p95 +19-24% worse (same job, 3 runners each). No single default wins at every concurrency, so Rust keeps Go's 20. Operators running single-caller latency-sensitive workloads can raise it via dynamic config. | [memory/evidence/perf-c1-pollrps-20261130.md](../memory/evidence/perf-c1-pollrps-20261130.md) |
