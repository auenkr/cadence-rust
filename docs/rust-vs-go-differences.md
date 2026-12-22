# History transfer polling

The Rust default for `history.transferProcessorMaxPollRPS` remains 20, matching Go. The experiment below measured the latency tradeoff at different concurrency levels.

| Key | Go value | Tried | Why rejected | Evidence |
|--|--|--|--|--|
| `history.transferProcessorMaxPollRPS` | 20 | 30, 40, 50, 60, 100 | 40 fixes unpaced c1 p95 (MySQL 100→38 ms, Cassandra 100→59 ms, both ≤ Go), but makes MySQL c16 p95 +10-18% and c64 p95 +19-24% worse (same job, 3 runners each). No single default wins at every concurrency, so Rust keeps Go's 20. Operators running single-caller latency-sensitive workloads can raise it via dynamic config. | [memory/evidence/perf-c1-pollrps-20261130.md](../memory/evidence/perf-c1-pollrps-20261130.md) |
