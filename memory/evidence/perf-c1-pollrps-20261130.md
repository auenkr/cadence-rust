# perf-c1-pollrps — raise history.transferProcessorMaxPollRPS? (2026-11-30)

Verdict: **REJECTED — Rust default stays at Go's 20.** 40 is the smallest value fixing c1 on both
databases, but it regresses MySQL c16/c64 p95 on every runner. Shipped: docs only
(docs/rust-vs-go-differences.md "investigated and rejected"), plus a bench harness feature:
`dynamic_config_extra='ARMS|arm=<yaml>|...'` for per-arm dynamic config in one job.

Mechanism: the queue v2 load loop runs every ~26 ms (~28 permits/s per shard) against a 20/s refill,
so it waits ~50 ms on the limiter → c1 p95 ≈ 100 ms.

## c1 unpaced, 3 reps × 500 per arm, same job (p90/p95 ms; Go at default 20)
Sweep set A (control=30, rust=40, aa=60) and set B (control=50, rust=100, aa=20), 3 runners × 2 DB each.
Runs: set A/B ids listed in /mnt/storage/service/tmp/p1-sweep.txt at time of run (frontend-matching-benchmark on dd8bbf535).

| DB | Go 20 | Rust 20 | 30 | 40 | 50 | 60 | 100 |
|--|--|--|--|--|--|--|--|
| MySQL (median of runners) | 53/59 | 90/100 | 34/36 | 36/38 | 32/33 | 35/39 | 30/33 |
| Cassandra | 58/73 | 88/100 | 61/68 | 49/59 | 68/73 | 36/60 | 66/72 |

History CPU-s unaffected by the value (2.5-4.2 vs Go 4.6-12.7).

## MySQL c16 / c64, same job: control=40, rust=20 (default), aa=40; head dd8bbf535, binary cadence-history 075eb5375597 (all arms)
| run | CPU | Go p95 | Rust 40 p95 | Rust 20 p95 | A/A (40) p95 | hist CPU 40/20 |
|--|--|--|--|--|--|--|
| [c16](https://github.com/auenkr/cadence-rust/actions/runs/46318299940) | 6975P-C | 511 | 499 | 451 | 501 | 6.8/6.7 |
| [c16](https://github.com/auenkr/cadence-rust/actions/runs/46318303049) | 7763 | 548 | 403 | 368 | 421 | 10.6/11.9 |
| [c16](https://github.com/auenkr/cadence-rust/actions/runs/46318306152) | 6975P-C | 569 | 486 | 412 | 492 | 6.2/6.2 |
| [c64](https://github.com/auenkr/cadence-rust/actions/runs/46318309661) | 9V74 | 1962 | 1693 | 1411 | 1719 | 10.4/10.5 |
| [c64](https://github.com/auenkr/cadence-rust/actions/runs/46318313160) | 7763 | 1892 | 1712 | 1377 | 1688 | 10.0/10.1 |
| [c64](https://github.com/auenkr/cadence-rust/actions/runs/46318316403) | 9V45 | 1208 | 1887 | 1590 | 1980 | 6.2/6.5 |

40 is worse than 20 on 6/6 runners (c16 +10-18%, c64 +19-24%), beyond the A/A spread; throughput equal.
Timer MaxPollRPS: not changed (no data showing a timer plateau).

Gates on the (now reverted) 40 commit d58637a40: [rust-ci cadence-history](https://github.com/auenkr/cadence-rust/actions/runs/46318770144) success,
[history-mixed-gate mysql](https://github.com/auenkr/cadence-rust/actions/runs/46318779748) success.
