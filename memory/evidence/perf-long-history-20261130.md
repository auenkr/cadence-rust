# perf-long-history — history CPU on the long-history shape (2026-11-30)

Branch `perf-long-history`, head fd54a3533.

## Profile (perf 999 Hz, history shape c4; [run](https://github.com/auenkr/cadence-rust/actions/runs/46306846107))
History CPU is dominated by the MySQL driver (`handle_result_set`/`_execute`), syscalls and kernel networking.
Largest Rust-side self costs: memcpy 7.7% (diffuse, top callers: mysql result decoding 0.5%, metrics 0.4%,
state-map SQL building 0.2%); `mysql_common ParsedNamedParams::parse` 0.9% (driver re-parses each SQL on exec);
`workflow_state_map_statement` string building ~0.8%; MetricsRegistry::add 1.5% (already a reused thread-local key buffer).

## Change
`history_sql_queries.rs`: state-map statements that don't depend on key_count (Upsert/Select/DeleteAll ×
5 maps × 2 dialects) are built once (OnceLock) and cloned. Identical SQL text, checked by a unit test against the builder.
Not done: avoiding the driver's named-param parse (would need a per-connection prepared-statement cache; ≤0.9%).

## Gates (fd54a3533): all success
[rust-ci cadence-persistence](https://github.com/auenkr/cadence-rust/actions/runs/46318879324) · [history-mixed-gate mysql](https://github.com/auenkr/cadence-rust/actions/runs/46318882838) · [history-restartgate mysql](https://github.com/auenkr/cadence-rust/actions/runs/46318885456)

## Same-job history shape, c4, 20 req, warmup 2, 3 reps; old = origin/master (4bf606fea) +aa
| run | CPU | new hist sha | p95 old→new ms | A/A p95 | hist CPU-s old→new (A/A) | total CPU-s old→new |
|--|--|--|--|--|--|--|
| [1](https://github.com/auenkr/cadence-rust/actions/runs/46318888619) | 7763 | edfca3aa6c01 | 13956→14200 | 13936 | 20.4→20.8 (20.5) | 64.0→65.3 |
| [2](https://github.com/auenkr/cadence-rust/actions/runs/46318891521) | 6975P-C | edfca3aa6c01 | 7943→7804 | 7861 | 12.1→11.8 (11.8) | 36.6→36.6 |
| [3](https://github.com/auenkr/cadence-rust/actions/runs/46318894543) | 6973P-C | a95b5921e056 | 12123→11811 | 11943 | 14.0→14.0 (13.6) | 43.9→44.1 |

Rust already uses ~43-49% of Go's history CPU on this shape (Go 47.3/24.6/28.5).

**Verdict: NEUTRAL.** Safe (gates green, no regression), but the CPU change is within A/A noise (±3%).
The remaining hot spots are in the DB driver and kernel; no Rust-side hotspot above ~1.5% is left that
could be removed without behaviour or config change.
