# perf-long-history-2 (2026-11-30)

Branch `perf-long-history-2`, head `ddb0ceb47` (code change: `b81dfa447`).

## Change
- `sql_workflow_store.rs::maps()` / `signals()`: one multi-row upsert per state map
  (activity/timer/child/request-cancel/signal maps, signals_requested set),
  matching Go sqlx `NamedExec(slice)`. MySQL `REPLACE INTO ... VALUES (..),(..)`,
  Postgres `INSERT ... VALUES ... ON CONFLICT ... DO UPDATE` (tail preserved by
  `history_task_sql::multi_row_insert`, which now has unit tests for the ON CONFLICT tail and the 1-row case).
- Bench diagnostics (`tests/frontend-gate/benchmark/paired-run.py`): per-arm MySQL
  digest + global status delta; `profile=2` captures the general log, grouped by statement shape,
  and the timer_tasks blob dump.

## DB counters (MySQL, history shape, 22 workflows, general log; runs 46378474095 + 46384504258)
| statement | Go | Rust master | Rust new |
|---|---|---|---|
| activity_info_maps REPLACE | 10.4k | 25.9k | 10.2k |
| total statement executes | 155.1k | 181.5k | 166.1k |
| bytes sent to client | 579 MB | 456 MB | 455 MB |
| timer_tasks INSERT | 3.6k | 7.8k | 7.9k |
| matching tasks INSERT | 288 | 8.5k | 8.5k |
| history_node INSERT | 13.3k | 11.0k | 11.0k |
| prepares | 155k | 659 | 659 |

Remaining gaps not fixed (no History logic divergence found):
- timer_tasks: the extra rows are ActivityTimeout tasks (decoded blob: type=1, ScheduleToStart, one per
  activity event id). Rust `create_next_activity_timer` matches Go `CreateNextActivityTimer`: same
  candidates, same (ts, event_id, type) sort, called once per transaction. The count depends on the order
  activities start, which follows the Matching spill below.
- Matching: Rust Matching persists about one task per activity (8.5k inserts vs Go 288), i.e. it sync-matches
  less often. This is outside History scope; it should be a Matching follow-up.

## Perf (frontend-matching-benchmark shape=history, c4, 20 req, warmup 2, 3 reps interleaved, same job)
Medians per runner; control and aa are both origin/master Rust; rust = this branch.
| runner | arm | p50 s | p95 s | wf/s | history CPU | mysql CPU |
|---|---|---|---|---|---|---|
| 46399393161 EPYC 9V74 | go | 18.06 | 20.65 | 0.212 | 0.376 | 0.459 |
| | control | 11.93 | 14.47 | 0.322 | 0.254 | 0.487 |
| | aa | 11.88 | 14.77 | 0.294 | 0.217 | 0.426 |
| | new | 11.20 | 13.52 | 0.348 | 0.253 | 0.493 |
| 46399398845 Xeon 6973P | go | 14.37 | 15.23 | 0.273 | 0.374 | 0.492 |
| | control | 11.25 | 11.70 | 0.354 | 0.220 | 0.446 |
| | aa | 11.13 | 11.43 | 0.359 | 0.221 | 0.444 |
| | new | 11.25 | 11.56 | 0.354 | 0.220 | 0.442 |
| 46399404711 Xeon 6975P | go | 10.06 | 10.21 | 0.395 | 0.498 | 0.647 |
| | control | 7.38 | 7.53 | 0.545 | 0.317 | 0.607 |
| | aa | 7.26 | 7.39 | 0.554 | 0.322 | 0.607 |
| | new | 7.40 | 7.52 | 0.542 | 0.320 | 0.595 |

Verdict: statement count drops by 8.5% (15.4k fewer round trips per 22 workflows). Latency, throughput and CPU
are neutral, within the A/A spread, because this shape is not DB-round-trip bound at c4. Rust remains about 30%
faster than Go at p50 on every runner.

## Gates (head ddb0ceb47)
- rust-ci cadence-persistence: https://github.com/auenkr/cadence-rust/actions/runs/46384499803 success (on b81dfa447)
- history-mixed-gate mysql: https://github.com/auenkr/cadence-rust/actions/runs/46399430579 success
- history-mixed-gate cassandra: https://github.com/auenkr/cadence-rust/actions/runs/46399435366 success
- history-mixed-gate postgres: https://github.com/auenkr/cadence-rust/actions/runs/46399445911 success
- history-restartgate mysql: https://github.com/auenkr/cadence-rust/actions/runs/46399440879 success
- diag (timer blob dump): https://github.com/auenkr/cadence-rust/actions/runs/46399387782 success

Not done: MySQL RPS=1000 c16 investigation (optional).
