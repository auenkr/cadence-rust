# Progress 2026-12-03 13:30 IST pause

## Done
- Council round 1 on benchmark report 1c1ef3f5c: 10 workers (5 Opus, 5 Codex) re-measured on same runner; all merged to master and branches deleted.
- Same-runner finding: Rust matches or beats Go at c16/c64 on MySQL/PG/Cassandra/child/activities/signal/history shapes; c1 p95 ~100 ms is a History transfer permit wait also seen in Go builds on some runners (not a regression; bisect runs 47042708855/47042716111/47042720328/47042725219).
- Fixes merged: MySQL SQL digest capture now opt-in (`trace_decision=sql-digest-on`), reproducible Go build stamp, Frontend history response no longer deep-cloned (FE CPU 32.31->29.71 s, Go 22.86 s), harness labels.
- 7eb271962: fixed benchmark workflow YAML (unquoted colon broke workflow_dispatch after merge).

## In flight (CI on master 7eb271962)
- rust-ci full: 47059861282; rust-ci frontend: 47059560193; drop-in e2e: 47059876469; validation benchmark (3-arm vs 1c1ef3f5c+aa): 47059819414.

## Since resume (2026-12-03)
- rust-ci full 47059861282 and frontend 47059560193: success on master 7eb271962.
- Section 3 of memory/benchmark-results-1c1ef3f5c-20261203.md rewritten from same-runner evidence (f00be5c17).
- progress-dashboard.html and its AGENTS.md rule removed by user request (c1a105b02).

## Pending
- DONE: release v0.3.0 (https://github.com/auenkr/cadence-rust/releases/tag/v0.3.0) and images tag 01e48933e6ad + latest (publish run 47074103795); e2e 47059876469 and benchmark 47059819414 success.
- Council round 2 on the rewritten report.

## 2026-12-04 compaction checkpoint
- Scope: tools/CLI stay Go; zero-Go servers incl. Rust Worker. Image Go-free except tools (master 45b9f8a19).
- Workers (Opus low, 2): `worker-port` (shardscanner + reconciliation parity, StaleWorkflow), `worker-archiver` (SDK selector/query/CAN, replay metrics, scheduler, grpc_matching rustfmt).
- Next: failover manager, ES analyzer, async/diagnostics workflows, indexer metrics; merge both branches; Rust-worker e2e; Opus council to 10/10.

## 2026-12-04 pause (user request)
- Merged to master today: history-corrupted-parity, history-markers, pinot-visibility, shard-distributor (out-of-scope note), persistence-plugins (cloudsql DSN), sqlite-full, sqlite-e2e (470e904e0).
- NOT merged: `worker-integrate` head 0973e2e9d (worker-port + worker-archiver, Rust worker default, no Go server in image). e2e green MySQL (47262077011, 47267335093) + Postgres (47267326041); full CI 47262081780.
- Blocker: Cassandra e2e fails in Rust matching domain cache ("domain exists but cannot be loaded", matching_engine_context_native.rs:701, matching_control_context_native.rs:371), also with Go worker (47273449617).
- Left: fix Cassandra matching cache; fixer module not ported; merge worker-integrate; add worker to sqlite-e2e; Cloud SQL connector; worker Pinot hooks; launcher scheduler dynconfig; workspace rustfmt cleanup; Opus council to 10/10; benchmark + release.
- Workers: 1 Sonnet 5.5 at a time from now on.

## 2026-12-04 pause #2 (user request)
- Merged worker-integrate (ff0619155) to master: Rust worker default, fixer wired, worker in sqlite-e2e.
- Cassandra: no matching bug; e2e check expected tl-scanner which Go only starts for SQL stores. Green 47339818401 (go worker), 47339823678 (rust worker).
- Postgres+rust worker hung twice in "Run SDK samples" (47339829549): frontend hammered by repeated `workflow list --more`, no panic. Root cause NOT found; workflow now has step timeout 20m + `timeout 60` per CLI call; green 47355978113, 47365963088; mysql 47365970613; full CI 47365979525.
- Next: root-cause postgres list loop (likely next-page token never empty in Rust frontend/postgres visibility); then Opus council to 10/10; Cloud SQL connector; worker Pinot hooks; launcher scheduler dynconfig; workspace rustfmt; benchmark + release.

## 2026-12-05 checkpoint
- Merged pg-list-loop (040d3333e), worker-dynconfig-pinot (c830548b9), e2e-canary.
- Full CI on c830548b9: 47389855615 success.
- First all-Rust (zero Go servers) canary: run 47381080056 — drop-in e2e + canary + canary-advanced, Go and Rust arms, all success (mysql).
- e2e now = drop-in + canary + canary-advanced in parallel; release gate = benchmark + all e2e lanes.
- Running: paging-parity worker, rust-worker-lanes worker. Open: Cloud SQL connector scope (asked user).
