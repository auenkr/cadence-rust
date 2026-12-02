# Master re-validation post-canary - 2026-12-02

Head validated: `3beb2804e78f36c9055b5312c8de86e6205ace37` (origin/master, includes canary fixes for signal/cancel transfer tasks and reset domain cache). All 30 gates dispatched via `gh workflow run <file> --ref master` on GitHub Actions only (no local Cargo/Go/Docker). Final: **30/30 pass** (3 needed a corrected input, 2 needed one `--failed` rerun for flakes; no real Rust regression found).

Notes:
- Gates 17, 19, 21 (frontend two_cluster rust_history + two_history_graceful): first dispatch omitted `rust_history_side=active`; the harness rejected it in ~20s (`--two-history-graceful needs --rust-history-binary and --rust-history-side active`, argparse exit 2). The previous table's "active" means `rust_history_side=active`. Failed runs 46920472401, 46921233957, 46921679003 are input errors, not Rust failures. Redispatched with `-f rust_history_side=active`.
- Gate 8 (run 46912780589) attempt 1: `GATE SUMMARY failed: ['metrics-scrape']` (exception while scraping Prometheus in tests/gates/run-frontend-gate.py:645; every other check ok). Attempt 2 passed.
- Gate 28 (run 46921923160) attempt 1: `Go baseline probe failed` (original-Go baseline probe, before any Rust-specific check). Attempt 2 passed.
- Pass rule: workflows grep `GATE SUMMARY failed: []`; soak includes its PASS check. Rust binary SHA256s are in each run's log/artifacts (history gates: `out/rust-binaries.sha256`; frontend: `binary.sha256`); not collected per run here.
- Dispatch order = rows below; all on head `3beb2804e`.

| # | Workflow | Inputs | Run | Conclusion | Notes |
|---|---|---|---|---|---|
| 1 | rust-ci |  | https://github.com/auenkr/cadence-rust/actions/runs/46909761405 | pass |  |
| 2 | history-mixed-gate | database=mysql outbound=grpc two_history | https://github.com/auenkr/cadence-rust/actions/runs/46909819822 | pass |  |
| 3 | history-mixed-gate | database=mysql outbound=grpc two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46909879609 | pass |  |
| 4 | history-mixed-gate | database=mysql outbound=tchannel two_history | https://github.com/auenkr/cadence-rust/actions/runs/46909944269 | pass |  |
| 5 | history-mixed-gate | database=mysql outbound=tchannel two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46912243353 | pass |  |
| 6 | history-mixed-gate | database=postgres outbound=grpc two_history | https://github.com/auenkr/cadence-rust/actions/runs/46912643268 | pass |  |
| 7 | history-mixed-gate | database=postgres outbound=grpc two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46912713596 | pass |  |
| 8 | history-mixed-gate | database=postgres outbound=tchannel two_history | https://github.com/auenkr/cadence-rust/actions/runs/46912780589 | pass | attempt 1 failed metrics-scrape (HTTP scrape exception); `gh run rerun --failed` passed (flake) |
| 9 | history-mixed-gate | database=postgres outbound=tchannel two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46914784277 | pass |  |
| 10 | history-mixed-gate | database=cassandra outbound=grpc two_history | https://github.com/auenkr/cadence-rust/actions/runs/46915169313 | pass |  |
| 11 | history-mixed-gate | database=cassandra outbound=grpc two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46915573807 | pass |  |
| 12 | history-mixed-gate | database=cassandra outbound=tchannel two_history | https://github.com/auenkr/cadence-rust/actions/runs/46915640765 | pass |  |
| 13 | history-mixed-gate | database=cassandra outbound=tchannel two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46917627962 | pass |  |
| 14 | history-mixed-gate | database=postgres outbound=grpc two_history queue_v2 | https://github.com/auenkr/cadence-rust/actions/runs/46918334375 | pass |  |
| 15 | history-mixed-gate | database=mysql outbound=grpc two_history all_rust_recovery | https://github.com/auenkr/cadence-rust/actions/runs/46918408479 | pass |  |
| 16 | history-mixed-gate | database=mysql s3_archival gcs | https://github.com/auenkr/cadence-rust/actions/runs/46918800949 | pass |  |
| 17 | frontend-mixed-gate | database=mysql two_cluster=true rust_history=true two_history_graceful=true rust_history_side=active | https://github.com/auenkr/cadence-rust/actions/runs/46925280382 | pass | rerun with rust_history_side=active (original dispatch used default standby: harness arg error, exit 2) |
| 18 | frontend-mixed-gate | database=mysql two_cluster rust_frontend_active | https://github.com/auenkr/cadence-rust/actions/runs/46920539113 | pass |  |
| 19 | frontend-mixed-gate | database=postgres two_cluster=true rust_history=true two_history_graceful=true rust_history_side=active | https://github.com/auenkr/cadence-rust/actions/runs/46925367635 | pass | same as 17 |
| 20 | frontend-mixed-gate | database=postgres two_cluster rust_frontend_active | https://github.com/auenkr/cadence-rust/actions/runs/46921623182 | pass |  |
| 21 | frontend-mixed-gate | database=cassandra two_cluster=true rust_history=true two_history_graceful=true rust_history_side=active | https://github.com/auenkr/cadence-rust/actions/runs/46925440580 | pass | same as 17 |
| 22 | frontend-mixed-gate | database=cassandra two_cluster rust_frontend_active | https://github.com/auenkr/cadence-rust/actions/runs/46921704031 | pass |  |
| 23 | frontend-mixed-gate | database=mysql repl_rust_cluster=A | https://github.com/auenkr/cadence-rust/actions/runs/46921754391 | pass |  |
| 24 | frontend-mixed-gate | database=mysql repl_rust_cluster=B | https://github.com/auenkr/cadence-rust/actions/runs/46921791593 | pass |  |
| 25 | history-es-visibility | kafka_auth | https://github.com/auenkr/cadence-rust/actions/runs/46921825937 | pass |  |
| 26 | history-es-visibility | kafka_tls | https://github.com/auenkr/cadence-rust/actions/runs/46921875388 | pass |  |
| 27 | matching-mixed-gate |  | https://github.com/auenkr/cadence-rust/actions/runs/46921898504 | pass |  |
| 28 | matching-production-validation | lane=postgres | https://github.com/auenkr/cadence-rust/actions/runs/46921923160 | pass | attempt 1 failed "Go baseline probe failed" (Go-only baseline probe, flake); rerun --failed passed |
| 29 | matching-cassandra-mixed-gate |  | https://github.com/auenkr/cadence-rust/actions/runs/46921960911 | pass |  |
| 30 | frontend-soak |  | https://github.com/auenkr/cadence-rust/actions/runs/46922008313 | pass |  |

## Result
30/30 pass on 3beb2804e. Flake candidates worth watching: frontend-gate metrics-scrape (Rust Frontend Prometheus scrape) and the matching-production postgres Go baseline probe.
