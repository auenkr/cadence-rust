# Paging parity (2026-12-05) branch paging-parity

## visibility::page callers (rust/crates/cadence-persistence/src/visibility.rs `page`)
All four callers operate on `InMemoryExecutionStore` rows (executions.rs visibility_page, service-core yarpc.rs open/closed handlers, matching grpc.rs `page`), i.e. the in-process matching/service-core shim, not a SQL/Cassandra store. Decision (a): in-memory-only; left in place (cfg(test) gating would break the matching binary that embeds the shim). Production paging for the real stores is `visibility_reader::list_page` / `list_native` (Go: go/common/persistence/sql/sql_visibility_store.go, cassandra visibility). No change to these callers.
## scheduler_enabled
Go: dynamic config `worker.enableScheduler`, default false (constants.go:5120; frontend config.go:218, handler_schedule.go:216). Removed env CADENCE_ENABLE_SCHEDULER and static cfg flag from matching launcher; `schedule_gate` in yarpc.rs now uses `scheduler_enabled_for_domain` (dynamic config per domain). Tests: handlers.rs per-domain on/off, yarpc.rs schedule_gate_tests.
## CI
Head SHA 4985cba74a5ac4c1f1da42b4a597b05a9cbc761a (all runs on this SHA):
- rust-ci cadence-service-core: https://github.com/auenkr/cadence-rust/actions/runs/47390641417 success
- rust-ci cadence-matching: https://github.com/auenkr/cadence-rust/actions/runs/47390648109 success
- rust-ci full workspace: https://github.com/auenkr/cadence-rust/actions/runs/47390654363 success
- docker-dropin-e2e db=postgres worker_impl=rust: https://github.com/auenkr/cadence-rust/actions/runs/47392824755 success
- docker-dropin-e2e db=cassandra worker_impl=rust: https://github.com/auenkr/cadence-rust/actions/runs/47392830718 success
(canary input not on master yet, so dispatched without it.)
