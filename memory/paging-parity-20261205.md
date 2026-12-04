# Paging parity (2026-12-05) branch paging-parity

## visibility::page callers (rust/crates/cadence-persistence/src/visibility.rs `page`)
All four callers operate on `InMemoryExecutionStore` rows (executions.rs visibility_page, service-core yarpc.rs open/closed handlers, matching grpc.rs `page`), i.e. the in-process matching/service-core shim, not a SQL/Cassandra store. Decision (a): in-memory-only; left in place (cfg(test) gating would break the matching binary that embeds the shim). Production paging for the real stores is `visibility_reader::list_page` / `list_native` (Go: go/common/persistence/sql/sql_visibility_store.go, cassandra visibility). No change to these callers.
## scheduler_enabled
Go: dynamic config `worker.enableScheduler`, default false (constants.go:5120; frontend config.go:218, handler_schedule.go:216). Removed env CADENCE_ENABLE_SCHEDULER and static cfg flag from matching launcher; `schedule_gate` in yarpc.rs now uses `scheduler_enabled_for_domain` (dynamic config per domain). Tests: handlers.rs per-domain on/off, yarpc.rs schedule_gate_tests.
## CI
