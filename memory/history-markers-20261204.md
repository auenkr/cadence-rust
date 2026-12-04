# History/FE/Matching marker audit (2026-12-04, branch history-markers)

Base origin/master a05a98384. Comment-only code change; no logic change.

| Marker | Verdict | Evidence |
|---|---|---|
| ndc/transaction_manager.rs:546 `unimplemented!()` | test-only | inside `#[cfg(test)] mod delegation_tests` (`NoReapply` mock) |
| ndc/workflow_resetter.rs:217-235 `unimplemented!()` | test-only | inside `#[cfg(test)] mod tests` (`MockTm`) |
| execution/mutable_state_methods_completed.rs GetCompletionEvent "not ported" | real-impl-exists | wiring/assembly/engine_state.rs `get_completion_event` -> `ev_completion_event` (events cache); comment updated |
| AddContinueAsNewEvent "not ported" / writeEventToCache | real-impl-exists | wiring/assembly/engine_continue.rs `add_continue_as_new_event`; engine_events.rs `write_event_to_cache`; comment updated |
| engine/deps.rs, deps_ms.rs, queue/deps.rs, task/deps.rs, decision/*, reset TODO(link) | real-impl-exists (trait/type seams) | production implementations in wiring/assembly + wiring/resources/metrics.rs; header comment in engine/deps.rs updated |
| task/history_task.rs initial `noop_scope()` | matches Go | go/service/history/task/task.go:132 `scope: metrics.NoopScope` |
| events Notifier/EventCache, workflowcache Noop observers | matches Go (metrics-only observers) | no behaviour effect |
| wiring/assembly/real_engine_harness.rs NoopShardPersistence/NoopMetrics | test-only | file is `#![cfg(test)]` |
| matching_reader.rs:2603, matching_registry.rs:3674/3772/3782/3939 "not ported" | test-only (test-gap notes) | inside cfg(test) modules (start at 1318 / 2646) |
| cadence-matching launcher.rs:891 `worker.enableScheduler` dynconfig not ported | LEFT (Worker scope) | static flag/env var used instead; belongs to Worker port |
| matching_shard_distributor NoopShardExecutor (mode 0) | real-impl selection | chosen by config mode, as Go |
| cadence-frontend src | no unimplemented!/TODO/"not ported" in non-test code | grep |

CI (head 7e60b5f27): cadence-history https://github.com/auenkr/cadence-rust/actions/runs/47232903597 success; workspace https://github.com/auenkr/cadence-rust/actions/runs/47232908644 success.
