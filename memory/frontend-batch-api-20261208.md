# Frontend BatchAPI port (2026-12-08)

Source: `go/service/frontend/api/handler_batch.go`, Go wrappers/templates
(accesscontrolled/ratelimited/metered/versioncheck/clusterredirection),
`service_batch.proto`, `batch.proto`, `common/types/mapper/proto/batch.go`.
Branch: `t3/frontend-batch-api`, base b2969dbb6.

## Transports (what pinned Go exposes)
- gRPC only: `uber.cadence.api.v1.BatchAPI` (Go `wrappers/grpc/share.go`
  registers `BuildBatchAPIYARPCProcedures`). No Thrift/TChannel methods exist
  in Go for batch, so none were added in Rust (`thrift_supported` stays false).
- Registered in `cadence-matching/src/grpc.rs` (`serve`) + reflection list.

## Behavior ported
- Validation orders/messages of Start/Describe/List/Stop/Update, then domain
  cache check (`GetDomainID`), then inner workflow calls in domain
  `cadence-batcher` (inner handler: no auth/redirect/ratelimit/metering).
- Start: workflow `cadence-sys-batch-workflow-v2`, tasklist
  `cadence-sys-batcher-tasklist`, ID `cadence-sys-batch-operation:<domain>:<batchID>`,
  JSON `BatchParams` input (normalized, no defaults), memo `Reason`, search
  attrs `CustomDomain`/`Operator` (Go `json.Marshal` HTML escaping), 20y
  execution timeout, 10s decision timeout, activity retry policy;
  `WorkflowExecutionAlreadyStarted` => success.
- Describe: memo/Operator, state from close status, progress/limits from the
  first pending activity heartbeat details (Operation/Query left empty like Go).
- List: `CustomDomain = '<d>'` + state clause; skips non-prefixed (legacy CLI)
  and ContinuedAsNew entries.
- Stop: terminate; `WorkflowExecutionAlreadyCompleted` => success.
- Update: signal `cadence-sys-batch-tune-signal` with `{"RPS","Concurrency"}`.
- Wrappers: access control Write for all five (pinned template), ratelimit
  class User, metered tag `wf-domain-name`, no cluster redirection, metrics
  scope names. proto->types state mapping treats unknown enum values as Invalid.

## Files
- `rust/crates/cadence-frontend/src/handler_batch.rs` (logic + unit tests)
- `handler_workflow.rs` (5 ops, `BatchHandlerEnv`, dispatch hook), wrappers/*
- `cadence-api/src/batch.rs` (wire types), `cadence-worker/src/batcher.rs`
  (`normalize_operation` now pub), `cadence-frontend/Cargo.toml` + `Cargo.lock`
  (new dep on cadence-worker; lock edited by hand).
- `cadence-matching/src/grpc.rs` (BatchApi adapter, routes `/api/v1/batch/*`).

## Known gaps / not verified
- Nothing compiled locally (CI only). See CI results appended below.
- No mixed-cluster (Go Worker / Rust Worker running the batcher workflow)
  end-to-end run yet; unit tests cover request construction only.
- Admin-permission requirement for replicate/refresh in the proto comment is
  NOT in pinned Go (all five are PermissionWrite); matched to Go.
- ratelimited/versioncheck wrapper ordering relies on existing generic wrapper.

## CI log
- fdddf9ff1: rust-ci cadence-frontend 47956829652 failed `fmt` (rustfmt diffs in handler_batch.rs, grpc_outbound.rs, workflow_export.rs, metered.rs); formatting obtained from `format_all` run 47957633047 (patch applied to cadence-frontend files only). That run's workspace clippy failed in cadence-history (`Arc` unresolved in real_engine_v2_tests.rs) - unrelated to this branch.
- 4101b6284: cadence-frontend run 47958574354 failed clippy (await_holding_lock in a unit test); fixed in 6fe3a99a5.
- 6fe3a99a5: cadence-frontend run 47959548102 SUCCESS (fmt, clippy, tests) https://github.com/auenkr/cadence-rust/actions/runs/47959548102
- 4101b6284: cadence-matching run 47958578999 SUCCESS (matching code unchanged after that SHA) https://github.com/auenkr/cadence-rust/actions/runs/47958578999
- Not run: cadence-api / cadence-worker packages individually (only compiled as dependencies); no mixed-cluster batcher e2e.
