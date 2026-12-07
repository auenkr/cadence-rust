# Worker execution scanner parity, 2026-12-07

Go reference `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. Scope covers concrete and current execution reconciliation, timer scanning and repair, and the signal-driven data corruption workflow. The tasklist and shardscanner implementation files are outside this tranche.

## Behavior ported

- `common/persistence/nosql/nosqlplugin/cassandra/workflow.go:SelectAllCurrentWorkflows` and `common/reconciliation/fetcher/current.go:getCurrentExecution` distinguish the permanent Cassandra row key (`RunID`) from its target (`CurrentRunID`). Rust scan records now preserve both. Direct `CurrentExecution` fetches still return the target as both fields. Older blobstore objects missing `CurrentRunID` now decode with an empty value so `ConcreteExecutionExists::validate_current_run_id` can resolve it from persistence.
- `common/persistence/data_store_interfaces.go:NewDataBlob` treats zero-length bytes as nil. The concrete fetcher follows `common/reconciliation/fetcher/concrete.go:getBranchToken` and uses the execution's legacy branch token when the version histories blob is absent or empty. Nonempty malformed blobs still fail.
- `common/persistence/retryer.go:ReadHistoryBranch` and `data_manager_interfaces.go:IsTransientError` retry internal, busy, timeout and unavailable errors. Rust applies those retries and retains the typed result for `historyExists.Check` and `historyInvalid.Check`, so missing data and inconsistent history retain Go's classifications. Error details use the Go message shape for typed history errors and for a missing current record in `openCurrentExecution.Check`.
- `service/worker/scanner/data_corruption_workflow.go:CheckDataCorruptionWorkflow`, `ExecutionFixerActivity`, and the Go SDK's `channelImpl.ReceiveAsyncWithMoreFlag` define signal batch and retry behavior. Rust drains valid signals following a malformed payload, resumes from a valid heartbeat index, and falls back to zero on heartbeat decode failure. A nil Go fixer result round-trips as JSON `null`. The embedded, unset `invariant.FixResult.CheckResult` now uses Go's empty string encoding and Rust still accepts the earlier `healthy` encoding.

## Confirmed Go behavior and remaining validation

- `service/worker/scanner/timers/timers.go:Iterator` uses a start offset and a duration, while `common/reconciliation/fetcher/timer.go:getUserTimers` filters user timers and leaves `TaskID` zero in scan records. `timerInvalid.Fix` uses that stored key for completion. The regression test pins the Go record shape. A scanner-to-fixer test on a real queue should record the outcome of submitting that zero key.
- `service/worker/scanner/executions/current_execution.go:currentExecutionFixerHooks` explicitly uses the concrete fixer manager. Go and Rust SQL `ListCurrentExecutions` and `IsWorkflowExecutionExists` both return `Not yet implemented`. Those are upstream constraints on current execution repair.
- Remaining runtime work includes verifying buffered signal replay and timer expiry using captured Go history, checking cancellation and deadline handling across invariant calls and retries, and testing scan and fix reports against real Cassandra records and mixed Go/Rust services. Rust cancellation propagation and retry jitter still need comparison with Go context and backoff behavior. General shardscanner hooks, iterator lifecycle, and report aggregation belong to the separate shardscanner tranche.

## Validation

- `git diff --check` passed. Added tests for Cassandra current row and target identifiers, legacy report decode, legacy branch-token fallback, retryable versus terminal history reads, Go user-timer output, heartbeat decoding, unchecked fix result payloads, and signal batch scheduling through the Rust workflow runner.
- CI command `gh workflow run rust-ci.yml --ref t3/worker-scanner-invariants -f package=cadence-worker -f clean_target=true`. The scoped run uses clippy followed by crate tests. Final workspace and mixed-service gates remain pending. Mixed-service evidence should include the Rust binary SHA256.
- Scoped CI head `a1a8745554ce6a19146ee1c2a2a638c4ed55f146`. Conclusion pending at handoff. Check the Clippy and Test steps, including the new workflow-runner and history-retry cases. [GitHub Actions run 47757583137](https://github.com/auenkr/cadence-rust/actions/runs/47757583137)
