# Worker parent-close across two Go History hosts

GitHub Actions run `47773893518` tested integration head `48b0f9e0cc5981fbf5eb2fc57b7961af1ee29634` and concluded `failure`. The Go Worker arm passed. The Rust Worker arm finished the parent, and the processor history contained the signal for the two children. The SDK driver timed out with `signal=true scheduled=0`. Both arms reported distinct History owners before the scenario and stable owners afterward. The `worker-parent-close-mixed-history` artifact contains the SDK logs, owner snapshots and per-arm exit codes (`0` for Go, `1` for Rust). Both artifact hash files give SHA256 `1bd5c64d9efb88a51e2ec4f828ce3816511ea6d9031af524719a1ae8b63e31dd` for the Rust Worker. [Failed Actions run](https://github.com/auenkr/cadence-rust/actions/runs/47773893518)

The pinned Go revision is `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. `SendParentClosePolicyRequest` passes a `Request` to the Go SDK default JSON converter. `types.ParentClosePolicy.MarshalText` writes `"TERMINATE"`, `"REQUEST_CANCEL"` or `"ABANDON"`. `types.WorkflowExecution` uses `workflowId` and `runId` with `omitempty`. The Rust Worker expected numeric policies and treated a failed signal decode as an empty channel. That path can complete the processor workflow without scheduling the activity, which matches the failed arm. The artifact records the signal assertion without the raw signal body. [Go signal sender](https://github.com/cadence-workflow/cadence/blob/bb4833c865311f2e22eb6dfe73cad52b53dbaf4b/service/worker/parentclosepolicy/client.go#L73) · [Go wire types](https://github.com/cadence-workflow/cadence/blob/bb4833c865311f2e22eb6dfe73cad52b53dbaf4b/common/types/shared.go#L4829)

The candidate uses the Go JSON format for processor signals and activity arguments, and still accepts the earlier Rust numeric policy and exported parent ID fields. The replay fixture feeds Go-format terminate and cancel entries into the decision worker and checks that it schedules the activity with both entries and the parent IDs. The gate still runs both arms with the existing distinct and stable owner assertions.

Retry base is `e523be0a27e8ad10737bac18de60720ad44cb59a` from `origin/worker-mixed-recovery-integration-20261207`. Reproduce on the dedicated branch with the focused workflow dispatch below. The workflow saves the tested head and hashes of the built and launched Worker in the artifact.

```sh
gh workflow run history-mixed-gate.yml -R auenkr/cadence-rust \
  --ref worker-parent-close-two-history-retry-20261207 -f worker_parent_close=true
```
