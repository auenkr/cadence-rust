# Worker domain deprecation mixed gate, 2026-12-07

Branch `worker-domain-deprecation-gate-20261207` starts at mixed recovery integration commit `e523be0a27e8ad10737bac18de60720ad44cb59a`. The gate uses the Go server submodule pinned at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b` and the Go SDK `v1.4.0-rc.3` driver.

```sh
gh workflow run history-mixed-gate.yml --repo auenkr/cadence-rust \
  --ref worker-domain-deprecation-gate-20261207 -f worker_domain_deprecation=true
```

Each arm gets a fresh MySQL database and runs the same Go Frontend, Matching and History binaries. One starts a standalone Go Worker and the other starts a standalone Rust Worker. Kafka and Elasticsearch provide advanced visibility for the batch child’s `CountWorkflowExecutions` and `ScanWorkflowExecutions` calls.

The driver registers a disposable local domain with both archival settings enabled. It verifies zero open executions, starts the non-forced system workflow using the pinned Go CLI’s workflow and argument contract, and waits for the workflow to finish. It reads history to verify completion of the poller check, archival disable, domain deprecation, V2 batch child and final open-workflow check in order. Finally, it reads the domain back through Go Frontend to verify `Deprecated` and both archival settings `Disabled`. The fixture exercises the empty-domain batch path.

| Evidence | Value |
| --- | --- |
| Actions run | [47776741576](https://github.com/auenkr/cadence-rust/actions/runs/47776741576) |
| Tested head | `21ddcd057b22396378cddf7f351cb2685e42126d` |
| Conclusion | Failure. The Go arm exited 0 with all five expected history steps and the final domain status. The Rust arm exited 1 after the SDK's seven-minute wait expired. |
| Rust Worker SHA256 | `13592f43010a9acb10de831cc819a00d2a813cf9858650c4016e12d67c108e3f` in both the build and launch entries. |
| Artifact | `worker-domain-deprecation-mixed` contains pinned sources, process commands, SDK results, per-arm exit codes and the Rust binary digest. |

## Timeout diagnosis and retry

- The Rust SDK log identifies parent run `1a73d7d9-7f7f-4304-845e-310666834445`. The SQL snapshot contains its execution and history batches beginning at event IDs 1, 3 and 4. It contains no batch child, while Go's snapshot contains one. The early Go domain-cache poll errors tapered off, and both Matching task-list managers started. The artifact does not contain decoded history or activity retry state, so it cannot establish the exact pending activity or its last error.
- In the pinned Go code, `service/worker/domaindeprecation/activities.go` uses ClientBean Frontend RPCs starting with `DescribeDomain` in `CheckActivePollersActivity`, then `GetTaskListsByDomain`. The V2 batch child also uses ClientBean Frontend for count and scan in `service/worker/batcher/workflow_v2.go`. Rust used bare Tonic clients for these calls, bypassing the YARPC user-agent and routing metadata already needed by Go Frontend in the Kafka recovery gate. The retry gives the deprecation and Batcher Frontend paths the existing ClientBean transport profile. The missing envelope is a confirmed source mismatch and the first suspect for the stall, pending runtime validation.
- Both arms keep the original seven-minute workflow deadline and acceptance assertions. After any post-start failure the driver uses a separate 30-second deadline to write the parent and started batch child histories and descriptions into `sdk-domain-deprecation.log`. The parent description can expose pending-activity retry failures before they reach history.

```sh
gh workflow run history-mixed-gate.yml --repo auenkr/cadence-rust \
  --ref worker-domain-deprecation-retry-20261207 -f worker_domain_deprecation=true
gh workflow run rust-ci.yml --repo auenkr/cadence-rust \
  --ref worker-domain-deprecation-retry-20261207 -f package=cadence-worker -f clean_target=true
```

| Retry evidence | Value |
| --- | --- |
| Tested head for both runs | `34bcb3619c668b06bc5aae76d1d635be967e017e` |
| Go/Rust mixed gate | [47781517608](https://github.com/auenkr/cadence-rust/actions/runs/47781517608), in progress at handoff |
| Clean Worker crate CI | [47781518169](https://github.com/auenkr/cadence-rust/actions/runs/47781518169), in progress at handoff |
| Retry binary SHA256 | Pending mixed-gate build and launch evidence |
