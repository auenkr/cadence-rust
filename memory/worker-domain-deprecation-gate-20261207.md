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
| Conclusion at handoff | In progress. The focused Worker job started and the regular History job was skipped. |
| Rust Worker SHA256 | Pending build. The gate records `out/rust-worker.sha256` and compares it with `out/rust/run/rust-binary.sha256`. |
| Artifact | `worker-domain-deprecation-mixed` contains pinned sources, process commands, SDK results, per-arm exit codes and the Rust binary digest. |
