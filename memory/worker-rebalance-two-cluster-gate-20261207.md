# Two-cluster MySQL Worker rebalance gate

Implemented on `t3/worker-rebalance-gate` from audit commit `57443bb40e12d91886d201a0680662422525440f`. The Actions checkout is `b5da2b65d7c61268bc1b3b488b9dbf6e7ec86b2a` with pinned Go source `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. [Audit](worker-rebalance-two-cluster-audit-20261207.md)

| Run | Head status at handoff | Conclusion |
| --- | --- | --- |
| [47796930681](https://github.com/auenkr/cadence-rust/actions/runs/47796930681) | In progress on `b5da2b65d7c61268bc1b3b488b9dbf6e7ec86b2a` | Pending |

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust --ref t3/worker-rebalance-gate -f worker_two_cluster_rebalance=true
```

Each arm keeps both Go Frontend, Matching, and History cores and the destination Go Worker running. It reaps only the original source Go Worker after its first persisted batch timer, then continues the rebalance run with the Go or Rust replacement. The gate checks the replacement's decision and apply activity identities, the SDK rebalance result, and the destination Frontend's request counter for the second domain. Before the handoff, direct probes require the expected activity and decision pollers on each cluster. The second domain must converge from source version 1 to destination version 10. Its parked SDK run must finish under its original run ID at version 10, with matching event IDs, types, versions, and version histories on both clusters. [Harness](../tests/gates/run-history-repl-gate.py) · [Actions job](../.github/workflows/rust-ci.yml)

Local checks passed for the Python source, generated cluster configuration, workflow YAML and shell syntax, and `git diff --check`. Compilation and execution are pending on Actions. The `worker-two-cluster-rebalance` artifact collects arm exit codes, process inventories, both Frontends' observations, the destination RPC counters, and raw histories with SHA256 manifests. The Rust arm also compares the fresh build SHA256 with the launched executable SHA256. The exit codes, actual executable hash, and final conclusion were unavailable at handoff.
