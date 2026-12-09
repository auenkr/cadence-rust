# History and MySQL CPU affinity A/B

[Durable write audit](history-mysql-durable-write-bound.md) · [Source harness at f337bf3de](https://github.com/auenkr/cadence-rust/tree/f337bf3def142c1fa1828201a8668ad29c7862bf/tests/frontend-gate/benchmark)

The opt-in run uses the same all-Rust image, SDK driver and CLI in each cell. It changes the eligible CPU masks of History and MySQL before startup. The control gives both the full runner set. Treatment reserves one allowed logical CPU for History and gives MySQL the remaining allowed CPUs. The second pair reverses the arm order and rotates the reserved CPU. Frontend, Matching, Worker and the driver retain their full eligibility. Both arms use Docker's per-service CPU and memory quotas, freshly created MySQL volumes, the stock MySQL settings, and a History default-store idle limit of 20. The workload is a closed-loop, non-sticky TChannel echo with a 1 KiB payload, concurrency 128, 100 successful warmups and 6,000 successful measured workflows per cell.

```sh
gh workflow run frontend-matching-benchmark.yml --repo auenkr/cadence-rust \
  --ref t3/history-mysql-cpu-topology-ab -f trace_decision=history-mysql-affinity
```

[Run 48409784240](https://github.com/auenkr/cadence-rust/actions/runs/48409784240) at `306d81d81f3c184648c768d19e5d8276d5feb033` passed the cpuset preflight. The run was cancelled during compilation after the prior raw MySQL 8.0.46 artifact showed that `SHOW GLOBAL STATUS` does not return `Innodb_deadlocks`. The corrected harness queries the required operation and durability counters present in the prior run. The workflow builds on a standard hosted Ubuntu runner using the fresh thin-LTO/16-codegen-unit profile from the durable write audit. The Rust runtime tree is `639998614d0c00c0b3943555dcbc35955f6fccd5`. The benchmark keeps raw samples and a compact JSON report with the runner topology, per-cell Docker and cgroup limits, binary hashes, SDK results and measurement-window cgroup CPU, pressure and sampled memory. Passive global MySQL counters span warmup, measurement and the driver's follow-up history reads. Per-start normalization uses 6,100 workflows.

[Run 48410694985](https://github.com/auenkr/cadence-rust/actions/runs/48410694985) was dispatched at `492551929c3c5a7d8156ee2027395056f941834b` with the counter correction. It was cancelled before workload execution to add direct RSS sampling for all service processes.

[Run 48411583386](https://github.com/auenkr/cadence-rust/actions/runs/48411583386) was dispatched at `69a0e3c363621144622066bbf43fad6422dd95c3`. It samples each container's main process `VmRSS` during the measured window, alongside the existing cgroup counters. Conclusion pending.

```sh
gh run download 48411583386 --repo auenkr/cadence-rust -n history-mysql-affinity
```
