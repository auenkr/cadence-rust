# MySQL statement capture overhead

Both dispatches use head `1c0b396eb7c3ccc6111a68d30383bdfefeecf62c`, MySQL defaults, the echo workload, 1,000 workflows per measurement, five repetitions, concurrency 1/16/64, and `rust_services=frontend,matching,history`. The control is `1c1ef3f5c+aa`. The source trees used to build the candidate and control are identical.

| Mode | Input | Run | Conclusion |
|---|---|---|---|
| Capture enabled | `trace_decision=false` | [47042711097](https://github.com/auenkr/cadence-rust/actions/runs/47042711097) | Pending |
| Capture disabled | `trace_decision=sql-digest-off` | [47042717220](https://github.com/auenkr/cadence-rust/actions/runs/47042717220) | Pending |

The opt-out leaves native MySQL consumer defaults in place and skips the harness's consumer update, per-measurement truncations and snapshots. Both runs leave decision tracing off. The workflow already has 25 dispatch inputs, so the opt-out is an additional choice on the existing diagnostic input.

Download each artifact and check `paired-runner.exit`, `source-head.txt`, `control-same-tree.txt`, the binary SHA256 files, and the CPU model. Confirm the capture setting in `paired-benchmark/host.json` and check `commands.json` for 60 successful resets and 60 successful snapshots with capture enabled, and zero of either with capture disabled.

For each concurrency, calculate the median of the five within-repetition Rust/Go throughput ratios. Calculate the range and maximum absolute log deviation from 1.0 for the identical Rust arm A/A ratios within each run. Compare the absolute log shift in median Rust/Go between runs against the largest observed A/A log deviation across the two runs. Treat this as a descriptive comparison. A/A measures in-run repeatability, and one runner per capture setting leaves between-run variance confounded with capture. Record analogous p50 and p99 ratios separately if assessing latency.

A result and artifact hashes are pending CI completion.
