# MySQL statement capture overhead

Both dispatches use head `1c0b396eb7c3ccc6111a68d30383bdfefeecf62c`, MySQL defaults, the echo workload, 1,000 workflows per measurement, five repetitions, concurrency 1/16/64, and `rust_services=frontend,matching,history`. The control is `1c1ef3f5c+aa`. The source trees used to build the candidate and control are identical.

| Mode | Input | Run | Conclusion |
|---|---|---|---|
| Capture enabled | `trace_decision=false` | [47042711097](https://github.com/auenkr/cadence-rust/actions/runs/47042711097) | Success |
| Capture disabled | `trace_decision=sql-digest-off` | [47042717220](https://github.com/auenkr/cadence-rust/actions/runs/47042717220) | Success |

The opt-out leaves native MySQL consumer defaults in place and skips the harness's consumer update, per-measurement truncations and snapshots. Both runs leave decision tracing off. The workflow already has 25 dispatch inputs, so the opt-out is an additional choice on the existing diagnostic input.

Download each artifact and check `paired-runner.exit`, `source-head.txt`, `control-same-tree.txt`, the binary SHA256 files, and the CPU model. Confirm the capture setting in `paired-benchmark/host.json` and check `commands.json` for 60 successful resets and 60 successful snapshots with capture enabled, and zero of either with capture disabled.

For each concurrency, calculate the median of the five within-repetition Rust/Go throughput ratios. Calculate the range and maximum absolute log deviation from 1.0 for the identical Rust arm A/A ratios within each run. Compare the absolute log shift in median Rust/Go between runs against the largest observed A/A log deviation across the two runs. Treat this as a descriptive comparison. A/A measures in-run repeatability, and one runner per capture setting leaves between-run variance confounded with capture. Record analogous p50 and p99 ratios separately if assessing latency.

## Results

The artifact checks passed. Both `paired-runner.exit` files report 0, each run has 60 complete measurement cells, and both controls retagged their respective candidate. The enabled run logged 60 successful resets and 60 successful snapshots. The disabled run logged zero of each.

Each ratio is a median [minimum, maximum] across five within-repetition pairs. A/A divides Rust by the identical candidate-repeat arm. Shift is off/on − 1. The A/A envelope uses `exp(max(abs(log(rust/aa)))) - 1` over both runs, so inverses have equal weight when assessing the shift.

| Metric | Concurrency | Rust/Go on | Rust/Go off | A/A on | A/A off | Shift | A/A envelope | Beyond envelope |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| throughput | 1 | 1.193 [1.090, 1.989] | 1.140 [1.085, 1.205] | 1.126 [0.886, 1.438] | 0.991 [0.976, 1.049] | -4.4% | 43.8% | no |
| throughput | 16 | 1.298 [1.019, 2.273] | 1.492 [1.485, 1.526] | 0.888 [0.667, 1.384] | 1.001 [0.996, 1.020] | +15.0% | 49.8% | no |
| throughput | 64 | 2.298 [1.290, 3.194] | 2.762 [2.726, 2.832] | 1.045 [0.469, 1.185] | 1.002 [0.988, 1.032] | +20.2% | 113.4% | no |
| p50 | 1 | 0.650 [0.546, 0.679] | 0.618 [0.600, 0.624] | 0.960 [0.903, 1.040] | 0.970 [0.969, 1.043] | -4.9% | 10.7% | no |
| p50 | 16 | 0.664 [0.492, 0.798] | 0.668 [0.652, 0.672] | 0.992 [0.944, 1.419] | 0.993 [0.987, 1.011] | +0.7% | 41.9% | no |
| p50 | 64 | 0.411 [0.316, 0.772] | 0.360 [0.345, 0.381] | 0.891 [0.768, 1.812] | 0.997 [0.973, 1.024] | -12.5% | 81.2% | no |
| p99 | 1 | 0.655 [0.454, 1.418] | 1.032 [0.946, 1.670] | 0.863 [0.509, 1.201] | 0.997 [0.970, 1.012] | +57.5% | 96.3% | no |
| p99 | 16 | 0.723 [0.265, 2.281] | 0.644 [0.639, 0.710] | 1.461 [0.348, 1.770] | 1.013 [0.990, 1.034] | -11.0% | 187.3% | no |
| p99 | 64 | 0.984 [0.385, 1.391] | 0.297 [0.255, 0.317] | 1.563 [0.835, 3.805] | 1.012 [0.967, 1.039] | -69.8% | 280.5% | no |

None of the shifts exceeds the combined in-run A/A envelope. Throughput ratios moved −4.4%, +15.0%, and +20.2% at c1, c16, and c64 respectively. A/A was much wider with tracing enabled, but the treatments ran on different CPU models and used different Go server binaries. These runs cannot attribute either the ratio shifts or the spread difference to tracing.

| Run | Runner CPU | Go server SHA256 |
|---|---|---|
| 47042711097 | AMD EPYC 9V74 80-Core Processor | `5a590856c9e79d326275fe17d397743a3022cd3bf55237c58fe542289a5b9818` |
| 47042717220 | AMD EPYC 7763 64-Core Processor | `37ef49b30eeae21f14138ca78d799de9900ac3f261e951b6945998b3bd314d2b` |

Both runs and their controls had the same Rust server SHA256 `7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f` and Rust History SHA256 `8406895531728995d8c7e8b076a4106f95becb68924d4fa429629e6c11882b23`. Both SDK drivers matched at `0994f856ad2a966e30f3ec5fe919bb163635333fc953ca25dbe92e8b1fe53caa`.
