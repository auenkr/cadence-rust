# Paired benchmark reporting validation

The [Python validation step](https://github.com/auenkr/cadence-rust/actions/runs/47042895631) passed on head `d5d559e31d092b4c9c672e3b7280028e6e1c3387`. The same dispatch runs one repetition at concurrency 1, with 30 requests, 3 warmup workflows and a 10 workflows/s start cap. The full benchmark was still running when this sample was recorded.

The sample below was rendered with the updated paired runner from the five concurrency-1 repetitions in the [December 3 benchmark artifact](https://github.com/auenkr/cadence-rust/actions/runs/47027820403), which passed at head `1c1ef3f5ca1649f7babd4bd7a66cad49172f9263`. The old driver omitted the target rate from its result JSON, so the report displays it as unrecorded. Measurements in this sample come from the archived run.

Scope: End-to-end SDK workflow benchmark. Go baseline runs all services in Go. Candidate runs Rust Frontend + Matching + History and Go system Worker.

Workload: 1000 measured workflows/run, 10 warmup, concurrency 1, payload 1024 bytes, tchannel, shape echo, target rate unrecorded.

| Arm | Runs | Median throughput (workflows/s) | Median p50 (ms) | Median p95 (ms) | Median p99 (ms) |
|---|---:|---:|---:|---:|---:|
| go | 5 | 22.238 | 43.153 | 53.948 | 88.746 |
| rust | 5 | 25.019 | 29.859 | 99.723 | 111.228 |

### Go arm binary SHA256

- Go image /usr/local/bin/cadence-server — `f0ead5dcf9dc96dcebc88b0d7b6d78b4d1dc20c433dd5d721103c7b3aa3009f5`

### Rust arm binary SHA256

- Go image /usr/local/bin/cadence-server — `f0ead5dcf9dc96dcebc88b0d7b6d78b4d1dc20c433dd5d721103c7b3aa3009f5`
- Rust image /usr/local/bin/cadence-history — `8406895531728995d8c7e8b076a4106f95becb68924d4fa429629e6c11882b23`
- Rust image /usr/local/bin/cadence-server-real — `7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f`
- Rust image target/release/cadence-history — `8406895531728995d8c7e8b076a4106f95becb68924d4fa429629e6c11882b23`
- Rust image target/release/cadence-server — `7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f`

Rust vs Go median throughput: +12.51% (+2.782 workflows/s). Latency deltas (Rust − Go): p50 -13.294 ms, p95 +45.776 ms, p99 +22.482 ms.

Resource comparison status: comparable.

## Median resources per run

| Container | Go CPU (s) | Rust CPU (s) | Rust − Go CPU (s) | Go peak cgroup memory (MiB) | Rust peak cgroup memory (MiB) | Rust − Go memory (MiB) | Go peak anon (MiB) | Rust peak anon (MiB) | Rust − Go anon (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| cadence-fm-benchmark-frontend-1 | 7.222 | 3.820 | -3.402 | 34.98 | 16.54 | -18.44 | 32.62 | 14.69 | -17.93 |
| cadence-fm-benchmark-history-1 | 17.962 | 7.007 | -10.955 | 75.29 | 72.42 | -2.87 | 71.46 | 68.89 | -2.57 |
| cadence-fm-benchmark-matching-1 | 4.324 | 2.116 | -2.208 | 32.84 | 19.69 | -13.16 | 30.53 | 17.67 | -12.86 |
| cadence-fm-benchmark-worker-1 | 0.186 | 0.249 | +0.062 | 27.44 | 28.07 | +0.63 | 25.71 | 26.22 | +0.51 |

Raw run JSON, including successful latency samples, is preserved in the comparison JSON. These are end-to-end measurements; SDK retries are included and client queue time is excluded. Peak cgroup memory includes charged cache. Peak anon reports sampled cgroup anonymous memory.
