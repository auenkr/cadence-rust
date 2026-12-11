# Service-local inline messages for compact gRPC

The boxed shared-unary experiment saved 1,148,672 installed bytes
compared with the sealed compact rustls build. Echo CPU fell in all
four pairs. Ten-activity p99 increased 1.92–8.16% in all four pairs.
This evaluation asks whether the unary transport can still share code
while carrying messages directly, without erasure allocations.
[Boxed evaluation](compact-shared-unary-20261211.md)

The opt-in feature generates private request and response enums for
each client service. Requests use their original Prost encoder.
Method-specific decode callbacks produce the corresponding response
variant while Tonic consumes the body. Each service shares one
transport implementation for unary calls. Tonic still handles
readiness, method extensions, compression, framing, deadlines, size
limits and status. The generator leaves streaming methods alone.

The release comparisons use two separate sealed controls. Each of
the four hosted jobs runs four alternating pairs on one runner, with
fresh file-backed SQLite, separate server and SDK CPU sets, the pinned
Go SDK and live ELF digest checks. The echo and ten-activity workloads
each run against both controls. Cross-control conclusions use the
paired results since relative runner capacity varies.

| Check | Run | Source |
| --- | --- | --- |
| Uncached default workspace fmt, Clippy and tests | [48774160355](https://github.com/auenkr/cadence-rust/actions/runs/48774160355) | `3c6045776162ff022efc0f39ff726dda101f8ab9` |
| Focused opt-in Clippy/tests, compact package, native SQLite recovery | [48774159749](https://github.com/auenkr/cadence-rust/actions/runs/48774159749) | `3c6045776162ff022efc0f39ff726dda101f8ab9` |
| Durable Go SDK crossover | [48774824670](https://github.com/auenkr/cadence-rust/actions/runs/48774824670) | `d02e6fabd99949515d2a7d214c9c674111afbd83` |
| Sealed compact rustls control | [48746950259](https://github.com/auenkr/cadence-rust/actions/runs/48746950259) | `1ce78b5c00d24b274110abe2758ef1850697cbb4` |
| Sealed boxed-unary control | [48766150822](https://github.com/auenkr/cadence-rust/actions/runs/48766150822) | `e0a2f7100cbb61d67d191c1d4c4124f5da7dd446` |

The qualified compact archive remains the baseline for deployment.
Its original Go SDK benchmark reached 2.555× median paired throughput
versus frozen Rust/MySQL, with a 44.52 MiB server executable and a
13.53 MiB archive. The durable target is 3,899 echoes/s on two server
logical CPUs, corresponding to 0.513 server CPU-ms per echo.
[Deployment and full validation evidence](performance-closeout-20261211.md)

The first feature run exposed Tonic's extra `Sync` bounds on unary
request and response messages. The corrected source passed the focused
job, including the direct stock Tonic differential and native Matching
transport tests. The first crossover was blocked by the unavailable
candidate archive. It reached no timed workload.
[Initial feature run](https://github.com/auenkr/cadence-rust/actions/runs/48773456359) · [Initial crossover](https://github.com/auenkr/cadence-rust/actions/runs/48773504144)
