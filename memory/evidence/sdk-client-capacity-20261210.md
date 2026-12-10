# SDK load generator capacity for the two-CPU target

The benchmark starts from `009acd3995e218517a4fd8d21c62fb1cc5e0a77f`. The server runtime,
fixed-arrival soak workload, and frozen paired driver and workflow are preserved.
The frozen paired driver's source blob is `45ead32bbb0746f1afa02732fc3d075c3eaa76e6`.
The fixed-arrival soak driver source blob is `70798d6eed41d8066a239955c243afdcf2a14695`.

The previous durable Rust/SQLite measurements recorded 1.609–1.616 SDK CPU-ms per
successful workflow on two SDK-only logical CPUs. This projects 1,238–1,243
completions/s on those client CPUs if cost stays constant. The measured rates of
184.85–185.75/s used about 0.30 CPU equivalents in the SDK and 1.68–1.69 in the
stack. At 3,899/s the client cost projects
6.27–6.30 fully occupied logical CPU equivalents. Five two-CPU client shards
would leave roughly 37% client CPU budget at the same per-workflow cost.
These projections use the frozen echo measurements. See [the source evidence](low-end-sqlite-capacity-20261210.md).

The fixed-arrival soak driver is a different workload. It wraps the input in
a struct, defaults to a 10 ms activity timer, verifies each full history with
an extra RPC, hashes expected and observed outputs on every result, and encodes
a JSONL ledger under a mutex during measurement. The echo capacity driver
keeps the original echo payload, SDK worker, TChannel operations and
result equality check. The primary accounting changes are indexed results
with one writer per workflow and a post-measurement ledger and global history
audit. In closed loop, workers claim indices directly. In fixed arrival, a
bounded scheduler assigns one global sequence and deadline to every offer.

## Hosted checkpoints

| Run | Head | State | Scope |
| --- | --- | --- | --- |
| [48588712560](https://github.com/auenkr/cadence-rust/actions/runs/48588712560) | `b8904e4215eb5a005e3ddb3c88cbf8c477921805` | Failure | Docker build failed before measurement because the Go submodule's .git pointer referred outside the context. |
| [48589197019](https://github.com/auenkr/cadence-rust/actions/runs/48589197019) | `b80b8daeeb6d03f911d20b592251f2359d287ca9` | Failure | Go image and Go SDK drivers built. Domain registration used container-local loopback while Frontend bound to the container's network address. No workflow measurements. |
| [48590120648](https://github.com/auenkr/cadence-rust/actions/runs/48590120648) | `e92ec07dbbcee8bd54ebebc4e7504d682f30ec3c` | Cancelled | Superseded by the domain registration fix. |
| [48591003531](https://github.com/auenkr/cadence-rust/actions/runs/48591003531) | `07d6999d1880d4b7aad59244961461899816d378` | Failure | Four complete CPU attribution cells and one timeout in the saturation repeat. |
| [48594731723](https://github.com/auenkr/cadence-rust/actions/runs/48594731723) | `4819a0db0bb03dbdf010aea7fc24a2a0154c7479` | In progress | Current Go/Rust SDK comparison and two-shard pacing with both task-list policies. |

## Go/MySQL CPU intervention

The Intel Xeon 6975P-C runner had four hardware threads across two cores. Stack
affinity was logical CPUs 0–1 and SDK affinity 2–3, with one CPU removed from
the corresponding set for each intervention. All cells used the same non-sticky
Go SDK echo with 1,024-byte payloads, concurrency 128, 200 warmup workflows and
4,000 measured requests. SDK process CPU time excludes warmup and tail audit.
Stack CPU counts include each service and MySQL. The recorded stack cgroups
showed zero CPU quota throttling. Affinity separated the logical CPU sets.

| Stack logical CPUs | SDK logical CPUs | Successful / failed | Workflows/s | SDK CPU use | Stack CPU use | SDK CPU-ms/workflow | p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 2 | 4,000 / 0 | 45.04 | 4.5% | 94.5% | 2.014 | 4,634 |
| 2 | 1 | 4,000 / 0 | 43.34 | 7.3% | 94.4% | 1.681 | 4,672 |
| 1 | 2 | 4,000 / 0 | 21.94 | 2.1% | 99.3% | 1.941 | 9,836 |
| 2 | 2, profiled | 4,000 / 0 | 41.80 | 4.0% | 95.4% | 1.919 | 4,963 |
| 2 | 2, repeat | 3,999 / 1 | 27.43 | 2.7% | — | 1.958 | 45,056 |

The two-to-one SDK change reduced observed throughput by 3.8%. The two-to-one
stack change reduced it by 51.3%, doubled p99, and brought the stack near its
full CPU budget. The SDK stayed below 8% of its assigned CPU capacity in every
cell. One isolated SDK CPU delivered 43.34/s to this saturated server. The
experiment identifies the stack as the throughput limiter in the clean
intervention cells and leaves the SDK's saturation rate unmeasured.
The adverse repeat had one `START_TO_CLOSE` timeout and is excluded from
zero-error capacity claims.

The measurement-window pprof captured 6.99 seconds of CPU samples. Overlapping
cumulative frames included YARPC Thrift calls (30.62%), SDK worker task processing
(28.76%), YARPC TChannel calls (20.31%) and Go allocation (11.02%). The harness
request goroutine accounted for 11.16% cumulative, including its SDK calls,
and 0.14% flat. Linux syscalls were 7.87% flat and futex 5.72% flat. The executed
profile shows scope for removing harness bookkeeping, while its largest cumulative
frames remain on the public SDK and transport path.

The unprofiled clean cells spanned 1.681–2.014 SDK CPU-ms per completion. At that
cost, 3,899/s requires 6.55–7.85 fully occupied logical CPU equivalents. The
two server CPUs and two SDK CPUs on a standard runner cannot supply that budget.
Five two-CPU shards would use about 65–79% of their total CPU capacity under
this cost model. Their workload and generator lag still require direct qualification
at scale on a private topology.

| Probe executable | SHA-256 |
| --- | --- |
| Go server | `62018e9ee0ab8ad472a2540823d14cfe17ba592f427c7d636832c73b9e8813d1` |
| Frozen echo | `becfc1f0be2851520eab6a308417dc768023e6d53eeb62fecc4886328694327a` |
| Echo with accounting and pprof | `4e5362e1d008ffd5dc7c09cad2a43a5e22ba74a3c98676bac7d5a3bbf4d535de` |
| Tagged echo | `6d3e2d04ee4249822316a33c6f3102ab36700214271c94c416ca1bdd60f12a21` |

The downloaded probe archive matched the registered SHA-256
`6bc99a7b1a652a9b1470dd8fa61a1ceafc9fff042c892c8140e39482c7b1dc4b`.
It contains the executable digests, Go toolchain and SDK results, cgroup
counters, exact commands, and the pprof sample and text reports.
[Probe artifact](https://github.com/auenkr/cadence-rust/actions/runs/48591003531/artifacts/16427716799)

The target-rate launch recipe, global accounting and private client topology
are described in the [SDK capacity README](../../evals/benchmark/sdk-capacity/README.md).
A full target qualification still requires a persistence-backed server
capable of that completion rate and enough separate SDK CPU capacity.
