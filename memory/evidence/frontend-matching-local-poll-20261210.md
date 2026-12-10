# Co-located Frontend to Matching poll dispatch, 2026-12-10

Branch `t3/co-located-matching-dispatch` started at `origin/master` `c6ed18481`.
The [prior process-layout study](frontend-matching-colocation-20261210.md) qualified a
single History Ringpop seed and found near-neutral throughput when sharing the
process but continuing to poll over loopback gRPC.

The candidate uses `CADENCE_FRONTEND_LOCAL_MATCHING=1` in a process
explicitly started with both roles. Frontend still resolves the owner through
its production Matching call path. Eligibility requires the discovered
TChannel and gRPC addresses to equal the local Matching member's two
advertised addresses, native Matching, gRPC outbound, and plaintext with
OAuth disabled. The experimental path handles decision and activity polls.
All other methods and peers use their existing transport. History and Worker
run in separate processes.

SDK workflow polls enter Frontend, build the same internal Matching envelope,
and use Frontend's existing forwarding rules and clamped timeout. The local
client calls the same generated native Matching service and caller-type
middleware as the listener. This retains protobuf encoding/decoding,
size limits, the typed status envelope, and Matching-side admission,
persistence and metrics. It dispatches each poll on its own Tokio task, with
an abort guard for a timeout or caller cancellation. Frontend's explicit
outstanding poll cancellation continues through Matching's listener. The
experiment removes the TCP/HTTP2 hop and associated channel scheduling. History dispatch to Matching and workflow
completion still cross the normal service boundaries. A one-time log confirms
actual local polling during the gate.

## Reproduction

Push the benchmark workflow, paired harness and Rust sources to the isolated
experiment branch. Its branch-specific trigger runs two reversed pairs on one
public `ubuntu-latest` Actions runner. All four cells use the same fresh
release build with jemalloc and workspace release LTO and codegen settings.
The Cadence cgroup shares two logical CPUs and has an 896 MiB memory cap
with swap disabled. The SDK driver and resource collector use the remaining
CPUs. Each arm installs the same Go schemas in fresh on-disk SQLite files,
checks WAL and schema versions before and after load, verifies the binaries
of all three running processes by SHA256, and measures 6,000 Go SDK TChannel
echo workflows at c128 after 200 warmups. The sampler captures cgroup CPU
use and peak memory during the measured interval. The gate also
kills the co-located, History and Worker processes with SIGKILL, reopens
the same SQLite database files and checks an existing workflow and run
process its previously queued signal.

```sh
gh workflow run rust-ci.yml --ref t3/co-located-matching-dispatch -f clean_target=true
gh workflow run frontend-mixed-gate.yml --ref t3/co-located-matching-dispatch \
  -f fresh=true -f kafka=false -f outbound_transport=local-grpc
```

The benchmark, workspace and enabled mixed runs use
`a275680da86c3e8ec73f91e2a37fe5bdf0065749`. The mixed network
control uses harness commit `c4e2c05334dd810d3607b4ab324268ca5d7af2e3`
with the same Rust sources.

- [Paired SQLite SDK benchmark and crash/recovery](https://github.com/auenkr/cadence-rust/actions/runs/48504877247)
- [Fresh workspace formatting, Clippy and tests](https://github.com/auenkr/cadence-rust/actions/runs/48504876065) passed. Clippy and tests both exited 0. The 59 workspace suites reported 4,092 passed, 45 ignored and zero failed. The separate Worker SQL queue check also passed. [CI logs](https://github.com/auenkr/cadence-rust/actions/runs/48504876065/artifacts/16384778752)
- [Co-located mixed SDK gate with Go History and Go Worker](https://github.com/auenkr/cadence-rust/actions/runs/48504881470)
- [Co-located network-only mixed control](https://github.com/auenkr/cadence-rust/actions/runs/48507051075)

The first mixed build exposed a partial move of the Frontend hook context.
The qualifying head takes the optional handle from the context before
building the rest of the Frontend API. The first benchmark workflow could
not resolve the target path from job context. The qualifying workflow
uses a new target directory under `github.workspace`.

The first runnable candidate at `abd05a7bf` passed fresh workspace CI, but
the mixed gate exercised a local poll and then aborted on a Tokio worker
stack overflow. The debug server SHA256 was
`64249ab20dfbf0d3f17921eeda801be4e4aa4bf35a126a8ab1d42d90139b1194`.
The revised candidate separates the Frontend and Matching async call stacks
and task-local state with one cancellable Tokio task per local poll.
[First workspace run](https://github.com/auenkr/cadence-rust/actions/runs/48501501837) · [First mixed artifact](https://github.com/auenkr/cadence-rust/actions/runs/48501506704/artifacts/16381199117)

The revised local mixed gate passed 297 of 300 checks, including the SDK
driver, local poll confirmation on both sides of the SDK restart and
the OAuth checks. Its overall conclusion was failure. Three ConfigStore
assertions after a seeded MySQL row failed:
`dyncfg-db-version-after-seed`, `dyncfg-add-search-attr-persisted`, and
`dyncfg-list-search-attr-after-restart`. The Rust debug binary SHA256 was
`677f818a9c2ccfa568f315842a45137e4956b98429bd87f8b928334387c36773`.
The same mixed gate with `outbound_transport=colocated-grpc` uses the
same layout and leaves Frontend polls on the network to test attribution.
[Revised mixed artifact](https://github.com/auenkr/cadence-rust/actions/runs/48504881470/artifacts/16383946685)

The network-only control also passed 297 of 300 checks, completed the
SDK driver with zero failures, and confirmed no local poll dispatch.
It failed the same three MySQL ConfigStore assertions with the same
server SHA256 and the same database version rows. The transport experiment
reproduced the existing mixed co-location control result. Both full mixed
runs remain red on the ConfigStore checks. [Network control artifact](https://github.com/auenkr/cadence-rust/actions/runs/48507051075/artifacts/16385103591)

## Paired SQLite measurements

Run [48504877247](https://github.com/auenkr/cadence-rust/actions/runs/48504877247)
completed all four workload cells on an AMD EPYC 9V74 runner. Cadence ran on
CPUs 0–1, and the SDK and sampler ran on CPUs 2–3. The database files were on
ext4 on the runner's NVMe volume. All 24,000 measured workflows completed with
zero SDK errors. All four cells recorded the same three running ELF hashes.

| Pair | Transport | Workflows/s | p95 ms | p99 ms | CPU ms/success | Peak cgroup MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Network | 119.88 | 1,985.2 | 2,257.8 | 10.490 | 415.56 |
| 1 | Local | 138.73 | 1,673.2 | 1,997.1 | 9.832 | 419.67 |
| 2 | Local | 137.26 | 1,565.0 | 1,821.2 | 9.852 | 410.50 |
| 2 | Network | 126.57 | 1,863.1 | 2,490.1 | 10.398 | 409.42 |

Local throughput rose 15.72% and 8.45%. CPU per completion fell 6.27% and 5.25%.
p95 fell 15.72% and 16.00%, and p99 fell 11.55% and 26.86%. The local cells
used 4.11 and 1.08 MiB more sampled peak cgroup memory. The benchmark
isolates the transport in one process layout and one workflow shape.
The cgroup `cpu.stat` deltas show user CPU savings of 0.461 and 0.368 ms
per success and system CPU savings of 0.197 and 0.178 ms. Those counters
cover the full Cadence stack and cannot allocate savings to individual
HTTP/2, socket or scheduler operations.

| Executable | SHA256 |
| --- | --- |
| Cadence Frontend and Matching | `233408d94f266a5a4ca3aba5b97262f28d9a4d510df8546d1ec3fc8a65258f62` |
| Cadence History | `b11c955a19cd6c0ae59824d8a0326188a14c9863541fb9adfbe00e4e6f807a08` |
| Cadence Worker | `d41c244d9288156af1666025334b687df362d98c1b98131a58f8c031d17a7c07` |
| Go SDK benchmark | `e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970` |

The Actions job concluded failure in the recovery phase. The background
launcher PID belonged to the shell wrapping the recovery SDK worker. Killing
the wrapper let the worker process the signal before Cadence was killed,
so the restart lacked a pending signal. The artifact captured both SQLite
inodes and the live binaries before and after SIGKILL, but the recovery
assertion correctly failed. The corrected fixture launches the worker with
`exec`, reaps that process, and confirms the signal left a queued decision
before killing Cadence. [Verified benchmark ZIP, SHA256 801fcebbcd7050b3d73423bfc9e0d03280a8fba6d9349c1fe388e124f50417a4](https://github.com/auenkr/cadence-rust/actions/runs/48504877247/artifacts/16384719143)

The [repeat and corrected recovery run](https://github.com/auenkr/cadence-rust/actions/runs/48510420510)
is at `923b42c4c40cf40dd866b06669a8b26cc1d002ea`, with the same Rust tree.

## Repeat and disposition

Run [48510420510](https://github.com/auenkr/cadence-rust/actions/runs/48510420510)
passed at `923b42c4c40cf40dd866b06669a8b26cc1d002ea`. It ran on another AMD
EPYC 9V74 runner with the same CPU affinity and ext4 NVMe-backed SQLite.
The three server SHAs and SDK driver SHA matched the first run exactly.
All 24,000 measured workflows finished with zero SDK errors.

| Pair | Transport | Workflows/s | p95 ms | p99 ms | CPU ms/success | Peak cgroup MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 3 | Network | 118.88 | 2,142.7 | 2,566.2 | 10.861 | 417.45 |
| 3 | Local | 103.44 | 2,633.8 | 3,794.4 | 10.982 | 410.53 |
| 4 | Local | 108.94 | 2,400.6 | 3,024.9 | 10.535 | 415.21 |
| 4 | Network | 79.18 | 3,989.0 | 5,609.5 | 11.346 | 409.57 |

The repeat changed local throughput by −12.99% and +37.58%, p95 by
+22.92% and −39.82%, and p99 by +47.86% and −46.07%. Total CPU per
success changed by +1.11% and −7.15%. System CPU per success fell by
0.130 and 0.238 ms. Network throughput fell from 118.88 to 79.18
workflows/s across that runner's two controls, a 33.4% spread relative
to the first control. The repeat establishes continued system CPU
savings with mixed total CPU and latency. The variation across controls
and the large tail regression in one pair leave the SDK throughput
and tail benefit insufficiently reproducible to carry the opt-in path.

The crash gate verified SIGKILL, both database inodes and WAL modes, and
the live Rust executable hashes before and after restart. The existing
workflow `signal_counter_587356b3-7fa8-4861-825a-e0612ec1ba09`, run
`c938066a-2595-4e29-8cb2-a807c3e4c83c`, processed the queued signal and
advanced from one to two completed decisions. The SDK then completed 20
new echo workflows with zero errors. [Verified repeat ZIP, SHA256 e6b70a769ab8c0f216f58342064f74053aea4832576597e544c082eb98730dfa](https://github.com/auenkr/cadence-rust/actions/runs/48510420510/artifacts/16387854343)

The isolated branch tip carries the report only. The recoverable experiment
and its benchmark harness are in the tested commit `923b42c4c` in the
branch history. To reproduce, rerun Actions run `48510420510` at that head,
or restore that commit on an isolated branch and adjust the benchmark
workflow's branch-specific push trigger.
