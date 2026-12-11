# Shared unary gRPC transport for compact Cadence

The 3,899 durable echoes/s target allows 0.513 CPU-ms per workflow on two
logical CPUs. The integrated execution-storage diagnostic still used
9.10 CPU-ms at 181 echoes/s with History's execution, shard, and task rows
held in memory. Independent journal experiments also fell short of the
required commit rate. These measurements favor removing duplicated
per-RPC work across roles alongside improvements to durability.
[Live storage diagnostic](https://github.com/auenkr/cadence-rust/blob/a3dfcaa3f/memory/evidence/live-history-execution-storage-20261211.md)

A prior cross-cluster Frontend experiment shared the unary transport
across 45 forwarded methods and removed 503,808 installed bytes. This
branch tests a wider seam at generated client entry points, including
the native Matching clients used in the live SDK path. The pinned IDLs
have 174 unary methods across the selected standard generated clients.
The native Matching service adds 15 generated unary methods. The shard
distributor streaming method retains its original transport.
[Earlier Frontend experiment](https://github.com/auenkr/cadence-rust/blob/afdd85cdd/memory/evidence/frontend-grpc-compact-size-20261210/README.md)

The opt-in proto feature leaves generated service readiness, IDL paths,
method extensions, and tonic configuration in place. It runs unary calls
through a shared request and response codec whose per-message callbacks
use tonic's ordinary Prost encoder and decoder. The decoder still runs
while tonic consumes the response body. The transport status, headers,
trailers, compression configuration, and deadlines follow tonic's
existing path. Request and response erasure can add allocations, so the
package decision requires a matched SDK CPU and throughput comparison.

The control is the previously sealed compact SQLite rustls package,
41,688,336 bytes installed and 12,777,988 bytes as a server archive. The
candidate uses the same release settings and enables the unary feature
only for the experiment. The package job runs focused feature Clippy
and tests and verifies the archived ELF through the native SDK crash
recovery gate. The workload comparison uses the existing paired driver
with separate server and SDK CPUs, fresh SQLite files and both echo
and ten-activity workloads.
[Control and package hashes](compact-native-roots-rustls-20261211.md) · [Candidate CI](https://github.com/auenkr/cadence-rust/actions/runs/48766150822)

The focused clean-target run at `e0a2f7100cbb61d67d191c1d4c4124f5da7dd446`
passed Clippy and all 47 feature-enabled tests, including the direct Tonic
differential for reply metadata, a receive-message limit and status details.
The native Matching transport integration and the raw wire cases against the
pinned Go oracle also passed.
[Feature test logs](https://github.com/auenkr/cadence-rust/actions/runs/48766150822/artifacts/16512088410)

The paired benchmark checks the executable in each running container
before and after the timed workload. Its source, package, and SDK
identities are written into the artifact alongside the raw results.
[Paired SDK run](https://github.com/auenkr/cadence-rust/actions/runs/48766822569)

## Package size

| Metric | Sealed rustls control | Shared unary | Saved |
| --- | ---: | ---: | ---: |
| Installed ELF | 41,688,336 bytes | 40,539,664 bytes | 1,148,672 bytes (2.76%) |
| Server archive | 12,777,988 bytes | 12,491,816 bytes | 286,172 bytes (2.24%) |

The candidate static PIE retains packed relocations and unwind metadata.
Of the reduction, 934,976 bytes are in `.text` and 193,236 bytes are
in unwind and exception tables.
The installed ELF SHA-256 is
`5adb38eed9f3e9b325c7af6083a33a0da9ca9ab971eee2d2045663999f460679`.
The server archive SHA-256 is
`01095b4035864a7c5eacb46f2fdbc7ef729f5c8f57ba5512709cd7000a8c2651`.
[Package build evidence](https://github.com/auenkr/cadence-rust/actions/runs/48766150822/artifacts/16515770509) · [Sealed package](https://github.com/auenkr/cadence-rust/actions/runs/48766150822/artifacts/16515355775)

The native package gate verified loaded executables, killed all four roles,
reopened the same SQLite workflow and visibility files, and observed the
original SDK signal-counter advance from one to two completed decisions.
It also passed the 20 new SDK echoes. Fresh default-feature workspace
formatting, Clippy, and 4,094 tests passed at
`ad5a916829944102a7e1762eb8933aad453a16f7`, with zero failures and 45
ignored. That commit has the same Rust tree as the packaged candidate.
[Recovery evidence](https://github.com/auenkr/cadence-rust/actions/runs/48766150822/artifacts/16514328196) · [Fresh workspace run](https://github.com/auenkr/cadence-rust/actions/runs/48765633418)

## Paired durable SDK results

Run `48766822569` passed at `a9074d64fbe55e856a2a07e4b2427836e0ee89f8`,
Rust tree `88cbbdf0d9becb2761046cc3484ce6ac1671d171`. All 60,000 timed
workflows completed with zero failures. Each shape ran four reverse-order
pairs at concurrency 128 with two server logical CPUs and separate SDK
CPUs. There were 128 matching live ELF digest checks in the timed cells,
four before and four after each cell. The SDK driver SHA-256 was
`af38d1fa5ee75b2e83f66a20433b530a17a1a935f37e5b8751b194216de465ca`
in both jobs. Echo ran on an AMD EPYC 7763 and ten activities on an AMD
EPYC 9V45. Each used file-backed SQLite WAL/FULL on ext4 with
`nobarrier`. The crash gate exercised process recovery on the same
mount.
[Benchmark run](https://github.com/auenkr/cadence-rust/actions/runs/48766822569)

| Median paired change | Echo | Ten activities |
| --- | ---: | ---: |
| Full throughput | +2.51% | +1.27% |
| Middle-half throughput | +3.56% | −0.34% |
| Server CPU per completion | −2.76% | +0.61% |
| p99 | −0.39% | +2.53% |
| Sampled peak stack memory | +1.51% | −1.47% |

Echo full throughput rose in all four pairs and server CPU fell by
1.60–4.81%. The best candidate echo cell reached 100.09 workflows/s and
used 17.03 server CPU-ms per completion. Ten-activity p99 rose in all
four pairs, by 1.92–8.16%. One echo pair also saw a 7.84% p99 increase.
The compact candidate stays on the opt-in evaluation branch. It reduces
binary size and echo CPU, with a measured activity-tail tradeoff. The
3,899/s goal remains open.

The verified ZIP SHA-256 values are
`8f82fc1edc5d44b8c439f8289cf2509e5737113178842e255549845a81f63e1c`
for echo and
`c078bdd6a877c1761cf2c441469588d3c9c78cfdea0659b8ae0c26b9ead1de5e`
for activities.
[Echo artifact](https://github.com/auenkr/cadence-rust/actions/runs/48766822569/artifacts/16515788108) · [Activity artifact](https://github.com/auenkr/cadence-rust/actions/runs/48766822569/artifacts/16516131959) · [Echo cells](compact-shared-unary-20261211/echo.json) · [Activity cells](compact-shared-unary-20261211/activities.json)
