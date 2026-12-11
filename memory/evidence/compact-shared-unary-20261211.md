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
the native Matching clients used in the live SDK path.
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
