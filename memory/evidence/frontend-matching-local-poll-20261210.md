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
persistence and metrics. A timeout or caller cancellation drops the request
future, and Frontend's explicit outstanding poll cancellation continues
through Matching's listener. The experiment removes the TCP/HTTP2 hop and
associated channel scheduling. History dispatch to Matching and workflow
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

The qualifying runs below are at
`abd05a7bfb28432473ed58774d61456533e9ed99`. Conclusions and binary hashes
are pending.

- [Paired SQLite SDK benchmark and crash/recovery](https://github.com/auenkr/cadence-rust/actions/runs/48501493928)
- [Fresh workspace formatting, Clippy and tests](https://github.com/auenkr/cadence-rust/actions/runs/48501501837)
- [Co-located mixed SDK gate with Go History and Go Worker](https://github.com/auenkr/cadence-rust/actions/runs/48501506704)

The first mixed build exposed a partial move of the Frontend hook context.
The qualifying head takes the optional handle from the context before
building the rest of the Frontend API. The first benchmark workflow could
not resolve the target path from job context. The qualifying workflow
uses a new target directory under `github.workspace`.
