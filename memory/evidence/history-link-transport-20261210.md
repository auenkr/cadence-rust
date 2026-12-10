# Internal History transport on two CPUs

This lane starts from master `8701b9c02fc0aeb1bf8dac5f258500318622bb93` with the verified SQLite adapter. The Frontend-only profile showed about 16% shared outbound HTTP/2 and about 5.3% History-specific gRPC and codec stacks. Those groups overlap. The shared HTTP/2 group also handles other services. [Earlier profile](frontend-throughput-profile-20261210.md)

The first hosted dispatch uses the established durable SQLite SDK workload. Its plaintext History capture counts Frontend and Matching gRPC request HEADERS by method and new TCP streams from each role between the SDK's measurement markers. Capture is present in both alternating arms to isolate recorder overhead. Per-role perf attaches to Frontend, Matching and History in the profiled arm. The SDK driver, role affinity, cgroup limits, workload and file-backed WAL settings are identical within a pair. Packet captures are temporary because they can carry request metadata and payloads.

Matching resolves History ownership on every call. The resolved gRPC path currently builds a new lazy channel for every invocation and on typed ownership redirects. Frontend already has a shared address-keyed channel cache. The candidate under evaluation would reuse the Matching connection for a resolved peer while continuing to look up ownership for each call and redirect. The same gRPC path, codec and metadata would continue to serve Go and Rust peers.

| Stage | Source | Hosted run | Status |
| --- | --- | --- | --- |
| Initial observer checkpoint | `e81364f43f393e74a2384ee1f936915d9a0e1f4e` | [48535345203](https://github.com/auenkr/cadence-rust/actions/runs/48535345203) | Superseded |
| Stock transport, observer on both arms and three-role perf in alternating arm | `ff4ffdf37` | [48535788997](https://github.com/auenkr/cadence-rust/actions/runs/48535788997) | Dispatched |
| Initial channel-cache workspace check | `ca685e0dcf81e94e52d54d1ba21c099dd9aa1480` | [48535886375](https://github.com/auenkr/cadence-rust/actions/runs/48535886375) | Hosted rustfmt reported one line wrap. Clippy and tests did not start. |
| Initial channel-cache matched release pairs | `ca685e0dcf81e94e52d54d1ba21c099dd9aa1480` | [48535886180](https://github.com/auenkr/cadence-rust/actions/runs/48535886180) | Superseded by exact formatted source |
| Initial mixed Go History restart gate | `ca685e0dcf81e94e52d54d1ba21c099dd9aa1480` | [48535886244](https://github.com/auenkr/cadence-rust/actions/runs/48535886244) | Superseded by exact formatted source |
| Channel-cache fresh Clippy and workspace tests | `abd777def31280f1c0cbd13ba2b61f56e0e7742b` | [48536270766](https://github.com/auenkr/cadence-rust/actions/runs/48536270766) | Dispatched |
| Channel-cache alternating isolated Matching release pairs | `abd777def31280f1c0cbd13ba2b61f56e0e7742b` | [48536270990](https://github.com/auenkr/cadence-rust/actions/runs/48536270990) | Dispatched |
| Channel-cache Go History churn with Rust Frontend and Matching | `abd777def31280f1c0cbd13ba2b61f56e0e7742b` | [48536270769](https://github.com/auenkr/cadence-rust/actions/runs/48536270769) | Dispatched |

The cache holds up to 64 peer addresses with least-recently-used eviction. Client clones share it, and changing the History TLS configuration starts a new cache. Resolve and retry still use live Ringpop ownership. Reuse keeps the existing Tonic connector, gRPC headers and codecs, message limits, per-call admission and attempt logic. Tonic reconnects a failed connection on a subsequent invocation without adding an application-level retry. TChannel selection and bootstrap routing continue through their existing branches. The native control fixture checks that three different RPC methods through one client and a clone use one actual accepted TCP connection.

After downloading an artifact, run the paired reducer on its `paired-benchmark` directory. It computes per-pair relative changes and medians, normalizes perf's CPU-clock period by successful completions, and reports overlapping groups as inclusive measurements. History-specific groups identify typed call sites and visible codec frames. Shared HTTP/2 and kernel groups can include other upstream or downstream traffic, and asynchronous wakeups outside a transport stack stay in the role-wide scheduler measurement. A symbol sample shows where CPU ran and the wire observer identifies who sent the traffic.

```bash
python3 memory/evidence/history-link-transport-summarize.py PROFILE/paired-benchmark unprofiled profiled
python3 memory/evidence/history-link-transport-summarize.py RELEASE/paired-benchmark control candidate
```
