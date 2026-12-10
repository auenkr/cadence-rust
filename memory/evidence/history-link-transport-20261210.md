# Internal History transport on two CPUs

This lane starts from master `8701b9c02fc0aeb1bf8dac5f258500318622bb93` with the verified SQLite adapter. The Frontend-only profile showed about 16% shared outbound HTTP/2 and about 5.3% History-specific gRPC and codec stacks. Those groups overlap. The shared HTTP/2 group also handles other services. [Earlier profile](frontend-throughput-profile-20261210.md)

The first hosted dispatch uses the established durable SQLite SDK workload. Its plaintext History capture counts Frontend and Matching gRPC request HEADERS by method and new TCP streams from each role between the SDK's measurement markers. Capture is present in both alternating arms to isolate recorder overhead. Per-role perf attaches to Frontend, Matching and History in the profiled arm. The SDK driver, role affinity, cgroup limits, workload and file-backed WAL settings are identical within a pair. Packet captures are temporary because they can carry request metadata and payloads.

Matching resolves History ownership on every call. The resolved gRPC path currently builds a new lazy channel for every invocation and on typed ownership redirects. Frontend already has a shared address-keyed channel cache. The candidate under evaluation would reuse the Matching connection for a resolved peer while continuing to look up ownership for each call and redirect. The same gRPC path, codec and metadata would continue to serve Go and Rust peers.

| Stage | Source | Hosted run | Status |
| --- | --- | --- | --- |
| Initial observer checkpoint | `e81364f43f393e74a2384ee1f936915d9a0e1f4e` | [48535345203](https://github.com/auenkr/cadence-rust/actions/runs/48535345203) | Superseded |
| Stock transport, observer on both arms and three-role perf in alternating arm | `ff4ffdf37` | [48535788997](https://github.com/auenkr/cadence-rust/actions/runs/48535788997) | Dispatched |
