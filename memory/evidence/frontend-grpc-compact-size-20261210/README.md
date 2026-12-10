# Frontend gRPC compact binary

The [compact ELF attribution](https://github.com/auenkr/cadence-rust/blob/5b72d03692bf1e89b1430c9184c0a761dea96554/memory/evidence/compact-binary-size-attribution-20261210/README.md) measured 423,753 bytes for the remote Frontend's forwarded-call async closure. That closure awaited a different typed tonic unary future for every operation. The candidate uses one unary future and routes 45 operations through a private codec. The codec uses tonic's ordinary Prost encoding and decoding for the exact request and response type at each IDL path. The existing JSON converters and metadata, status, retry and timeout handling stay on the same request path. The descriptor test checks each method path and both protobuf types, including the IDL's `ByID` spelling.

The request and response enums carry messages inline. Encoding still targets tonic's existing buffer and decoding still runs before trailers are consumed. The enum discriminants make the encode/decode dispatch dynamic and can increase the inline body size for smaller message types. This path is for cross-cluster Frontend forwarding. Forwarding throughput and latency under load were outside the functional gates.

## Hosted validation

The candidate source is `b796c7fd46bb8577d9a8adafb6b20d5baab8cc2d`. The control is `5609836e6d2b11c6fdf6a1c39e01b572160e96ee`. Both pin the Go source at `1942827eba428917911824b8b701d0ff9861fb73`.

- Workspace formatting, fresh Clippy with warnings denied, and workspace tests passed at the candidate SHA. The new descriptor test passed alongside the existing converter, header and status tests. [Workspace run](https://github.com/auenkr/cadence-rust/actions/runs/48487503700)
- The single-cluster MySQL gate passed 299 assertions with Rust Frontend, Go History, Go Matching and Go Worker. The build and gate recorded candidate Rust SHA256 `d946f111bc0acd881eadc0f3443cd5813e0542d4847a4a2a39ed320dbeb42345`. [Single-cluster run](https://github.com/auenkr/cadence-rust/actions/runs/48489467156)
- The two-cluster MySQL gate passed the same 47 of 51 rows on both builds. Cross-cluster gRPC start, signal, terminate, describe, history, list and query checks passed, along with failover and the admin resend checks. Both executions exited 1 with the same four TChannel schedule failures. The remote rejected reserved application headers on create and pause, and the schedule was absent on the Go peer. The mixed-gate build and runtime hashes matched in each arm. The control Rust SHA256 was `2ef22c3217900ea5193d430ea2c743261fb105eb688c6c4a3d9ac6161f154c9a`. The candidate used the same SHA256 as in the single-cluster gate. [Candidate two-cluster run](https://github.com/auenkr/cadence-rust/actions/runs/48487503716) · [Control two-cluster run](https://github.com/auenkr/cadence-rust/actions/runs/48489411416)

## Reproduction

The [compact comparison](https://github.com/auenkr/cadence-rust/actions/runs/48487490864) builds both source revisions using the same Linux x86-64 Alpine Docker target on public `ubuntu-latest` runners. Both arms use `opt-level=z`, fat LTO, one codegen unit, stripped symbols, and the shared compact feature set. Packaged MySQL smoke runs against each measured image. The tool-free archive contains the three hardlinked launch names and uses `tar --mtime=@0 --owner=0 --group=0` and `xz -T1 -6`.

```bash
gh workflow run frontend-grpc-compact-size.yml --ref t3/frontend-grpc-compact-size
gh workflow run rust-ci.yml --ref t3/frontend-grpc-compact-size -f clean_target=true
gh workflow run frontend-mixed-gate.yml --ref t3/frontend-grpc-compact-size \
  -f fresh=true -f database=mysql -f two_cluster=true -f outbound_transport=grpc \
  -f rust_ref=b796c7fd46bb8577d9a8adafb6b20d5baab8cc2d
```

Re-run the linked runs to reproduce their exact workflow and candidate revision.
