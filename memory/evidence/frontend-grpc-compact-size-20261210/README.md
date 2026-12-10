# Frontend gRPC compact binary

The [compact ELF attribution](https://github.com/auenkr/cadence-rust/blob/5b72d03692bf1e89b1430c9184c0a761dea96554/memory/evidence/compact-binary-size-attribution-20261210/README.md) measured 423,753 bytes for the remote Frontend's forwarded-call async closure. That closure awaited a different typed tonic unary future for every operation. The candidate uses one unary future and routes 45 operations through a private codec. The codec uses tonic's ordinary Prost encoding and decoding for the exact request and response type at each IDL path. The shared request path uses the original JSON converters, metadata, and status mapping. The caller supplies the same deadline and retry policy. The descriptor test checks each method path and both protobuf types, including the IDL's `ByID` spelling.

The request and response enums carry messages inline. Encoding still targets tonic's existing buffer and decoding still runs before trailers are consumed. The enum discriminants make the encode/decode dispatch dynamic and can increase the inline body size for smaller message types. This path is for cross-cluster Frontend forwarding. Forwarding throughput and latency under load were outside the functional gates.

## Compact size

The same-profile candidate saves **503,808 installed bytes (0.77%)** and **90,636 compressed bytes (0.48%)**. The control reproduced the original compact build's byte count and ELF SHA256. Both measured images passed one warmup and one measured Go SDK echo workflow on MySQL with all four Rust roles running. The workflow verified the three launch names shared an inode before measuring the installed ELF and archive. The candidate is retained on the isolated branch. [Hosted comparison and SDK smokes](https://github.com/auenkr/cadence-rust/actions/runs/48487490864)

| Metric | Control bytes | Candidate bytes | Change |
| --- | ---: | ---: | ---: |
| Unique Rust ELF | 65,093,488 | 64,589,680 | -503,808 |
| `.text` | 44,605,047 | 44,197,879 | -407,168 |
| `.eh_frame_hdr` | 809,572 | 806,132 | -3,440 |
| `.eh_frame` | 6,668,696 | 6,626,624 | -42,072 |
| `.gcc_except_table` | 2,861,420 | 2,819,408 | -42,012 |
| Unwind and exception total | 10,339,688 | 10,252,164 | -87,524 |
| Compressed tool-free tar.xz | 18,999,852 | 18,909,216 | -90,636 |

The candidate ELF SHA256 is `eb97e25e9afe4231a84439fde0ebf9c5e1b06e8101c503f91b9ce43a49e490ed`. The control ELF SHA256 is `f72d88dae520f5ca1e9994a5e94e4f7e01383d86fe1256eb435acba3428a1c6f`. The two arms used the same build image digests and Cargo.lock. [Candidate ELF sections](compact-candidate/section-bytes.txt) · [Control ELF sections](compact-control/section-bytes.txt) · [Image digests](compact-images.txt)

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
gh workflow run frontend-mixed-gate.yml --ref t3/frontend-grpc-compact-size \
  -f fresh=true -f database=mysql -f two_cluster=true -f outbound_transport=grpc \
  -f rust_ref=5609836e6d2b11c6fdf6a1c39e01b572160e96ee
gh workflow run frontend-mixed-gate.yml --ref t3/frontend-grpc-compact-size \
  -f fresh=true -f database=mysql -f outbound_transport=grpc -f go_matching=true -f kafka=false \
  -f rust_ref=b796c7fd46bb8577d9a8adafb6b20d5baab8cc2d
```

Re-run the linked runs to reproduce their exact workflow and candidate revision.
