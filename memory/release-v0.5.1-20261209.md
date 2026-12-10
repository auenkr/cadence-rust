# Release v0.5.1 (2026-12-09)

Release source is `a66533a4959aaade2a209ef8a8789b04c36be6a8`. Cargo.lock
SHA-256 is `9ff76d07d437c47950871514c09fa9cc8146b0ccc0f9dad9d62f968a4ba1f132`.
The Go submodule is `1942827eba428917911824b8b701d0ff9861fb73`.

## Verified before dispatch

- The exact lockfile had zero vulnerability matches on both the original and
  current RustSec snapshots, down from 20 vulnerability matches in the
  v0.5.0 lock. Five unmaintained warnings remained. No advisories were ignored.
  [RustSec](https://github.com/auenkr/cadence-rust/actions/runs/48281284209)
- Fresh workspace formatting, Clippy, and tests passed with 4,092 tests
  passed and 47 ignored. DynamoDB Local restart and the DNS fixture passed.
  [Workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48281284902)
- The SQLite SDK restart, in-place SQLite upgrade from v0.5.0, MongoDB
  SDK restart and Go interoperability, and DynamoDB Local SDK restart
  all passed at the same release source.
  [Candidate evidence](https://github.com/auenkr/cadence-rust/blob/238b0098c15149c63f4f8bd9a08fd4798312e80f/memory/evidence/v051-release-candidate/README.md)

## Publication

`master` fast-forwarded to the release source. The [Docker Hub publish run](https://github.com/auenkr/cadence-rust/actions/runs/48289866016)
was dispatched from that exact commit with `tag=v0.5.1`, `namespace=auenkr`,
and `push_latest=false`. Its packaged Go SDK checks on MySQL and DynamoDB
Local run before registry pushes. The five versioned image tags were absent
at preflight.

The publish run succeeded. The optimized image passed both packaged Go SDK
smokes before the registry push. Its embedded Rust executable checksums
matched the independent prepublication image build. The
[GitHub release](https://github.com/auenkr/cadence-rust/releases/tag/v0.5.1)
was published at 11:56:18 UTC. The annotated tag peels to the tested
source above.

| Versioned image | Image index digest | Linux amd64 manifest digest |
| --- | --- | --- |
| `auenkr/cadence-rust-frontend:v0.5.1` | `sha256:3afc8ed7e68c8dc9499a52acd838249d01fc605198ee8bc35a30885a41db59c9` | `sha256:4b4357466249fb2d3dd31d5f9a40150fa0f1385215e5c65e3e5e8a6633840b07` |
| `auenkr/cadence-rust-matching:v0.5.1` | `sha256:ce03eae3af46b19a77db49681eeebae7540c316ce60317d200164e816756f0b4` | `sha256:77267df5b57c0f2bb97eee9eeebcf1aea43077d8415ca6d6fa5094c055bb9b81` |
| `auenkr/cadence-rust-history:v0.5.1` | `sha256:3af08eb7cd49947eecdbe44f9ca4f883cbb92006f9deb4f45ead070c57d7dd05` | `sha256:90df1e7a5cee77b96fde0d7341608fc8bb699a645ca8dd04bb73835fc2e10b4f` |
| `auenkr/cadence-rust-worker:v0.5.1` | `sha256:50d609c77db5e4d44865fcaa8b5eb249cb0af0cca5b866d08d4523b2b5aa5329` | `sha256:bffbf6d49cbf2e3572af6516774d3972e2e65e88fdcaf3a9d2654ca2fc9057ca` |
| `auenkr/server:v0.5.1-auto-setup` | `sha256:799c018c584110f3cd041e3d8139271eaa132b3e71fa981e508583ea638c960d` | `sha256:106103bd60f616e23cdd865155dc95ca07e31b98ad0563e228439b8a31daf6a5` |

The registry index digests matched the publish logs. The Linux amd64
configuration of each image reported the tested source revision and
expected service selector. Registry alias digests matched preflight.

| Rust binary | SHA-256 |
| --- | --- |
| `cadence-server` | `cd7e1bc3d149a74089ca7a0b34847544a89868e8d848dbbccd50e01c64f4e052` |
| `cadence-history` | `ae463f6090b79200008ed4a514a1bb9eab84631213401155c9dedf28abb0795e` |
| `cadence-worker` | `3aca7e6dd20afcaace5755e5e6a077b0c396264bbef6852dac887946fb34b8cf` |

## Shipped binary footprint

The Linux amd64 all-in-one image manifest and configuration matched their
published SHA-256 digests. The binary file sizes come from the tar headers
of the corresponding OCI layers. The compressed sizes come from the
manifest's layer descriptors.

| Installed Rust executable | File bytes | Executable gzip -9 bytes | Compressed OCI layer bytes |
| --- | ---: | ---: | ---: |
| `/usr/local/bin/cadence-server-real` | 179,713,192 | 54,779,261 | 56,457,905 |
| `/usr/local/bin/cadence-history` | 189,658,696 | 58,086,942 | 59,856,141 |
| `/usr/local/bin/cadence-worker` | 137,343,192 | 43,139,051 | 44,497,272 |
| **Total** | **506,715,080** | **156,005,254** | **160,811,318** |

All compressed image layers total 264,052,793 bytes. This includes the
base image, installed Go tools, and configuration and schema files. The
checksum manifest adds another 320 compressed bytes to the executable
layers. The Go-tool-only layers account for 95,635,853 compressed bytes.
File size and layer size measure storage and transfer. Runtime memory is
measured separately in the low-end throughput comparison.

The hosted footprint job verified all three executable checksums. Its ELF
reports show 150,982,329 bytes in `.symtab` and `.strtab` across the three
files, or 29.8% of their raw size. This is the symbol footprint before
stripping. The stripped deliverable's size and behavior require the
packaging comparison.
[Published footprint artifact](https://github.com/auenkr/cadence-rust/actions/runs/48459743012/artifacts/16361205961)
