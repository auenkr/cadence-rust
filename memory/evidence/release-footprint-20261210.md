# Linux amd64 Cadence release footprint, 2026-12-10

## Published v0.5.1 baseline

The [published measurement job](https://github.com/auenkr/cadence-rust/actions/runs/48459743012)
passed on standard Ubuntu at source
`0eb6aff4cde63b9a6478ea4b8e42b7b96aef2ae8`. The measurement pulled
`docker.io/auenkr/server@sha256:106103bd60f616e23cdd865155dc95ca07e31b98ad0563e228439b8a31daf6a5`,
checked the manifest digest, Linux amd64 config, and release revision
`a66533a4959aaade2a209ef8a8789b04c36be6a8`, then independently hashed the
three ELF files against the image's embedded hashes and the checksums
recorded before publication. [Published release provenance](../release-v0.5.1-20261209.md)

| Rust executable | Raw bytes | gzip -9 bytes | Registry layer bytes |
| --- | ---: | ---: | ---: |
| Frontend/Matching (`cadence-server-real`) | 179,713,192 | 54,779,261 | 56,457,905 |
| History (`cadence-history`) | 189,658,696 | 58,086,942 | 59,856,141 |
| Worker (`cadence-worker`) | 137,343,192 | 43,139,051 | 44,497,272 |
| **Total Rust ELF files** | **506,715,080** | **156,005,254** | **160,811,318** |

The deterministic three-file Rust tar.gz is **156,010,941 bytes**.
The exact registry manifest lists **264,052,793 layer bytes** including
**160,811,638 Rust-only bytes** (including the 320-byte checksum layer),
**95,635,853 Go-tool bytes** and **7,605,302 remaining bytes**. The
deterministic four-file tooling tar.gz is **94,187,620 bytes**. Executable
and package gzip use level 9 and zero timestamps. OCI byte counts sum
compressed manifest layer sizes and describe transfers to an empty cache.
Downloads for per-service tags can share layers.

| ELF section bytes | Frontend/Matching | History | Worker |
| --- | ---: | ---: | ---: |
| .text | 90,082,839 | 93,926,007 | 68,313,735 |
| .rodata | 5,587,124 | 5,748,500 | 5,052,324 |
| .eh_frame + .eh_frame_hdr + .gcc_except_table | 21,506,148 | 22,891,096 | 16,186,040 |
| .rela.dyn | 4,683,648 | 4,985,256 | 4,152,936 |
| .symtab + .strtab | 53,625,880 | 57,676,089 | 39,680,360 |

The ordinary symbol and string tables alone occupy **150,982,329 bytes**
(29.8% of the combined file sizes). The largest mapped groups are code and
unwind/exception tables. Large named symbols include the AES-GCM routines
from both statically linked OpenSSL and AWS-LC, Frontend remote gRPC
monomorphizations, and the AWS SDK's JMESPath runtime. The large jemalloc
arena map appears in BSS, which reserves zero-initialized virtual space and
does not add its symbol size to the file. Individual symbol names show
examples and can alias addresses. The measured feature-graph build
isolates the byte cost of DynamoDB and its exclusive dependencies.

[Exact published measurements](release-footprint-20261210/published/sizes.json)
· [ELF hashes](release-footprint-20261210/published/release-binary.sha256)
· [Largest named symbols](release-footprint-20261210/published/symbols.txt)

## Candidate validation

Implementation commit `f7352eefc` adds post-link stripping to the publish
build and computes SHA-256 on the packaged binaries. The full build keeps
LTO off, 16 codegen units and all v0.5.1 features, including DynamoDB.
Profiling flags and ordinary development builds keep their symbol tables.
Distribution backtraces can lose function names after stripping.
The release workspace settings and panic/recovery paths are unchanged.

- [Same-runner full control vs stripped build, ELF check, Debian CLI probe, Alpine SDK smoke and MySQL A/B/B/A workload](https://github.com/auenkr/cadence-rust/actions/runs/48459743012) at `0eb6aff4cde63b9a6478ea4b8e42b7b96aef2ae8`.
- [Fresh uncached workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48459742352) at `0eb6aff4cde63b9a6478ea4b8e42b7b96aef2ae8`.
- [Experimental MySQL package with DynamoDB excluded](https://github.com/auenkr/cadence-rust/actions/runs/48460081470) at `418bfe383`. Its build differs from the stripped full package by the existing opt-in DynamoDB feature set and capability metadata. The experimental image stays within the CI job.

## MySQL-qualified prototype

The [separate prototype run](https://github.com/auenkr/cadence-rust/actions/runs/48460081470)
passed at `418bfe3832cf9743513aa1ecb208f4cd953f46c1`. The image identifies
itself as MySQL-qualified and declares DynamoDB disabled in its OCI
metadata. The existing Go SDK completed the packaged MySQL echo workflow
with zero failures. All four Rust processes were present. Startup RSS
samples in KiB after domain readiness were 63,168 Frontend, 61,296 Matching,
50,540 History, and 94,896 Worker.

| Rust executable | Raw bytes | gzip -9 bytes |
| --- | ---: | ---: |
| Frontend/Matching | 110,063,736 | 38,983,889 |
| History | 115,225,816 | 41,207,358 |
| Worker | 82,822,360 | 30,130,867 |

The three-file Rust tar.gz is **110,322,218 bytes**. The local OCI export
contains **118,366,293 Rust-only layer bytes** and **97,826,460 Go-tool layer bytes**.
Every Go executable hash matches the published image. Local OCI exports and
the registry use different compressions, so the same-profile comparison
uses the local control and candidate exports.

The Cargo normal-dependency graph found 30 packages exclusive to the
full build. These include DynamoDB, SSO, SSO OIDC, STS, Smithy, and the
SigV4 stack. AWS-LC stays in the prototype through shared dependencies.
The graph establishes which features change and the binary comparison
measures their combined cost, including codegen changes.

[Exact package data](release-footprint-20261210/mysql-experimental/sizes.json)
· [Binary hashes](release-footprint-20261210/mysql-experimental/release-binary.sha256)
· [Capability labels](release-footprint-20261210/mysql-experimental/capabilities.json)
· [Full-only Cargo packages](release-footprint-20261210/mysql-experimental/full-only.txt)
