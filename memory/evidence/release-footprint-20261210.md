# Linux amd64 Cadence release footprint, 2026-12-10

## Upstream Go server executable

The upstream `ubercadence/server:v1.4.5` Linux amd64 manifest
`sha256:3c9d66dd9375c0468ccf634f4e2aa71444699016d387d7b676c9c53ce7432bd9`
ships one `usr/local/bin/cadence-server` executable for all four roles.
It is **162,836,456 bytes (155.29 MiB)** and has SHA-256
`e3d84dd64b6611ea55aba13ec84145b1b341a33d44c39361077baedc3bb5d136`.
This comes from the tar member size and contents in the registry layer
`sha256:6095653733ded97a232171383c4c48cc5dc30a3dbf62efe66adf8630f5af451b`.
The 64,392,041-byte compressed layer matched that digest. This comparison
uses shipped executable bytes, excluding base images, CLI utilities and
schema tools. The Go benchmark uses a different, source-pinned build.
[Upstream release](https://github.com/cadence-workflow/cadence/releases/tag/v1.4.5) ·
[Container tags](https://hub.docker.com/r/ubercadence/server/tags?name=v1.4.5)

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

## Same-source full-feature release result

The [paired release gate](https://github.com/auenkr/cadence-rust/actions/runs/48459743012)
passed at `0eb6aff4cde63b9a6478ea4b8e42b7b96aef2ae8`. Both variants used
the same build and the same pinned image as the source of Go tools and
configuration. The second build reused the link output in BuildKit and
stripped it in the packaging stage. The checksum verification passed
inside both images. Every loaded ELF section matched in address, size,
flags and bytes, including unwind and exception tables. Go tool hashes
matched the control and the published release.

| Executable | Full control bytes | Full stripped bytes | Full control gzip -9 bytes | Full stripped gzip -9 bytes |
| --- | ---: | ---: | ---: | ---: |
| Frontend/Matching | 179,717,288 | 126,091,256 | 54,779,136 | 44,775,570 |
| History | 189,658,696 | 131,982,456 | 58,087,805 | 47,219,381 |
| Worker | 137,343,192 | 97,662,680 | 43,140,438 | 35,481,071 |

| Distribution metric | Full control | Full stripped | Reduction |
| --- | ---: | ---: | ---: |
| Raw Rust executables | 506,719,176 | 355,736,392 | 29.8% |
| Rust-only tar.gz | 156,013,955 | 127,484,144 | 18.3% |
| Rust-only OCI layers | 167,685,520 | 136,848,888 | 18.4% |
| Go tooling OCI layers | 97,826,457 | 97,826,457 | 0% |
| Full local OCI layer total | 273,412,484 | 242,575,856 | 11.3% |

The MySQL prototype saves another **17,161,926 bytes (13.5%)** of Rust tar.gz
and **18,482,595 bytes (13.5%)** of Rust-only local OCI layers relative to the
full stripped build. The prototype uses the same Rust source, release profile,
and Go tooling, with DynamoDB disabled. Its separate hosted runner and narrow
MySQL smoke leave its performance and other backend behavior unqualified.

All three stripped executables returned help successfully on Debian Bookworm.
The Alpine image completed Go SDK workflows on MySQL and DynamoDB Local.
The same-runner MySQL echo comparison used 6,000 measured workflows per
arm, 100 warmups, c16, 1,024-byte payloads and a fresh database each time.
Identical limits applied to the Rust server container and MySQL container
in all four samples, at 1.5 CPUs and 1,800 MiB each. The runner was an Intel
Xeon 6975P-C.

| Run order | Successful | Errors | Workflows/s | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Full control | 6,000 | 0 | 47.19 | 485.72 | 524.18 |
| Full stripped | 6,000 | 0 | 47.30 | 482.98 | 535.80 |
| Full stripped | 6,000 | 0 | 45.94 | 493.43 | 536.28 |
| Full control | 6,000 | 0 | 47.93 | 479.01 | 508.69 |

Across the two replicates per variant, stripped throughput averaged 2.0%
lower and p99 averaged 3.8% higher. Individual comparisons vary and the
mapped code is identical. This sample provides limited precision for
runtime differences. Post-readiness process RSS samples overlap across
arms, with individual per-service readings in the evidence. Symbol
sections do not occupy mapped process memory.

[Control sizes and hashes](release-footprint-20261210/paired/control/sizes.json)
· [Stripped sizes and hashes](release-footprint-20261210/paired/stripped/sizes.json)
· [Packaged Rust SHA-256](release-footprint-20261210/paired/stripped/release-binary.sha256)
· [Go SDK, benchmark and RSS data](release-footprint-20261210/paired/)

## Integration validation

Fresh workspace runs on the packaging and capacity branches stalled at the
MongoDB lazy-connect unit test. The fixture now drops its client normally
after checking database validation and client construction. The explicit
driver shutdown path in production retains its existing behavior.
[Focused fresh CI](https://github.com/auenkr/cadence-rust/actions/runs/48466423082)
passed formatting, Clippy, and 526 persistence tests at
`1fd4c808b3f6117996f16f0db0117470f7e09f6a`.

The packaging change and test fix are staged with the `evals/` move.
[Combined fresh workspace and DynamoDB Local CI](https://github.com/auenkr/cadence-rust/actions/runs/48467264550)
passed at `182e66636807179096b6484c9889f017883ce9e5` with 4,092 tests
passed, zero failed, and 47 ignored. DynamoDB Local write/read and recovery
also passed. The fixture hashes were
`ede6d825afce1f2f21eab2ae291251a37ee9f596c494960ca95daf16d0c6a3a3`
for persistence and `c1d1450294999641aa8c7314a0880872337a81b91007c4f6ef1706e518cb7108`
for staging. [DynamoDB artifact](https://github.com/auenkr/cadence-rust/actions/runs/48467264550/artifacts/16365549577)

[Fresh profiler CI](https://github.com/auenkr/cadence-rust/actions/runs/48469109892)
passed at `e34b975d2`, including the jemalloc profiler, both profiler
features built together, the System-profiler test, and normal server Clippy
and tests. The
[ThinLTO comparison](https://github.com/auenkr/cadence-rust/actions/runs/48466706243)
is independent and compares equally stripped full-feature release builds.
