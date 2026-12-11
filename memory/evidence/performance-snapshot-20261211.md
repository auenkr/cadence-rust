# Saved Cadence performance snapshot

The validated standard runtime is saved at
[`ad7dcd992e8d026671d82ea327d85c266e4ef895`](https://github.com/auenkr/cadence-rust/commit/ad7dcd992e8d026671d82ea327d85c266e4ef895)
on `t3/validated-performance-20261211`. The snapshot was pushed
before dispatching the benchmark. Its Rust tree
`2f9ff9347f9490ebfccb294c7ce3fcbc1f46c127`, Go revision
`1942827eba428917911824b8b701d0ff9861fb73`, and overlay tree
`1d104a2efe6ef478c8a9d0f5e9844d57e3195d9d` match the
[passing release closeout](performance-closeout-20261211.md).
The snapshot pins the standard benchmark to the SHA-256-verified
Rust executables from the passing Docker and SDK canary checks.

All nine snapshot workflows and the sealed compact replay concluded
success. Each snapshot run reported the saved commit SHA.

| Check | Passing run |
| --- | --- |
| Fresh workspace formatting, Clippy, and tests | [48796214829](https://github.com/auenkr/cadence-rust/actions/runs/48796214829) |
| Fixed-arrival SDK evaluation harness | [48796215464](https://github.com/auenkr/cadence-rust/actions/runs/48796215464) |
| SQLite SDK and v0.5.0 recovery | [48796214876](https://github.com/auenkr/cadence-rust/actions/runs/48796214876) |
| MySQL Docker drop-in, restart, and both Go SDK canaries | [48796215296](https://github.com/auenkr/cadence-rust/actions/runs/48796215296) |
| Rust Matching with original Go peers | [48796311610](https://github.com/auenkr/cadence-rust/actions/runs/48796311610) |
| Rust Frontend with original Go peers | [48796311543](https://github.com/auenkr/cadence-rust/actions/runs/48796311543) |
| Rust History with original Go peers and MySQL restart | [48796311553](https://github.com/auenkr/cadence-rust/actions/runs/48796311553) |
| Rust Worker with original Go peers and SIGKILL recovery | [48796311621](https://github.com/auenkr/cadence-rust/actions/runs/48796311621) |
| Standard Go/Rust MySQL SDK benchmark | [48796215048](https://github.com/auenkr/cadence-rust/actions/runs/48796215048) |

The compact replay uses the separately qualified Linux amd64 SQLite
archive at `cbfaef1cf53faf18afbe0e02f02fd96ea7f29921`, SHA-256
`ddb2a2a2b79402155fc08711d121ddb5def08837a25e64310d981c367cc45222`.
The replay is the third attempt of the pinned benchmark workflow at
`a4b4975f9b406a81969357df2aa4acd5ce1c23d3`. It compares that archive
with the frozen Rust/MySQL control on two server logical CPUs.
[Compact benchmark replay](https://github.com/auenkr/cadence-rust/actions/runs/48673832392/attempts/3)

## Verified evaluation evidence

The SDK harness passed its four Python tests, Go vet, tagged Go tests
and both driver builds. The artifact identified the saved snapshot and
Go 1.26.2. The harness build's frozen driver SHA-256 was
`874c3961d6038fc9015d69b2aafe7ace6e03a016e983e9e36e28c06d76bf2e9d`.
[Harness artifact](https://github.com/auenkr/cadence-rust/actions/runs/48796215464/artifacts/16527832157)

| Evaluation artifact | Rust executable SHA-256 | Artifact ZIP SHA-256 |
| --- | --- | --- |
| [Matching with Go peers](https://github.com/auenkr/cadence-rust/actions/runs/48796311610/artifacts/16529196233) | `f183a98d956c86636d5ceb1f7183bb64c8d03e46448314ce912d764d54613998` | `c74225e602db6e1b4124928d1feae3a7b81ecc27292b25cc229c3c0952bf7e19` |
| [History with Go peers](https://github.com/auenkr/cadence-rust/actions/runs/48796311553/artifacts/16529236119) | `a698e530b5ade22491d2812b47bae3ae8fe2a7086ac632c8fe3ef8691e81e0ba` | `8ff7c8cba9b4c6ad9d2171554ed3cce8c1831556d520e7068d066e38fd5fb257` |
| [Frontend with Go peers](https://github.com/auenkr/cadence-rust/actions/runs/48796311543/artifacts/16528409403) | `bc8c8f612342fdbec671f3a293dff4804f7505b77d8e34df5d85a4745d7cd0ef` | `99c632ad72b54b343d36e6592133f0ca004f1f0985ae812e6513b97eb74460da` |
| [SQLite SDK and upgrade](https://github.com/auenkr/cadence-rust/actions/runs/48796214876/artifacts/16527883628) | Server `4e2c5d3fd4cfe72c6c8a8f8a5aec9707c92c6cacbd61a7a0b5ecb6dd065435ac`, History `203e4e9eb48d4289c2e19e212a44b48577546c2343b19b081c98be453e3c16b7`, Worker `a829b90988ca39db263727400f10c8745e02eded5ba5b1ccf9b48bb254b2663b` | `2a045740d791630ac1450ed95975140fefb393a5c8a2363c01654df70a1affd1` |
| [Worker with Go peers](https://github.com/auenkr/cadence-rust/actions/runs/48796311621/artifacts/16537345920) | `c4e3963201deee464d611b3d4384ddda24c1b7bc2e193425182c9cc3ff1e67c4` | `e672e1af91fd732e1bf5f6938153fab8540b9d9beec90b0bf6574a44f9421602` |

Matching passed the MySQL restart and failure-recovery lane with only
Rust Matching instances. History passed all five SDK recovery phases,
including SIGKILL, SIGTERM, MySQL restart, socket fallback, and carry.
Frontend passed all 299 steps, including SDK child workflows, backfill,
API coverage, and IPv6 gRPC. The SQLite SDK samples passed and the
original signal-counter workflow advanced after reopening its v0.5.0
database. The Go baseline and Rust Worker arms both passed SIGKILL
recovery. The live Rust Worker matched the built SHA-256 before and
after restart.


Fresh workspace formatting, Clippy, and tests passed using
`/home/runner/work/_temp/cargo-target-final`. The workspace ran 4,094
passing tests, zero failures, and 45 ignored tests. Worker SQL
housekeeping and the live Go/Rust Matching metrics comparison passed.
[Workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48796214829/artifacts/16530055148),
ZIP SHA-256 `d16c8712aee002e8e556653cab89b17f36164c8a98548a0b4a169e69ad712dbd`.

All four standard and advanced canary jobs passed. The Rust standard
canary completed 21 sanity workflows with zero failures. The Rust
advanced canary accepted one visibility-archival failure and its
parent sanity failure under the existing flake allowance. The
standard and advanced Rust artifacts record the same three Rust
executable digests as the saved-snapshot MySQL benchmark.
[Standard canary](https://github.com/auenkr/cadence-rust/actions/runs/48796215296/artifacts/16529966868) ·
[Advanced canary](https://github.com/auenkr/cadence-rust/actions/runs/48796215296/artifacts/16530195070)


The MySQL Docker drop-in check passed the SDK samples and mid-run
restart with Rust Frontend, Matching, and Worker and Go History.
The packaged Rust executable digests match the standard benchmark
and the two Rust canary artifacts.
[Docker drop-in evidence](https://github.com/auenkr/cadence-rust/actions/runs/48796215296/artifacts/16534702413),
ZIP SHA-256 `ef34d3d7cb53746cdbee17793ba03f94736659b2208bb3d62f7f76d760a4cbbc`.

## Standard MySQL benchmark

The saved snapshot's [benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48796215048)
passed. On AMD EPYC 9V74, each deployment and MySQL shared two logical
threads on one physical core. The SDK ran on two other logical CPUs.
With the original SDK, concurrency 32, and 1 KiB echo payloads, Go
completed **29.38 workflows/s** and Rust **44.19 workflows/s**, a
**1.50× throughput** ratio. p95 fell from 1,800 to 1,260 ms and p99
from 1,986 to 1,946 ms. These values are from the matched cells on
this runner.

All three SDK driver modes completed 7,200 total measured workflows.
The fixed-arrival lanes completed 1,520 workflows at 19 starts/s across
both deployments and both queue policies, with zero errors or drops.
Worst generator p99 lag was 1.079 ms. The launcher verified runtime
image IDs and CPU affinity. The image hashes matched the three
standard Rust executables from the Docker/canary closeout. The
profiled driver's CPU counter covers the SDK process. The replay
did not collect server CPU or memory.

[Reduced measurements](performance-snapshot-standard-sdk-20261211.json) ·
[Verified artifact](https://github.com/auenkr/cadence-rust/actions/runs/48796215048/artifacts/16528627248),
ZIP SHA-256 `be37295e941a93a5f0a2efd13304dae66edf9f6cf7e16d4f4082773b2889977b`.

## Compact SQLite benchmark

The [sealed-package replay](https://github.com/auenkr/cadence-rust/actions/runs/48673832392/attempts/3)
passed all 48,000 measured 1 KiB echoes. Four alternating pairs ran
at concurrency 128 on an AMD EPYC 9V45, with two server logical CPUs,
separate SDK CPUs, and file-backed SQLite on ext4 NVMe. The frozen
Rust/MySQL control measured **64.24–65.24 workflows/s** and compact
Rust/SQLite measured **153.15–154.94 workflows/s**.

| Metric | Median paired change |
| --- | ---: |
| Full throughput | 2.379× |
| Middle-half throughput | 2.427× |
| Server CPU per successful workflow | −65.15% |
| Sampled peak deployment memory | −71.89% |
| p99 latency | −47.90% |

The compact deployment used 9.94–10.15 server CPU-ms per completion
and 360.05–366.98 MiB peak sampled memory. Its server-only package
was 44.52 MiB installed and 13.53 MiB compressed. All 64 live
executable checks matched their sealed binaries. All 16 SQLite
database checks reported WAL and eight checked MySQL settings
matched the control's durability policy. This comparison includes
the change from MySQL to SQLite. The original 3,899 durable SDK
completions/s target remains open.

[Reduced measurements](performance-snapshot-compact-sdk-20261211.json) ·
[Verified artifact](https://github.com/auenkr/cadence-rust/actions/runs/48673832392/artifacts/16529701109),
ZIP SHA-256 `442003fc2072bc1ef20223803d376b5ff69b1804cedbf283215f2df916a09eec`.
