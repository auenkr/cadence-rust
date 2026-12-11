# Cadence performance closeout

The user accepted the measured performance. The tested standard source
is `e092ede11a15be34d673b1fe82f06595ab3ed7c9`, Rust tree
`2f9ff9347f9490ebfccb294c7ce3fcbc1f46c127`. It includes the bounded
Matching-to-History gRPC pool. The pool improved median throughput in
the controlled SQLite pairs by 7.12% for echo and 10.47% for ten
activities. Median server CPU per successful workflow fell 7.82% and
12.71%. One echo pair had an 11% p99 regression. The optional compact
SQLite package uses the same pool and a SQLite-only build.
[Pool benchmark and compatibility evidence](matching-history-peer-pool.md)

The original research target was 3,899 durable SDK echoes/s on two
server CPUs, 100× the frozen 38.99/s baseline. No retained deployment
demonstrated that throughput. Synthetic replays and tmpfs experiments
were used to attribute costs.

## Go versus Rust on MySQL

The first Go/Rust benchmark dispatch hit the 75-minute limit while
compiling with a fresh release target. The retry reused the three
standard release executables that passed the Docker restart and both
canaries. It derived the cache key from the Rust, Go and overlay trees
and checked each cached file against the canary's SHA-256 manifest before
assembling the image. The retry changed only CI setup.
[First attempt](https://github.com/auenkr/cadence-rust/actions/runs/48727283624) ·
[Retry commit](https://github.com/auenkr/cadence-rust/commit/3869084aa01c6ef46fbfb0bdca76b1764a5f28a8)

The final same-runner test used an AMD EPYC 9V45 runner. The server
and MySQL shared two logical CPUs on one physical core. The original
Go SDK ran on the other two logical CPUs. Both concurrency-32 echo
cells used 1 KiB payloads and completed all 1,200 measured workflows.

| Server implementation | Workflows/s | p99 |
| --- | ---: | ---: |
| Go/MySQL | 42.14 | 1,239 ms |
| Rust/MySQL | 67.55 | 669 ms |

Rust delivered **1.60×** the throughput and **46.0% lower p99** in
these cells. At 27 scheduled starts/s, two client shards completed
all 2,160 paced workflows across shared and separate queues with zero
SDK failures or drops and at most 1.075 ms p99 generator lag.
[Final run](https://github.com/auenkr/cadence-rust/actions/runs/48737041101) ·
[Verified artifact](https://github.com/auenkr/cadence-rust/actions/runs/48737041101/artifacts/16498331129) ·
[Archived results](performance-closeout-sdk-20261211.json)

The ZIP SHA-256 was
`1a2c05d85549cb19772008ee4088badeb68cf220e1e407324b9b5efeae625c4f`.
The Go server SHA-256
`62018e9ee0ab8ad472a2540823d14cfe17ba592f427c7d636832c73b9e8813d1`
matched the footprint study. The frozen Go SDK driver SHA-256 was
`5f8ea26dbcd3bb69433f6f078d379af5c5a645ac389f145bfb2572ada617b26e`.
All three Rust hashes matched the Docker drop-in release hashes below.

## Compact deployment benchmark

The second attempt of the frozen comparison used four alternating pairs
on one AMD EPYC 7763 runner, two server logical CPUs, separate SDK CPUs,
the unchanged Go SDK, and concurrency 128. All 48,000 measured echoes
completed with zero errors. The matched comparison includes the move
from MySQL to disk-backed SQLite.

| Pair | Frozen Rust/MySQL echoes/s | Compact Rust/SQLite echoes/s | Compact/frozen |
| --- | ---: | ---: | ---: |
| 1 | 41.00 | 107.12 | 2.613× |
| 2 | 42.46 | 104.73 | 2.467× |
| 3 | 43.09 | 108.90 | 2.527× |
| 4 | 42.14 | 108.81 | 2.582× |

Median paired throughput was **2.555×**. Server CPU per completion fell
65.85%, sampled peak deployment memory fell 71.47%, and p99 fell
46.66%. Compact peak memory ranged from 361 to 369 MiB. The earlier
Intel replay delivered 2.025× under the same protocol. These compare
complete deployments including the persistence backend.
[Second attempt](https://github.com/auenkr/cadence-rust/actions/runs/48673832392/attempts/2) ·
[Verified raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48673832392/artifacts/16494513234) ·
[First attempt and protocol](matching-history-peer-pool.md)

Benchmark source: `a4b4975f9b406a81969357df2aa4acd5ce1c23d3`.
Artifact ZIP SHA-256:
`20911a242479d2cd963fff0ee7dbf434611fa99a0f131df14e4b5970aaa7fcf0`.
The compact ELF and tar.xz digests matched the qualified package.

## Linux amd64 server executable size

| Deployment | Installed MiB | Server tar.xz MiB |
| --- | ---: | ---: |
| Pinned Go server | 157.51 | 50.59 |
| Published Rust v0.5.1, full feature | 483.24 | 91.21 |
| Qualified Rust compact SQLite with the pool | 44.52 | 13.53 |

The compact package counts one static ELF (46,683,920 bytes) shared by
three launch names for four Rust service roles. The tar.xz is 14,190,520
bytes. The archive SHA-256 is
`ddb2a2a2b79402155fc08711d121ddb5def08837a25e64310d981c367cc45222`. These figures exclude CLI, schema tools and configuration.
The compact archive uses the Go-compatible SQLite schema. The full
v0.5.1 size is for the three published server executables. The archive
comparison uses identical tar metadata and xz settings.
[Go footprint](https://github.com/auenkr/cadence-rust/actions/runs/48666427879) ·
[Published Rust footprint](compact-package-baseline-20261210/README.md) ·
[Compact package run](https://github.com/auenkr/cadence-rust/actions/runs/48669912655) ·
[Compact archive](https://github.com/auenkr/cadence-rust/actions/runs/48669912655/artifacts/16469650021)

Compact package source is `cbfaef1cf53faf18afbe0e02f02fd96ea7f29921`.
The pinned packaging workflow can be rerun on GitHub Actions with
`gh run rerun 48669912655 --repo auenkr/cadence-rust`. Native recovery
verified the same compact ELF across all four processes, preserved both
SQLite database inodes and WAL mode after SIGKILL, resumed the original
signal-counter workflow, and then ran 20 fresh Go SDK echoes.
[Exact ELF and archive hashes](matching-history-peer-pool.md) ·
[Native recovery](https://github.com/auenkr/cadence-rust/actions/runs/48669912655/artifacts/16469086411)

The tool-free archive contains `cadence-server-real` and its
`cadence-history` and `cadence-worker` hard links. It requires the
SQLite configuration and initialized workflow and visibility schemas.
The pinned [packaging workflow](https://github.com/auenkr/cadence-rust/blob/cbfaef1cf53faf18afbe0e02f02fd96ea7f29921/.github/workflows/compact-relr.yml)
contains the image, schema-tool, and standalone launch setup. The exact
archive also reached **191.01 echoes/s** in a separate same-runner
compact SQLite pool comparison on an Intel Xeon 6975P-C.
[Compact pool comparison](https://github.com/auenkr/cadence-rust/actions/runs/48670083508)

## Experiments archived

Tuned compact LLVM PGO saved about 24–25% server CPU in its eight
paired runs. Its archive grew 19.13% and one activity p99 rose 37.2%.
Inline History mutations changed when a blocking persistence operation
could return relative to the transport deadline. The completed
28,000-workflow replay showed small and inconsistent CPU gains. Both
experiments remain archived.
[Tuned PGO evidence](compact-llvm-pgo-sizing-20261211.md) ·
[Inline continuation evidence](history-inline-continuation-20261211.md)

## Final validation

The mixed-service builds and SQLite upgrade below use the standard
runtime source at the top of this report. The ZIP digests and Rust
binary identities come from verified Actions artifacts.

| Check | Conclusion | Evidence |
| --- | --- | --- |
| Fresh workspace | Passed formatting, uncached Clippy, 4,094 workspace tests, and one separate Worker SQL queue test. Zero failed and 45 ignored. | [Run](https://github.com/auenkr/cadence-rust/actions/runs/48727283520) · [Artifact](https://github.com/auenkr/cadence-rust/actions/runs/48727283520/artifacts/16494237830) |
| Matching with Go Frontend, History and Worker on MySQL | Passed. The queued activity survived SIGKILL, advanced the range from 1 to 2 and closed exactly once. | [Run](https://github.com/auenkr/cadence-rust/actions/runs/48727391765) · [Artifact](https://github.com/auenkr/cadence-rust/actions/runs/48727391765/artifacts/16493695985) |
| Frontend with Go Matching, History and Worker on MySQL | Passed all 299 steps, including SDK child workflow, backfill, API coverage and IPv6 gRPC. | [Run](https://github.com/auenkr/cadence-rust/actions/runs/48727483492) · [Artifact](https://github.com/auenkr/cadence-rust/actions/runs/48727483492/artifacts/16494260709) |
| History with Go Frontend, Matching and Worker on MySQL | Passed five SDK carry and recovery scenarios, including SIGKILL, SIGTERM, MySQL restart and socket-to-TCP fallback. | [Run](https://github.com/auenkr/cadence-rust/actions/runs/48727391801) · [Artifact](https://github.com/auenkr/cadence-rust/actions/runs/48727391801/artifacts/16493688253) |
| All-Rust SQLite SDK samples and v0.5.0 upgrade | Passed. The original signal-counter run progressed after its database was reopened. | [Run](https://github.com/auenkr/cadence-rust/actions/runs/48727283463) · [Artifact](https://github.com/auenkr/cadence-rust/actions/runs/48727283463/artifacts/16492927565) |
| Docker drop-in and mid-run restart with Go History | Passed the SDK samples and restart check on MySQL with Rust Frontend, Matching, and Worker. | [Run](https://github.com/auenkr/cadence-rust/actions/runs/48727392107) · [Artifact](https://github.com/auenkr/cadence-rust/actions/runs/48727392107/artifacts/16495288857) |
| Rust Worker with Go Frontend, Matching and History | Passed the Go baseline and Rust Worker-only SIGKILL recovery lane. This run used docs-only successor `c074ecea033c43eac68af528ff979bf0d0667414` with the identical runtime, Go and overlay trees. | [Run](https://github.com/auenkr/cadence-rust/actions/runs/48727663084) · [Artifact](https://github.com/auenkr/cadence-rust/actions/runs/48727663084/artifacts/16497167141) |
| Standard MySQL Go SDK canary | Passed. Both Go and all-Rust images completed 21 sanity workflows with zero non-completed sanity workflows. | [Run](https://github.com/auenkr/cadence-rust/actions/runs/48727283477) |
| Advanced MySQL Go SDK canary | Passed on Rust with zero failures in the required sanity, search attribute, batch, history archival and visibility archival cases. The Go control passed with one visibility archival timeout and its parent sanity failure under the existing flake allowance. | [Run](https://github.com/auenkr/cadence-rust/actions/runs/48727283737) · [Rust artifact](https://github.com/auenkr/cadence-rust/actions/runs/48727283737/artifacts/16496982514) |

| Run | Rust executable SHA-256 | Artifact ZIP SHA-256 |
| --- | --- | --- |
| Matching mixed | `f183a98d956c86636d5ceb1f7183bb64c8d03e46448314ce912d764d54613998` | `a97be6cc2e6cddabaab99e273e93fa4c8576909e6e56ca884a05cb6ba3b0b5de` |
| Frontend mixed | `bc8c8f612342fdbec671f3a293dff4804f7505b77d8e34df5d85a4745d7cd0ef` | `7448b95af6af3e5aab24f6aac2e64660a2757c86ece4f28eec9b03165ed67c1f` |
| History mixed | `018a7570a023f7ea84f65f50e14e3d80a6d617a402d7619625edf30832b0714f` | `4cad85142587e27585d970d2677c05d46d9c2367ac414f0bc9df779d6caf4df1` |
| SQLite upgrade | Server `4e2c5d3fd4cfe72c6c8a8f8a5aec9707c92c6cacbd61a7a0b5ecb6dd065435ac`, History `203e4e9eb48d4289c2e19e212a44b48577546c2343b19b081c98be453e3c16b7`, Worker `a829b90988ca39db263727400f10c8745e02eded5ba5b1ccf9b48bb254b2663b` | `6214219d492164de84baa3c4811e043807a0fba8d38d2303d203583f13a05a34` |
| Docker drop-in | Server `f9c1feb8c929f751c77611dd85eee7f21f9dba57914c250207996b06d8dc3eae`, History `664cf34df0b72c9b29f84b8c20302381509415cdeaa641a05afec3556a635f82`, Worker `28b7cec2ecaf94e38545e794745feb3645629f773f2444abd5843b965b17e089` | `a6c99c60ace2077c59d4cc3e2096d68f400b2c0b3e240385e7692a2800d10f63` |
| Worker-only recovery | `c4e3963201deee464d611b3d4384ddda24c1b7bc2e193425182c9cc3ff1e67c4` | `bd01e615767135880e174d2e31a73ccb361b8754102f0ff61c92f0e8d4714c2f` |

The standard and advanced Rust canary executable hashes match the Docker drop-in
release hashes. Workspace evidence ZIP SHA-256 is
`43c80ec4998cfd6dc16ce964027756c73bdf1536bafa2e60f118b02aeb07de36`.

## Follow-up package experiments

The smaller rustls package evaluated at
`1ce78b5c00d24b274110abe2758ef1850697cbb4` measured **39.76 MiB
installed and 12.19 MiB compressed**, 10.70% and 9.95% below the
qualified compact package. The two-CPU benchmark completed 60,000
workflows and measured median throughput changes of −0.58% for echo
and +4.24% for ten activities. One echo pair had 49.75% higher p99.
Compact package recovery and fresh workspace Clippy and tests passed.
[Package and recovery](https://github.com/auenkr/cadence-rust/actions/runs/48746950259) ·
[SDK benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48750196050) ·
[Workspace](https://github.com/auenkr/cadence-rust/actions/runs/48751418494)

The [extended Frontend HTTPS gate](https://github.com/auenkr/cadence-rust/actions/runs/48792944019)
passed at `3a031b9b1daebd65f4f7d856483645ae9f776765`. Both sealed
packages fetched JWKS via direct TLS 1.2 and 1.3 and via TLS 1.2 over a
configured HTTP CONNECT proxy. `NO_PROXY` bypassed the proxy. Both
packages rejected the untrusted CA, including through the proxy, and
rejected a hostname mismatch before sending an HTTP request. The
successful Frontends matched their sealed ELF digests. The test
covered Frontend JWKS startup. Cloud archival and live provider
compatibility remain unverified. The smaller package remains an
evaluation.
[Gate logs and digests](https://github.com/auenkr/cadence-rust/actions/runs/48792944019/artifacts/16524879627) ·
[Package measurements](https://github.com/auenkr/cadence-rust/blob/7b4027291/memory/evidence/compact-native-roots-rustls-20261211.md)

The allocator and machine outlining comparisons each completed 60,000
durable workflows with zero SDK errors. Musl malloc reduced peak sampled
memory by 6–8% and reduced throughput by 16–18% at the median.
Machine outlining reduced median throughput by 18–22% and increased
compressed size by 11.86%. Both remain evaluations.
[Allocator](https://github.com/auenkr/cadence-rust/actions/runs/48787180931) ·
[Machine outlining](https://github.com/auenkr/cadence-rust/actions/runs/48787739898)


The lazy Schedule dispatch follow-up passed four matched-rate pairs
per workload at 40 echo and 20 ten-activity starts/s. All 23,200
workflows completed and all 128 live executable checks matched the
sealed packages. Median stack CPU per completion changed +0.27% for
echo and −0.37% for ten activities. Median p99 changed +0.96% and
−0.28%, respectively. One ten-activity pair saw p99 rise 31.27%.
The patch stays on its evaluation branch. Its workspace, Frontend
with original Go peers, and compact SIGKILL recovery gates passed.
[Matched-rate run](https://github.com/auenkr/cadence-rust/actions/runs/48792509346) ·
[Echo measurements](compact-lazy-schedule-paced-20261211/echo.json) ·
[Ten-activity measurements](compact-lazy-schedule-paced-20261211/activities.json) ·
[Workspace](https://github.com/auenkr/cadence-rust/actions/runs/48787278353) ·
[Go peers](https://github.com/auenkr/cadence-rust/actions/runs/48787278428) ·
[Compact recovery](https://github.com/auenkr/cadence-rust/actions/runs/48785911112)

## Capacity evaluation

The fixed-arrival SDK harness passed its hosted Python and Go tests,
formatting, vet, and builds at `7c5a271b6a8fd0560236f65d4b2199697fc1379d`.
The dedicated harness test ran without a server. The live MySQL closeout
verified separate client shards and arrival accounting at 27 starts/s.
[Harness CI](https://github.com/auenkr/cadence-rust/actions/runs/48715345552) ·
[Client sizing and launch protocol](sdk-client-capacity-20261210.md)

The live History diagnostic completed 5,600 SDK workflows using a
process-local substitute for History shard, execution, and task rows.
Even its fastest echo cell reached 181.41/s and took 9.10 CPU-ms per
completion. The compact deployment above keeps durable execution rows.
[Live diagnostic](https://github.com/auenkr/cadence-rust/actions/runs/48759297646) ·
[Diagnostic report](https://github.com/auenkr/cadence-rust/blob/a3dfcaa3f2be45111621d9d622237ae0271cadc4/memory/evidence/live-history-execution-storage-20261211.md)
