# Co-located Frontend, Matching and History experiment

This branch starts at `554d5c72c97624ef1177c7bde60b9be6518b986c`.
The release comparison uses the original shared SQLite WAL, transaction
boundaries, task acknowledgment and shard fencing. The isolated branch
archives the full prototype for replay.

`CADENCE_COLOCATED_HISTORY=1` with `--services=frontend,matching,history`
uses the standalone History launcher. Its TChannel and gRPC listeners and
distinct Ringpop identity start before Frontend and Matching. The experimental
layout requires the advertised History TChannel endpoint as the only seed
and excludes the process-global OpenFeature registration. The launcher waits
for the History membership subscription and initial shard acquisition before
starting the other two roles. Frontend and Matching drain before History
unregisters typed dispatch and withdraws its membership on graceful shutdown.
Worker stays in a separate process.

`CADENCE_LOCAL_HISTORY=0` is the same-process gRPC control.
`CADENCE_LOCAL_HISTORY=1` can route six workflow RPCs to the same
`GrpcHistory` service and request-admission state as the network listener.
Frontend requires both discovered endpoints to match the registered History
member. Matching uses the normal named gRPC peer resolver and validates the
workflow's shard in History's ring. The real handler still checks ownership
and the persistence range. Configured History TLS, OAuth, an unresolved or
remote peer, a redirect, invalid native strings and oversized requests use
normal transport. A response that exceeds a codec limit returns an error
after the same handler execution. The code keeps Frontend's existing
serialization into the internal request types. Matching's eligible
byte-string requests use the generated typed UTF-8 bridge. Both remove
the protobuf byte stream, HTTP/2, socket work and channel scheduling for
the selected calls. Both retain the gRPC handler's detached mutation
tasks, including their existing write deadlines. History can report
per-method entry counters via SIGUSR1 outside the measured interval.

## Hosted dispatches

| Run | Head | Purpose | Conclusion |
| --- | --- | --- | --- |
| [48609143032](https://github.com/auenkr/cadence-rust/actions/runs/48609143032) | `9ae22e61c` | Co-launch checkpoint | Formatting failed before compilation |
| [48610036800](https://github.com/auenkr/cadence-rust/actions/runs/48610036800) | `b883569d6` | Hosted formatting patch | Passed and applied |
| [48610616907](https://github.com/auenkr/cadence-rust/actions/runs/48610616907) | `a4384688f` | Fresh workspace Clippy and tests | Clippy rejected a retry-function doc comment attached to a macro |
| [48610666119](https://github.com/auenkr/cadence-rust/actions/runs/48610666119) | `193a9887d` | First benchmark attempt | Cancelled when superseded by corrected Worker feature selection |
| [48610801730](https://github.com/auenkr/cadence-rust/actions/runs/48610801730) | `b680e4983` | Release paired workloads and same-file SIGKILL | Build, echo, activities and recovery passed. Overall run cancelled after the superseded profile job was stopped |
| [48610925485](https://github.com/auenkr/cadence-rust/actions/runs/48610925485) | `b680e4983` | Go History remote churn | Checkout treated the abbreviated SHA as a branch name |
| [48611178760](https://github.com/auenkr/cadence-rust/actions/runs/48611178760) | `b680e4983`, Rust `a4384688f` | Go History remote churn with full source SHA | 312 checks passed |
| [48612213689](https://github.com/auenkr/cadence-rust/actions/runs/48612213689) | `dc58086ed` | Fresh workspace retry after moving the doc comment | Passed |
| [48614410600](https://github.com/auenkr/cadence-rust/actions/runs/48614410600) | `b40b3105b`, Rust `dc58086ed` | Go History remote churn with live executable checks | 320 checks passed |
| [48619166785](https://github.com/auenkr/cadence-rust/actions/runs/48619166785) | `fe438a17d` | Thin-LTO diagnostic fallback | Cancelled after the release build completed |
| [48621237542](https://github.com/auenkr/cadence-rust/actions/runs/48621237542) | `fe438a17d`, binary `b680e4983` | CPU diagnostic with hosted perf preflight and immutable release binaries | Paired job and artifact passed. Overall run marked cancelled |
| [48622852740](https://github.com/auenkr/cadence-rust/actions/runs/48622852740) | `ed041f134`, binary `b680e4983` | Mixed local Rust and remote Go History | First two SDK phases passed. Harness sampled shard counts during transition and stopped before the Go restart |
| [48623019216](https://github.com/auenkr/cadence-rust/actions/runs/48623019216) | `6eea33ae1`, binary `b680e4983` | Replay with explicit profiler shutdown | Cancellation requested after the earlier profile artifact was verified |
| [48623868290](https://github.com/auenkr/cadence-rust/actions/runs/48623868290) | `56a70b504`, binary `b680e4983` | Mixed ownership replay after requiring full shard coverage | Passed all three SDK phases |

The release build and the first workspace run use Rust tree
`7671d08796bbdb5468118878519b7fd1114056a0`. The workspace retry moves
the retry function doc comment without changing executable code. The mixed gate
exercises the supported remote Go History route with the co-location
environment disabled. It does not qualify a single cluster containing both
a live local History owner and a live remote Go History owner.

The fresh workspace gate at `dc58086eda18692b9e1a6b5c1f96659476834ef6`
passed formatting, Clippy, and 4,093 tests across 59 suites (45 ignored,
zero failed). Clippy ran before the workspace tests and both exited 0.
The Go-schema Worker SQL queue check and the PostgreSQL pool wakeup check
also passed.
[Workspace logs, ZIP SHA-256 `b2cff56daccd257e7bf90c534512b948e63bcc54e938f71635c1a1f9ed2a0fb7`](https://github.com/auenkr/cadence-rust/actions/runs/48612213689/artifacts/16437703284)

The first completed mixed gate ran 1,172 SDK workflows during History
churn and passed all 312 checks. Its built Rust executable SHA-256 was
`66fc82afbeac1ef1bf86dd94c3ccde32e32fb644389f35a19374713d35dd6ebf`.
The repeat records live executable SHA-256s through `/proc` before and
after the SDK exercises Go History and Rust Frontend restart.
[Mixed artifact, ZIP SHA-256 `d8e5ed2b97f4b231a7fcf95da8d20a71f44cbc086258acbd6fac8f92747e8f61`](https://github.com/auenkr/cadence-rust/actions/runs/48611178760/artifacts/16435294833)

The repeat completed 1,616 SDK workflows during History churn, with 320
checks passed. All live Rust Frontend and Matching executables matched
the built SHA-256 above, including Frontend after restart. The live Go
History and Worker executable SHA-256 was
`5dadc428e25ca98a3c6bf8888581aaa24d74f832a344443dabc27fd7756f93b8`
before and after the second History restarted. The debug server built
before and after the doc-comment move was byte-identical.
[Live-hash mixed artifact, ZIP SHA-256 `d726904749e730d909db8a129d7470771365cd53b53c40de8eff9fc4a16835c2`](https://github.com/auenkr/cadence-rust/actions/runs/48614410600/artifacts/16439227230)

The immutable release artifact completed in 51 minutes on a public
standard Ubuntu runner. The co-located server SHA-256 is
`8c0435197f82ddffb9554e8778363f13c4d8e238c1333af2ce9d25ed2e3f511c`,
the Worker SHA-256 is
`6cd9982fc5d1a1178f848742186433153398fb2e76321db20bf07da60ab0628a`,
and the SDK driver SHA-256 is
`e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970`.
[Build evidence](https://github.com/auenkr/cadence-rust/actions/runs/48610801730/artifacts/16439299823) · [Immutable binary set, ZIP SHA-256 `9abefdedb390808e82423af4ce82e4f5cb7bb96edd1f5abf060a4662578f8795`](https://github.com/auenkr/cadence-rust/actions/runs/48610801730/artifacts/16441112153)

## Reproduction

Dispatch from the isolated `t3/frontend-history-colocation` branch at the
corresponding run head. The paired harness verifies the shared immutable
release artifact and hashes the live Cadence binaries in every cell.
Each workload uses two reverse-order pairs on one runner with two service
CPUs and separate SDK CPUs. Both arms use identical release binaries,
fresh disk-backed SQLite databases with Go-installed schemas, SDK
TChannel, c128, 1,024-byte payloads and sticky execution disabled. Echo
measures 6,000 workflows after 200 warmups. The ten-activity shape
measures 1,500 after 100 warmups. The diagnostic pair uses perf on the
same server binary, with raw CPU samples and context-switch counts.
The echo recovery fixture SIGKILLs both Rust processes, checks the same
two SQLite inodes and live executable hashes after restart, and verifies
replay of a signal queued for an existing SDK workflow.

```sh
gh workflow run local-history-benchmark.yml --ref t3/frontend-history-colocation
gh workflow run rust-ci.yml --ref t3/frontend-history-colocation -f clean_target=true
gh workflow run frontend-mixed-gate.yml --ref t3/frontend-history-colocation \
  -f rust_ref=a4384688fd702515d3b9014c01a2d9cd3af0e34b -f fresh=true \
  -f kafka=false -f database=mysql -f two_history=true -f outbound_transport=grpc
```

The prior split-process wire study measured about five Frontend-to-History
and two Matching-to-History calls per echo. Named History transport frames
accounted for about 0.47–0.50 stack CPU-ms per completed workflow. That
estimate excludes unattributed wakeups and overlaps with some shared HTTP/2
frames. Use the paired measurements to quantify the actual removed work.
[Stock three-role CPU and wire attribution](https://github.com/auenkr/cadence-rust/blob/1488a6744/memory/evidence/history-link-transport-20261210.md)

## Paired release results

Both paired workload jobs passed. Each pair uses two service CPUs and
the same loaded ELF in both cells. Echo ran on an AMD EPYC 9V74 and
ten activities on an AMD EPYC 7763. The four echo cells completed 24,000
measured SDK workflows and the four activity cells completed 6,000,
with zero errors, no cgroup CPU throttling and no OOM. Both stores
retained their on-disk inode, WAL mode and schema 0.1 within each cell.

| Workload | Pair | Full workflows/s, gRPC → typed | Middle-half workflows/s | p95 ms | p99 ms | Stack CPU-ms per completion | Peak cgroup MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Echo | 1 | 140.62 → 163.03 | 146.87 → 167.71 | 1,684 → 1,451 | 1,955 → 1,911 | 9.472 → 7.875 | 422.74 → 417.02 |
| Echo | 2 | 118.34 → 157.86 | 116.36 → 159.96 | 1,911 → 1,649 | 2,675 → 2,105 | 10.216 → 7.820 | 429.52 → 456.96 |
| Ten activities | 1 | 27.97 → 31.95 | 27.88 → 32.45 | 6,442 → 5,855 | 7,090 → 6,315 | 56.009 → 43.655 | 406.96 → 401.01 |
| Ten activities | 2 | 28.56 → 33.44 | 28.98 → 33.06 | 6,305 → 5,480 | 6,867 → 5,950 | 54.176 → 42.888 | 412.26 → 402.18 |

Median paired full throughput improved 24.67% for echo and 15.68%
for ten activities. Middle-half throughput improved 25.83% and 15.23%.
CPU per workflow fell 20.16% and 21.45%, respectively. Both the user
CPU component (−17.32% and −16.94%) and system CPU component (−25.77%
and −29.44%) fell. Median paired p99 fell 11.79% for echo and 12.14%
for ten activities. Echo peak memory changed +2.52% and the ten-activity
peak changed −1.95%.

| RPC | Echo typed calls per completed workflow | Ten-activity typed calls per completed workflow |
| --- | ---: | ---: |
| StartWorkflowExecution | 1.00 | 1.00 |
| RespondDecisionTaskCompleted | 2.00 | 7.41–7.45 |
| RespondActivityTaskCompleted | 1.00 | 10.00 |
| PollMutableState | 1.10 | 1.12 |
| RecordDecisionTaskStarted | 2.00 | 7.41–7.45 |
| RecordActivityTaskStarted | 0.061–0.072 | 4.52–4.57 |

Counter snapshots include successful warmups and SDK follow-up calls.
The most frequent Frontend-side call in the ten-activity workload was
activity completion. Matching provided two decision-start calls per echo,
with the optional activity-start path contributing relatively few.
The stock wire capture was consistent with this distribution.
[Echo artifact, ZIP SHA-256 `2e1e62d5373b5a423612c002923af27c047c7bfe1e5922549f712a12249d283d`](https://github.com/auenkr/cadence-rust/actions/runs/48610801730/artifacts/16442816094) · [Activities artifact, ZIP SHA-256 `1ed547384402f6ec0cdefe0cf07f949acf02475b67717a985a2361cadbb54188`](https://github.com/auenkr/cadence-rust/actions/runs/48610801730/artifacts/16440928976)

The echo gate passed SIGKILL and reopened both original SQLite files
with their inodes and WAL modes unchanged. The same live Cadence and
Worker SHA-256s were verified after restart. A previously queued signal
advanced the existing SDK workflow from one to two completed decisions.
The restarted cluster also finished 20 new echo workflows with zero
errors and exercised all six typed methods again.
[Recovery evidence](frontend-history-colocation-20261210/) · [Machine-readable paired results](frontend-history-colocation-20261210/paired.json)

The best observed throughput was 163.03 durable echoes per second,
about 4.18% of 3,899 workflows/s. The fastest typed stack CPU cost was
7.82 ms per workflow. At two fully occupied CPUs, the target permits
0.513 ms per completion, roughly one fifteenth of the measured typed
cost. Co-location removes a material cost across both shapes. Reaching
the target still requires larger reductions in per-workflow work.

## Profiled echo pair

The successful diagnostic job used an Intel Xeon 6975P-C, the same
release artifact and 2,000 completions per arm with zero SDK failures.
Stack CPU fell from 7.759 to 6.559 ms per completion. The shorter,
instrumented pair raised p95 from 891 to 1,113 ms and p99 from 956 to
1,152 ms. The release pairs above supply the replicated latency
measurements. Perf emitted addr2line warnings during symbolization and
produced usable function stacks and counters for both arms.
[Diagnostic artifact, ZIP SHA-256 `ba829013697bae23c288e207c4d80a032f13c9b2f9661589fc8255e6bb9ed3e1`](https://github.com/auenkr/cadence-rust/actions/runs/48621237542/artifacts/16444033150) · [Machine-readable profile](frontend-history-colocation-20261210/profile.json)

| Co-located server measurement | gRPC | Typed |
| --- | ---: | ---: |
| Task clock ms/completion | 7.247 | 6.240 |
| Inclusive HTTP/2 sample share | 27.67% | 15.34% |
| Inclusive protobuf codec sample share | 4.72% | 1.63% |
| Inclusive socket sample share | 5.66% | 3.59% |
| Inclusive scheduler/wakeup sample share | 8.91% | 9.23% |
| Context switches/completion | 110.05 | 105.75 |
| CPU migrations/completion | 16.77 | 18.39 |

HTTP/2 had the largest drop among these frame groups. Scaling the
inclusive shares by task clock gives about 1.05 ms/completion fewer
HTTP/2 frames, 0.24 ms fewer codec frames and 0.19 ms fewer socket
frames. The groups overlap. They include live traffic on other links
and cannot assign savings to an individual RPC or be summed. Context
switches fell 3.91%, while migrations rose 9.70%. The scheduler and
wakeup frame group was broad, so the profile does not isolate specific
wakeups. The call counters identify Frontend's two decision completions
and Matching's two decision starts as the most frequent bypassed echo
hops. They account for about four of seven local entries per echo.

## Mixed ownership and disposition

The passing mixed replay used the measured live Rust binaries, Go
source `1942827eba428917911824b8b701d0ff9861fb73` and live Go History
SHA-256 `713c0a1de793304b5cd51d0c667753809bab60bff3560faf4ef445b25feddb9c`
before and after SIGKILL. Rust and Go initially held 7 and 9 of the 16
shards, respectively. Rust acquired all 16 after the kill. After the
Go restart, the roles returned to a 7/9 split. Each phase completed 800
SDK echoes with zero failures. Frontend took the typed start path for
371, 800 and 347 of the 800 starts, respectively. Both SQLite inodes,
WAL modes and schema versions matched at the beginning and end.
[Mixed artifact, ZIP SHA-256 `bd7e200841925844e66ed5fb0f79c2657a0d6877e012a9c8aadf882a7ac9dfd5`](https://github.com/auenkr/cadence-rust/actions/runs/48623868290/artifacts/16444157153) · [Shard snapshots](frontend-history-colocation-20261210/mixed-owners.json) · [SDK counts](frontend-history-colocation-20261210/mixed-sdk.json)

Archive the full prototype on the experiment branch. It removed about
one fifth of stack CPU in the release pairs while leaving a roughly
15-fold CPU gap to 3,899 durable echoes/s. It also couples the lifetime
of three roles and requires a local History bootstrap seed. The typed
path checks protobuf body limits. Source review found that it bypasses
Hyper's separate 16 KiB HTTP/2 header-list limit, which can reject a
request before History admission. The hosted SDK workloads used normal
metadata sizes and did not establish equivalence at that boundary.
Those limits and the gains measured here apply to the full prototype.

```sh
binary_source=b680e49839057ec20d99c22a786308a4c5756ddf
for shape in echo activities profile mixed; do
  gh workflow run local-history-benchmark.yml --ref t3/frontend-history-colocation \
    -f "shape=$shape" -f artifact_run_id=48610801730 -f "binary_source=$binary_source"
done
```
