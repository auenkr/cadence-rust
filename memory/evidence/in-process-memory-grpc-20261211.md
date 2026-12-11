# Same-process memory transport for internal gRPC

The experiment is isolated on `t3/in-process-memory-transport` from origin/master `41b8239952a7180488c0b9af45c2d5af509b099f`. Both arms use the same process and shared two-worker Tokio executor for Frontend, Matching, and History. Worker stays a separate two-worker process on the same two stack CPUs. The lifecycle comes from the archived `980ddcc67` supervisor. Both arms keep the same 896 MiB cgroup, pinned Go SDK over public TChannel, and fresh disk-backed SQLite workflow and visibility files with WAL and the bundled FULL synchronous default. [Archived supervisor and placement results](https://github.com/auenkr/cadence-rust/blob/980ddcc67/memory/evidence/shared-runtime-scheduling-20261210.md)

## Source and capacity audit

Frontend selects the existing dynamically configured gRPC outbound and resolves the owner before channel selection for History and Matching. Matching keeps the existing initial History channel and four-channel owner cache. History keeps Ringpop resolution and its gRPC channel cache for Matching. The active transfer executor's History-owner redirect also selects by resolved address, although the one-owner echo and activity workloads do not exercise that path. Matching peer dispatch and replication clients retain their existing remote routes. Unsupported Frontend methods still use their existing transport. SDK and Worker traffic continue to use the configured listeners.

The supervisor provisions exactly two plaintext loopback authorities. Tonic's existing lazy endpoint connector hands a bounded Tokio duplex pair to the usual channel and listener machinery. History and Matching register their existing service, reflection where configured, middleware and limits on the memory listener and keep their TCP listeners. Each Tonic-accepted memory connection carries its source/target counter in connection metadata. The middleware increments the counter when a request reaches the HTTP/2 router. The deliberate request counter introduces a small per-RPC measurement cost on the memory path. The collector snapshots before releasing the SDK after warmup and after the measured completion window. It requires progress on Frontend→History, Frontend→Matching, Matching→History and History→Matching and confirms the same process has no established TCP client connection to those destinations at either snapshot. TCP control sockets are attributed by destination and kernel segment progress, since the source roles share a PID.

The throughput target of 3,899 durable completions/s allows 0.513 stack CPU-ms per completion at two fully utilized CPUs. The archived same-process shared TCP best used 7.654 ms, roughly 14.9 times that allowance. An older three-role TCP profile attributed approximately 0.77 ms per echo to broad socket frames, including jumps shared with unrelated links and the earlier Matching connect churn. Removing that illustrative amount from 7.654 ms would imply about 291 completions/s at full CPU occupancy. The estimate is an attribution-based ceiling check, as overlap and scheduler interactions can change observed costs. The earlier typed experiment removed much more than socket work and improved echo throughput about 25%. The later Unix experiment kept gRPC and improved echo throughput about 1.4%. This experiment directly measures the effect remaining when TCP is replaced by memory and HTTP/2 and gRPC stay active. [TCP attribution](https://github.com/auenkr/cadence-rust/blob/1488a6744/memory/evidence/history-link-transport-20261210.md) · [Typed experiment](https://github.com/auenkr/cadence-rust/blob/33985424d/memory/evidence/frontend-history-colocation-20261210.md) · [Unix experiment](unix-grpc-streams-20261211.md)

## Hosted validation

| Run | Head | Scope | Conclusion |
| --- | --- | --- | --- |
| [48696151001](https://github.com/auenkr/cadence-rust/actions/runs/48696151001) | `1123e3f61e9229702b489bbcbc72d0527e7c7e2f` | Debug smoke, 80 full SDK echo completions per arm, and hosted formatting | Passed |
| [48696719767](https://github.com/auenkr/cadence-rust/actions/runs/48696719767) | `ea28948eadff1c7ec79699755655c09ff45cb0ef` | Hosted workspace formatting after preserving vectored writes on the memory listener | Passed |
| [48697836811](https://github.com/auenkr/cadence-rust/actions/runs/48697836811) | `843c816ddee849e88898ac3bd8de1f9688aaa117` | Optimized same-host echo and ten-activity pairs on two runners per workload | Passed |
| [48698051144](https://github.com/auenkr/cadence-rust/actions/runs/48698051144) | `2f2f2499ad1824f21db45f792601040ab7e271a3` | Fresh-target Matching Clippy followed by Matching tests on release Rust tree `00dba386df9ede7f0a9fa74ad4c73e0d9a399484` | Passed |

The smoke completed 80 SDK echoes in each arm. Across the memory measurement window, Frontend→History advanced by 418 requests, Frontend→Matching by 165, Matching→History by 163, and History→Matching by 163. No TCP client connection from the server PID to either internal listener appeared in either memory snapshot. The control showed segment progress to both internal ports. The live server SHA-256 was `e3a03ff780bccc7ad7b8a4d416b04a9391122cf38aebdcf6eb1ae55bde4db10d`, Worker `92e0d500df8da8caab9599988d2c55197d153033dec40011643a96b2eb319609`, and Go SDK `e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970`. The downloaded ZIP matched its published SHA-256 `6145851cddd8de20b2ac502bc007c19e6933a2cdea5e26c600b8aa18a56e2507`. These unoptimized cells establish link use and successful SDK completion. [Smoke archive](https://github.com/auenkr/cadence-rust/actions/runs/48696151001/artifacts/16479894547) · [Retained smoke observations](in-process-memory-grpc-20261211/smoke/)

The focused run used `/home/runner/work/_temp/cargo-target-final` and returned exit zero from Clippy and tests. The test logs show 1,137 passes and 14 ignored. The downloaded ZIP matched SHA-256 `6f326735f681f89cbe8d0abf03c09ed45db611ed29973a4d0bda25e27c7c4d59`. [Matching CI artifact](https://github.com/auenkr/cadence-rust/actions/runs/48698051144/artifacts/16480990476)

```sh
gh workflow run 448757436 --ref t3/in-process-memory-transport -f shape=smoke
gh workflow run 448757436 --ref t3/in-process-memory-transport -f shape=release
```

Each release job compares two same-host pairs at c128, with both orders represented on that host and with the opposite sequence on the replication runner. Echo runs 6,000 measured completions after 200 warmups per cell. Ten activities runs 1,500 after 100. Each cell verifies the running server, Worker and Go SDK executable digests, both database identities, CPU affinity, and transport usage. Reported outcomes are full and middle-half throughput, cgroup CPU and system CPU per completion, p95 and p99, plus scheduler counters when available. A candidate for retention needs repeatable throughput and CPU gains beyond run-order variation and acceptable tails. Existing wire contract, mixed routing and queued recovery checks are required before retaining a candidate.

## Optimized release results

All 48,000 measured echoes and 12,000 measured ten-activity workflows completed with zero errors. Each of the 16 cells verified the live server, Worker and SDK against the same release manifests, both SQLite stores at WAL schema 0.1, and the same store devices and inodes across the measurement window. No cell showed cgroup CPU throttling or a container OOM kill. The stripped server SHA-256 was `0ea8bb8edb9a0549496b0dd75d27af00957d68259281c25e0a4effb55e74e8f6`, Worker `5d1d3562ab24bd97ad1b84fbccf72855424b483d2620e59cffe57f2e6870078f`, and SDK `e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970`. All paired jobs verified the executable tar SHA-256 `fb348a61c32847af2c3cc25b6a9c7ede2fa02ef959b4992ef680e43d292ae615`. The four downloaded benchmark ZIPs matched their published SHA-256 digests. [Release build evidence](https://github.com/auenkr/cadence-rust/actions/runs/48697836811/artifacts/16481837921) · [Immutable binary set](https://github.com/auenkr/cadence-rust/actions/runs/48697836811/artifacts/16481234012) · [Verified release cells and digests](in-process-memory-grpc-20261211/release.json)

All eight release memory cells showed HTTP/2 request progress on each link. The connection totals held at one each for Frontend→History, Frontend→Matching and History→Matching, and four for Matching→History in both snapshots of every memory cell. The SDK traffic and public listeners remained on their configured transports. The measured workload used a single History owner.

| Workload and runner | Execution order | Full workflows/s, TCP → memory | Stack CPU-ms/workflow, TCP → memory | p99 ms, TCP → memory |
| --- | --- | ---: | ---: | ---: |
| Echo / EPYC 9V74 | TCP → memory | 85.63 → 78.60 | 10.863 → 9.898 | 4347 → 4673 |
| Echo / EPYC 9V74 | Memory → TCP | 93.50 → 80.64 | 10.600 → 10.277 | 4137 → 6653 |
| Echo / Xeon 6975P-C | Memory → TCP | 225.16 → 220.34 | 7.315 → 7.290 | 1010 → 1113 |
| Echo / Xeon 6975P-C | TCP → memory | 223.05 → 223.47 | 7.276 → 7.224 | 1247 → 1149 |
| Ten activities / EPYC 9V74 / ABBA runner | TCP → memory | 31.17 → 38.96 | 38.459 → 35.084 | 7805 → 6274 |
| Ten activities / EPYC 9V74 / ABBA runner | Memory → TCP | 37.47 → 40.43 | 38.144 → 34.917 | 5906 → 5644 |
| Ten activities / EPYC 9V74 / BAAB runner | Memory → TCP | 12.73 → 11.53 | 51.964 → 52.011 | 20802 → 21046 |
| Ten activities / EPYC 9V74 / BAAB runner | TCP → memory | 16.71 → 21.70 | 48.161 → 42.972 | 14958 → 10700 |

Echo memory throughput fell in three of four pairs, with a median change of −5.17%. Median middle-half throughput fell 1.52%. Stack CPU per completion fell 1.89% and system CPU per completion fell 16.33%, while median p95 and p99 rose 5.53% and 8.87%. The fastest memory echo cell completed 223.47 workflows/s at 7.224 stack CPU-ms per workflow. The fastest TCP echo cell reached 225.16/s. At the memory cell's CPU cost, two fully occupied CPUs imply about 277 completions/s, and the measured cost is about 14.1 times the 3,899/s target's CPU allowance.

Ten-activity memory throughput improved in three of four pairs. Its full-rate changes ranged from −9.42% to +29.81%, with a median +16.45%. Median middle-half throughput rose 21.57%, stack CPU per completion fell 8.62%, system CPU per completion fell 23.37%, and p95 and p99 fell 14.99% and 12.03%. The two activity runners reported the same CPU model but different realized rates. The largest throughput gains occurred in the TCP-first pair on each runner. These activity results show a workload-dependent gain with sensitivity to runner and order. [Echo TCP-first archive](https://github.com/auenkr/cadence-rust/actions/runs/48697836811/artifacts/16482966620) · [Echo memory-first archive](https://github.com/auenkr/cadence-rust/actions/runs/48697836811/artifacts/16480799934) · [Activity TCP-first archive](https://github.com/auenkr/cadence-rust/actions/runs/48697836811/artifacts/16481389276) · [Activity memory-first archive](https://github.com/auenkr/cadence-rust/actions/runs/48697836811/artifacts/16482359068)

## Disposition

Archive the implementation and reproducible evidence on the isolated branch. The fixed echo workload lost throughput and had higher tails despite less kernel CPU. The activity gains justify preserving the measurement, and the slower reverse-order activity pair limits their repeatability. The experiment did not qualify as a deployment candidate for the fixed echo goal, so the retention-only protocol, mixed Go peer and queued restart gates were not triggered.

Replay the release while its three-day archive is available.

```sh
gh workflow run 448757436 --ref t3/in-process-memory-transport -f shape=release \
  -f artifact_run_id=48697836811 -f binary_source=843c816ddee849e88898ac3bd8de1f9688aaa117
```
