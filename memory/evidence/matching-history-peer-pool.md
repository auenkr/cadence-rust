# Matching History gRPC peer pool

The experiment starts from origin/master `972a8d548a7f34c83e1bf07154d8752e5fee4def`. [The prior experiment](https://github.com/auenkr/cadence-rust/blob/1488a6744/memory/evidence/history-link-transport-20261210.md) observed about 2.07 new Matching-to-History connections per echo. Its one-channel cache saved median Matching CPU of 22.83% and cluster CPU of 7.00%. Full throughput fell and p99 increased in three of four pairs. A shared channel concentrates admission and flow control on a single HTTP/2 connection. This experiment tests whether four independent connections keep that work distributed while preserving the CPU gain from dialing less often.

Matching shares up to 64 resolved-address entries across client clones. Each entry has four independently constructed lazy Tonic channels. An RPC keeps a reference to its selected slot until the attempt completes or is canceled. Admission uses the channel with the fewest outstanding calls. It queues on that channel under the existing deadline. The least recently used entry is evicted at capacity. Existing calls hold their own references. A TLS configuration change starts its own pool. Initial and redirected requests still resolve ownership through their existing paths. Tonic owns transport reconnects at the same address. The caller deadline, retry policy, metadata, codecs, message limits and TChannel path are unchanged.

The first benchmark uses 2,500 measured echoes and 200 warmups per cell, closed-loop SDK concurrency 128, 1,024-byte payloads and sticky execution disabled. Each pair creates fresh file-backed SQLite workflow and visibility schemas with WAL and FULL default synchronization. Both arms share two service CPUs and isolate the SDK on the other CPUs. Matching alone changes binaries between arms. Capture runs in both arms and decodes offline from temporary memory-backed storage. The report includes initial TCP SYNs, request counts by role and busiest connection, task starts per second, and request HEADERS to first response HEADERS for unambiguously decoded HTTP/2 streams. The latter is on-wire elapsed time including History processing. Role and kernel CPU, I/O pressure, full and middle-half throughput, and p95/p99 help interpret stalls. Recorder-free echo and ten-activity pairs are separate release checks.

## Hosted runs

| Run | Head | Scope |
| --- | --- | --- |
| [48657049757](https://github.com/auenkr/cadence-rust/actions/runs/48657049757) | `e26ddcd76aecb0f1896687a5ba5a0ae6d3f79ee9` | First reverse-order echo dispatch, canceled after an exact-input control archive became available |
| [48657185908](https://github.com/auenkr/cadence-rust/actions/runs/48657185908) | `e26ddcd76aecb0f1896687a5ba5a0ae6d3f79ee9` | Checkout rejected an abbreviated commit input |
| [48657303042](https://github.com/auenkr/cadence-rust/actions/runs/48657303042) | `d73cea7c9b36a01c848e431c445099e18cf4a6e6` | Hosted format check requested one line wrap |
| [48657309491](https://github.com/auenkr/cadence-rust/actions/runs/48657309491) | `d73cea7c9b36a01c848e431c445099e18cf4a6e6` | Queued Matching partitions across SQLite SIGKILL with Go peers |
| [48657655956](https://github.com/auenkr/cadence-rust/actions/runs/48657655956) | `62381b9672197edc5d7de0dcc1a7a3fdba7460e7` | Matching Clippy and tests including socket count and typed redirect/reconnect |
| [48657663636](https://github.com/auenkr/cadence-rust/actions/runs/48657663636) | `62381b9672197edc5d7de0dcc1a7a3fdba7460e7` | Mixed MySQL SDK gate with original Go History hosts |
| [48657656069](https://github.com/auenkr/cadence-rust/actions/runs/48657656069) | `62381b9672197edc5d7de0dcc1a7a3fdba7460e7` | Workflow dispatch exceeded the input cap. Reused an existing input for exact archive replay. |
| [48657738314](https://github.com/auenkr/cadence-rust/actions/runs/48657738314) | `5fd407cc0af5d0a1b125f9d09b4ff9e255749b58` | Reverse-order mechanism cells with archived stock release binaries and freshly built candidate |
| [48658180236](https://github.com/auenkr/cadence-rust/actions/runs/48658180236) | `79837ccad` | Mixed Go History SDK gate with shard inventories before SIGKILL, under sole ownership and after rejoin |

Reused control artifact `16404459277` came from run `48536270990`, with release source `8701b9c02fc0aeb1bf8dac5f258500318622bb93`. Its `rust`, `go` and `go-overlay` tree IDs match origin/master `972a8d548` exactly. The old release archive reported ZIP SHA-256 `a37be56f6eadceed7e684c7ec58b1fcbe6f1aeb08c96800d7fe8dbb2521c7d13`. Each benchmark cell verifies the running executable SHA-256 for all four service roles. The candidate Rust tree in the mechanism cells and the positive ownership gate is `2f9ff9347f9490ebfccb294c7ce3fcbc1f46c127`.

The first SQLite production gate reached the SDK fixture and failed before the queued owner was killed. Its standalone durable restart flag had not enabled the two child partitions in static discovery, so both members reported no owner for partition 1. The archived [failure evidence](https://github.com/auenkr/cadence-rust/actions/runs/48657309491/artifacts/16459938811) matched ZIP SHA-256 `839d3cf42530c0423029a993bb3762fe7cea33d7ac1850b35610e223ee1af95e`. Commit `79df31021` scopes the partition counts to the corresponding fixture flags. [Run 48658975488](https://github.com/auenkr/cadence-rust/actions/runs/48658975488) retries with the same candidate Rust tree.

[Matching CI](https://github.com/auenkr/cadence-rust/actions/runs/48657655956) passed workspace formatting, Matching Clippy and Matching tests at `62381b9672197edc5d7de0dcc1a7a3fdba7460e7`. The test artifact reports 1,137 passed, zero failed and 14 ignored. Both the four-socket reuse fixture and the two-peer typed-redirect/reconnect fixture passed. The [test archive](https://github.com/auenkr/cadence-rust/actions/runs/48657655956/artifacts/16461652387) matched its published ZIP SHA-256 `9aae2067257bc14fbbeef8d1ef656b8b3f76710f5f0136d86a6ebd7d429790a3`.

The standard [mixed Go History gate](https://github.com/auenkr/cadence-rust/actions/runs/48657663636) passed at `62381b9672197edc5d7de0dcc1a7a3fdba7460e7`. The Go SDK completed 1,584 workflows during History churn and passed the Frontend restart handshake. Built and live Matching matched SHA-256 `bc8c8f612342fdbec671f3a293dff4804f7505b77d8e34df5d85a4745d7cd0ef`. The [mixed archive](https://github.com/auenkr/cadence-rust/actions/runs/48657663636/artifacts/16461877359) matched ZIP SHA-256 `771b99887cfffd97edd8609416139c9b4d53649eb98ac0e8dae5ca6409dc89a6`. [Reduced mixed evidence](matching-history-peer-pool/mixed/)

The second SQLite gate found all three queued rows, killed their selected Rust owner, and drained the rows through the restarted cluster. It then hit a fixture assertion because SQLite's range query returned the count of task rows. Commit `3f99e0548` uses the task-list range query for that observation and checks the workflow database's device and inode across SIGKILL. [Range-observer failure](https://github.com/auenkr/cadence-rust/actions/runs/48658975488/artifacts/16462214169) · [Corrected replay](https://github.com/auenkr/cadence-rust/actions/runs/48660738917)

## Replay

Dispatch the mechanism cells from a branch containing the candidate Rust and benchmark trees. The control's archived ELF uses the same stock Rust, Go and overlay trees as the experiment base. If its archive has expired, use the full control SHA without the `+run:` suffix to rebuild it on the hosted runner.

```bash
gh workflow run frontend-matching-benchmark.yml --ref t3/grpc-peer-pool \
  -f service=matching -f database=sqlite-frontend -f rust_services=all \
  -f control_ref=8701b9c02fc0aeb1bf8dac5f258500318622bb93+run:48536270990 \
  -f mysql_args=none -f profile=0 -f trace_decision=history-wire \
  -f shape=echo -f repetitions=2 -f concurrency=128 -f requests=2500 -f warmup=200 \
  -f sticky=false -f payload_bytes=1024
```

The perf artifact records per-cell identities, both WAL/schema snapshots, measured SDK result and latency samples, cgroup CPU and I/O pressure, and the wire summary for each capture. CPU milliseconds per workflow are cgroup CPU seconds times 1,000 divided by completed workflows. Middle-half throughput uses completion timestamps at the 25th and 75th percentiles. The wire report uses the same start and end markers as the SDK.

The first ownership-specific gate completed 4,314 SDK workflows during churn. It proved the survivor held all 16 shards and restarted the killed Go binary at the same endpoint. Its split checks compared each host's local engine inventory and rejected overlaps. Go can keep an old engine in that inventory after another host acquires the shard. [Run 48661553030](https://github.com/auenkr/cadence-rust/actions/runs/48661553030) queries Frontend's route for each shard and requires the returned Go host to report that shard locally. It uses the same Rust candidate. [Initial ownership artifact](https://github.com/auenkr/cadence-rust/actions/runs/48658180236/artifacts/16462745517)

The [queued SQLite SIGKILL gate](https://github.com/auenkr/cadence-rust/actions/runs/48660738917) passed at `3f99e0548c0ab30aeab3fec90859c97e643712ea`. All three queued activity rows survived and were delivered once across two Rust Matching members. The restarted owner reclaimed its two partitions and advanced their persisted ranges from 1 to 2. All three queues drained to zero. The SQLite device and inode were unchanged. The Matching executable SHA-256 was `02170ecfbd9b3d74a858daf8aca0c6b8e7a8bf37d9a8a5e8d27925e144f69295`. The [artifact](https://github.com/auenkr/cadence-rust/actions/runs/48660738917/artifacts/16464595059) matched ZIP SHA-256 `9a30c7065fd055c7a3159c3780836d83462d6973e3e82eae80b2a8d75ea2c5cf`. [Reduced queue evidence](matching-history-peer-pool/sqlite-recovery/)

The [routed ownership gate](https://github.com/auenkr/cadence-rust/actions/runs/48661553030) passed all 317 checks. The two Go History hosts owned 6 and 10 shards before SIGKILL. The survivor took all 16 and the restarted Go host recovered its 6 after rejoin. The SDK completed 1,234 workflows during churn and passed the Frontend restart handshake. The built Go executable matched all three observed live Go History processes at SHA-256 `5dadc428e25ca98a3c6bf8888581aaa24d74f832a344443dabc27fd7756f93b8`. Live and built Rust Matching matched `bc8c8f612342fdbec671f3a293dff4804f7505b77d8e34df5d85a4745d7cd0ef`. The [ownership archive](https://github.com/auenkr/cadence-rust/actions/runs/48661553030/artifacts/16462987669) matched ZIP SHA-256 `77385220c4a8ec6d2b76975d875bf17196bde820688f8caedc36abf3208e2a5b`. [Reduced ownership evidence](matching-history-peer-pool/go-ownership/)

The mechanism job published the [candidate release archive](https://github.com/auenkr/cadence-rust/actions/runs/48657738314/artifacts/16464114579) with ZIP SHA-256 `2a2aa77e73d7bac3de912aadeb820070d3d5d2c3444efcd383f5a20a9bb952b2`. The recorder-free [echo](https://github.com/auenkr/cadence-rust/actions/runs/48667344448) and [ten-activity](https://github.com/auenkr/cadence-rust/actions/runs/48667344518) jobs use `-f source_ref=48657738314` and the same control archive. Each runs four alternating-order pairs. Echo uses 6,000 measured workflows and 200 warmups per cell. Ten activities uses 1,500 and 100. Both use concurrency 128, 1,024-byte payloads and the same two stack CPU setup. The release runner also records aggregate and per-CPU time, including interrupt and I/O wait time outside service cgroups.

## Wire mechanism result

[Run 48657738314](https://github.com/auenkr/cadence-rust/actions/runs/48657738314) passed all 10,000 measured echoes. The [benchmark ZIP](https://github.com/auenkr/cadence-rust/actions/runs/48657738314/artifacts/16464433931) matched SHA-256 `fc49266accbf2ab0727f4db814eeca900851b0833e93da26cda38951387579f2`. The AMD EPYC 9V74 runner isolated the services on CPUs 0–1 and used the same original SDK driver in all four cells. Both SQLite files reported WAL and schema 0.1 in every cell. No service cgroup reported CPU quota throttling or OOM. Matching's stock and candidate runtime SHA-256 were `bb3d040a9bcfa092c55f60629b8f8002f441fd91cdde85ae0698c4863b0562aa` and `f9c1feb8c929f751c77611dd85eee7f21f9dba57914c250207996b06d8dc3eae`. Frontend, History and Worker all used the same stock executable across both arms. [Reduced mechanism evidence](matching-history-peer-pool/wire/)

| Pair | New Matching-to-History TCP streams | Matching task starts/s | Matching total CPU-ms/echo | Matching system CPU-ms/echo | Cluster CPU-ms/echo | Workflow p95 / p99, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Stock → pool | 5,181 → 0 | 220.86 → 221.80 | 2.124 → 1.880 | 0.910 → 0.510 | 12.400 → 12.405 | 2,377 / 3,662 → 2,290 / 2,550 |
| Pool → stock, values shown stock → pool | 5,196 → 0 | 247.83 → 218.10 | 1.929 → 1.682 | 0.869 → 0.498 | 11.132 → 11.446 | 1,956 / 2,748 → 2,239 / 2,403 |

Each pooled cell used four warm connections. Their request counts were 3,264, 1,740, 156 and 17 in the first pair and 3,168, 1,832, 188 and 26 in the second. The stock cells used 5,181 and 5,195 request-bearing connections with one History RPC on each. Matching's TCP segment counts fell by about 77% in each pair. Every observed Matching request was matched to response HEADERS and the maximum observed unanswered streams per connection was one. The candidate distributed calls across independent connections, while this measured workload did not exercise multiple outstanding streams on any candidate connection. Matching wire p95 was 13.48 → 13.81 ms and 13.32 → 19.54 ms. Wire p99 was 46.17 → 36.00 ms and 51.27 → 48.91 ms.

Full echo throughput was 107.64 → 108.15 and 120.60 → 106.02. Middle-half rates moved 118.27 → 101.89 and 127.29 → 104.70. Runner-wide I/O full pressure over each measurement changed 2.98 → 2.69 seconds and 2.51 → 3.14 seconds. History's cgroup I/O full pressure moved in the same direction. The pool removed warm redials and saved 11.5–12.8% Matching CPU, with zero cluster CPU benefit in these recorder-on pairs. The two recorder-free comparisons determine workflow throughput and tails.

## Recorder-free release echo

[Run 48667344448](https://github.com/auenkr/cadence-rust/actions/runs/48667344448) passed all 48,000 measured echoes on the same AMD EPYC 9V45 runner. The [result ZIP](https://github.com/auenkr/cadence-rust/actions/runs/48667344448/artifacts/16467261229) matched SHA-256 `724a80143feb28d83a891e3155eeacbe32ae7f2c3f90e164c43bb375caa10a2e`. Every role's live hash matched the mechanism experiment. The warmup, SDK, two CPU stack placement and both WAL stores stayed fixed across arms. There was no CPU quota throttling or OOM. [Release echo evidence](matching-history-peer-pool/release-echo/)

| Pair | Full echoes/s | Middle-half echoes/s | Matching CPU-ms/echo | Stack CPU-ms/echo | Workflow p95 / p99, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 181.94 → 191.61 | 176.52 → 187.00 | 1.478 → 1.093 | 8.630 → 7.931 | 1,124 / 1,479 → 1,398 / 1,642 |
| 2 | 178.47 → 191.53 | 175.40 → 188.93 | 1.462 → 1.118 | 8.566 → 7.920 | 1,368 / 1,461 → 1,134 / 1,242 |
| 3 | 182.80 → 195.46 | 182.15 → 190.72 | 1.449 → 1.095 | 8.541 → 7.914 | 1,493 / 2,050 → 1,182 / 1,575 |
| 4 | 178.61 → 198.61 | 176.24 → 199.28 | 1.472 → 1.073 | 8.587 → 7.874 | 1,378 / 1,653 → 1,281 / 1,577 |

Values are stock → pool. Execution order was reversed in pairs 2 and 4. Median paired changes were +7.12% full and +6.82% middle-half throughput, −25.27% Matching CPU, −7.82% stack CPU, −45.99% Matching system CPU, −9.40% runner system CPU, −12.10% p95 and −9.80% p99. The first pair regressed at both tail percentiles. Runner I/O full pressure moved 1.39 → 1.50, 1.85 → 1.41, 1.31 → 1.33 and 1.46 → 1.28 seconds. Both throughput measures and stack CPU improved in every order, including both pairs where I/O full pressure increased.

The best full echo rate was 198.61/s, 5.09% of 3,899/s. At the corresponding 7.874 stack CPU-ms per echo, saturating two CPUs would allow about 254 echoes/s before other bottlenecks. The target needs at most 0.513 CPU-ms per workflow on two CPUs. [Fresh workspace validation dispatched after echo replication](https://github.com/auenkr/cadence-rust/actions/runs/48669678502)

## Recorder-free release ten activities

[Run 48667344518](https://github.com/auenkr/cadence-rust/actions/runs/48667344518) passed all 12,000 measured workflows on one AMD EPYC 7763 runner. The [result ZIP](https://github.com/auenkr/cadence-rust/actions/runs/48667344518/artifacts/16466408134) matched SHA-256 `73823ff3c6bd839f4d9734ea9cf25df6da97e0a3c22bfa71bf80ee1bbbee22b2`. Matching alone changed binaries. Both WAL stores and runtime hashes matched the echo cells. No role reported OOM or CPU quota throttling. [Release ten-activity evidence](matching-history-peer-pool/release-activities/)

| Pair | Full workflows/s | Middle-half workflows/s | Matching CPU-ms/workflow | Stack CPU-ms/workflow | Workflow p95 / p99, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 26.28 → 28.92 | 26.74 → 28.59 | 16.281 → 10.119 | 64.667 → 56.669 | 6,285 / 6,755 → 5,953 / 6,452 |
| 2 | 25.76 → 28.63 | 26.88 → 28.36 | 16.867 → 10.377 | 66.025 → 57.239 | 6,710 / 7,457 → 6,121 / 6,683 |
| 3 | 26.33 → 28.76 | 27.31 → 28.54 | 16.441 → 10.080 | 65.276 → 56.758 | 6,832 / 7,598 → 6,114 / 6,693 |
| 4 | 25.86 → 28.68 | 26.37 → 28.62 | 16.415 → 10.112 | 65.204 → 57.240 | 6,525 / 7,088 → 6,360 / 6,980 |

Median paired changes were +10.47% full and +6.21% middle-half throughput, −38.44% Matching CPU, −12.71% stack CPU, −61.21% Matching system CPU, −19.46% runner system CPU, −7.03% p95 and −7.43% p99. Runner I/O full pressure increased from 1.30 → 1.36, 1.29 → 1.38, 1.28 → 1.39 and 1.30 → 1.37 seconds while both throughput measures and all tail percentiles improved in every pair.

The recorder-free cells replicated gains in both execution orders and workloads. The wire run attributes the Matching savings to eliminating warm redials and reducing TCP segment traffic. It had no cluster CPU improvement under the observer, and its slower runner spent more of each measurement under I/O pressure. The release measurements establish the workflow-level change for this branch.

## Final validation and disposition

[Run 48669678502](https://github.com/auenkr/cadence-rust/actions/runs/48669678502) passed at `9e299f9296850772c23869255894eab15c4b84b5`. It skipped the target cache and ran workspace formatting, Clippy with warnings denied, then workspace tests using `/home/runner/work/_temp/cargo-target-final`. The test log reports 4,094 passed, zero failed and 45 ignored. The Clippy, test and Worker SQL queue exit files were all zero. The [CI archive](https://github.com/auenkr/cadence-rust/actions/runs/48669678502/artifacts/16468011504) matched ZIP SHA-256 `d9fba8b7c216b32e3021399a7a539c89f427df446581985ea42665c283c255ca`.

Retain the four-channel implementation on `t3/grpc-peer-pool`. It improved both throughput measures and reduced stack CPU in all eight recorder-free pairs. The first echo pair had higher p95 and p99, while the other seven pairs improved both. The focused socket and redirect tests, the live original-Go ownership and restart gate, and the SQLite queued SIGKILL gate passed. The best echo cell reached 198.61 workflows/s on the two-CPU stack against the 3,899/s target.

## Compact SQLite echo

The compact comparison at workflow head `cd5c1f412e8229042eb834da3e443eeeb5f5e21d` uses the previously qualified compact History SQLite adapter as the control. The candidate adds only the Matching pool source. Each cell runs the original Go SDK at concurrency 128 with stickiness off, 200 warmups and 6,000 measured workflows. The four services share CPUs 0–1 with no swap, and the SDK and sampler use CPUs 2–3. Both databases are file-backed WAL on the same Intel Xeon 6975P-C runner. The ext4 mount used `nobarrier`. The verified ZIP SHA-256 was `4978ab8193b07f062d235032c009b95df8db42219d7682ec0ade7d191120a9c8`. All 48,000 measured SDK workflows succeeded. All 32 live role hashes matched their package manifest and both stores reported WAL before and after measurement. [Echo artifact](https://github.com/auenkr/cadence-rust/actions/runs/48670083508/artifacts/16469656144) · [Reduced measurements and executable identities](matching-history-peer-pool/compact-echo/)

| Pair | Full echoes/s | Middle-half echoes/s | Stack CPU-ms/echo | p99 ms | Peak stack MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 175.17 → 185.14 | 173.75 → 181.58 | 9.738 → 9.046 | 1,360 → 1,103 | 372.2 → 382.4 |
| 2 | 177.81 → 190.47 | 176.44 → 188.18 | 9.667 → 8.870 | 1,331 → 1,121 | 365.8 → 386.5 |
| 3 | 180.88 → 191.01 | 181.09 → 190.26 | 9.467 → 8.890 | 1,144 → 1,357 | 372.2 → 383.2 |
| 4 | 181.20 → 184.61 | 180.51 → 183.26 | 9.381 → 9.052 | 1,631 → 1,076 | 375.9 → 366.2 |

Values are control → pool. Median changes were +5.64% full throughput, +4.78% middle-half throughput, −6.60% stack CPU, −15.56% p95, −17.35% p99 and +2.84% sampled peak stack memory. Both throughput measures improved and stack CPU fell in every pair. The third pair had higher p95 and p99. The optimized compact ELF is 46,683,920 installed bytes, 15,104 bytes larger than the compact control. [Package and native recovery](https://github.com/auenkr/cadence-rust/actions/runs/48669912655)

## Compact SQLite ten activities

The companion job used the same two package hashes and protocol on one Intel Xeon 6973P-C runner. All 12,000 measured SDK workflows passed. The 32 live role hashes matched the two archives and every sampled workflow and visibility database reported WAL at both boundaries. The result ZIP matched SHA-256 `c2c25e855bccdc14c5cf91f5cd8925e039eca2897a1157c64e9f1dcab605056b`. [Activity artifact](https://github.com/auenkr/cadence-rust/actions/runs/48670083508/artifacts/16468268936) · [Reduced activity data](matching-history-peer-pool/compact-activities/)

| Pair | Full workflows/s | Middle-half workflows/s | Stack CPU-ms/workflow | p99 ms | Peak stack MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 25.35 → 27.36 | 26.73 → 27.52 | 58.13 → 50.97 | 7,812 → 7,145 | 376.2 → 382.9 |
| 2 | 24.45 → 26.60 | 25.84 → 26.46 | 62.04 → 53.15 | 7,963 → 7,856 | 362.6 → 382.0 |
| 3 | 24.52 → 27.20 | 25.59 → 27.25 | 61.73 → 53.16 | 8,141 → 6,965 | 367.0 → 369.4 |
| 4 | 24.69 → 27.32 | 25.72 → 27.69 | 60.68 → 53.27 | 7,870 → 7,521 | 371.7 → 371.4 |

Median paired changes were +9.73% full throughput, +4.75% middle-half throughput, −13.10% stack CPU, −5.89% p95, −6.48% p99 and +1.22% peak stack memory. Both throughput measures, stack CPU and both latency percentiles improved in all four pairs.

## Compact SQLite versus the frozen MySQL deployment

[Run 48673832392](https://github.com/auenkr/cadence-rust/actions/runs/48673832392) passed all 48,000 SDK echoes on one Intel Xeon Platinum 8573C at workflow head `a4b4975f9b406a81969357df2aa4acd5ce1c23d3`. Four alternating pairs used the exact frozen study binaries, the archived compact package, and the original SDK executable SHA-256 `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7`. All 32 sampled live role identities matched. Fresh MySQL volumes used durability settings `1/1/1` before and after measurement, and the SQLite databases reported WAL at both boundaries. The stacks used the same two logical CPUs, with memory caps of 1,920 MiB for the MySQL deployment and 896 MiB for SQLite. The result ZIP matched SHA-256 `ead2f698a1be907ecddb5f9a01f8275ea50358ff1317d2b9beef19fdd169ab57`. [Frozen deployment artifact](https://github.com/auenkr/cadence-rust/actions/runs/48673832392/artifacts/16468659587) · [Reduced frozen comparison data](matching-history-peer-pool/compact-frozen/)

| Pair | Full echoes/s | Middle-half echoes/s | Stack CPU-ms/echo | p99 ms | Peak stack MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 46.59 → 95.01 | 46.38 → 94.60 | 40.15 → 15.50 | 3,379 → 2,600 | 1,284.1 → 355.0 |
| 2 | 45.83 → 95.16 | 45.11 → 95.12 | 40.53 → 15.55 | 3,501 → 2,065 | 1,285.6 → 357.1 |
| 3 | 46.74 → 93.64 | 46.63 → 93.00 | 40.38 → 15.59 | 3,372 → 2,319 | 1,284.5 → 348.1 |
| 4 | 46.34 → 93.14 | 45.91 → 92.14 | 40.62 → 15.63 | 3,414 → 2,189 | 1,280.6 → 363.0 |

Values are frozen MySQL → compact SQLite. The median paired full-throughput ratio was 2.025× (2.003× to 2.076×). Stack CPU per completion fell 61.45%, p95 fell 37.84%, p99 fell 33.56%, and peak stack memory fell 72.29% at the median. Installed server executable bytes fell from 283,117,120 to 46,683,920, and the comparable tool-free archive fell from 71,067,556 to 14,190,520. This comparison measures the whole deployment, including the persistence backend. The separate compact SQLite pairs isolate the pool. The original 38.99/s study median came from a different runner and remains the denominator for the 3,899/s goal. The fastest cell in this frozen comparison reached 95.16/s.
