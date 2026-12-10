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
