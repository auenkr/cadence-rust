# Durable History transfer queue experiment

The starting master was `f99cb5f9bcf521bf4b4d4520e74b76bcdd1d9cf2`. Its Rust tree `cfe29815aab3dab05b81c2a77f2b0819e584e8b6` matches the terminal SQLite media experiment at `b1a99c65a7d29914e82874ee1e85133b7677628b`. That experiment measured 103–197 durable echoes/s and 22.7–42.7 ten-activity workflows/s on two shared server CPUs. The fastest disk-backed echo cost 8.48 server CPU-ms. The target of 3,899/s gives the server 0.513 CPU-ms per echo. [Media evidence](https://github.com/auenkr/cadence-rust/blob/b1a99c65a7d29914e82874ee1e85133b7677628b/memory/evidence/sqlite-media-wait-20261211.md)

Stock Queue V2 already receives full typed transfer tasks after the execution transaction succeeds. The immediate cache is enabled by default and serves covered reads, with the durable reader behind it. Range advances still run through the shard read level, virtual queue, processor, and existing Matching RPC. Queue completion remains separate from task submission. Moving an offer ahead of the normal processor would require recreating its retry and pending-task tracking, runtime admission, duplicate detection, and failover behavior. The initial measurement counts how often these stages run in stock SDK workloads before deciding where to prototype.

| Run | Head | Result |
| --- | --- | --- |
| [48647487324](https://github.com/auenkr/cadence-rust/actions/runs/48647487324) | `903257cb1795ec21db9bb9e4f4c4f6553599ab08` | Failed before measurement. The packaged standalone History process did not expose the configured Prometheus socket. |
| [48647893720](https://github.com/auenkr/cadence-rust/actions/runs/48647893720) | `50f05db438036baef31b44e8048e1e79a12e9409` | Success. Both throughput and both diagnostic cells passed and recovered the sampled completed SDK history on the same database files. |

The stock checkpoint uses the exact-tree runtime and Go SDK driver from [artifact 16451309840](https://github.com/auenkr/cadence-rust/actions/runs/48640697536/artifacts/16451309840). The workflow verifies source tree IDs, archive hashes, live process hashes, shared server CPU affinity, SQLite WAL/FULL and same-file recovery. [Workflow](../../.github/workflows/transfer-handoff.yml) · [Measurement harness](../../evals/benchmark/transfer-handoff/measure.py)

## Stock measurements

The two untraced cells completed 7,800 workflows with zero errors. The separate traced cells completed 1,350 workflows with zero errors. Each diagnostic count is divided by successful SDK completions in its own cell. The trace includes local task executions that can continue briefly after the last SDK result. Matching AddDecision submissions and successful returns are observed on the History caller side. The ten-activity shape runs five activities in sequence then five concurrently, so the number of decision tasks varies with completion batching. [Stock counters, CPU and latency](durable-transfer-handoff-20261211/baseline-summary.json)

| Workload | Full workflows/s | Middle-half workflows/s | Stack CPU-ms/flow | History CPU-ms/flow | p95 / p99 ms | Peak stack MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Echo | 157.22 | 157.52 | 10.09 | 5.53 | 1367 / 1492 | 384.1 |
| Ten activities | 30.60 | 33.17 | 52.04 | 22.15 | 5992 / 6521 | 404.7 |

| Observed History work per traced workflow | Echo | Ten activities |
| --- | ---: | ---: |
| Transfer cache hits | 2.588 | 8.586 |
| Transfer cache misses (logged) | 0 | 0 |
| New transfer range / stock merge attempts | 2.588 | 8.589 |
| Loaded transfer tasks (all types) | 4.067 | 13.929 |
| Decision AddTask submissions and returned calls | 2.000 | 7.469 |
| RecordDecisionTaskStarted calls received and returned | 2.000 | 7.469 |

A second owner-side cache would duplicate a reader that already handles the steady-state ranges. The activity trace had one advance without a corresponding logged cache hit. Startup, shadows, invalidations, and range changes can require the durable reader independently of the debug miss message. The selected prototype instead extends an existing root virtual slice in place for contiguous universal ranges with bounded, normalized unread progress. It retains the original pending tracker and read requests. It rejects old range IDs, pagination, discontinuities, periodic force append, backpressure and contended locks, leaving those cases to the stock path. It keeps the existing notification path, so a measured reduction would be in slice construction and merging with its associated bookkeeping.

## Prototype checks

| Run | Head | Result |
| --- | --- | --- |
| [48649236766](https://github.com/auenkr/cadence-rust/actions/runs/48649236766) | `1ba10d451e83ae136e35862f1d6c1fa2a83355cd` | Success. Tail-reuse comparison completed 33,900 SDK workflows and 12 same-file recovery checks. |
| [48649245335](https://github.com/auenkr/cadence-rust/actions/runs/48649245335) | `1ba10d451e83ae136e35862f1d6c1fa2a83355cd` | Success. Fresh-target History Clippy and tests passed with 1,004 tests passing, zero failures and one ignored. |
| [48649497320](https://github.com/auenkr/cadence-rust/actions/runs/48649497320) | `13308f8ce22182208c52cceac328bfc125f746cd` | Success. One Rust History with original Go Frontend, Matching and Worker on durable MySQL. |
| [48650237732](https://github.com/auenkr/cadence-rust/actions/runs/48650237732) | `9142a923e19e73392fab35f67f06084b90e11ccd` | Cancelled in favor of a standalone debug build for the functional fault gate. |
| [48650767359](https://github.com/auenkr/cadence-rust/actions/runs/48650767359) | `05b6a353dc396ecf733f702e8c9dcbd9c9a1e6f3` | Superseded by the formatted cache-page prototype. |
| [48650862958](https://github.com/auenkr/cadence-rust/actions/runs/48650862958) | `05b6a353dc396ecf733f702e8c9dcbd9c9a1e6f3` | Hosted formatter check failed. The follow-up applied the formatter's reported line wrapping. |
| [48651154068](https://github.com/auenkr/cadence-rust/actions/runs/48651154068) | `375f789010097838c63ab28fbf5a04f5a5ed07be` | Success. Covered-cache-page comparison completed 33,900 SDK workflows and 12 same-file recovery checks. |
| [48651153439](https://github.com/auenkr/cadence-rust/actions/runs/48651153439) | `375f789010097838c63ab28fbf5a04f5a5ed07be` | Success. Formatting passed. Fresh-target whole-workspace Clippy and tests passed with 4,095 tests passing, zero failures, and 45 ignored. |
| [48651944138](https://github.com/auenkr/cadence-rust/actions/runs/48651944138) | `8075e5180af5be93682d13eb4a32d4fc1c8e43be` | Success. Recovered five original SDK runs and completed all 256 SDK burst workflows. Observed 76 cache-page batches. |
| [48652788587](https://github.com/auenkr/cadence-rust/actions/runs/48652788587) | `b7eed436ccdf3236157cb3edb24c69148b33007c` | Both SIGKILL cases passed. The overall run failed because the runner UID could not write the fixture-owned database in the fence case. |
| [48652950388](https://github.com/auenkr/cadence-rust/actions/runs/48652950388) | `2ec130abb0b1bcaf7329e343d8541eb3c0f12b6b` | Cancelled in favor of the cache-page fault retry. |
| [48653931933](https://github.com/auenkr/cadence-rust/actions/runs/48653931933) | `483dbe50117fd33d5a336fb3e95f683c228d7ad3` | Success. Completed 7,800 SDK workflows and reported 93.8% and 95.1% History cgroup CPU coverage. |
| [48655094103](https://github.com/auenkr/cadence-rust/actions/runs/48655094103) | `a7c7661b984307f9890f03386181d152fbbcfd31` | Success. Tail reuse recovered the three intercepted SDK runs. |
| [48655102316](https://github.com/auenkr/cadence-rust/actions/runs/48655102316) | `bb7679c1d7e909fdc20ea6e372f45368bd418510` | Success. Cache-page reuse recovered the three intercepted SDK runs. |
| [48656784806](https://github.com/auenkr/cadence-rust/actions/runs/48656784806) | `ddf4ef6d879345f49e486f11807323fbc73d3d0d` | Success. Reclassified the verified stock profile by queue operation. |
| [48656858149](https://github.com/auenkr/cadence-rust/actions/runs/48656858149) | `668d1f07453810f1ac23c840fb65cedbbf6bbaec` | Success. Fresh-target workspace formatting, Clippy, and tests passed for tail reuse with 4,095 passing, zero failures, and 45 ignored. |

The MySQL mixed gate completed five original SDK workflows across carried state, History SIGKILL, graceful restart, MySQL restart, and TCP fallback. The prototype extended a transfer slice seven times. Every History launch had live SHA-256 `5a09af189de4d5eefedef621182eeaaeecf5d8666fbe122dbd0ccd560fa93b4b`. The original Go peer and SDK executable hashes are preserved with the cases. [Live identities and task outcomes](durable-transfer-handoff-20261211/mixed-results.json) · [Hosted artifact](https://github.com/auenkr/cadence-rust/actions/runs/48649497320/artifacts/16457154701)

The ten-activity workflow's original SDK also uses Cadence activity local dispatch when requested and admitted. Those activities skip the transfer task, which explains why the activity-heavy workload can complete ten SDK activities with fewer than ten activity transfers. The transfer load counter includes all transfer types and does not separate activity and close tasks.

The covered-cache-page experiment combines at most 16 contiguous unread ranges under the existing immediate cache's lock. It accepts a read only when the whole range is covered in the same local ownership range and the result fits strictly within the existing page budget, with an additional 128-task bound. It falls back on a full page, a gap, a pagination token, cache invalidation, ownership change, or a due shadow sample. The ordinary reader then performs its existing validation and retry. The variant retains the queue's notification and permit, and keeps task initialization and pending acknowledgments in the same virtual slice. It isolates page coalescing by leaving the tail-reuse switch off in both arms.

The second mixed run used the same original Go peers and the same five lifecycle cases. It also completed 256 c64 SDK echoes with zero failures and observed 76 successful batch reads. Every Rust History launch had live SHA-256 `57cec163901c0d4f4ed4a342ab23bfba981ebb1229daa02c9c3744242baefa0f`. The burst used the stock Go SDK driver SHA-256 `e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970`. The action archive matched SHA-256 `7fbfd1e2ade6a0037b006dfd61fbd4f5c916cd8f9b65da2949c3b292491c9571`. [Live mixed results](durable-transfer-handoff-20261211/cache-mixed-results.json) · [SDK burst](durable-transfer-handoff-20261211/cache-mixed-sdk.json) · [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48651944138/artifacts/16456914466)

## Exact crash and stale-range recovery

Each variant passed three targeted cases against the same SQLite files. The first SIGKILL interrupted schedule ID 8 after its transfer row committed and before notification. The second SIGKILL interrupted the same decision after the Matching offer returned and before acknowledgment. The durable row hash and encoding were identical before and after the kills. The stale-range case advanced only the database's range ID from 2 to 3 while History was paused after commit, then resumed History in place. The original SDK workflow recovered at range 4. Each of the six original run IDs completed exactly once at the SDK and its history contained all 11 expected events, consecutive IDs, matching scheduled-event links, and unchanged input and output bytes. The intercepted row was removed after recovery.

The fault binaries were debug builds with the explicit injection feature enabled. Tail History live SHA-256 was `8769280ca6c04f9186d31287a4dc654d061081208e663b57c33886be4e651d80` and cache-page History was `52a8677f6cb50f25dc75765d330904d62b3ba754463991c54b4d110eb9006ce7`. Both archives matched their registered digests, `0f08e6c51912eada6097a1d33043fafb374c744cf4828f2f4ac77bb8cb7be101` and `2dc4b8a6d79c9b71a4b01a2fa12b00a94056df08396102cceaa0df90ca320e18`. The retained case files include full SDK histories, service and SDK process identities, database inodes, and before/after transfer row identities. [Tail cases](durable-transfer-handoff-20261211/tail-fault-recovery.json) · [Cache-page cases](durable-transfer-handoff-20261211/cache-fault-recovery.json) · [Tail archive](https://github.com/auenkr/cadence-rust/actions/runs/48655094103/artifacts/16460366553) · [Cache-page archive](https://github.com/auenkr/cadence-rust/actions/runs/48655102316/artifacts/16461036289)

## Source audit

The stock mutation writes the transfer row with the execution update and through the shard's write gate. Successful results advance the commit-aware watermark and inject the typed task while the gate is held. Uncertain outcomes use the existing error notification and range renewal, and a cancelled write clears the relevant cache through its drop guard. Neither variant dispatches from the commit handler. [Execution update and cancellation guard](../../rust/crates/cadence-history/src/wiring/assembly/engine_cache.rs)

Both variants use the original queue advance and its persisted read boundary. The tail variant retains the existing pending-work tracker when the stock same-predicate merge would produce the same ordered ranges. For the cache-page variant, a strict underfill guarantees that the stock loop would also consume every included range during that load. It delegates page-sized results back to the stock loop so that the original read level stays valid even when the last task fills the page and the remaining ranges are empty. A current local range check restricts the optimization to the cache's previously observed range. Durable write fencing still relies on the transaction's range ID check.

The tail path also omits the ordinary merge's monitor remove-and-set sequence. The tracked task count stays the same when the incoming range is empty of loaded tasks, but the stock set can reevaluate the critical pending-task alert after a threshold change. The tail gate covers the maximum pending-task admission threshold. A production change would also need to preserve the alert reevaluation. The cache-page path checks whether shadow comparison is due at admission. A batch can span a sampling deadline that a later stock read would have observed. These timing differences concern queue diagnostics, with the durable reader and acknowledgment contracts exercised separately. [Tail monitor call sites](../../rust/crates/cadence-history/src/queuev2/virtual_queue.rs) · [Shadow sampling code](https://github.com/auenkr/cadence-rust/blob/375f789010097838c63ab28fbf5a04f5a5ed07be/rust/crates/cadence-history/src/queuev2/queue_reader_cached_immediate.rs)

The task processor and Matching calls are common to both arms. After the existing executor handles the outcome, the existing task acknowledgment updates the pending tracker. Queue-state updates prune acknowledged tasks and advance the exclusive durable deletion boundary using the oldest pending task or unread progress. Rebuilding a cache or opening the same database files after process loss goes through the durable reader and the same checkpoint. [Virtual slices](../../rust/crates/cadence-history/src/queuev2/virtual_slice.rs) · [Queue acknowledgment](../../rust/crates/cadence-history/src/queuev2/queue_base.rs) · [Matching RPC adapter](../../rust/crates/cadence-history/src/wiring/assembly/queue_deps.rs)

The stock and mixed archive ZIPs matched registered SHA-256 values `44dd197ea6743e5dab87be52c96622056dec4660b11bf1908a2783c21c21fd5e` and `fe9d3c6be287bc658613ec60322f6f77508c2e93380341979191447bbb8751d7`. [Stock archive](https://github.com/auenkr/cadence-rust/actions/runs/48647893720/artifacts/16454799530) · [Mixed archive](https://github.com/auenkr/cadence-rust/actions/runs/48649497320/artifacts/16457154701)

## Stock on-CPU attribution

The independent profiler completed 6,000 durable echoes and 1,800 ten-activity workflows with zero SDK errors. Its sampled periods represented 93.8% and 95.1% of measured History cgroup CPU. The workload runs with the verified release executable, two shared server CPUs, and tracing disabled. The CPU-clock groups count a sample once if any stack frame matches. They overlap and exclude work whose symbols or ancestry were unavailable. [Profile reduction](durable-transfer-handoff-20261211/profile-summary.json) · [Raw archive](https://github.com/auenkr/cadence-rust/actions/runs/48653931933/artifacts/16458639060)

| History CPU-ms per successful SDK workflow | Echo | Ten activities |
| --- | ---: | ---: |
| History cgroup CPU | 8.392 | 34.004 |
| Any Queue V2 frame | 0.361 | 1.661 |
| Virtual slice frame | 0.052 | 0.206 |
| Cached-reader frame | 0.112 | 0.515 |
| Advance or merge frame | 0.055 | 0.212 |
| Active transfer executor frame | 0.155 | 0.424 |
| Matching offer transport adapter frame | 0.162 | 0.722 |
| HTTP/2, Hyper or tonic frame | 0.931 | 4.187 |

The two variants target parts of a named Queue V2 fraction of about 2.4% and 2.5% of stack CPU in these cells. Queue V2 attribution includes timer and visibility work. It cannot establish a speedup or an upper bound for an individual optimization, since call stacks can miss inlined work and an execution change can affect other roles. It does establish how little of the available attributed CPU sits in the direct operations being replaced. The profile archive matched SHA-256 `ffce8bd249462941b5067d965c17bb7811d7ea9910ce53826445d832faec98ab`.

Reclassifying the same profiles attributed 0.284 echo and 1.329 activity CPU-ms to stacks containing both Queue V2 and a lock or scheduler frame. The stock channel already coalesces notifications. The diagnostic counts leave 0.300 echo and 1.086 activity immediate notification receives per completion without a corresponding transfer range advance. Open-coded acknowledgment and range deletion stacks account for 0.021 and 0.046 CPU-ms. Formatting or vector allocation frames account for 0.019 and 0.086 CPU-ms in the cached reader and 0.064 and 0.275 CPU-ms in the History Matching offer adapter. Those inclusive groups overlap with other operations and cannot assign all the measured CPU to one call site. [Scoped attribution](durable-transfer-handoff-20261211/queue-attribution.json) · [Verified archive](https://github.com/auenkr/cadence-rust/actions/runs/48656784806/artifacts/16462025195)

## Offer preparation follow-up

The original offer path formats and parses the same two-second gRPC timeout on every call. The immediate cache also formats its snapshot under its mutex before it knows whether debug or shadow comparison will use the string. The separate follow-up builds one History executable with a switch for both changes. It lazily constructs the exact Tonic timeout header once, by calling Tonic's existing setter, and snapshots the same cache bounds and size under the mutex. If debug or shadow comparison needs formatting, it renders that snapshot after releasing the mutex. The original routing, metadata, RPC deadline, task processing, and durable checkpoint code still runs. The reversed pairs use this one executable and unchanged peer and SDK executables. The diagnostic cells count timeout formatting operations and successful non-shadow cache reads that avoid formatting, with debug logging off in both arms. Both variants remain gated while these runs complete. [Source and harness](https://github.com/auenkr/cadence-rust/tree/f540d6efabc1da7be8efd761c6937c624d06c370/)

| Run | Head | Result |
| --- | --- | --- |
| [48657381360](https://github.com/auenkr/cadence-rust/actions/runs/48657381360) | `29f983cb8f6d387e7e97cca33300e8e82b0815fb` | Hosted formatting reported one line wrap, applied in the follow-up. |
| [48657782948](https://github.com/auenkr/cadence-rust/actions/runs/48657782948) | `f540d6efabc1da7be8efd761c6937c624d06c370` | Success. Formatting, fresh-target workspace Clippy and tests passed with 4,093 passing, zero failures, and 45 ignored. |
| [48657784007](https://github.com/auenkr/cadence-rust/actions/runs/48657784007) | `f540d6efabc1da7be8efd761c6937c624d06c370` | Success. Offer preparation comparison completed 33,900 SDK workflows and 12 same-file recovery checks. |
| [48659402027](https://github.com/auenkr/cadence-rust/actions/runs/48659402027) | `a78c94768ff81f50aaedce68b212ec0ebd73143c` | Success. Recovered all five original SDK runs against the original Go peers on MySQL. Confirmed 15 timeout-format and four cache-format elisions. |

All mixed History launches used live SHA-256 `290334a13a572ac5214f1830bea2e5fd5bc69c1b55a4c40ecdae3c7eba158043`. The SDK and Go server executable hashes are retained with the five cases. The archive matched SHA-256 `e85ae85e1694869508d54f1d60cbb7f057595d704ca7aeb7d8798f07358ea083`. [Live results](durable-transfer-handoff-20261211/offer-mixed-results.json) · [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48659402027/artifacts/16463090347)

## Covered cache-page release comparison

The comparison on one AMD EPYC 9V45 runner completed 33,900 SDK workflows without errors and verified the same sampled history and database inodes after SIGKILL in all 12 cells. All cells used History live SHA-256 `2830face4823adc6b47001ed7efeb9318e90f9dc5f4271567d0a741f844a9c2f`, the same other service and SDK binaries, two shared server CPUs, and SQLite WAL/FULL on ext4. The ext4 runner had `nobarrier`, so these are process-loss tests.

| Workload and pair | Full workflows/s stock → experiment | Middle-half workflows/s stock → experiment | Stack CPU-ms/flow stock → experiment | System CPU-ms/flow stock → experiment | p99 ms stock → experiment | Peak MiB stock → experiment |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Echo 1 | 138.02 → 138.78 | 135.74 → 139.54 | 11.47 → 11.71 | 3.89 → 3.84 | 1,863 → 1,921 | 389.0 → 375.3 |
| Echo 2 | 129.41 → 133.54 | 127.77 → 132.76 | 12.53 → 11.98 | 4.02 → 3.89 | 2,153 → 1,588 | 374.3 → 366.8 |
| Ten activities 1 | 27.89 → 28.98 | 30.27 → 30.22 | 58.06 → 55.41 | 24.00 → 23.26 | 7,998 → 7,221 | 391.9 → 403.8 |
| Ten activities 2 | 28.14 → 29.46 | 29.90 → 32.37 | 58.38 → 55.33 | 24.67 → 24.80 | 7,753 → 8,473 | 411.5 → 402.1 |

Across 1,000 traced echoes, 544 batches replaced 2,565 per-range cache reads, eliminating 2,021 reads. Across 350 traced ten-activity workflows, 768 batches replaced 2,631 per-range reads, eliminating 1,863 reads. The eliminated reads were served by the immediate cache in the ordinary path. Echo Matching offers stayed at 2.0 per workflow. Ten-activity offers were 7.48 and 7.50 per workflow. Full throughput rose by 0.6–3.2% for echoes and 3.9–4.7% for ten activities, with mixed p99 and system CPU. The fastest echo cell still spent 11.71 stack CPU-ms per workflow, including 5.43 ms in the other services. The archive matched SHA-256 `7a9393f666972155aee2f800342d499a182a21e765a18671e363ff53bbfb7be9`. [Paired data and live executable hashes](durable-transfer-handoff-20261211/cache-paired.json) · [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48651154068/artifacts/16463235889)

## Tail-reuse release comparison

The comparison on one AMD EPYC 7763 runner completed 33,900 SDK workflows without errors and verified the same sampled history and database inodes after SIGKILL in all 12 cells. All cells used History live SHA-256 `ec30b82f698e3332ac6260c740db65d864a84cc5a71b4a1e633cb9819df33652`, the same other service and SDK binaries, two shared server CPUs, and SQLite WAL/FULL on ext4.

| Workload and pair | Full workflows/s stock → experiment | Middle-half workflows/s stock → experiment | Stack CPU-ms/flow stock → experiment | System CPU-ms/flow stock → experiment | p99 ms stock → experiment | Peak MiB stock → experiment |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Echo 1 | 102.65 → 106.28 | 101.86 → 105.16 | 16.37 → 15.66 | 6.29 → 6.15 | 1,966 → 2,022 | 376.3 → 367.4 |
| Echo 2 | 104.46 → 105.02 | 104.20 → 104.20 | 16.21 → 15.84 | 6.14 → 6.14 | 2,007 → 1,690 | 362.4 → 368.2 |
| Ten activities 1 | 23.38 → 23.64 | 23.23 → 23.62 | 71.29 → 70.78 | 28.61 → 28.57 | 8,095 → 8,379 | 392.8 → 392.1 |
| Ten activities 2 | 23.96 → 24.29 | 24.00 → 24.63 | 69.47 → 68.93 | 28.90 → 28.97 | 7,796 → 8,048 | 387.5 → 383.8 |

The diagnostic cells replaced 2,616 stock slice merges across 1,000 echoes, and 3,015 across 350 ten-activity workflows. The remaining stock merge calls were 0.035 and 0.071 per workflow respectively. Matching offer counts stayed at 2.0 per echo and about 7.5 per activity workflow. Full throughput rose by 0.5–3.5% for echoes and 1.1–1.4% for ten activities, with higher ten-activity p99 in both pairs. The archive matched SHA-256 `122bd4bcd23283ed880076973a6c762a19c405b176f86b3c0a5d3fd8934902b2`. [Paired data and live executable hashes](durable-transfer-handoff-20261211/tail-paired.json) · [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48649236766/artifacts/16463036994)

## Offer preparation release comparison

The comparison on one Intel Xeon 6975P-C runner completed 33,900 SDK workflows with zero errors. It verified the same sampled history and database inodes after SIGKILL in all 12 cells. All cells used History live SHA-256 `cb77691e37d73a6b26062158bdbb5c9a8648d94a4d300581c0d08036aba5e618`, the same other service and SDK binaries, two shared server CPUs, and SQLite WAL/FULL on ext4. History used a standalone thin-LTO release build for this comparison. The experimental switch was the only change within each pair.

| Workload and pair | Full workflows/s stock → experiment | Middle-half workflows/s stock → experiment | Stack CPU-ms/flow stock → experiment | System CPU-ms/flow stock → experiment | p99 ms stock → experiment | Peak MiB stock → experiment |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Echo 1 | 181.64 → 183.49 | 177.95 → 182.38 | 9.26 → 9.32 | 2.30 → 2.33 | 1,218 → 1,112 | 400.0 → 389.2 |
| Echo 2 | 177.88 → 182.89 | 175.83 → 181.24 | 9.47 → 9.35 | 2.34 → 2.32 | 1,301 → 1,118 | 388.8 → 390.9 |
| Ten activities 1 | 38.94 → 39.59 | 39.83 → 40.07 | 43.66 → 42.73 | 12.62 → 12.45 | 5,053 → 5,114 | 409.2 → 403.5 |
| Ten activities 2 | 39.38 → 39.91 | 39.97 → 40.14 | 42.62 → 42.68 | 12.21 → 12.21 | 4,858 → 4,903 | 391.4 → 413.0 |

The follow-up counted 2,595 cache diagnostic formats skipped and 2,059 timeout headers reused across 1,000 traced echoes. For the 350 traced ten-activity workflows, the counts were 2,936 and 4,235. The reuse count includes Matching calls using the same transfer metadata helper. Decision offers stayed at 2.0 per echo and varied from 7.55 to 7.45 per ten-activity workflow. Full throughput rose by 1.0–2.8% for echoes and 1.4–1.7% for ten activities. Echo p99 fell in both pairs while total and system CPU moved in opposite directions. The ten-activity p99 rose slightly in both pairs. The archive matched SHA-256 `8f35b314af27ae7891864b094ea99408979b14095d661aa8c39fd14d4fd40444`. [Paired data and live executable hashes](durable-transfer-handoff-20261211/offer-paired.json) · [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48657784007/artifacts/16464372612)

## Disposition

Across the three comparisons, 101,700 measured SDK workflows and 36 sampled same-file recovery checks passed. Compare each experiment only with its own same-runner control. The fastest candidate echo reached 183.49 workflows/s over the full window and 182.38 in the middle half. At 9.32 server CPU-ms per echo, the other services alone accounted for 4.13 CPU-ms, over eight times the full 0.513 CPU-ms budget for 3,899/s. These prototypes remain on opt-in evaluation branches. The largest full-throughput gain was 4.7%, and the paired tail, system CPU, and memory results vary. The tests exercised process recovery with WAL/FULL. The hosted mount's physical power-loss durability was outside the test.

The three paired JSON files retain p95 and p99, complete per-role user and system CPU, cgroup peak memory, traced work counts, runner attributes, and live executable hashes. They were produced from the registered and digest-verified Actions archives. The reducer checks the reverse order, completion populations, binary identity, exact recovery histories, and same-file identity. [Evidence reducer](../../evals/benchmark/report-transfer-pairs.py)
