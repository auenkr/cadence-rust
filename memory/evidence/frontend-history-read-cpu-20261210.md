# Frontend history branch read experiment

The control is `27ec956b1e2b367ce7a5d2485420ba727ad3c4b9`. The Rust source of the starting branch had the same tree as the control. The candidate runtime commit is `a8e52be70d6f8a610d187a7b2b3315c5ab3a50be`, Rust tree `56b5e42727a7651f37184dbe3844e174cb3c4e58`. The experiment branch is `t3/frontend-history-read-cpu`. The benchmark uses the existing two-CPU durable SQLite harness from profile branch commit `4b3389c7d`.

## Echo profile and source audit

The upstream Frontend profile used the exact control Rust tree, Go SDK `v1.4.0-rc.3` at `511cbbe65c7d1dba3079c204da894ec568f25eea` over TChannel, 1 KiB payload, sticky execution off, 6,000 measured workflows per cell at concurrency 128, and software CPU-clock sampling at 199 Hz. The replay script partitions each stack by concrete descendant frames of `cadence_persistence::history_reader::read_history_branch`. The following shares have total Frontend sampled CPU as the denominator. The corresponding archived inputs and CPU weights replay from the two gzip files at `4b3389c7d:memory/evidence/frontend-throughput-profile-48507262660/`. Their SHA-256 values are `b99830f09eb4cfb2ae63ed0cbf4535ad90b9fc7cafb84f568d2abf933a4f9d37` and `c201aaa61e3a313f890e72e6557670fb4aa04a9c2b26ff5909911d7550a8d6df` in cell order. [Original hosted profile](https://github.com/auenkr/cadence-rust/actions/runs/48507262660)

| Disjoint sampled group | Cell 1 | Cell 2 |
| --- | ---: | ---: |
| Full branch read | 13.80% | 13.38% |
| SQLite row advancement | 9.28% | 8.57% |
| Other SQL query and column materialization | 0.95% | 1.06% |
| Store call and row conversion outside the SQL query | 0.46% | 0.34% |
| History blob decode | 2.52% | 2.86% |
| Branch and store paging outside the selector | 0.41% | 0.49% |
| Reader self and unattributed descendants | 0.19% | 0.05% |

In the row-advancement group, `sqlite3_step` and descendants account for 341 of 343 and 329 of 330 samples. This includes the VM and any filesystem costs under it. Other SQL includes query preparation, bind, fetch, and the copy from borrowed rusqlite columns to owned SQL values. The store selector converts those values into typed history rows, including a further clone of payload and encoding. Its outside-query attribution includes other store work, so neither the row copy nor its allocator cost has an independent CPU estimate. The decoder's typed `History::from_thrift` subtree accounted for 62 of 93 and 79 of 110 decoder samples. Generic Thrift structure parsing accounted for 19 and 22, with the remainder in copies and drops. Inlining and generic allocation symbols prevent direct attribution of the eliminated clones. Branch paging decodes the branch token, selects an ancestor range, applies the store cursor and transaction order, and emits the persistence token. [Echo re-analysis](frontend-history-read-cpu/echo-baseline-stacks.txt)

The benchmark's measured `r.Get` invokes SDK `ExecuteWorkflow`'s history iterator with `CloseEvent` and `waitForNewEvent=true`. The SDK leaves maximum page size unset. Frontend polls mutable state, reads from `last_first_event_id` through `next_event_id` upon closure, and selects the last event from the page. The workflow worker's non-sticky decision polls also use `HistoryAccess::read_full_page`, starting from event 1. The archived branch samples share that blocking task frame, so the stack totals cannot attribute CPU separately to the result fetch and decision polls. Go's equivalents are `GetWorkflowExecutionHistory`, `createPollForDecisionTaskResponse`, and `ReadFullPageV2Events`. [SDK source](https://github.com/uber-go/cadence-client/blob/v1.4.0-rc.3/internal/internal_workflow_client.go)

The echo driver's `historyGaps` queries use `AllEvent`, with long-poll off. They run after writing the final measurement marker for the slowest 5% and up to 20 random fast workflows, 320 lookups per 6,000 successes. The recorder checks the marker every 0.5 s and the cgroup collector also observes it asynchronously, so the original echo capture can include some diagnostic calls at the trailing boundary. Follow-up diagnostic runs suppress `historyGaps` in both arms. The longer workload still includes its required SDK query replay inside measurement and returns the verified state for 400 completed activities, producing more than 1,200 history events. Page size 32 stresses continuation traffic, while 1,000 matches the stock Frontend setting. Both cover SDK result retrieval. Long-run profile fractions are diagnostic and come from separate runners. Release comparisons alternate within individual runners.

## Runtime change

The configured page size is the SQL node-row limit and the decoded event threshold for Frontend. A stored node may hold several events. Frontend keeps each accepted node batch intact while it fills the page, and its continuation can carry both a branch range and the store cursor. The close-event request typically reads only the final node batch, while decision tasks and the longer workload's query replay can follow multiple tokens.

The candidate consumes already-owned SQL or native rows during transaction filtering, moves each surviving payload into the existing `DataBlob` decoder, and moves the exact bytes into the response after validation. That removes three full byte-buffer clones from accepted decoded rows. Raw branch reads also benefit from the first move when operating through the same selector. There is no new cache or durable write. Query, row ordering and version checks, cursor interpretation and serialization, accepted bytes, decoded objects, error mapping, and Frontend's raw, close-event and long-poll decisions follow the same code. In particular this does not replace the Frontend public raw-history path with export's decode-free raw path, which would skip event validation and advance different token fields. The existing opaque paging test now checks the exact accepted bytes on both pages across a skipped transaction. SQLite adapter materialization and the Thrift codec remain common code with their original behavior. Only the Frontend runtime image varies in release A/B. [Candidate source](https://github.com/auenkr/cadence-rust/commit/a8e52be70d6f8a610d187a7b2b3315c5ab3a50be)

## Hosted runs

All validation commands run on standard `ubuntu-latest` in the public repository. Full runtime SHA and conclusion will be recorded from run artifacts.

| Lane | Head | Run |
| --- | --- | --- |
| Fresh workspace formatting, Clippy and tests | `a8e52be70` | [48525693656](https://github.com/auenkr/cadence-rust/actions/runs/48525693656) |
| Fresh MySQL Rust Frontend with Go History, Matching and Worker | `a8e52be70` | [48525693648](https://github.com/auenkr/cadence-rust/actions/runs/48525693648) |
| Release echo, four alternating Frontend-only pairs | `a8e52be70` | [48525694590](https://github.com/auenkr/cadence-rust/actions/runs/48525694590) |
| Release long history, page 32, two alternating Frontend-only pairs | `8c239126b` | [48525931335](https://github.com/auenkr/cadence-rust/actions/runs/48525931335) |
| SQLite reopen and state recovery against the existing v0.5.0 baseline | `8c239126b` | [48525931617](https://github.com/auenkr/cadence-rust/actions/runs/48525931617) |
| Echo recorder on/off, no post-measurement gap requests | `fd5a62c42` | [48526305810](https://github.com/auenkr/cadence-rust/actions/runs/48526305810) |
| Long history recorder on/off, page 32 | `fd5a62c42` | [48526305793](https://github.com/auenkr/cadence-rust/actions/runs/48526305793) |
| Long history recorder on/off, page 1,000 | `fd5a62c42` | [48526306220](https://github.com/auenkr/cadence-rust/actions/runs/48526306220) |

The diagnostic-only changes reuse the same Rust tree. Initial page 32 and page 1,000 profiles [48525931109](https://github.com/auenkr/cadence-rust/actions/runs/48525931109) and [48525931124](https://github.com/auenkr/cadence-rust/actions/runs/48525931124) were cancelled to exclude tail gap lookups. Release builds retain the original hashed SDK driver source.

To reproduce, use a scratch branch at the corresponding recorded workflow SHA. For release benchmarks dispatch `frontend-matching-benchmark.yml` with `database=sqlite-frontend`, `rust_services=all`, `profile=0`, `mysql_args=none`, `fresh_build=true`, `control_ref=27ec956b1e2b367ce7a5d2485420ba727ad3c4b9`, `sticky=false` and `payload_bytes=1024`. Echo uses `shape=echo`, `repetitions=4`, `concurrency=128`, `requests=6000` and `warmup=200`. Long history uses `shape=history`, `repetitions=2`, `concurrency=8`, `requests=32`, `warmup=4`, and `dynamic_config_extra=frontend.historyMaxPageSize:\n  - value: 32`. For profile runs drop `control_ref` and `fresh_build`, set `profile=frontend` and `repetitions=2`, and omit the override for the stock page size. For compatibility dispatch `frontend-mixed-gate.yml` with `fresh=true`, `go_matching=true`, `database=mysql`, `kafka=false`, and the candidate SHA as `rust_ref`. For recovery use `sqlite-e2e.yml` with `sqlite_v050_upgrade=true`. For workspace validation use `rust-ci.yml` with `clean_target=true`.

### SQLite recovery result

Run 48525931617 succeeded at `8c239126bee2ee3b115ef630d554380f1f9d6495`. The runner queued a Go SDK workflow signal against the v0.5.0 baseline, reopened both original SQLite database inodes with the candidate services, observed a new completed decision in the same run, and confirmed the SDK samples. Both the restart and sample exit files contain zero. The fresh candidate Frontend executable SHA-256 is `b746fd15a1d996aa965b0e3e8617ff383ef63519e8b9db9f829742dc1d097f69`. The downloaded artifact matched GitHub's digest `5a0a727ff93cd1a03a762cd9e54b3729571923d36ea9ea4445c8b743d5bff66b`. [Recovery artifact](https://github.com/auenkr/cadence-rust/actions/runs/48525931617/artifacts/16396441559)

### Mixed Go peers result

Run 48525693648 passed all 299 steps on MySQL at candidate `a8e52be70d6f8a610d187a7b2b3315c5ab3a50be`. The service inventory confirms Rust Frontend with Go History, Matching, and Worker. The raw-capable and decoded-history client steps passed, along with SDK signal and completion after the Frontend restart. The built and running Rust Frontend digests both read `67debe2fe35257406cdb223d69bfdd15320930448048bbd5018c5b4bc53502e5`. The downloaded artifact matched GitHub's digest `69b3780765081e8a38ad3a64b200806bdd18b3e2559483ab399e06375a7eddda`. [Mixed gate artifact](https://github.com/auenkr/cadence-rust/actions/runs/48525693648/artifacts/16398156482)

### Fresh workspace result

Run 48525693656 succeeded at `a8e52be70d6f8a610d187a7b2b3315c5ab3a50be`. Formatting passed. The job ran Clippy and then workspace tests in the uncached `cargo-target-final` runner directory, with both exit codes zero. Overall 4,092 tests passed, 45 were ignored and none failed across 59 summaries. All eight history-reader tests passed, including the two-page owned-byte check. The downloaded artifact matched GitHub's digest `37bb4b24c0aae4672aaa6c5072c47010e15679b2038b5bf3d174cb0d07fc4074`. [Workspace artifact](https://github.com/auenkr/cadence-rust/actions/runs/48525693656/artifacts/16395338699)

### Echo profile without post-measurement gap reads

Run 48526305810 succeeded at `fd5a62c425c6eb883b890fa85f8fc3f899f385b5`. All 24,000 workflows passed. Both recorder settings used the same symbolized candidate binary, with `-skip-history-gaps` present in every SDK invocation. The branch reader still accounted for 13.50% and 13.15% of Frontend samples. SQLite row advancement contributed 9.24% and 9.27% of all Frontend samples, other SQL query and column materialization 0.75% and 0.93%, store conversion outside query 0.33% and 0.48%, blob decode 2.60% and 2.18%, and branch and store paging 0.39% and 0.13%. These cells confirm substantial branch-read work during real SDK traffic with the gap diagnostics disabled. The original and follow-up profiles used different runtime trees and runner instances. The unsymbolized release A/B measures the candidate effect.

Runtime Frontend SHA-256 was `b2b9f9ef0ed8aa5841ebfb1b54f6778922900cea5d6bd64e5de53e88117eaf49`. The diagnostics-suppressing driver SHA-256 was `94a4d8f1823f16ce85cc57285ac6462c69af0747904158eb5e9ab6cf5b3eabbb`, with the same Go SDK pin as the release lane. Recorder-off Frontend CPU was 2.641–2.650 ms per workflow. Recorder-on Frontend CPU was 2.723–2.767 ms. The downloaded artifact matched GitHub's digest `bedfe883a3c3e36254112cb92c3298fe873211ef8df4fd11fa52a287e16de12b`. [Echo profile artifact](https://github.com/auenkr/cadence-rust/actions/runs/48526305810/artifacts/16400473438)

### Interrupted qualification recovery

The qualification branch starts from `de5712d29` on `origin/t3/frontend-history-read-cpu`. The four candidate Rust trees from the working branch, workspace and mixed gate head, release page-32 and SQLite reopen head, and profile head all resolve to `56b5e42727a7651f37184dbe3844e174cb3c4e58`. The workspace, mixed MySQL and SQLite recovery ZIPs were downloaded again and matched the digests above. Fresh workspace logs contain 4,092 passing and zero failing tests, with Clippy and test exits at zero. The mixed gate explicitly passed SDK history with and without raw support, and SDK signal and completion after the Frontend restart. The two SQLite database inode records match before and after reopen, and the SDK client observed progress on the original run.

Benchmark evidence JSON preserves each cell in execution order with source trees, image IDs, container IDs, process IDs, running binary SHA-256, SDK command, throughput, latency, per-service CPU, cgroup throttling, memory, and RSS. The archive ZIP digest covers the full original results and sample identities. Verification matched the runtime digests to the built manifests, checked the SDK result and timing sample counts with distinct workflow/run pairs, confirmed fresh cell-specific SQLite paths and WAL schema 0.1 in both databases before and after each workload, and checked the four Rust processes' two-CPU affinity and zero OOM events. The Go SDK driver marks a measured workflow successful only after the result payload matches its input and, for long history, the post-completion query replays the history and returns the expected count of 400.

### Long-history profile at page size 32

Run 48526305793 succeeded at `fd5a62c425c6eb883b890fa85f8fc3f899f385b5`. All 128 measured workflows passed. Both arms ran the same symbolized Frontend executable `b2b9f9ef0ed8aa5841ebfb1b54f6778922900cea5d6bd64e5de53e88117eaf49`, with the post-measurement gap checks disabled. The downloaded ZIP matched SHA-256 `f48b21a761b5098b3d85c5decffe829dae7ce2d551f469cd133378fa6540f303`. [Hosted artifact](https://github.com/auenkr/cadence-rust/actions/runs/48526305793/artifacts/16402000433) · [Verified cells](frontend-history-read-cpu/48526305793-verified-cells.json) · [Folded-stack attribution](frontend-history-read-cpu/history-page32-profile-48526305793/stacks.txt)

The branch reader accounted for 25.39% and 25.41% of Frontend CPU samples. SQLite row advancement accounted for 7.88% and 8.63% of total samples, other SQL materialization 0.80% and 0.95%, store conversion outside SQL 0.55% and 0.83%, blob decoding 15.58% and 14.56%, and paging outside the selector 0.33% and 0.35%. Recorder-on Frontend CPU per workflow increased 2.21% and 3.42% relative to recorder-off in the alternating pairs. Full throughput fell 4.38% and 3.28%, middle-half throughput fell 7.69% and 2.17%, and p99 rose 14.18% and 6.73%. The two diagnostic-free echo pairs showed Frontend CPU increases of 4.44% and 3.13% from the recorder. [Verified echo cells](frontend-history-read-cpu/48526305810-verified-cells.json)

### Long-history profile at stock page size 1,000

Run 48526306220 succeeded at `fd5a62c425c6eb883b890fa85f8fc3f899f385b5`. All 128 measured workflows passed. Both arms ran the same symbolized Frontend executable as page 32, with post-measurement gap checks disabled. The downloaded ZIP matched SHA-256 `26d8751f1282714906abd0c0a5a090801fb4f3cd7c21446bd825fdb6bbb14248`. [Hosted artifact](https://github.com/auenkr/cadence-rust/actions/runs/48526306220/artifacts/16401761383) · [Verified cells](frontend-history-read-cpu/48526306220-verified-cells.json) · [Folded-stack attribution](frontend-history-read-cpu/history-page1000-profile-48526306220/stacks.txt)

The branch reader accounted for 19.74% and 19.26% of Frontend CPU samples. SQLite row advancement accounted for 4.52% and 4.60% of total samples, other SQL materialization 0.48% and 0.45%, store conversion outside SQL 0.67% and 0.56%, blob decoding 13.93% and 13.39%, and paging outside the selector 0.07% and 0.14%. Recorder-on Frontend CPU per workflow increased 4.31% and 5.45% in the alternating pairs. Full throughput fell 12.77% and 6.75%, middle-half throughput fell 15.59% and 17.78%, and p99 rose 37.44% and 6.53%. The page-size profiles used separate runners, and their figures describe the recorded workloads. Release comparisons measure the optimization without a recorder.

### Release control builds

Both fresh control build artifacts identify commit `27ec956b1e2b367ce7a5d2485420ba727ad3c4b9`. Both downloads matched their published ZIP digest, and extracting the three binaries from each embedded tarball produced identical binary hashes.

| Artifact | ZIP SHA-256 |
| --- | --- |
| [Echo control build 16400893001](https://github.com/auenkr/cadence-rust/actions/runs/48525694590/artifacts/16400893001) | `d208cd96f2c4d521da9ee173659b88a46aa7b97dae9b5513e2aa134fd61a97b2` |
| [Long-history control build 16399339991](https://github.com/auenkr/cadence-rust/actions/runs/48525931335/artifacts/16399339991) | `2e55c75e6b4cb8c54f99a5f5a018157b5f07327c190e2adea9623d465251570d` |

| Control binary | SHA-256 |
| --- | --- |
| `cadence-server` (Frontend and Matching) | `a00132b43bf2500110ff2af900a51619417307dfed08ce7823af6cd93b98d1ae` |
| `cadence-history` | `240a9c343d853cc598f94b068c68f4682a052eb09ed467a4bd33d024dae1f132` |
| `cadence-worker` | `9dfe36b9c659231ad57bf8bceeb7929d83daf1d36ee17afa1a9c17a521fe7ec7` |

### Release echo on durable SQLite

Run 48525694590 succeeded at `a8e52be70d6f8a610d187a7b2b3315c5ab3a50be` with all 48,000 measured workflows passing. The candidate Frontend executable SHA-256 was `7ff24db428117221277a47ce9fa2c71446707c2f5a14aef1cf40255672568c27`. Matching, History, and Worker ran the verified control images and binaries in every cell. The Go SDK driver SHA-256 was `82c24d811f95644ca5680f2c615ef6058f505449da447d3ba8c666102b237277`. The ZIP matched SHA-256 `cfbf12945ef2f876b8b39b05638c96d02c69a3ae38d2fcbad2072e734bf66885`. All cells had zero service CPU throttling and OOMs. [Hosted artifact](https://github.com/auenkr/cadence-rust/actions/runs/48525694590/artifacts/16405984029) · [Verified cells](frontend-history-read-cpu/48525694590-verified-cells.json)

Changes are relative to the control in each alternating pair on AMD EPYC 9V74. CPU is normalized by successful workflows. Full throughput includes the whole measured SDK interval and the middle-half rate uses the interval between the 25th and 75th percentile completion times.

| Pair | Frontend CPU | Stack CPU | Full rate | Middle-half rate | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | −2.22% | −4.04% | +19.12% | +38.52% | −17.96% | −5.02% | +27.25% |
| 2 | +1.85% | −2.84% | +61.92% | +47.59% | −39.22% | −52.15% | −49.42% |
| 3 | +1.29% | +6.41% | −16.70% | +5.47% | +19.79% | +34.71% | +74.44% |
| 4 | −1.03% | −2.66% | +24.16% | +30.84% | −26.92% | −20.45% | −16.44% |

Median paired change was **+0.13% Frontend CPU**, +21.64% full throughput, +34.68% middle-half throughput, and +5.40% p99. Frontend CPU varied from a 2.22% reduction to a 1.85% increase. The large wall-time swings coincide with CPU changes from the fixed peer processes and mixed tail latency, so the consistent middle-half direction alone is insufficient to attribute a repeatable improvement to the Frontend copies.

### Release long history at page size 32

Run 48525931335 succeeded at `8c239126bee2ee3b115ef630d554380f1f9d6495` with all 128 measured workflows passing, including the completed-history replay and 400-activity state checks. The candidate and control Frontend executable SHA-256 values and Go SDK driver SHA-256 matched the release echo run byte for byte. Runtime digests and image IDs confirmed that only the Frontend image changed between arms. The same page-size override was mounted in all four Frontend containers. The ZIP matched SHA-256 `249df276eeb6cfe7133115d468cd7a96c1b608cdc171e3ddd0dcc9bb075223d0`. All four resource collectors completed with zero CPU throttling and OOMs. [Hosted artifact](https://github.com/auenkr/cadence-rust/actions/runs/48525931335/artifacts/16408095635) · [Verified cells](frontend-history-read-cpu/48525931335-verified-cells.json)

| Pair | Frontend CPU | Stack CPU | Full rate | Middle-half rate | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | +0.13% | −0.39% | +0.89% | −4.82% | −0.94% | −1.15% | −0.95% |
| 2 | +0.70% | +0.45% | −0.72% | −1.89% | +5.99% | +0.19% | +0.08% |

The alternating pairs ran on one AMD EPYC 7763 runner. Median paired change was **+0.41% Frontend CPU**, +0.09% full throughput, −3.35% middle-half throughput, and −0.44% p99. Peak aggregate sampled cgroup memory increased 7.94% and 2.75%. The larger read and decode workload provided no CPU saving in either pair.

### Qualification decision

Archive the copy-elision candidate at `a8e52be70d6f8a610d187a7b2b3315c5ab3a50be` on the experiment and qualification branches. The fresh workspace, mixed Go/Rust and SQLite reopen gates passed. The release measurements fail to establish a repeatable performance win across CPU, throughput and latency. The echo middle-half gain is worth preserving alongside the flat Frontend CPU, conflicting full-window and tail results, and the lack of corroboration in long history. The profiles remain evidence of where read CPU goes under these workloads. All original qualification runs completed successfully.
