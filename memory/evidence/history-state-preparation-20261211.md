# Native History state preparation

This lane starts from `064f932e104b0cb0912ea8dfd7ca2a6d3612c6e2`. The fixed Go SDK echo target of 3,899 workflows/s on two CPUs gives the whole stack 0.513 CPU-ms per completion. The pinned replay measured a 0.246 CPU-ms History engine and execution-row encoding envelope with 92.2% local activity dispatch and 7.8% Matching fallback. Creation and both decision completions accounted for about 65% of the clocked local route. [Pinned replay](history-native-replay-20261211.md)

## Attribution scope

The pinned fixture does not attach a shard events cache. Its first terminal decision takes the start-event cache-miss path even on an otherwise healthy run. That path reads and decodes the first history batch on a Tokio blocking worker. The original thread CPU clock counts caller-side submission and wake work and excludes the blocking worker's CPU. A second profile uses the real shard event cache with its configured count and TTL. Each test harness owns a shard cache. The cache is populated through ordinary event creation, including insertion under the workflow and run IDs on start. The replay still uses in-memory execution and history-node stores, no-op notifications and metrics, a test clock, and a local active-cluster stub. The production-active cluster lookup and refresh of failover versions therefore sit outside this measured CPU scope. [Replay harness](https://github.com/auenkr/cadence-rust/blob/293dd7a2b3f4f8a17776141f902e350d0d8fd995/rust/crates/cadence-history/src/wiring/assembly/history_replay.rs#L211) · [Terminal event preloading](../../rust/crates/cadence-history/src/wiring/assembly/engine_decision.rs:831) · [Start event read](../../rust/crates/cadence-history/src/wiring/assembly/engine_events.rs:888) · [Production events-cache wiring](../../rust/crates/cadence-history/src/wiring/assembly/engine_factory.rs:165)

## Hosted runs

| Run | Head | Conclusion |
| --- | --- | --- |
| [48704983178](https://github.com/auenkr/cadence-rust/actions/runs/48704983178) | `13ab54574446df48c90dcb72adbc799abc5c96ac` | Failed to locate the perf binary after installing the generic Linux tools. |
| [48705142737](https://github.com/auenkr/cadence-rust/actions/runs/48705142737) | `016b49e58baadd38be8df51020c8a013b3e378dc` | Passed fixture verification and symbolized profiling with the original cache-disabled replay. |
| [48705536617](https://github.com/auenkr/cadence-rust/actions/runs/48705536617) | `293dd7a2b3f4f8a17776141f902e350d0d8fd995` | Passed fixture verification and symbolized profiling with the shard events cache enabled. |

The two successful jobs ran on separate AMD EPYC 9V45 Ubuntu runners, each with the test workers pinned to logical CPUs 0 and 2 on distinct physical cores. Both used fresh targets, thin LTO, 16 codegen units, line tables, Rust frame pointers, rustc 1.100.1, and perf 7.0.14. Perf sampled `cpu-clock:u` at 997 Hz and reported zero lost samples in both jobs. Formatting produced empty patches. Each replay performed 49,152 workflows per route in each of its two timing modes, in addition to warmup and untimed verification. The native verification checked the same captured 11 events on each route, six local or seven fallback batches, closed row projections, condition retry, stale shard ownership, and decision rollback. [Cold archive](https://github.com/auenkr/cadence-rust/actions/runs/48705142737/artifacts/16482378969) · [Cached archive](https://github.com/auenkr/cadence-rust/actions/runs/48705536617/artifacts/16483369548)

| Run | Replay binary SHA-256 | Verified archive SHA-256 |
| --- | --- | --- |
| Cold | `d7edf9920ebd030b462b8e628c385c5484f5d1a9f5756577b04677a250a82635` | `9fa7a59ff85d1debe61f8ddbdd92fc07847138ad347dea93d864d104868cbe5f` |
| Cached | `577eb81b95ae7eadc16111f70f369e1b10e93a9d0c726ea2ceafae056d116991` | `9cfd951802e09fd3910ef2618cceece08c575c8c3740dff8e9859e4a1176668a` |

Dispatch with `gh workflow run history-replay.yml --ref t3/history-state-preparation -f profile=true`. Add `-f cache_events=true` for the cached run. Use `python3 evals/benchmark/history-replay/profile.py <artifact>/samples.txt.gz` for the stack reduction and `evals/benchmark/history-replay/summarize.py` for the replay clocks. The original stack archives expire after three days. The per-run reductions, clocks, hashes and verification output are retained here. [Evidence directory](history-state-preparation-20261211/)

## Replay clocks

| Scope | Cold median CPU µs per workflow | Cached median CPU µs per workflow |
| --- | ---: | ---: |
| Local engine | 110.12 | 105.48 |
| Matching fallback engine | 129.62 | 116.64 |
| Weighted engine | 112.86 | 107.08 |
| Weighted SQL execution-row encode | 8.22 | 8.06 |
| Weighted engine plus SQL encode | **121.32** | **115.01** |
| Local create | 27.56 | 30.97 |
| Local decision completion scheduling the activity | 24.99 | 27.50 |
| Local terminal decision completion | 23.88 | 17.73 |
| Fallback create | 28.87 | 32.61 |
| Fallback decision completion scheduling the activity | 22.54 | 22.17 |
| Fallback terminal decision completion | 23.04 | 16.55 |

The weighted engine-plus-SQL range was 114.25–159.20 µs cold and 107.77–132.78 µs cached. These clocks use the same aggregation as the pinned 0.246-ms result, including the 92.2% local-route weighting. The initial result used an AMD EPYC 7763 runner and an ordinary optimized build. The absolute observations here describe different hosts and profiled executables. They cannot establish a speedup relative to that result or a paired cache effect between these two jobs. The transition rows use the separately clocked mode and include replay request construction.

## Symbolized phases

The reducer identified 26,328 replay samples from the cold job and 23,368 from the cached job. It removed 2,703 and 2,551 standalone codec samples, respectively, and left verification and unrecognized outer samples outside the phase table. The estimates below multiply each count by the mean perf event period and divide by the 196,608 timed workflows across both routes and timing modes. They are a balanced-route user CPU estimate. The recorded stacks also include warmup, whose workflow count is 0.26% of the timed count, and fixture cleanup outside the primary clock. The profile includes blocking-worker samples. The nearest recognized phase on a stack gets the exclusive sample. Generic engine frames without a more specific phase remain in other engine work. [Cold stack counts](history-state-preparation-20261211/cold/profile.json) · [Cached stack counts](history-state-preparation-20261211/cached/profile.json)

| Exclusive phase | Cold samples / CPU µs per workflow | Cached samples / CPU µs per workflow |
| --- | ---: | ---: |
| Transaction preparation and mutation assembly | 5,767 / 29.42 | 5,164 / 26.34 |
| State apply and validation | 2,358 / 12.03 | 2,237 / 11.41 |
| Task derivation and ID allocation | 351 / 1.79 | 318 / 1.62 |
| Execution cache and admission | 1,525 / 7.78 | 1,464 / 7.47 |
| Shard event cache | 6 / 0.03 | 1,707 / 8.71 |
| History blob codec | 2,716 / 13.86 | 1,138 / 5.81 |
| Mutable-state and task-row blob encoding | 750 / 3.83 | 614 / 3.13 |
| Fixture stores | 1,764 / 9.00 | 1,585 / 8.09 |
| Replay request construction and driver | 1,837 / 9.37 | 1,512 / 7.71 |
| Fixture reset outside clocked batches | 1,108 / 5.65 | 1,363 / 6.95 |
| Other engine work | 6,404 / 32.67 | 5,355 / 27.32 |

The cold history-read subtree accounts for 2,112 inclusive samples, or 10.77 µs per workflow. The cached run recorded zero samples under the recognized history-read frame. This is consistent with the native cached fixture and prior durable SDK echo. A cold replay that bypassed the terminal preload could remove work from that forced cache-miss path, so its full saving would not carry over to the measured cache-hit path.

The cached run attributed 13.22 µs to the entire inclusive close transaction, including required history and persistence-state preparation. The identifiable buffered flush and event-ID assignment account for 1.17 µs, decision attribute validation for 0.97 µs, cache metrics-scope construction for 0.44 µs, and timer selection for 0.27 µs. These are estimates for whole named subtrees, including work each candidate would still need. Other engine work is spread across broad entry-point and helper frames. The largest residual anchor is the locked start helper at 617 samples, about 3.15 µs. The next anchors are decision start, decision completion admission, and the create write. They do not identify one redundant phase.

## Source audit

- Start appends the first history batch before creating the execution and its tasks. The standalone start context installs its fresh state after the durable write. A later run-key cache miss loads the committed generation and can verify or repair its checksum. A handoff of the original start builder would bypass that load boundary. [Start write](../../rust/crates/cadence-history/src/wiring/assembly/engine_start.rs:684) · [State reload](../../rust/crates/cadence-history/src/wiring/assembly/engine_cache.rs:344)
- The update reload and the append have separate failure and retry boundaries. A second state load before closing also refreshes bad binaries and resolves the current version. Workflow-lock ownership does not serialize domain policy or failover changes. The existing close-policy check independently validates the write version for replicated domains. [Version refresh](../../rust/crates/cadence-history/src/wiring/assembly/engine_cache.rs:327) · [Close policy](../../rust/crates/cadence-history/src/wiring/assembly/engine_close.rs:520)
- Activity close preparation constructs and orders timeout candidates and then selects the earliest candidate, even if that candidate already has a task. An exact minimum could replace sorting, but must include already-scheduled candidates and keep timestamp, event ID, and timeout type as the key. Timer generation after that point must continue to persist the selected activity's status bit with the same task row. [Activity timers](../../rust/crates/cadence-history/src/wiring/assembly/engine_tasks.rs:271)
- An earlier durable A/B already exercised in-place buffered-event extraction, moving decoded state out of the persisted envelope, and removing redundant copies at append and SQL encode. That candidate was retired after echo throughput and p99 regressed. [Prior A/B](https://github.com/auenkr/cadence-rust/blob/5d210b85d/memory/evidence/history-state-materialization-20261210.md)

## Durable profile cross-check

The prior stock History profile used the same production source files. The pinned replay adds a test-only module, fixture and dependency to that Rust tree. The original sampled echo cell recorded 12,635 History samples and 4.48 History CPU-ms per workflow. The following narrow inclusive symbol matches overlap, and compilation can hide inlined calls. They put the whole observed operations into context before estimating any removable part. [Stock run and workload](https://github.com/auenkr/cadence-rust/blob/9ca433346/memory/evidence/history-transition-cpu-20261211.md) · [Raw stock archive](https://github.com/auenkr/cadence-rust/actions/runs/48686038668/artifacts/16476720740)

| Symbol scope | Echo samples | Scaled History CPU µs per echo |
| --- | ---: | ---: |
| `close_transaction` | 202 | 71.6 |
| `flush_buffered` | 41 | 14.5 |
| `create_next_activity_timer`, `create_next_user_timer` | 2 | 0.7 |
| `preload_start_event`, `ev_start_event` | 38 | 13.5 |
| Active-cluster resolution methods | 78 | 27.7 |
| Matching domain metadata clone | 10 | 3.5 |

None of the 38 echo start-event samples also matched a branch read or selector. The activity cell recorded 12 start-event samples, of which two matched a branch read or selector. That agrees with the expectation that the benchmark's forced cache miss exercises a different terminal path from the ordinary cached echo. The existing active-cluster resolution can repeat domain cache work, including cloning metadata to inspect its active-active attributes. Its whole matched scope includes the required policy and version lookup.

## Disposition

The measured cost of independently removable work did not justify a production candidate for the 0.246-ms envelope. Timer minimum selection and cache-scope reuse address small parts of their measured subtrees. Bypassing state reload or version admission would cross the persisted-generation or failover boundary. The diagnostic branch retains the hosted replay and evidence with production History behavior preserved.
