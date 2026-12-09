# v0.5.1 MySQL connection churn

Run [48324180622](https://github.com/auenkr/cadence-rust/actions/runs/48324180622) at `5084943abe12b70cb00f7719a8d5a2b773c4eac3` failed before workload at the hosted Python import check. Run [48324451897](https://github.com/auenkr/cadence-rust/actions/runs/48324451897) at `8048654a2787172a5117b2f59c86e0c9833f92b3` reruns the diagnostic with the capture command corrected. Frozen run 48296733316 is independent.

## Source audit

- In the c128 traced run [48296776539](https://github.com/auenkr/cadence-rust/actions/runs/48296776539), the Rust statement digest counts 1,312 synchronous `SELECT @@max_allowed_packet` calls in `cadence` and 306 in `cadence_visibility`. It counts two combined packet limit, wait timeout and socket reads in `cadence`. The general log also records 1,618 synchronous packet-limit queries. Counts span 400 starts and SDK follow-up history reads. The synchronous limit read accounted for 810.5 ms of summed server statement elapsed time. That sum excludes handshake, reconnect, allocation and client work. It is neither CPU nor critical-path wall time. [Original benchmark evidence](v051-throughput-20261209.md)
- The synchronous driver `mysql` 26.0.1 executes the query in `Conn::connect` after each successful handshake when no client packet override is set. Cadence uses the vendored framing patch, which affects initial buffer sizes and leaves limit negotiation intact. Cadence directly uses `Conn`, so the vendor's synchronous `PoolConstraints::min` and `max` have no bearing on the hot path. [Driver](../../rust/vendor/mysql-26.0.1/src/conn/mod.rs) · [Vendor patch](../../rust/vendor/mysql-26.0.1/CADENCE-PATCH.md)
- Cadence's synchronous pool opens lazily when the LIFO idle list is empty, reserves an open slot before opening the socket, and retains returns up to `maxIdleConns`, clipped to its sync budget. It drops excess idle returns, lease-poisoned connections and expired leases. Checkout itself sends no ping on reuse. History discards connectivity-failed leases and retries only its existing safe operations. The deadline metadata path uses a distinct lazy `mysql_async` pool with reset enabled and immediate excess-idle recycling. For a finite total, the pools split the max-open slots. At one slot, timed calls use a shared open reservation and a separate connection. [Cadence pool](../../rust/crates/cadence-persistence/src/matching_mysql.rs) · [History retry paths](../../rust/crates/cadence-persistence/src/history_sql_backend.rs) · [Async pool options](../../rust/vendor/mysql_async-0.37.1/src/opts/mod.rs)
- Rust's configured-store builder shares the default pool among a service's task, domain, history-node, shard and SQL workflow adapters. A separately configured visibility database gets a separate pool. History constructs the common bundle in `HistoryEnv::build` and shares the default backend across its SQL workflow and history stores. Matching and Frontend share one configured-store bundle when launched together. In the split benchmark they run in separate processes, as do standalone History and Worker, which open their own bundles. The benchmark uses file-based dynamic configuration. A separately enabled ConfigStore dynamic provider can open an additional bundle. Go's SQL factory shares a ref-counted database handle across its default store adapters and constructs visibility via its separate factory/config. [Rust store builder](../../rust/crates/cadence-matching/src/matching_task_store.rs) · [History wiring](../../rust/crates/cadence-history/src/wiring/assembly/env.rs) · [Frontend/Matching launcher](../../rust/crates/cadence-matching/src/launcher.rs) · [Worker wiring](../../rust/crates/cadence-worker/src/persistence.rs) · [Go SQL factory](../../go/common/persistence/sql/factory.go)
- The benchmark's MySQL template omits both pool limits and the lifetime limit. Go calls its setters only for positive limits and inherits database/sql's unlimited maximum and two-idle default. Rust inherits unlimited sync opens and retains two idle connections in each sync pool. It also retains at most two idle connections in each of its async pools if used. Repeated synchronous opens in this configuration are consistent with two-idle saturation under bursts. Per-host endpoint counters are required to separate History from other processes and check for errors. Changing the default or caching `max_allowed_packet` across sessions would alter caller behavior. An explicit History default-store idle cap is an available compatibility-preserving diagnostic if the data support it. [Template](../../go/docker/config_template.yaml) · [Go MySQL configuration](../../go/common/persistence/sql/sqlplugin/mysql/plugin.go)

Go's pinned mysql driver v1.10.1 initializes its client packet limit from a positive default. Its handshake fetches the server variable only when the caller sets the value to zero. Cadence Go's stock MySQL template leaves the packet setting unset, which explains the absence of packet-limit queries in the stock Go capture, where physical connection counts were higher. The Rust codec uses the negotiated server value for each newly opened connection. [Go driver defaults](https://github.com/go-sql-driver/mysql/blob/v1.10.1/dsn.go) · [Go driver negotiation](https://github.com/go-sql-driver/mysql/blob/v1.10.1/connector.go) · [Rust packet setup](../../rust/vendor/mysql-26.0.1/src/conn/mod.rs)

## Passive reproduction

```sh
gh workflow run frontend-matching-benchmark.yml --ref t3/mysql-pool-churn \
  -f trace_decision=mysql-status -f service=all -f rust_services=frontend,matching,history,worker \
  -f source_ref=oci:auenkr/server@sha256:106103bd60f616e23cdd865155dc95ca07e31b98ad0563e228439b8a31daf6a5 \
  -f requests=1000 -f warmup=100 -f repetitions=2 -f concurrency=128 -f mysql_args=none
```

The harness takes MySQL global counters, account lifetime and current connection totals, selected account statement counts, packet-limit digests, and rendered store limit fields at the workload boundary. It leaves the general log and Performance Schema consumers unchanged. Socket opens and disconnects are physical MySQL counts. Prepared executions and statements on already connected hosts indicate reuse but cannot give an exact Cadence checkout total or assign every disconnect to a reason. Account snapshots exclude non-Cadence diagnostic and health-check hosts when reporting service totals. CPU and memory follow the existing SDK-marker-based collector. Account snapshots include warmup and post-measurement history reads.

## Remaining SQL work

The old c128 digest has 2,440 History appends and 2,440 shard-range ownership reads for 400 starts. The 2,039 existing-execution updates each have an execution next-event read and a current-execution read/update. Across those workloads `INSERT INTO history_node` is the highest-frequency individual write. It usually commits independently in autocommit, while the execution mutation commits its branch of current, execution, timer and transfer rows in a separate fenced transaction. The cumulative digest cannot rank these statements by CPU or separate commit wait from SQL execution. The earlier current-row candidate removed roughly four prepared executions per workflow and worsened p99 at c16/c64. The next attribution target is durable History append plus fenced mutation work per completed workflow, with statement counts and append/transaction/commit elapsed time measured separately. Preserve the shard and event fences, durable append ordering and transaction boundaries. [Append implementation](../../rust/crates/cadence-persistence/src/sql_history_store.rs) · [Mutation implementation](../../rust/crates/cadence-persistence/src/sql_workflow_store.rs) · [Prior paired SQL experiment](https://github.com/auenkr/cadence-rust/blob/45179692f9d7dafdb46c01ce7288ab2988f5874e/memory/evidence/history-mysql-current-row-20261209.md)

## Passive results

Run 48324451897 passed with 1,000 successes and zero workflow errors in each cell. The hosted artifact verifier passed. Runner 1000012297 used an AMD EPYC 7763, four vCPUs and the `ubuntu26 20261129.15.1` image. MySQL reported 8.0.46 with `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1` and `log_bin=1` throughout. The account-to-service join uses the IPs from Docker inspect. [Hosted run](https://github.com/auenkr/cadence-rust/actions/runs/48324451897) · [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48324451897/artifacts/16297153118) · [Verified extraction](v051-throughput/mysql-pool-passive.json)

| Pair and arm | Workflows/s | p95 / p99 ms | MySQL / History CPU-s per 1,000 successes | History anon peak MiB | History connects / disconnects | MySQL peak connected |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 Go | 42.30 | 4,053 / 4,596 | 29.19 / 19.33 | 96.5 | 8,969 / 8,967 | 144 |
| 1 Rust | 60.66 | 2,781 / 2,932 | 23.54 / 12.30 | 100.7 | 4,093 / 4,091 | 44 |
| 2 Rust | 60.92 | 2,593 / 2,982 | 23.51 / 12.34 | 103.5 | 4,041 / 4,039 | 48 |
| 2 Go | 44.15 | 3,639 / 4,208 | 29.03 / 19.02 | 98.4 | 9,221 / 9,219 | 112 |

History accounted for over 99.5% of new Rust service connections in both cells. It finished both cells with six open sockets, up from four. The server recorded 4,092 and 4,039 History `Quit` commands. In pair 1, one `Quit` landed before the server's current-connection decrement. Server counters reported no aborted clients, failed connects, max-connection errors or lost account/digest rows. The Rust global synchronous packet-setup counts were 4,106 and 4,049. Default-store lookups accounted for 3,536 and 3,410, while visibility accounted for 570 and 639. The combined async setup digest had four and eight calls. The connection counts, low endpoint retention, graceful quits, source pool limits and lack of failure or lifetime expiry point to idle-cap turnover. The counter mechanism does not log each lease's discard reason.

Rust History prepared 29,133 and 28,703 statements for 62,463 and 62,507 prepared executions. Each cell closed about 29,000 prepared statements in History. Go History prepared about 63,100 statements for the same number of executions per cell, consistent with its prepare-per-call behavior. Rust's statement cache already avoids many prepares but gets discarded with closed sockets. The Rust service-plus-MySQL CPU totals were 44.31 and 44.34 CPU-s per 1,000 successes. Whole-driver peak RSS was 36.88 and 35.92 MiB. These results explain the churn and justify testing the existing idle setting. They do not establish throughput impact.

### Isolated History idle-cap A/B

[Run 48326222598](https://github.com/auenkr/cadence-rust/actions/runs/48326222598) was dispatched at `a279226f5400858447e9aef7a04fd58f1a10e39a`. Both arms use the same published amd64 image and the same baseline-config template. The candidate adds one line, `maxIdleConns: 20`, to History's default MySQL store. The visibility pool, other services, maximum-open setting, lifetime, SQL, cleanup, retries and durability are the stock configuration. Twenty slots is the upstream Go development MySQL example's default-store idle setting. The harness records rendered pool config and compares that difference exactly. Three c128 pairs alternate order. Each cell starts a fresh database, warms up 100 workflows and measures 1,500 with the same SDK, echo payload and two decision pollers. The A/B adds lifetime peak process RSS and passive pool counters. It is a configuration experiment with the released runtime.

```sh
gh workflow run frontend-matching-benchmark.yml --ref t3/mysql-pool-churn \
  -f trace_decision=mysql-history-idle-ab -f service=all -f rust_services=frontend,matching,history,worker \
  -f source_ref=oci:auenkr/server@sha256:106103bd60f616e23cdd865155dc95ca07e31b98ad0563e228439b8a31daf6a5 \
  -f requests=1500 -f warmup=100 -f repetitions=3 -f concurrency=128 -f mysql_args=none
```

Run 48326222598 passed and the hosted evidence verifier confirmed the rendered config difference, matching image IDs, successful SDK workflows, all teardowns and durable MySQL settings. Runner 1000012298 used an Intel Xeon 6975P-C with four vCPUs and 15 GiB on `ubuntu26 20261129.15.1`. The image ID, Rust runtime checksums and SDK executable checksum matched the passive run. The local extraction reproduced the hosted evidence fields. The post-verifier runner spec adds one metadata field in the downloaded extraction. The complete extraction SHA256 is `79dc668bd012939822dbbb5699426d1a89b738a403ae79dc95d1505c03a8c9fc`. [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48326222598/artifacts/16297293887) · [Verified extraction](v051-throughput/mysql-pool-idle-ab.json)

| Pair and arm | Successful workflows/s | Workflow p95 / p99 ms | MySQL / History / total CPU-s per 1,000 | History peak RSS MiB | MySQL peak RSS MiB | SDK peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 stock | 52.66 | 3,387 / 3,674 | 28.17 / 8.56 / 43.17 | 164.3 | 537.5 | 36.3 |
| 1 idle 20 | 57.93 | 3,228 / 3,298 | 25.46 / 7.21 / 39.02 | 167.5 | 525.7 | 36.1 |
| 2 idle 20 | 57.61 | 3,079 / 3,112 | 25.59 / 7.37 / 39.27 | 170.1 | 527.4 | 36.7 |
| 2 stock | 48.75 | 3,532 / 3,809 | 30.72 / 8.61 / 45.77 | 162.9 | 535.7 | 36.6 |
| 3 stock | 48.50 | 3,394 / 3,760 | 30.91 / 8.78 / 46.21 | 168.0 | 538.7 | 37.0 |
| 3 idle 20 | 57.91 | 3,064 / 3,131 | 25.48 / 7.18 / 38.81 | 163.4 | 524.9 | 36.4 |

Each cell completed 1,500 measured workflows with zero errors. Total CPU covers four services plus MySQL in the SDK measurement window. RSS is the primary processes' lifetime high-water mark. This includes warmup and follows component-specific timelines. Per-cell cgroup peaks and all processes' RSS are in the extraction. Paired throughput improved 10.0%, 18.2% and 19.4%. MySQL CPU per completion fell 9.6%, 16.7% and 17.5%, while History CPU per completion fell 15.8%, 14.4% and 18.3%. p95 fell 4.7–12.8% and p99 fell 10.2–18.3%. The experiment used alternating repeated pairs. Its stock cells ranged from 48.50 to 52.66 workflows/s independently of the candidate. MySQL throttled in 235–238 of 259–261 quota periods even with the higher idle cap.

| Pair | History opens, stock → idle 20 | History disconnects | Default-store sync setup lookups | Visibility sync setup lookups | Global stmt prepares | Global stmt executes | Global explicit commits | MySQL peak connected |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 6,549 → 1,027 | 6,547 → 1,016 | 5,317 → 36 | 1,261 → 1,016 | 44,638 → 1,649 | 101,089 → 101,280 | 12,600 → 12,822 | 46 → 54 |
| 2 | 6,342 → 1,121 | 6,339 → 1,104 | 5,428 → 37 | 957 → 1,103 | 44,675 → 1,719 | 102,222 → 101,136 | 12,961 → 12,689 | 44 → 65 |
| 3 | 6,418 → 1,343 | 6,416 → 1,326 | 5,409 → 31 | 1,032 → 1,327 | 45,239 → 2,000 | 102,123 → 101,286 | 12,944 → 12,634 | 53 → 52 |

Counters span warmup through follow-up history reads. All six cells recorded zero aborted clients, failed connects and max-connection errors. History ended the stock cells with six open sockets and the candidate cells with 21–22. History opens fell 79–84%, default-store synchronous setup lookups fell over 99%, and global prepares fell 95.6–96.3%. Global prepared executions moved by +0.2% to −1.1%. The result isolates the cost of rebuilding sockets and per-connection statement cache entries. Most remaining synchronous packet-limit lookups came from the still separately configured visibility pool. History's durable append and fenced state mutation remain the larger SQL workload.

Rust executable SHA256s were `cd7e1bc3d149a74089ca7a0b34847544a89868e8d848dbbccd50e01c64f4e052` for Frontend/Matching, `ae463f6090b79200008ed4a514a1bb9eab84631213401155c9dedf28abb0795e` for History, and `3aca7e6dd20afcaace5755e5e6a077b0c396264bbef6852dac887946fb34b8cf` for Worker. SDK benchmark SHA256 was `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7`. MySQL image SHA256 was `7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b`. All arms reported `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1` and `log_bin=1`.

## Sustained-rate check

The middle half of measured completion timestamps had stock → idle 20 rates of 56.39 → 52.52, 50.68 → 52.53 and 48.97 → 52.71 workflows/s. The first completion decile, measured from completion 1 through 151, ran at about 100–101 workflows/s with idle 20 versus 40–44 stock. This transient accounts for part of the larger full-window gain. The shorter run supports a repeatable workflow-tail and CPU-per-completion improvement and gives mixed evidence for middle-window throughput. Within the full windows the candidate still used 1.474–1.476 of its 1.5 MySQL cores. Its median 25.48 MySQL CPU-s per 1,000 workflows gives a quota-based capacity estimate of about 59 workflows/s for that workload mix, close to the observed full-window rate. This ties the next throughput objective to lowering ongoing MySQL work per completion.

[Run 48329146653](https://github.com/auenkr/cadence-rust/actions/runs/48329146653) repeats the identical-image pairing at workflow head `fbb6f96024be7ed93062dc3522aa9da5b86b0f5e` with two alternating pairs and 6,000 measured workflows per cell. The warmup, workload, runner class and quotas match the short pair. The longer window checks whether the full-window gain persists after the first completion burst.

Run 48329146653 passed on standard runner 1000012303, an AMD EPYC 9V45 with four vCPUs and `ubuntu26 20261129.15.1`. The image, Rust and SDK binary hashes, MySQL image and durability settings matched the short run. The downloaded extraction reproduced the hosted summary byte for byte, SHA256 `9c03b579bedc223d7bd72907d05f4169a5134abea0c58b842aa7c7c4514ebcbc`. [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48329146653/artifacts/16299346392) · [Verified extraction](v051-throughput/mysql-pool-idle-long-ab.json)

| Pair and arm | Full / middle-half workflows/s | Workflow p95 / p99 ms | MySQL / History / total CPU-s per 1,000 | History / MySQL / SDK peak RSS MiB |
| --- | ---: | ---: | ---: | ---: |
| 1 stock | 71.14 / 62.87 | 3,553 / 4,573 | 15.35 / 11.88 / 34.10 | 193.8 / 598.2 / 39.0 |
| 1 idle 20 | 91.80 / 89.86 | 2,182 / 2,242 | 11.77 / 8.44 / 27.36 | 175.4 / 597.5 / 39.3 |
| 2 idle 20 | 112.16 / 112.59 | 1,739 / 1,782 | 10.12 / 6.76 / 22.31 | 175.9 / 591.8 / 38.3 |
| 2 stock | 68.90 / 59.63 | 3,356 / 4,188 | 18.06 / 11.02 / 35.04 | 193.8 / 603.1 / 38.3 |

Each cell completed all 6,000 workflows with zero errors. Full-window throughput improved 29.0% and 62.8%. Middle-half throughput improved 42.9% and 88.8%. p99 fell 51.0% and 57.5%, and MySQL CPU per completion fell 23.3% and 44.0%. The parameter's effect persisted well beyond the first completion decile. The magnitude varied with the runner, a different MySQL CPU throttle regime, and the two fresh-database pairs. In the long run MySQL throttled in 18/844 and 330/871 periods on stock versus 2/654 and 0/535 on idle 20.

| Pair | History opens / disconnects, stock → idle 20 | Default-store sync setup lookups | Visibility sync setup lookups | Global stmt prepares / executes | Global explicit commits | MySQL peak connected |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 25,420 / 25,418 → 3,928 / 3,910 | 22,832 → 68 | 2,614 → 3,902 | 200,223 / 440,939 → 6,170 / 430,484 | 49,980 → 48,929 | 44 → 44 |
| 2 | 26,478 / 26,476 → 4,178 / 4,160 | 23,452 → 44 | 3,062 → 4,157 | 204,939 / 442,373 → 7,517 / 427,966 | 49,628 → 48,400 | 74 → 46 |

History ended both idle-20 cells with 24 open sockets. It ended both stock cells with six. All cells recorded zero aborted clients, failed connects and max-connection errors. Visibility accounted for over 98% of the remaining synchronous packet-limit lookups. Durable History appends and fenced execution mutation still dominate the per-workflow statement count. The fixed two-idle visibility limit is a separate smaller experiment if further churn work is worthwhile.

## Compatibility gates

| Hosted run | Workflow head | Coverage | Conclusion |
| --- | --- | --- | --- |
| [48328388871](https://github.com/auenkr/cadence-rust/actions/runs/48328388871) | `d8b6359b0210bec7d8811de7699e4ab282a407f4` | Dedicated uncached target, Clippy followed by workspace tests | Success |
| [48328774083](https://github.com/auenkr/cadence-rust/actions/runs/48328774083) | `4cc116215d2aeeab7e9be94bf4260d919f7b2712` | Fresh MySQL mixed gate with Go Worker, two Rust History hosts and benchmark default-store pool settings | Success, 434 checks and zero failures |
| [48328774215](https://github.com/auenkr/cadence-rust/actions/runs/48328774215) | `4cc116215d2aeeab7e9be94bf4260d919f7b2712` | Fresh MySQL restart gate, 900 seconds of SDK load during History SIGKILL, graceful restarts, DB pause and Matching SIGKILL | Success, 52 checks and zero failures |

Fresh workspace CI selected `/home/runner/work/_temp/cargo-target-final`. Clippy completed at 14:56:01 UTC, then workspace tests completed at 15:06:54 UTC. Both recorded exit code zero. The separate formatting job passed. [CI logs artifact](https://github.com/auenkr/cadence-rust/actions/runs/48328388871/artifacts/16299348468)

The MySQL mixed artifact recorded the candidate History config and matched the built and launched History SHA256 `aab1d5b2526fe42a87bf7754dfb99eac10f45050b7db2e38852402e4ccd84940`. Frontend/Matching SHA256 was `298165dd6a50e9283eea25163d58972758ea36d7c097602f4fafa54d720f8639`. All 434 checks passed, including in-flight SDK recovery after DB restart and primary History loss. The artifact includes transient broken-pipe errors during the DB outage and shutdown. [Mixed gate artifact](https://github.com/auenkr/cadence-rust/actions/runs/48328774083/artifacts/16299177007)

The restart gate completed all 2,700 SDK workflows over 900 seconds of starts at 3/s, with zero failed or in-flight workflows at drain and all 52 checks passing. It confirmed SIGKILL and graceful restart of both Rust History hosts, a 30-second MySQL pause, and Matching SIGKILL and recovery. Workflow p95/p99 across the fault window were 12.31/35.64 seconds. The artifact recorded the candidate config. The gate's release SHA256s were `46a3f06bba058f5e541264ea4bb719b2057cd5ec8f09a052ce32d659aeca10af` for History and `b497e7f91225d400ec503b448e223bf29484eed0745e683fd7a502a71bcad517` for Frontend/Matching. [Restart gate artifact](https://github.com/auenkr/cadence-rust/actions/runs/48328774215/artifacts/16302891147)

The gate-specific config uses the candidate's `maxIdleConns: 20` and leaves `maxConns` unset for each standalone History default store. The gates preserve their existing visibility settings and use their established mixed topologies and fault schedules. Gate binaries are fresh rebuilds of the same Rust source tree, with checksums recorded separately from the released benchmark image.

```sh
gh workflow run rust-ci.yml --ref t3/mysql-pool-churn -f clean_target=true
gh workflow run history-mixed-gate.yml --ref t3/mysql-pool-churn \
  -f database=mysql -f fresh=true -f two_history=true -f history_mysql_idle20=true
gh workflow run history-restartgate.yml --ref t3/mysql-pool-churn \
  -f database=mysql -f fresh=true -f release_profile=gate -f seconds=900 -f history_mysql_idle20=true
```

## Recommendation

Use the existing `maxIdleConns: 20` setting as an opt-in for the History default MySQL datastore in deployments with comparable bursts and a connection budget that accommodates the additional retained sockets per History process. Keep the caller's `maxConns` as configured. The performance comparisons inherited the stock unlimited cap in both arms, so they do not measure throughput with a finite cap. Keep the Go-compatible omitted-value defaults and existing pool cleanup, transaction and retry behavior. The branch contains benchmark tooling, validation tooling and evidence. For the broader throughput target, the measured next costs are durable History appends and fenced execution-state mutations.
