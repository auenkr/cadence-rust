# History default-store MySQL TCP versus Unix socket

Runtime base `b34870353`. The stock SQL configuration already supports `connectProtocol: unix` and an explicit path in `connectAddr`. History uses the synchronous MySQL pool. Its option builder passes the path to the pinned `mysql` 26.0.1 driver's socket builder, and the driver selects the socket branch before attempting TCP. The async companion option builder also accepts the same path. Cadence Go builds its DSN using the protocol and address directly with go-sql-driver/mysql v1.10.1. SQL `connectAttributes` carry session settings such as isolation and are unnecessary for selecting this transport. The Go and Rust Cadence TLS configuration expects a TCP host and port when enabled. The synchronous driver applies read and write timeouts to Unix streams, and uses its connect-timeout option on the TCP branch. The tested configuration uses the stock timeout defaults. A filesystem socket is local to the host and needs an accessible parent directory, a shared mount across containers, and matching MySQL account host rules. [Rust options](../../rust/crates/cadence-persistence/src/matching_mysql.rs#L1378) · [Rust transport selection](../../rust/vendor/mysql-26.0.1/src/conn/mod.rs#L535) · [Go DSN builder](../../go/common/persistence/sql/sqlplugin/mysql/plugin.go#L192)

The opt-in benchmark uses the same History default-store password and single schema-scoped `caching_sha2_password` account in both arms. MySQL's root accounts can match different host records for local and remote clients, so using one benchmark account makes the authenticated identity comparable and identifies History's default-store connections in `performance_schema.threads`. A separate, read-only mount of the socket directory is available to History in both arms at a different container path from the server’s advertised socket. The async companion can query `@@socket` after dialing TCP and opportunistically reconnect. Mounting the directory under a different path keeps this lookup from switching transports. The MySQL data volume remains writable at `/var/lib/mysql` and is recreated for each cell. History schema bootstrap, visibility, and the other Cadence services retain their original TCP paths. The pinned driver uses the socket's local password exchange for full authentication and RSA over unencrypted TCP. Each arm uses the same account and plugin for both cached and full authentication. [Driver authentication](../../rust/vendor/mysql-26.0.1/src/conn/mod.rs#L936)

The harness reuses the two-arm runner from `3fa49c92a`. It runs TCP, Unix, Unix, TCP on the same runner with all CPUs eligible, stock durability, 1 CPU and 1,400 MiB per Cadence service, and 1.5 CPUs and 1,800 MiB for MySQL. History's default store keeps 20 idle connections with max-open and lifetime left at the prior benchmark defaults. Each cell uses concurrency 128, 100 successful warmups, and 6,000 successful measured non-sticky TChannel echo workflows with a 1 KiB payload. MySQL session snapshots bracket the driver outside the measurement window. Afterward a live attributed History session must show the expected server-side connection type and prepared-statement execution. Peer and visibility sessions must remain TCP. [Affinity benchmark](history-mysql-affinity.md) · [Durable write bounds](history-mysql-durable-write-bound.md)

```sh
gh workflow run frontend-matching-benchmark.yml --repo auenkr/cadence-rust \
  --ref t3/history-mysql-unix-socket-benchmark -f trace_decision=history-mysql-socket
```

## Hosted validation

| Run | Head | Scope | Status |
| --- | --- | --- | --- |
| [48423155517](https://github.com/auenkr/cadence-rust/actions/runs/48423155517) | `b339a6af3a864b277bc5e2e8ce3251eabcf47548` | Standard hosted Ubuntu, uncached thin-LTO build with 16 codegen units, then the four benchmark cells | Failed before warmup. MySQL reported four TCP and two Unix History default-store sessions with the control configured for TCP. The async driver can discover `@@socket`, which was mounted at the same path in History and MySQL. [Failed transport snapshot and binary hashes](https://github.com/auenkr/cadence-rust/actions/runs/48423155517/artifacts/16348341059) |
| [48423348056](https://github.com/auenkr/cadence-rust/actions/runs/48423348056) | `b339a6af3a864b277bc5e2e8ce3251eabcf47548` | Dedicated uncached target, workspace Clippy followed by workspace tests | Clippy passed. The job reached its 90-minute limit during the workspace test step. The last unfinished Rust test was `mongodb::tests::database_is_required_but_connection_is_lazy`, which also stalled on the same Rust tree in [the baseline run](https://github.com/auenkr/cadence-rust/actions/runs/48407847310). |

| [48431743018](https://github.com/auenkr/cadence-rust/actions/runs/48431743018) | `03dbdf42daefe0bc26db8a4dba243625811aa70c` | Dedicated uncached target, cadence-history Clippy and tests | Success. [Logs](https://github.com/auenkr/cadence-rust/actions/runs/48431743018/artifacts/16348712444) |
| [48434421507](https://github.com/auenkr/cadence-rust/actions/runs/48434421507) | `a8fca02e7c85ed703913e382118b505c6ef865bd` | Corrected transport paths and prepared-statement evidence, fresh all-Rust four-cell benchmark | Success. All four cells passed. [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48434421507/artifacts/16354641900) |

The runtime tree is `639998614d0c00c0b3943555dcbc35955f6fccd5`, the same as `b34870353`; the branch changes benchmark harness and evidence files. The 37 existing Python benchmark-tool tests passed before dispatch.

The corrected benchmark reads per-session prepared execution counts from `performance_schema.prepared_statements_instances`. MySQL excludes `Com_*` from the Performance Schema status-variable tables. The new preflight checks the prepared execution probe before the release build. [MySQL status-variable rules](https://dev.mysql.com/doc/refman/8.0/en/performance-schema-status-variable-tables.html)

## Results

On the standard AMD EPYC 7763 runner all four logical CPUs `0–3` were available to the services, MySQL, and driver. Docker and cgroup limits matched in every cell. Each cell ran with its own data volume and a separate socket volume. MySQL 8.0.46 retained `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`, and `log_bin=1`. Every cell completed 100 warmups and 6,000 measured workflows with zero SDK errors. The middle-half rate spans the middle 3,000 completion intervals. CPU is the measured-window cgroup delta per successful workflow. Memory columns show measured-window process RSS peaks. [Exact measurements and cgroup memory](history-mysql-unix-socket.json)

| Cell in execution order | Full / middle-half workflows/s | p95 / p99 ms | History / MySQL CPU-ms per success | History / MySQL peak RSS MiB |
| --- | ---: | ---: | ---: | ---: |
| 1 TCP | 70.77 / 71.23 | 2,396 / 2,446 | 8.74 / 20.60 | 192.3 / 600.5 |
| 1 Unix | 74.92 / 75.61 | 2,413 / 2,535 | 7.96 / 19.72 | 188.2 / 602.4 |
| 2 Unix | 75.08 / 75.30 | 2,153 / 2,339 | 8.07 / 19.75 | 188.0 / 605.7 |
| 2 TCP | 71.91 / 71.77 | 2,511 / 2,619 | 8.77 / 20.63 | 185.6 / 601.2 |

Unix improved full throughput **5.86% and 4.41%** and middle-half throughput **6.14% and 4.92%**, with pair 2 reversing the arm order. History CPU per completion fell **8.97% and 7.97%** and MySQL CPU fell **4.27% and 4.23%**. Pair 1 p95 and p99 rose 0.73% and 3.67%. Pair 2 p95 and p99 fell 14.24% and 10.67%. The tail gain did not replicate. MySQL averaged 1.46–1.48 of its 1.5 cores and was throttled in 76–92% of quota periods. History averaged 0.60–0.63 of its 1.0 core. History and MySQL peak process RSS stayed within 2.2% and 0.8% per pair, respectively.

| Cell | Bytes received / sent per start | Prepares / prepared executions per start | SELECT / INSERT / UPDATE / DELETE per start | Explicit COMMIT / redo fsyncs per start | MySQL throttled periods |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 TCP | 23,850 / 22,243 | 0.83 / 72.29 | 39.69 / 19.84 / 10.17 / 1.03 | 8.14 / 16.00 | 643/848 |
| 1 Unix | 23,921 / 22,539 | 0.91 / 72.64 | 40.27 / 19.72 / 10.17 / 1.03 | 8.09 / 15.62 | 712/801 |
| 2 Unix | 24,032 / 22,593 | 1.11 / 72.46 | 39.97 / 19.96 / 10.17 / 1.04 | 7.91 / 15.70 | 736/800 |
| 2 TCP | 23,920 / 22,441 | 0.95 / 72.41 | 40.04 / 19.73 / 10.17 / 1.03 | 8.15 / 15.79 | 749/835 |

MySQL counters cover warmup, measurement, the driver's follow-up history reads and background activity, normalized by 6,100 starts. Prepared executions changed by +0.48% and +0.07% with Unix. Explicit commits fell 0.62% and 2.91% and redo fsyncs fell 2.35% and 0.57%. Bytes are MySQL protocol counters across all client sockets and reflect the volume of client/server work. They exclude TCP/IP framing.

The after-run Performance Schema snapshot showed 22 live History default-store sessions per cell. Every session used the configured `TCP/IP` or `Socket` transport and the `cadence` schema. There were 13 other live Cadence sessions per cell, all TCP including sessions in `cadence_visibility`. Surviving prepared statements on attributed History sessions showed 230,272, 212,284, 170,696, and 207,565 executions in cell order. Those counts exclude closed connections and evicted statements. The preflight proved both transports authenticated as `cadence_history_bench@%` with the same password. An independent read of the raw artifact verified the completion rates and percentiles from SDK samples, MySQL operation deltas, CPU deltas, quota and image identity, session types, matching SQL store configuration beyond the transport fields, and unique disjoint data and socket mounts.

| Shared binary | SHA256 |
| --- | --- |
| History | `174d6236b7cf2af6c442ee091b95c695a92839f464c390cc2197fe826b645a81` |
| Frontend and Matching | `5ca95c7d93eb691e07c72eb79260c1515f99b85a088f02336cc5bd297a90084a` |
| Worker | `213f457606b16fcda50245b965c630ea146542b73be311957997dfc060833385` |
| Server dispatch script | `d403e3e16557b7dc3869ccdeded44d7d302428a2ca502cd307fb63afacd525d1` |
| SDK benchmark driver | `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7` |
| CLI | `99fa6b519306aa8102d9dea7a898fbd784f558086355926b00b250016c06b8a9` |
| MySQL | `0cd129384163b5cfef7ac272dc1e7d8af2d106a0532d15f2c1abd336accf1f1d` |

The committed JSON matches the hosted report byte for byte, SHA256 `44eeded40b5b40c0bd4ad679188372e15b6ab8d2abdcf5c7fe29ae3585088ea0`. These measurements establish a throughput and CPU benefit on this co-located c128 workload. Availability and recovery under a co-located deployment were outside the benchmark.

## Next measurable lever

MySQL was near its quota in all four cells. Prototype replacing the current-run locking read and subsequent update with a single primary-key UPDATE conditioned on the expected run ID in the normal MySQL `UpdateCurrent` path. Prior instrumented Rust evidence saw about five current-row guard reads and five corresponding updates per start. Eliminating the successful guard read would remove roughly five SQL round trips out of about 72 prepared executions per start in this workload. Keep the shard fence first, the current-row lock ahead of execution-row work, and the existing transaction and commit boundaries. Verify `CLIENT_FOUND_ROWS` behavior for no-op updates and use the existing locking read to distinguish missing rows from run mismatches on a zero match, including a race that changes the row between the conditional update and that read. Leave continue-as-new and other modes on their current paths during the experiment. Check MySQL CPU per success and actual prepared executions before attributing any throughput or tail change to the reduced SQL work. [Statement attribution](v051-throughput-20261209.md) · [Current-row guard and update](../../rust/crates/cadence-persistence/src/sql_workflow_store.rs#L148)

The source audit and hosted SQL probe rejected this optimization. Under READ COMMITTED a concurrent writer can replace or insert the current row between a zero-match UPDATE and its fallback read, changing the error classification or observed run. [Conditional update audit](history-mysql-current-run-conditional-update.md)
