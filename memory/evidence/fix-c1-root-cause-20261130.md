# fix-c1-root-cause (2026-11-30) — verdict: c1 gap NOT closed

## Per-workflow counters (traced runs 46340527502/46340531173/46340534847, CADENCE_TRACE_DECISION=1, same job)
| arm | conc | permits | waited>1ms | loads | empty | tasks/load | SELECT | INSERT | UPDATE | COMMIT |
|--|--|--|--|--|--|--|--|--|--|--|
| Go | 1 | 2.98 | 7.7% | 2.96 | 0 | 1.35 | 29.5 | 18.45 | 10.28 | 7.22 |
| Rust | 1 | 2.95 | 20.2% | 2.91 | 0 | 1.38 | 29.4 | 18.48 | 10.26 | 7.21 |
| Go | 16 | 1.56 | 82% | 1.46 | 0 | 2.82 | 61.1 | | | |
| Rust | 16 | 1.26 | 72% | 1.19 | 0 | 3.42 | 64.3 | | | |
| Go | 64 | 1.54 | 91% | 1.41 | 0 | 2.94 | 92.8 | | | |
| Rust | 64 | 1.12 | 84% | 1.06 | 0 | 3.86 | 99.6 | | | |

has_more=0 everywhere; Rust trigger bits only TRIG_NEW_SLICE. Hypotheses 1-4 (empty loads, more loads,
page size, late read level) and 6 (extra DB queries at c1) are disproven at c1: load/SQL counts are identical.
The one remaining c1 difference is rate-limiter waits: 20.2% of Rust permits wait vs 7.7% for Go.
Hypothesis 5 (timer/transfer interaction) is still open.

## Extra SELECTs at c16/c64 = driver probe
Per-host performance_schema (46355019076): Rust history runs about 1.1k text `SELECT @@max_allowed_packet,@@wait_timeout`,
one per new pooled connection; its prepared executes are about the same as Go's (17598 vs 17736). Per-table fetches
(46353256865/46353260524): Rust ≤ Go on every table.
Fix 265bb2298: preset max_allowed_packet=64MiB (go-sql-driver default), wait_timeout=28800, prefer_socket=false
in `mysql_async_options`, so the probe is skipped. No logic change.

## Validation (3 runners, same job, 3 reps; control = master Rust)
p50/p90/p95 ms:
| runner | conc | Go | Rust fix | control |
|--|--|--|--|--|
| EPYC 7763 46356338370 | 1 | 43/49/52 | 27/87/99 | 28/88/100 |
| | 16 | 373/467/492 | 246/316/335 | 246/319/337 |
| | 64 | 1584/1873/2052 | 1055/1327/1381 | 926/1378/1436 |
| Xeon 8573C 46356341650 | 1 | 43/49/53 | 30/74/99 | 31/74/100 |
| | 16 | 333/419/453 | 205/274/287 | 203/269/292 |
| | 64 | 1454/1716/1874 | 821/1152/1292 | 713/1198/1324 |
| EPYC 9V74 46356344998 | 1 | 33/71/96 | 21/98/102 | 22/99/102 |
| | 16 | 289/389/425 | 197/390/436 | 180/280/344 |
| | 64 | 968/1536/1585 | 784/1481/1628 | 801/1162/1206 |
wf/s c1: Go 22-24.5, Rust 26.1-26.5. c16/c64 Rust ≫ Go wf/s.

Verdict: the probe removal is Go parity but does not move c1 (fix ≈ control). c1 Rust p50 is lower but p90/p95 sits
at about 100 ms vs Go 49-96. Bimodal tail, consistent with the higher rate-limiter wait share (permits about 50 ms
apart at 20/s). Done condition NOT met. Next: trace which permit-consumer (timer vs transfer, wait_for_task_writes)
waits at c1.
On 9V74, c16/c64 fix vs control is noisy (control better there, the other two runners are equal).

Gates on 265bb2298: rust-ci 46356348461 success; history-mixed-gate mysql 46356351454 success, cassandra
46356354519 success; history-restartgate mysql 46356357474 success.

## Root cause of the c1 tail = limiter saturation from higher throughput (2026-11-30, follow-up)
The limiter is the same as Go's: `quotas.NewDynamicRateLimiter(MaxPollRPS)`, x/time/rate bucket that starts full,
burst=max(ceil(rps),1)=20, rps re-read every 5 s, Wait = reserve+sleep, cancel restores the token
(`cadence-common/src/dynamic_rate_limiter.rs`, `queue_v2_adapters.rs` V2RateLimiter). One limiter per shard queue.
The virtual queue `run` loop and its capacity-1 notify channel match Go's `notifyCh`.
Arithmetic: 4 history shards × ~3 permits/workflow. Unpaced Rust 26.3 wf/s ≈ 19.7 permits/s per shard queue, right
at the 20/s refill, so the bucket drains and some loads wait ~50 ms (→ p95 ≈ 100 ms). Go's 23 wf/s ≈ 17/s per queue
stays under the limit. This explains 20.2% vs 7.7% permits waited.

Confirmation at a matched rate (target_rate=22 ≈ Go's unpaced throughput; c1, mysql, 3 reps×500, trace on,
same job Go / Rust cd8485ff7 / control master):
| run | Go p50/p95 | Rust p50/p95 | control p50/p95 |
|--|--|--|--|
| 46367321890 | 44-47 / 55-60 | 28-31 / 33-48 | 29-30 / 39-42 |
| 46367325745 | 42-43 / 51-53 | 30-31 / 33-35 | 31 / 34 |
| 46367329716 (noisy runner) | 34 / 68-98 | 22-23 / 47-116 | 22-23 / 54-64 |
At equal load, Rust p95 ≤ Go on 2/3 runners clearly and roughly ties on the noisy one. This agrees with
perf-c1-matched-pooled60 (Rust p95/p99 lower than Go at 15 wf/s).
Verdict: the unpaced c1 p90/p95 gap is Rust being faster and reaching Go's own default limit (pollRPS 20). It is not a
timing bug. Closing it would need a config change (rejected in perf-c1-pollrps: 40 regresses MySQL c16/c64) or an
artificial slowdown. Both are outside the no-logic/config-change rule, so the Rust limiter logic is left unchanged.

## MySQL wait_timeout=28800 preset vs go-sql-driver
mysql_async (vendor 0.37.1, conn/mod.rs `expired()`) uses wait_timeout only as the client-side idle expiry when
`conn_ttl` is unset (our case; abs_conn_ttl = SetConnMaxLifetime). go-sql-driver never reads wait_timeout, and
database/sql has no idle expiry by default. So 28800 (the MySQL server default) matches Go on default servers. Caveat:
on a server with a lower wait_timeout, Rust no longer expires stale idle conns proactively (same as Go), but it has no
ErrBadConn retry, so a stale pooled conn could surface one error where Go would silently retry.
