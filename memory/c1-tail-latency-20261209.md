# All-Rust MySQL echo latency at concurrency 1

The approximately 100 ms Rust plateau on the EPYC 7763 runner comes from two History transfer-queue reads waiting for tokens. Rust completes unthrottled workflows faster and reaches the same per-shard poll budget more often. The second reported p95 gap, on EPYC 9V74, includes stalls across several workflow stages and cannot be attributed to that budget alone. The investigation has found no parity-preserving production fix for the plateau.

## December 8 artifact reanalysis

Both benchmark artifacts passed verification and list Rust Frontend, Matching, History and Worker in `paired-benchmark/host.json`. The results below are median per-repetition p95s and throughputs. Both runs used five repetitions of 1,000 workflows per arm and concurrency, MySQL, 1,024-byte echo payloads and TChannel. The two runs used identical binaries.

| Run | CPU | Go / Rust c1 p95, ms | Go / Rust c1 workflows/s | Go / Rust c16 workflows/s | Go / Rust c64 workflows/s |
| --- | --- | ---: | ---: | ---: | ---: |
| [48130593260](https://github.com/auenkr/cadence-rust/actions/runs/48130593260) | EPYC 7763 | 51.47 / 99.88 | 23.04 / 25.41 | 42.71 / 63.55 | 21.60 / 59.63 |
| [48140014351](https://github.com/auenkr/cadence-rust/actions/runs/48140014351) | EPYC 9V74 | 119.49 / 170.11 | 20.25 / 21.09 | 36.37 / 66.95 | 21.35 / 64.30 |

The SDK driver captures workflow histories for each repetition’s 50 slowest completions and 20 random completions from the remainder. In run 48130593260, Rust’s two decision scheduled-to-started medians were 41.63 and 40.94 ms in the slow cohort, versus 5.31 and 3.58 ms in the remainder. Go’s corresponding figures were 15.28 and 13.19 ms in the slow cohort, and 10.07 and 5.77 ms in the remainder. Activity scheduled-to-started was below 0.03 ms in every cohort. All 250 Rust slow histories had both decision gaps at least 35 ms, including all 100 samples closest to the p95 boundary (the fastest 20 in each slow cohort). Zero of Go’s 100 closest samples did.

In run 48140014351, only 18 of the 100 Rust samples closest to the cutoff had both decision gaps at least 35 ms. Among those 100 samples, stages of at least 40 ms included 35 first decision dispatches, 13 first decision executions, 25 activity executions, 29 second decision dispatches and 16 second decision executions. The same stages crossed 40 ms in 19, 27, 13, 22 and 16 of Go’s 100 samples. Across all c1 samples, 223 Go and 247 Rust workflows reached 150 ms on the 9V74 runner, compared with zero in either arm on the 7763 runner. The service and MySQL cgroups reported zero CPU-quota throttled periods in the 9V74 c1 windows. An untraced benchmark cannot identify which dependency caused those distributed stalls.

To reproduce, download each run with `scripts/ci/gh-run.sh summary <run-id> --keep`. Use `paired-benchmark/result-*-{go,rust}-c1-tail-history.json`, taking `slow[-20:]` from each file for the boundary sample. Count the `2_dec1_scheduled_to_started` and `8_dec2_scheduled_to_started` gaps in `gaps_ms`. The `cgroup-extra-*-c1.json` files contain before and after counters.

## Source audit

Go and Rust use one token bucket per shard’s transfer queue, shared by its virtual queues. Both default to 20 reads/s with a burst of 20, so the refill interval is 50 ms. Both use a capacity-one notification to wake the virtual queue and take a permit before reading a page. The immediate queue’s periodic poll is a 1-minute fallback. The scheduled timer queue has its own 20 reads/s budget and a 5-minute maximum poll interval. Both have a page size of 100, jitter coefficient 0.15 and a 5-second poll backoff for excessive pending tasks. See `go/common/dynamicconfig/dynamicproperties/constants.go`, `go/service/history/queuev2/{queue_base,virtual_queue}.go`, and their counterparts in `rust/crates/cadence-history/src`.

Matching’s default long-poll expiration is 60 seconds in both implementations. Rust native dispatch listens for a task notification with a 100 ms fallback wakeup. In the [earlier hop trace](evidence/perf-c1-hop-trace-20261128.md), the History `AddDecisionTask` send to `RecordDecisionTaskStarted` arrival was under 1 ms at p95 for both decisions. The limiter wait and queue load happen before Matching receives `AddDecisionTask`. The earlier [per-workflow counter audit](evidence/fix-c1-root-cause-20261130.md) found about three transfer permits per workflow in both arms, with similar page and SQL counts. The [matched-rate trace](evidence/mysql-c1-p95-20261203.md) reduced both arms to 20 starts/s, at which point the same Rust binaries measured 33–35 ms c1 p95 versus 51–52 ms for Go.

Reanalyzing the earlier [unpaced three-service Rust trace](https://github.com/auenkr/cadence-rust/actions/runs/47042728110) with the same cutoff sample gave 59/60 Rust workflows with both decision loads waiting more than 5 ms, compared with 43/60 in Go. Rust’s median sum of the two permit waits was 94.38 ms in this sample. Its Matching hop p95 was 0.89 ms. 2,175/8,784 Rust transfer permits and 1,109/8,945 Go transfer permits waited more than 1 ms, while zero timer permits did in either arm. Count `DTRACE queuev2 load` lines by category within each result’s `measured_start_utc` and `measured_end_utc`. Join Rust `c1_queue_rate_limiter_wait` to `c0_transfer_task_read` by run and task ID, then join decision tasks to the sampled histories by run ID. In Go, `DTRACE queuev2 task` with `task_type=0` identifies decision tasks. The Rust wait event records only waits over 5 ms.

At four shards and about three permits per workflow, the unthrottled 25–27 ms Rust loop would request 28–30 reads/s per shard on average. The approximately 41 ms Go loop would request about 18 reads/s per shard. Bursty arrivals on individual shards can exhaust their buckets even when measured whole-run throughput averages below the aggregate budget. Two decision dispatches can each incur a substantial fraction of the 50 ms refill interval in a single workflow. Changing the Rust default, skipping a permit or introducing artificial pacing would alter the comparison or the queue’s behavior. The [earlier limit sweep](evidence/perf-c1-pollrps-20261130.md) also found that a Rust limit of 40 improved c1 while worsening MySQL c16/c64 p95 on every tested runner.

## Current-head CI confirmation

All dispatches use `b640d028eff023281f7ee5dfa31d6553cc31ec4d`, Rust tree `1c4ce3bb4dc5cf7a0706e309711cd81b98b4eefb`. The benchmark inputs explicitly set `rust_services=frontend,matching,history,worker`.

| Run | Inputs | Conclusion |
| --- | --- | --- |
| [48157825765](https://github.com/auenkr/cadence-rust/actions/runs/48157825765) | c1, 2 repetitions, `trace_decision=true` | Pending |
| [48157932963](https://github.com/auenkr/cadence-rust/actions/runs/48157932963) | c1/16/64, 5 repetitions, untraced, defaults | Pending |
| [48157940059](https://github.com/auenkr/cadence-rust/actions/runs/48157940059) | c1/16/64, 5 repetitions, untraced, `history.transferProcessorMaxPollRPS=1000` in both arms | Pending |
| [48157920411](https://github.com/auenkr/cadence-rust/actions/runs/48157920411) | Workspace `rust-ci.yml`, `clean_target=true` | Pending |
| [48157927001](https://github.com/auenkr/cadence-rust/actions/runs/48157927001) | `docker-dropin-e2e.yml`, `db=mysql`, `worker_impl=rust`, canaries on | Pending |
