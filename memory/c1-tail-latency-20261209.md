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

Go and Rust use one token bucket per shard’s transfer queue, shared by its virtual queues. Both default to 20 reads/s with a burst of 20, so the refill interval is 50 ms. Both use a capacity-one notification to wake the virtual queue and take a permit before reading a page. The immediate queue’s periodic poll is a 1-minute fallback. The scheduled timer queue has its own 20 reads/s budget and a 5-minute maximum poll interval. Both have a page size of 100, jitter coefficient 0.15 and a 5-second poll backoff for excessive pending tasks. Both default to enabled cached readers. See `go/common/dynamicconfig/dynamicproperties/constants.go`, `go/service/history/queuev2/{queue_base,virtual_queue}.go`, and their counterparts in `rust/crates/cadence-history/src`.

Matching’s default long-poll expiration is 60 seconds in both implementations. Both cap the local sync-match offer at 200 ms and reserve up to one second of the parent deadline for later work such as persistence. Rust native dispatch registers the task notification before checking for a match and uses a 100 ms fallback wakeup. The earlier trace measured under 1 ms at p95 from the History `AddDecisionTask` send to `RecordDecisionTaskStarted` arrival for both decisions. The limiter wait and queue load happen before Matching receives `AddDecisionTask`. [Earlier hop trace](evidence/perf-c1-hop-trace-20261128.md)

Reanalyzing an earlier unpaced three-service Rust trace with the same cutoff sample gave 59/60 Rust workflows with both decision loads waiting more than 5 ms, compared with 43/60 in Go. Rust’s median sum of the two permit waits was 94.38 ms in this sample. A permit wait can start before the load incorporates the decision task, so it can overlap other stages. The direct interval from the second decision’s notification to its transfer task read had a median of 39.50 ms and a p95 of 41.36 ms. Matching’s hop p95 was 0.89 ms. 2,175/8,784 Rust transfer permits and 1,109/8,945 Go transfer permits waited more than 1 ms, while zero timer permits did in either arm. [Run 47042728110](https://github.com/auenkr/cadence-rust/actions/runs/47042728110)

Count `DTRACE queuev2 load` lines by category within each result’s `measured_start_utc` and `measured_end_utc`. Join Rust `c1_queue_rate_limiter_wait` to `c0_transfer_task_read` by run and task ID, then join decision tasks to the sampled histories by run ID. In Go, `DTRACE queuev2 task` with `task_type=0` identifies decision tasks. The Rust wait event records only waits over 5 ms.

The earlier counter audit found about three transfer permits per workflow in both arms, with similar page and SQL counts. At four shards, the unthrottled 25–27 ms Rust loop would request 28–30 reads/s per shard on average. The approximately 41 ms Go loop would request about 18 reads/s per shard. Bursty arrivals on individual shards can exhaust their buckets even when measured whole-run throughput averages below the aggregate budget. Two decision dispatches can each incur a substantial fraction of the 50 ms refill interval in a single workflow. [Per-workflow counter audit](evidence/fix-c1-root-cause-20261130.md)

The earlier matched-rate trace limited both arms to 20 starts/s. Rust p95 was 33–35 ms versus 51–52 ms for Go. The earlier diagnostic with 1,000 transfer polls/s in both arms measured c1 p95 of 17.21 ms for the three Rust services and 30.12 ms for Go. Changing the Rust default, skipping a permit or introducing artificial pacing would alter the comparison or the queue’s behavior. A Rust limit of 40 also worsened MySQL c16/c64 p95 on every runner in the earlier limit sweep. [Matched-rate trace and raised-limit results](evidence/mysql-c1-p95-20261203.md) · [Limit sweep](evidence/perf-c1-pollrps-20261130.md)

## Current-head CI confirmation

All dispatches use `b640d028eff023281f7ee5dfa31d6553cc31ec4d`, Rust tree `1c4ce3bb4dc5cf7a0706e309711cd81b98b4eefb`. The benchmark inputs explicitly set `rust_services=frontend,matching,history,worker`.

| Run | Inputs | Conclusion |
| --- | --- | --- |
| [48157825765](https://github.com/auenkr/cadence-rust/actions/runs/48157825765) | c1, 2 repetitions, `trace_decision=true` | Success. Artifact verification passed. |
| [48157932963](https://github.com/auenkr/cadence-rust/actions/runs/48157932963) | c1/16/64, 5 repetitions, untraced, defaults | Success. Artifact verification passed. |
| [48157940059](https://github.com/auenkr/cadence-rust/actions/runs/48157940059) | c1/16/64, 5 repetitions, untraced, `history.transferProcessorMaxPollRPS=1000` in both arms | Success. Artifact verification passed. |
| [48157920411](https://github.com/auenkr/cadence-rust/actions/runs/48157920411) | Workspace `rust-ci.yml`, `clean_target=true` | Success. Formatting and clippy passed, 4,072 tests passed and 36 were ignored. Target `/home/runner/work/_temp/cargo-target-final`. |
| [48157927001](https://github.com/auenkr/cadence-rust/actions/runs/48157927001) | `docker-dropin-e2e.yml`, `db=mysql`, `worker_impl=rust`, canaries on | Success. SDK samples, restart, and all four canary jobs passed. |

The MySQL drop-in ran Rust Frontend, Matching and Worker with Go History. Its Rust image SHA256 manifest matched the two Rust canary artifacts. The advanced canary’s success criteria tolerated one Go and three Rust non-completions each for `workflow.archival.visibility` and `workflow.sanity`.

| Rust binary | MySQL drop-in and canary SHA256 |
| --- | --- |
| `cadence-server` | `6c65f6320f1f9c6773466a22ae6022fa238ec6498ccb4924595bdc264b5262cc` |
| `cadence-history` | `fd5f77495ed82cbba99522e10a4c4f81b259494e663d313da5a039ccb0b256ea` |
| `cadence-worker` | `ffe7abec29b0250bf5227a60b7dc6f03212261728423affd2f22c6b86145cfd1` |

### Default configuration

On a Xeon 6975P-C, both arms hit the ~100 ms plateau at c1. In each arm, all 100 sampled histories closest to the p95 cutoff had two decision dispatches of at least 35 ms. The median decision dispatch gaps were 42.35/42.35 ms in Go and 44.31/44.10 ms in Rust. Rust throughput led in all 15 pairs. [Run 48157932963](https://github.com/auenkr/cadence-rust/actions/runs/48157932963)

| Concurrency | Go / Rust workflows/s | Go / Rust p50, ms | Go / Rust p95, ms |
| ---: | ---: | ---: | ---: |
| 1 | 25.303 / 26.693 | 25.013 / 16.994 | 100.152 / 100.289 |
| 16 | 50.048 / 55.602 | 308.631 / 297.684 | 558.370 / 413.815 |
| 64 | 44.411 / 50.673 | 1519.650 / 1427.756 | 2141.273 / 1696.344 |

Every repetition completed 1,000/1,000 workflows in each arm and at each concurrency. The Rust hashes above matched all three binaries. The Go server SHA256 was `1bacf2b3eb8ee224e235deb2f71b2178491f00cdc76cc986ea74e2a598aae98d`.

### All-Rust decision trace

On EPYC 7763, all 4,000 measured workflows completed. The c1 median p95 was 50.736 ms in Go and 99.767 ms in Rust. Throughput was 23.324 versus 25.436 workflows/s. The three Rust hashes matched the MySQL drop-in manifest above. The Go server, with the diagnostic patch applied, was `18e82eeedc04309492b74027f814431ddbba34136b80a1952e3d47684a619798`. [Run 48157825765](https://github.com/auenkr/cadence-rust/actions/runs/48157825765)

| Measured-window trace statistic | Go | Rust |
| --- | ---: | ---: |
| Transfer permits waiting more than 1 ms | 106 / 5,995 (1.77%) | 1,190 / 5,866 (20.29%) |
| p95 of transfer waits over 1 ms | 50.17 ms | 50.40 ms |
| Timer permits waiting more than 1 ms | 0 / 240 | 0 / 211 |
| Histories near p95 with both decision loads waiting more than 5 ms | 0 / 40 | 40 / 40 |

For the Rust workflows near p95, the second decision’s notification-to-read interval was 36.80 ms median and 38.27 ms p95. Across the full trace, including warmup, first start RPC send to first transfer read was 39.72 ms at p95. The Matching hop measured 0.83/0.79 ms at p95 for the two decisions, and `RecordDecisionTaskStarted` return to Frontend poll return measured 0.57/0.57 ms. The traced p95 span of 98.84 ms closely matched the client’s 99.77 ms. Run `python3 memory/evidence/perf-c1-hop-trace-analysis.py <paired-benchmark-dir>` for the full hop breakdown.

### Raised-limit diagnostic

On EPYC 7763, the same CPU model as the traced run, raising the limit to 1,000 in both arms removed the plateau. The Go and Rust binary SHA256 manifests matched the untraced default run exactly. The runner instances differed, and the default untraced run used a different CPU model. The resolved Compose files and `development.yaml` show the same override in both arms. All 30 measurements completed 1,000/1,000 workflows. [Run 48157940059](https://github.com/auenkr/cadence-rust/actions/runs/48157940059)

| Concurrency | Go / Rust workflows/s | Go / Rust p50, ms | Go / Rust p95, ms |
| ---: | ---: | ---: | ---: |
| 1 | 24.724 / 40.751 | 39.403 / 24.222 | 47.322 / 26.897 |
| 16 | 44.558 / 64.395 | 361.702 / 239.132 | 507.465 / 356.664 |
| 64 | 22.134 / 61.655 | 3334.553 / 864.740 | 4177.952 / 1596.372 |

Neither arm had a workflow with two decision dispatches of at least 35 ms among the 100 samples closest to p95. Rust p95 was lower in all five c1 pairs, and Rust throughput was higher in all 15 pairs. This is a configuration intervention. At the Go-compatible defaults, the traced Rust c1 p95 was higher and the untraced Rust c1 p95 was 0.137 ms higher. The requested pair of default-policy c1 improvements was not achieved. The branch contains investigation evidence only.
