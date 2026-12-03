# Go vs Rust benchmark results (2026-12-03, master 1c1ef3f5c)

Supersedes `benchmark-results-3e051a4d0-20261130.md`. Head `1c1ef3f5c` includes the canary fixes (History search-attribute upsert parity) and the 34/34 master revalidation.
Rust runs Frontend, Matching and History; the Worker stays Go. Workflow: `frontend-matching-benchmark.yml`, dispatched on master. Run list: `/mnt/storage/service/tmp/bench-20261203.txt`. All 8 runs succeeded, with 0 failed workflows in every cell.

| Binary | SHA256 (identical in all 8 runs) |
|--|--|
| Rust `cadence-server` | `7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f` |
| Rust `cadence-history` | `8406895531728995d8c7e8b076a4106f95becb68924d4fa429629e6c11882b23` |
| Go `cadence-server` (MySQL run) | `f0ead5dcf9dc96dcebc88b0d7b6d78b4d1dc20c433dd5d721103c7b3aa3009f5` |

**Machine spec (every run):**
- Runner: GitHub-hosted ubuntu26 image 20261122.9.1, Ubuntu 26.04.1 LTS, kernel 7.0.0-1020-azure.
- Hardware: 4 vCPU (2 cores x 2 threads), 15 GiB RAM, 145 GB disk. The CPU model differs per run and is listed in the tables.
- Containers: each service limited to 1 CPU / 1.4 GiB. The database is limited to 1.5 CPU / 1.8 GiB and runs mysql:8.0 (sha256 7dcddc01…).
- Full spec per run: `machine-spec.md` in each run's artifact.

**Arms:** this sweep has only the Go and Rust arms. The workflow did not produce an A/A control arm, so per-cell noise is estimated from the 2026-11-30 A/A numbers (±2–8%). Differences between runners can be ±10% or more.

**Columns:**
- Change = Go → Rust. Negative latency means Rust is faster.
- CPU-s Rust/Go = summed Frontend+Matching+History CPU-seconds.
- Mem = peak cgroup memory per service, Go/Rust in MiB, median over reps. It includes charged page cache.

## 1. Closed loop (echo, 1000 req, warmup 10, 1 KiB, tchannel; medians over 5 reps SQL / 3 Cassandra)

Runs 47027820403 = MySQL default, 47027830546 = MySQL `history.transferProcessorMaxPollRPS=1000`, 47027841041 = PostgreSQL, 47027851520 = Cassandra.

| Run | CPU | Conc | Go wf/s | Rust wf/s | Throughput | p50 | p95 | p99 | CPU-s Rust/Go | Mem Go/Rust MiB |
|--|--|--|--|--|--|--|--|--|--|--|
| 47027820403 | INTEL(R) XEON(R) PLATINUM 8573C | 1 | 22.2 | 25.0 | +12.5% | -30.8% | +84.9% | +25.3% | 0.44 | F 35/17 H 75/72 M 33/20 |
| 47027820403 | INTEL(R) XEON(R) PLATINUM 8573C | 16 | 47.4 | 78.1 | +64.7% | -40.4% | -39.1% | -38.3% | 0.59 | F 40/18 H 96/93 M 36/21 |
| 47027820403 | INTEL(R) XEON(R) PLATINUM 8573C | 64 | 20.7 | 69.3 | +234.8% | -70.0% | -73.0% | -73.7% | 0.29 | F 46/23 H 112/109 M 36/24 |
| 47027830546 | Intel(R) Xeon(R) 6975P-C | 1 | 40.1 | 61.6 | +53.6% | -33.3% | -42.9% | -50.3% | 0.42 | F 35/16 H 86/77 M 33/19 |
| 47027830546 | Intel(R) Xeon(R) 6975P-C | 16 | 46.6 | 57.4 | +23.3% | -13.4% | -22.0% | -28.0% | 0.66 | F 38/18 H 98/100 M 34/21 |
| 47027830546 | Intel(R) Xeon(R) 6975P-C | 64 | 47.5 | 52.3 | +10.1% | -8.0% | -16.0% | -17.2% | 0.42 | F 46/23 H 115/105 M 36/22 |
| 47027841041 | Intel(R) Xeon(R) 6973P-C | 1 | 25.9 | 26.6 | +2.7% | -13.6% | -0.6% | -1.1% | 0.57 | F 35/16 H 75/71 M 33/20 |
| 47027841041 | Intel(R) Xeon(R) 6973P-C | 16 | 98.7 | 148.4 | +50.2% | -34.6% | -37.7% | -31.6% | 0.70 | F 39/18 H 100/87 M 34/21 |
| 47027841041 | Intel(R) Xeon(R) 6973P-C | 64 | 88.9 | 142.8 | +60.6% | -47.7% | -29.0% | -31.3% | 0.67 | F 46/24 H 121/104 M 36/22 |
| 47027851520 | AMD EPYC 9V45 96-Core Processor | 1 | 24.9 | 27.0 | +8.5% | -51.9% | +0.7% | -3.6% | 0.53 | F 41/17 H 78/68 M 39/23 |
| 47027851520 | AMD EPYC 9V45 96-Core Processor | 16 | 111.2 | 122.1 | +9.8% | -11.5% | -7.9% | -9.0% | 0.74 | F 45/19 H 110/95 M 40/25 |
| 47027851520 | AMD EPYC 9V45 96-Core Processor | 64 | 114.1 | 148.3 | +30.0% | -28.6% | -6.2% | +0.3% | 0.75 | F 53/25 H 115/106 M 42/32 |

## 2. Workload shapes (MySQL, 3 reps)

Runs: 47027861723 = activities (300 req, c16); 47027872770 = signal-timer (c16); 47027883162 = child (c16); 47027894209 = history (20 req, warmup 2, c4).

| Run | CPU | Conc | Go wf/s | Rust wf/s | Throughput | p50 | p95 | p99 | CPU-s Rust/Go | Mem Go/Rust MiB |
|--|--|--|--|--|--|--|--|--|--|--|
| 47027861723 | AMD EPYC 7763 64-Core Processor | 16 | 9.9 | 14.1 | +42.5% | -28.5% | -32.1% | -33.7% | 0.61 | F 41/20 H 79/67 M 33/22 |
| 47027872770 | AMD EPYC 9V74 80-Core Processor | 16 | 14.4 | 14.9 | +3.7% | -1.8% | -8.8% | -11.8% | 0.48 | F 36/18 H 54/36 M 32/20 |
| 47027883162 | INTEL(R) XEON(R) PLATINUM 8573C | 16 | 9.0 | 14.3 | +58.2% | -36.2% | -37.0% | -35.3% | 0.61 | F 38/19 H 99/97 M 33/21 |
| 47027894209 | AMD EPYC 9V74 80-Core Processor | 4 | 0.3 | 0.4 | +40.8% | -27.5% | -31.6% | -31.6% | 0.80 | F 97/69 H 65/60 M 38/34 |

## 3. Comparison with 2026-11-30 (3e051a4d0) and notes

1. **Rust beats Go on throughput in all 16 cells,** from +2.7% to +235%. Rust uses less CPU everywhere, at 0.29–0.80× Go.
   - On 2026-11-30, two cells were worse than Go: child at 0.92× and MySQL RPS=1000 c16 at −19%.
   - Child is now 1.58× (14.3 vs 9.0 wf/s).
   - RPS=1000 c16 is now +23% with p95 −22%.
   - Both earlier deficits were runner noise, as noted at the time.
2. **MySQL default c1 p95 is +85% (99.7 vs 53.9 ms).**
   - Rust p50 is still −31% and throughput +12.5%.
   - This is the known unpaced-c1 tail: Rust sits at ~100 ms, the poll-interval step that Go also hits on PostgreSQL and Cassandra (p95 ≈ 100 ms on both arms).
   - On 11-30 this cell was −31.5% on an EPYC runner, so it changes with the runner. Treat it as a watch item, not a regression.
3. **Cassandra c64 p99 is at parity (+0.3%).** p50 is −29% and throughput +30%.
4. **Rust throughput vs 11-30** (different runner CPUs):

   | Cell | 11-30 Rust wf/s | 12-03 Rust wf/s |
   |--|--|--|
   | MySQL c16 | 67.2 | 78.1 |
   | MySQL c64 | 64.7 | 69.3 |
   | PostgreSQL c16 | 122.7 | 148.4 |
   | PostgreSQL c64 | 115.6 | 142.8 |
   | Cassandra c64 | 118.7 | 148.3 |
   | History shape | 0.31 | 0.36 |

   There is no Rust throughput regression.
5. **Memory:**
   - Rust Frontend is about 50% of Go (16–25 vs 35–53 MiB).
   - Rust Matching is about 60% of Go (19–32 vs 33–42 MiB).
   - History is roughly equal to slightly lower (e.g. 104 vs 121 MiB on PostgreSQL c64; the MySQL default c64 cell is 109 vs 112).
6. **History shape Frontend CPU:** Rust Frontend uses more CPU here (25.0 vs 17.6 s; large-history GetHistory paging). Total CPU across the three services is still 0.80× Go.
