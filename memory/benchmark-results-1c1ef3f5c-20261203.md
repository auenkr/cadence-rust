# Go vs Rust benchmark results (2026-12-03, master 1c1ef3f5c)

Supersedes `benchmark-results-3e051a4d0-20261130.md`. Head `1c1ef3f5c` includes the canary fixes (History search-attribute upsert parity) and the 34/34 master revalidation.
Rust runs Frontend, Matching and History; the Worker stays Go. Workflow: `frontend-matching-benchmark.yml`, dispatched on master. Run list: `/mnt/storage/service/tmp/bench-20261203.txt`. All 8 runs succeeded, with 0 failed workflows in every cell.

| Rust binary | SHA256 (identical in all 8 runs) |
|--|--|
| Rust `cadence-server` | `7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f` |
| Rust `cadence-history` | `8406895531728995d8c7e8b076a4106f95becb68924d4fa429629e6c11882b23` |

The Go `cadence-server` hash differs in every run, because the Go image build was not reproducible at this point (see section 3, note 9). Per-run hashes from each run's `go-binary.sha256`:

| Run | Go `cadence-server` SHA256 |
|--|--|
| 47027820403 | `f0ead5dcf9dc96dcebc88b0d7b6d78b4d1dc20c433dd5d721103c7b3aa3009f5` |
| 47027830546 | `4ac52d137c0bd03e3b16895880de5de7c37ff4771976a674af9527b7bcece83e` |
| 47027841041 | `1e8c44b8dac68fc247840e131dea6779033db1557d68de49359401e27ae2cc51` |
| 47027851520 | `a13e1183a0e8c13067aff08a1f1295c5ad3d0405e629a414aeb963a36cfb13ab` |
| 47027861723 | `fa6568c5f6424112e1b425f8649f65e9ba276d607100dc53bd63b55b8b757137` |
| 47027872770 | `ecea4b9f7ed345eca55fb1e08c6f84b670a6e1aa21aa6e0a0e31d5d89a12b4af` |
| 47027883162 | `285755321df3939421fe37e40f7bdba4cec185ede1264b4c3f0c9a70b7648a93` |
| 47027894209 | `3751ad7a6ca03d8de2da7e5c05dbe97641a260c1e7033477c3df75695d90b762` |

**Machine spec (every run):**
- Runner: GitHub-hosted ubuntu26 image 20261122.9.1, Ubuntu 26.04.1 LTS, kernel 7.0.0-1020-azure.
- Hardware: 4 vCPU (2 cores x 2 threads), 15 GiB RAM, 145 GB disk. The CPU model differs per run and is listed in the tables.
- Containers: each service limited to 1 CPU / 1.4 GiB. The database is limited to 1.5 CPU / 1.8 GiB. The MySQL runs (47027820403, 47027830546, 47027861723, 47027872770, 47027883162, 47027894209) use mysql:8.0 (sha256 7dcddc01…). The PostgreSQL run (47027841041) and Cassandra run (47027851520) use their own database images; see each run's `machine-spec.md`.
- Full spec per run: `machine-spec.md` in each run's artifact.

**Arms:** sections 1 and 2 are single runs with only the Go and Rust arms. Each run is on a different runner CPU and has no A/A arm, so a cell here is one observation with unmeasured noise, and cells cannot be compared with each other or with 2026-11-30. All regression and parity claims rest on the same-runner three-arm runs in section 3 (Go, control Rust build `3e051a4d0`, candidate Rust build `1c1ef3f5c`, plus an A/A arm that repeats the candidate or control binary). The MySQL runs of 2026-12-03 had SQL digest capture on, which inflates A/A noise (section 3, note 8).

**Columns:**
- Change = Go → Rust. Negative latency means Rust is faster.
- CPU-s Rust/Go = summed Frontend+Matching+History CPU-seconds.
- Mem = peak cgroup memory per service (cgroup total, including charged page cache; not anonymous memory), Go/Rust in MiB, median over reps.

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
| 47027851520 | AMD EPYC 9V45 96-Core Processor | 16 | 111.1 | 122.1 | +9.8% | -11.5% | -7.9% | -9.0% | 0.74 | F 45/19 H 110/95 M 40/25 |
| 47027851520 | AMD EPYC 9V45 96-Core Processor | 64 | 114.1 | 148.3 | +30.0% | -28.6% | -6.2% | +0.3% | 0.75 | F 53/25 H 115/106 M 42/32 |

## 2. Workload shapes (MySQL, 3 reps)

Runs: 47027861723 = activities (300 req, c16); 47027872770 = signal-timer (c16); 47027883162 = child (c16); 47027894209 = history (20 req, warmup 2, c4).

| Run | CPU | Conc | Go wf/s | Rust wf/s | Throughput | p50 | p95 | p99 | CPU-s Rust/Go | Mem Go/Rust MiB |
|--|--|--|--|--|--|--|--|--|--|--|
| 47027861723 | AMD EPYC 7763 64-Core Processor | 16 | 9.9 | 14.1 | +42.5% | -28.5% | -32.1% | -33.7% | 0.61 | F 41/20 H 79/67 M 33/22 |
| 47027872770 | AMD EPYC 9V74 80-Core Processor | 16 | 14.4 | 14.9 | +3.7% | -1.8% | -8.8% | -11.8% | 0.48 | F 36/18 H 54/36 M 32/20 |
| 47027883162 | INTEL(R) XEON(R) PLATINUM 8573C | 16 | 9.0 | 14.3 | +58.2% | -36.2% | -37.0% | -35.3% | 0.61 | F 38/19 H 99/97 M 33/21 |
| 47027894209 | AMD EPYC 9V74 80-Core Processor | 4 | 0.3 | 0.4 | +40.7% | -27.5% | -31.6% | -31.6% | 0.80 | F 97/69 H 65/60 M 38/34 |

## 3. Findings (same-runner evidence) and comparison with 2026-11-30

Every claim below rests on a same-runner three-arm run: Go, control Rust build `3e051a4d0`, candidate Rust build `1c1ef3f5c`, and an A/A arm (the same binary run again). The runs were dispatched on master `d65452881`, whose source tree is identical to `1c1ef3f5c` apart from a benchmark report. Each arm of a run executes on one host, in rotated order, on a fresh database. All requests succeeded (0 failed).

Binaries: candidate `cadence-server` `7a217919…6aa5f` and `cadence-history` `84068955…b23` (as above). Control `cadence-server` `21b6e1f0…7ca7` and `cadence-history` `32bf04a4…98e3`. Go hashes differ per run:

| Run | Workload | Runner CPU | Go `cadence-server` SHA256 |
|--|--|--|--|
| 47041534738 | MySQL echo | Xeon 6975P-C | `99b814169d08a4d5bbbd7e8bec3d931471d39b6c19ff2f53ff48187d9f73dd97` |
| 47041545807 | MySQL child | Xeon 6975P-C | `4ebc6217e51261b3aaf950878b491cb6bdc682f14d483e3634b08112170770ff` |
| 47042675872 | PostgreSQL echo | EPYC 9V45 | `8494d746169a08fe6c32f8fc1cac8097f77e8dbddc1851508738f31ea26936f7` |
| 47042680278 | Cassandra echo | Xeon 6975P-C | `c0310f0a3b4b489ced0e80eb75cd4a22e9cbb1150b9f50feb1dc3aa2bc13b284` |
| 47042680150 | MySQL activities | EPYC 7763 | `5ce76777676417c299542b2656d0ff713e810a5c753afd679b5e390427c734dd` |
| 47042684435 | MySQL echo, RPS 1000 | EPYC 9V74 | `1fc4c9ad414c143a91b312935f013d0089841807a0bc531da5ec3708c82681e3` |
| 47042702704 | MySQL signal-timer | EPYC 9V74 | `325137d7b47b2b979a02a12ffcefb496767c67bb0a8ff8d7148b8b8aaa856d09` |
| 47042706418 | MySQL history | EPYC 7763 | `6876670d111914425fd858a3c7a342b0314577d06f4b2d9e213e33fbbcc025b9` |
| 47042919299 | MySQL history, Frontend CPU fix | EPYC 7763 | `eb167aeb6d0544ca70250f5b853b1d7c86aaa997161838b24c904c237fcb0b3c` |

Throughput is median successful workflows/s over repetitions (5 reps for SQL echo, 3 for Cassandra and the shapes). "cand/ctrl" is the candidate over control, shown with the A/A spread where the evidence has it.

| Cell | Go | Control | Candidate | Rust vs Go | cand/ctrl | Class |
|--|--|--|--|--|--|--|
| MySQL echo c1 (47041534738) | 25.5 | 26.9 | 26.9 | 1.03–1.06x per rep | 0.967–1.041 per rep | Small Rust gain in throughput; p95 ~100 ms in all arms |
| MySQL echo c16 | | | | 1.14–1.33x | 0.97–1.095 (A/A 0.99–1.12) | Rust faster; candidate = control |
| MySQL echo c64 | | | | 1.11–1.19x | 0.97–1.04 (A/A 0.93–1.03) | Rust faster; candidate = control |
| MySQL child c16 (47041545807) | 9.2 | 10.5 | 10.1 | 1.08–1.29x per rep | 0.903, 1.018, 0.957 (A/A 0.948, 0.974, 1.012) | Rust faster; candidate = control (rep 0 is just outside A/A, n=3) |
| PostgreSQL c1 (47042675872) | 26.4 | 26.6 | 26.6 | 26.6 vs 26.4 | 0.995 [0.976, 1.013] (A/A [0.966, 1.037]) | Parity within noise |
| PostgreSQL c16 | 104.4 | 147.4 | 144.4 | 1.38x | 0.987 [0.979, 1.025] (A/A [0.950, 1.038]) | Rust faster; candidate = control |
| PostgreSQL c64 | 96.7 | 134.3 | 131.3 | 1.36x | 0.965 [0.960, 1.011] (A/A [0.945, 1.084]) | Rust faster; candidate within A/A (lowest median of the three cells) |
| Cassandra c1 (47042680278) | 23.9 | 25.1 | 25.3 | 25.3 vs 23.9 | 1.005 [0.987, 1.014] (A/A [0.966, 1.091]) | Parity within noise; Go p95 86 ms vs Rust 100 ms |
| Cassandra c16 | 84.2 | 91.5 | 88.9 | 88.9 vs 84.2 | 1.052 [0.892, 1.082] (A/A [1.060, 1.127]) | Parity within noise (A/A itself drifts +9%) |
| Cassandra c64 | 93.6 | 120.0 | 123.4 | 1.32x | 1.028 [0.873, 1.086] (A/A [0.848, 1.009]) | Rust faster; candidate = control |
| Activities c16 (47042680150) | 9.62 | 14.00 | 14.03 | 1.46x | 1.002 (A/A paired 0.974–1.001) | Rust faster; candidate = control |
| Echo RPS 1000 c1 (47042684435) | 27.6 | 41.1 | 40.8 | | 0.993 (A/A paired 0.881–1.296) | No regression shown |
| Echo RPS 1000 c16 | 51.0 | 66.7 | 64.3 | | 0.964 (A/A paired 0.976–1.175) | No regression shown |
| Echo RPS 1000 c64 | 21.1 | 60.8 | 57.9 | | 0.951 (A/A paired 1.021–1.184) | No regression shown |
| Signal-timer c16 (47042702704) | 13.9 | 14.7 | 14.7 | about 1.06x | 1.009 [1.005, 1.010] | Parity within noise |
| History c4, 20 req (47042706418) | 0.2 | 0.3 | 0.3 | percentiles degenerate at 20 req | 1.034 [0.897, 1.133] | Candidate = control |

1. **Where Rust is faster than Go.** Rust is faster than Go in the MySQL echo c16 and c64 cells, MySQL child, MySQL activities, PostgreSQL c16 and c64, and Cassandra c64. The same-runner ratios are:
   - MySQL c16: 1.14–1.33x.
   - MySQL c64: 1.11–1.19x.
   - PostgreSQL c64: 1.36x (131 vs 97 wf/s). Cassandra c64: 1.32x (123 vs 94 wf/s).
   - So the c64 advantage is about 1.1x to 1.4x depending on database and runner. It is not one number.
   - PostgreSQL c16 is 144 vs 104 wf/s (1.38x).
   - The sweep in sections 1 and 2 (single runs, other runners) shows larger and smaller gaps (up to +235% for MySQL c64 on the 8573C). Those are one-run observations, not a claim.
2. **Where Rust and Go are at parity within noise.** These cells are not "Rust faster":
   - PostgreSQL c1 (26.6 vs 26.4 wf/s).
   - Cassandra c1 (25.3 vs 23.9) and c16 (88.9 vs 84.2).
   - Signal-timer (Go 13.9, control 14.7, candidate 14.7).
   - In the sweep these cells are +2.7% (PostgreSQL c1), +3.7% (signal-timer) and +8.5% / +9.8% (Cassandra c1 / c16). That is the same order as run-to-run spread, so the sweep numbers do not show a gain either.
3. **No regression of the candidate against control.** Across all cells the candidate equals control within the A/A spread (table above).
   - Child rep 0 (0.903) is just outside the A/A spread; the other two reps are inside it.
   - RPS 1000 point estimates are 0.95–0.99, and the A/A arm spreads more than that, so no regression is shown. The A/A spread is larger than the candidate/control gap.
   - 2026-11-30 deficits. Child was 0.92x of Go on 11-30; on this runner it is 1.08–1.29x with candidate = control. MySQL RPS 1000 c16 was -19% against Go on 11-30 (EPYC 9V45); it was not reproduced here (run 47042684435 on EPYC 9V74: Go 51.0, control 66.7, candidate 64.3 wf/s). Not reproduced does not mean ruled out: the cause of that old deficit is unconfirmed. Sections 1 and 2 show RPS 1000 c16 at +23% over Go, which is only a single run on another CPU.
4. **MySQL c1 p95 of ~100 ms is not a Rust regression.**
   - In run 47041534738 c1 p95 is 100.1–100.9 ms in every rep of all four arms, including Go (medians: Go 100.3, candidate 100.6, control 100.4, A/A 100.5). Rust p50 is lower than Go (16.5 vs 24.5 ms).
   - Bisect runs 47042708855, 47042716111, 47042720328 and 47042725219: every Rust build, including the 11-30 control `3e051a4d0`, sits at ~100 ms. Go is bimodal, 55–59 ms on some runs and 100 ms on others.
   - Cause: the wait for a History transfer-queue rate-limiter permit (one permit per 50 ms per shard at the default 20 polls/s, identical in the Go and Rust code), which Go also hits on some runners. Details are in `evidence/mysql-c1-p95-20261203.md`.
   - Paced to 20 starts/s (run 47042736181) Rust p95 is 33–34 ms and Go 51–52 ms.
   - So the sweep cell "MySQL c1 p95 +84.9% (99.7 vs 53.9 ms)" depends on whether Go lands on its fast mode on that runner. PostgreSQL c1 p95 is 100/101/100/100 ms for Go/candidate/control/A/A. On Cassandra c1, Go p95 is 86 ms vs 100 ms for Rust, so there Go is lower.
5. **CPU.** Summed over Frontend, Matching and History, Rust uses 0.29–0.80x of Go's CPU-seconds in all 16 sweep cells (0.81x if the Go worker container is included in the history-shape cell). The claim "Rust uses less CPU everywhere" is false at the per-service level.
   - History-shape Frontend: Rust 24.99 vs Go 17.64 CPU-s in the sweep. The Rust Frontend deep-cloned the decision response through a JSON value round trip.
   - Fix merged: the response map is filtered in place. Same-runner run 47042919299 (EPYC 7763, 3 reps): Frontend CPU Go 22.86 s, Rust control 32.31 s, candidate 29.71 s (-8.0% vs control). The Frontend is still 30% above Go there. The summed three-service CPU is still below Go's, but Frontend CPU on this shape is higher.
6. **Memory** (peak cgroup total including page cache, Go/Rust MiB; single runs, not same-runner arms). Rust Frontend is about 50% of Go (16–25 vs 35–53 MiB), excluding the history shape; there it is 69 vs 97. Rust Matching is about 60% of Go (19–34 vs 32–42). History is roughly equal (for example 98/100 on MySQL c16, 121/104 on PostgreSQL c64 and 54/36 on signal-timer, Go/Rust). The same-runner anon-memory figures in the run notes are a different metric and are not used here.
7. **Rust throughput versus 2026-11-30 (3e051a4d0).** The 11-30 and 12-03 runs use different runner CPUs, so absolute wf/s cannot be compared and this report makes no "no regression" claim from that table:

   | Cell | 11-30 Rust wf/s | 12-03 Rust wf/s |
   |--|--|--|
   | MySQL c16 | 67.2 | 78.1 |
   | MySQL c64 | 64.7 | 69.3 |
   | PostgreSQL c16 | 122.7 | 148.4 |
   | PostgreSQL c64 | 115.6 | 142.8 |
   | Cassandra c64 | 118.7 | 148.3 |
   | History shape | 0.31 | 0.36 |

   The regression check is the same-runner candidate-vs-control comparison above. The 2026-11-30 RPS 1000 c16 deficit (-19% on EPYC 9V45) was not reproduced but is not ruled out.
8. **MySQL SQL digest capture inflates noise.** In the 2026-12-03 MySQL runs, SQL digest capture was ON. It makes the A/A arm wide: A/A throughput ratios of 0.47–1.44x with capture on (run 47042711097, EPYC 9V74) against about ±5% with it off (run 47042717220, EPYC 7763). The two runs used different CPUs, so the CPU model and capture setting are confounded (see `evidence/mysql-sqltrace-overhead-20261203.md`). Capture is now opt-in. This is why the MySQL same-runner ranges above are wide.
9. **Go build reproducibility.** Go hashes differed in every run above (git commit hash and time, and a wall-clock build date, were stamped into the binary). After the workflow fix, runs 47043818390 and 47043822887 on different runners produced the same Go hash `6a5aa880…498c` (`evidence/go-repro-20261203.md`).
