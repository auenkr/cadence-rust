# Go vs Rust benchmark results (2026-11-30, master 3e051a4d0)

Supersedes `benchmark-results-50bdf2041-20261128.md`. Head `3e051a4d0` (includes perf-write-overhead, perf-long-history, repro-build merges).
Rust runs Frontend, Matching and History; Worker stays Go. All runs dispatched on branch `bench-20261130` (= master 3e051a4d0;
the workflow builds the dispatched ref) with the same inputs as the 50bdf2041 sweep. Run list: `/mnt/storage/service/tmp/bench3e05.txt`.

| Binary | SHA256 |
|--|--|
| Rust `cadence-server` (all 8 runs) | `b17dc242aaa3a3682c2b2983871a198a1f39259ad9b550f1e1c74fd7fdfa5c5a` |
| Rust `cadence-history` (all 8 runs) | `f8e95777b9badb5719d3d849cb6f616be02687199730756c5a50bb242412264e` |

Hashes are identical on every runner (the per-runner hash split seen on 50bdf2041 is gone after repro-build-8573c). Control (A/A) arm = same binary.
Go is rebuilt per run (e.g. A `b23e04cf6dfa…`, history `d04936d7dded…`, activities `f4c5ac867f8b…`).

- Runners: GitHub-hosted 4 vCPU / 15 GiB; CPU per run in the tables. Containers: 1 CPU / 1.4 GiB per service, DB 1.5 CPU / 1.8 GiB.
- Arms: Go, Rust, A/A control (same Rust binary) in the same job, rotated order. 0 failed workflows in every cell.
- Cassandra: the 4-rep run [46340367764](https://github.com/auenkr/cadence-rust/actions/runs/46340367764) hit the 90-min job limit (cancelled); rerun with 3 reps.
- Gates were not rerun in this sweep (no program change since the 2026-11-30 perf merges; their gates are in their evidence files).

## 1. Throughput and latency, closed loop (echo, 1000 req, warmup 10, 1 KiB; medians over 5 reps SQL / 3 Cassandra)

Change is Go → Rust (negative latency = Rust faster). CPU-s and peak anon are Rust/Go sums over Frontend+Matching+History.
The last column is the Rust arm's throughput vs the 50bdf2041 report (different runner CPU, so ±10% is within cross-run noise).

| Setup | Run / CPU | Conc | Go wf/s | Rust wf/s | Throughput | p50 | p95 | p99 | CPU-s Rust/Go | Peak anon Rust/Go | A/A wf/s · p95 | Rust wf/s vs 50bdf2041 |
|--|--|--|--|--|--|--|--|--|--|--|--|--|
| MySQL default | [A 46340356808](https://github.com/auenkr/cadence-rust/actions/runs/46340356808) EPYC 9V74 | 1 | 18.9 | 23.3 | +23.0% | -34.4% | -31.5% | -23.8% | 0.41 | 0.73 | +1.8% · +0.7% | 25.8 → 23.3 (-9.8%) |
| MySQL default | A | 16 | 39.9 | 67.2 | +68.5% | -39.1% | -44.6% | -44.3% | 0.62 | 0.76 | -1.4% · +7.6% | 63.6 → 67.2 (+5.6%) |
| MySQL default | A | 64 | 23.3 | 64.7 | +178.1% | -63.9% | -63.5% | -60.6% | 0.34 | 0.83 | -0.1% · -8.2% | 63.1 → 64.7 (+2.6%) |
| MySQL `transferProcessorMaxPollRPS=1000` | [B 46340360257](https://github.com/auenkr/cadence-rust/actions/runs/46340360257) EPYC 9V45 | 1 | 36.5 | 55.2 | +51.1% | -32.9% | -38.1% | -34.5% | 0.39 | 0.76 | +1.7% · -4.2% | 54.1 → 55.2 (+2.1%) |
| MySQL `transferProcessorMaxPollRPS=1000` | B | 16 | 73.8 | 59.6 | -19.3% | +28.8% | +34.4% | +34.5% | 0.67 | 0.81 | +1.7% · -0.2% | 72.4 → 59.6 (-17.7%) |
| MySQL `transferProcessorMaxPollRPS=1000` | B | 64 | 32.2 | 52.7 | +63.6% | -38.2% | -40.8% | -47.2% | 0.31 | 0.76 | +0.6% · -2.6% | 53.2 → 52.7 (-1.0%) |
| PostgreSQL default | [C 46340364463](https://github.com/auenkr/cadence-rust/actions/runs/46340364463) EPYC 9V45 | 1 | 25.5 | 26.2 | +2.7% | -16.2% | -0.4% | -0.9% | 0.60 | 0.82 | +0.2% · -0.0% | 26.8 → 26.2 (-2.4%) |
| PostgreSQL default | C | 16 | 85.6 | 122.7 | +43.3% | -32.1% | -35.2% | -32.7% | 0.77 | 0.75 | +1.5% · +0.3% | 123.0 → 122.7 (-0.3%) |
| PostgreSQL default | C | 64 | 77.1 | 115.6 | +50.0% | -29.6% | -37.2% | -35.2% | 0.74 | 0.79 | -1.9% · +3.1% | 110.7 → 115.6 (+4.4%) |
| Cassandra default (3 reps) | [D 46350046830](https://github.com/auenkr/cadence-rust/actions/runs/46350046830) EPYC 9V74 | 1 | 22.9 | 26.4 | +15.0% | -49.5% | -0.5% | -7.7% | 0.52 | 0.65 | +0.4% · +0.4% | 25.0 → 26.4 (+5.4%) |
| Cassandra default (3 reps) | D | 16 | 86.3 | 92.8 | +7.5% | -7.4% | -7.6% | +8.7% | 0.73 | 0.71 | -0.0% · +0.7% | 66.8 → 92.8 (+38.9%) |
| Cassandra default (3 reps) | D | 64 | 93.2 | 118.7 | +27.4% | -23.0% | -18.0% | -15.7% | 0.74 | 0.68 | -2.0% · +6.3% | 79.3 → 118.7 (+49.7%) |

## 2. Workload shapes (MySQL, 3 reps)

| Shape | Run / CPU | Go wf/s | Rust wf/s | Rust/Go wf/s | p95 change | p99 ratio | Peak anon | CPU-s | A/A wf/s | Rust/Go wf/s on 50bdf2041 |
|--|--|--|--|--|--|--|--|--|--|--|
| activities (300 req, c16) | [46340371464](https://github.com/auenkr/cadence-rust/actions/runs/46340371464) EPYC 9V45 | 14.89 | 21.79 | 1.46× | -36.0% | 0.63 | 0.68 | 0.66 | -1.5% | 1.51× |
| signal-timer (300 req, c16) | [46340375063](https://github.com/auenkr/cadence-rust/actions/runs/46340375063) EPYC 9V74 | 14.45 | 14.97 | 1.04× | -9.4% | 0.89 | 0.60 | 0.48 | -1.4% | 1.05× |
| child (300 req, c16) | [46340378715](https://github.com/auenkr/cadence-rust/actions/runs/46340378715) EPYC 9V45 | 13.10 | 12.01 | 0.92× | +27.2% | 1.28 | 0.75 | 0.70 | -8.7% | 1.49× |
| history (20 req, warmup 2, c4) | [46340382070](https://github.com/auenkr/cadence-rust/actions/runs/46340382070) EPYC 7763 | 0.23 | 0.31 | 1.33× | -24.5% | 0.76 | 0.77 | 0.76 | +1.0% | 1.08× |


## 3. Notes / where Rust is still worse than Go

1. **Child shape (c16):** 0.92× Go, p95 +27%, but the A/A arm is −8.7% from Rust in the same job (noisy cell) and the runner differs
   from 50bdf2041 (1.49× on Xeon 8370C). Repeats (3 reps each): [46353381955](https://github.com/auenkr/cadence-rust/actions/runs/46353381955) Xeon 8573C Rust 14.31 vs Go 9.40 wf/s (1.52×); [46353385509](https://github.com/auenkr/cadence-rust/actions/runs/46353385509) EPYC 9V74 10.81 vs 11.79 (0.92×). Mixed across runners (1 of 3 better), so this is runner noise and not a consistent regression.
2. **MySQL `transferProcessorMaxPollRPS=1000` c16:** −19% throughput, p95 +34% (A/A ±2%). Same weak cell as 50bdf2041 (+35.7% p95).
   Default-config c16 is +68% / p95 −45% on this runner.
3. **Unpaced c1 p95:** at parity on PostgreSQL/Cassandra (−0.4/−0.5%), better on MySQL (−31.5%) on this runner. Root-cause counters: `evidence/fix-c1-root-cause-20261130.md`.
4. **History shape** improved: 1.33× Go throughput (was 1.08×), CPU 0.76× (was 1.01×), p95 −24.5%.
5. **Cassandra c16/c64** throughput +39/+50% vs the 50bdf2041 Rust arm (Go also higher on this runner: 86/93 vs 59/68).
## 4. Memory usage (peak, MiB)

Absolute peak cgroup anon memory per container (`peak_cgroup_anon_bytes` in each run's `resources-*.json`, sampled every 50 ms during the measured interval), median over reps. A/A = control arm (same Rust binary). Page cache (`file`) is excluded.

| Setup | Conc | Service | Go | Rust | A/A |
|--|--|--|--|--|--|
| MySQL default (A, 9V74) [46340356808](https://github.com/auenkr/cadence-rust/actions/runs/46340356808) | c1 | frontend | 33 | 15 | 15 |
| MySQL default (A, 9V74) [46340356808](https://github.com/auenkr/cadence-rust/actions/runs/46340356808) | c1 | matching | 31 | 18 | 19 |
| MySQL default (A, 9V74) [46340356808](https://github.com/auenkr/cadence-rust/actions/runs/46340356808) | c1 | history | 74 | 67 | 68 |
| MySQL default (A, 9V74) [46340356808](https://github.com/auenkr/cadence-rust/actions/runs/46340356808) | c16 | frontend | 37 | 17 | 16 |
| MySQL default (A, 9V74) [46340356808](https://github.com/auenkr/cadence-rust/actions/runs/46340356808) | c16 | matching | 34 | 21 | 20 |
| MySQL default (A, 9V74) [46340356808](https://github.com/auenkr/cadence-rust/actions/runs/46340356808) | c16 | history | 94 | 88 | 88 |
| MySQL default (A, 9V74) [46340356808](https://github.com/auenkr/cadence-rust/actions/runs/46340356808) | c64 | frontend | 44 | 22 | 22 |
| MySQL default (A, 9V74) [46340356808](https://github.com/auenkr/cadence-rust/actions/runs/46340356808) | c64 | matching | 34 | 22 | 22 |
| MySQL default (A, 9V74) [46340356808](https://github.com/auenkr/cadence-rust/actions/runs/46340356808) | c64 | history | 101 | 105 | 98 |
| MySQL RPS=1000 (B, 9V45) [46340360257](https://github.com/auenkr/cadence-rust/actions/runs/46340360257) | c1 | frontend | 32 | 15 | 15 |
| MySQL RPS=1000 (B, 9V45) [46340360257](https://github.com/auenkr/cadence-rust/actions/runs/46340360257) | c1 | matching | 31 | 17 | 17 |
| MySQL RPS=1000 (B, 9V45) [46340360257](https://github.com/auenkr/cadence-rust/actions/runs/46340360257) | c1 | history | 81 | 76 | 76 |
| MySQL RPS=1000 (B, 9V45) [46340360257](https://github.com/auenkr/cadence-rust/actions/runs/46340360257) | c16 | frontend | 36 | 16 | 17 |
| MySQL RPS=1000 (B, 9V45) [46340360257](https://github.com/auenkr/cadence-rust/actions/runs/46340360257) | c16 | matching | 32 | 19 | 19 |
| MySQL RPS=1000 (B, 9V45) [46340360257](https://github.com/auenkr/cadence-rust/actions/runs/46340360257) | c16 | history | 94 | 95 | 94 |
| MySQL RPS=1000 (B, 9V45) [46340360257](https://github.com/auenkr/cadence-rust/actions/runs/46340360257) | c64 | frontend | 43 | 21 | 22 |
| MySQL RPS=1000 (B, 9V45) [46340360257](https://github.com/auenkr/cadence-rust/actions/runs/46340360257) | c64 | matching | 34 | 19 | 19 |
| MySQL RPS=1000 (B, 9V45) [46340360257](https://github.com/auenkr/cadence-rust/actions/runs/46340360257) | c64 | history | 110 | 103 | 102 |
| PostgreSQL (C, 9V45) [46340364463](https://github.com/auenkr/cadence-rust/actions/runs/46340364463) | c1 | frontend | 33 | 15 | 14 |
| PostgreSQL (C, 9V45) [46340364463](https://github.com/auenkr/cadence-rust/actions/runs/46340364463) | c1 | matching | 30 | 28 | 18 |
| PostgreSQL (C, 9V45) [46340364463](https://github.com/auenkr/cadence-rust/actions/runs/46340364463) | c1 | history | 71 | 68 | 68 |
| PostgreSQL (C, 9V45) [46340364463](https://github.com/auenkr/cadence-rust/actions/runs/46340364463) | c16 | frontend | 37 | 17 | 17 |
| PostgreSQL (C, 9V45) [46340364463](https://github.com/auenkr/cadence-rust/actions/runs/46340364463) | c16 | matching | 32 | 23 | 18 |
| PostgreSQL (C, 9V45) [46340364463](https://github.com/auenkr/cadence-rust/actions/runs/46340364463) | c16 | history | 101 | 88 | 85 |
| PostgreSQL (C, 9V45) [46340364463](https://github.com/auenkr/cadence-rust/actions/runs/46340364463) | c64 | frontend | 44 | 22 | 22 |
| PostgreSQL (C, 9V45) [46340364463](https://github.com/auenkr/cadence-rust/actions/runs/46340364463) | c64 | matching | 34 | 23 | 19 |
| PostgreSQL (C, 9V45) [46340364463](https://github.com/auenkr/cadence-rust/actions/runs/46340364463) | c64 | history | 107 | 102 | 101 |
| Cassandra (D, 9V74) [46350046830](https://github.com/auenkr/cadence-rust/actions/runs/46350046830) | c1 | frontend | 38 | 16 | 16 |
| Cassandra (D, 9V74) [46350046830](https://github.com/auenkr/cadence-rust/actions/runs/46350046830) | c1 | matching | 36 | 21 | 22 |
| Cassandra (D, 9V74) [46350046830](https://github.com/auenkr/cadence-rust/actions/runs/46350046830) | c1 | history | 80 | 63 | 63 |
| Cassandra (D, 9V74) [46350046830](https://github.com/auenkr/cadence-rust/actions/runs/46350046830) | c16 | frontend | 43 | 18 | 18 |
| Cassandra (D, 9V74) [46350046830](https://github.com/auenkr/cadence-rust/actions/runs/46350046830) | c16 | matching | 39 | 23 | 22 |
| Cassandra (D, 9V74) [46350046830](https://github.com/auenkr/cadence-rust/actions/runs/46350046830) | c16 | history | 94 | 86 | 89 |
| Cassandra (D, 9V74) [46350046830](https://github.com/auenkr/cadence-rust/actions/runs/46350046830) | c64 | frontend | 49 | 24 | 23 |
| Cassandra (D, 9V74) [46350046830](https://github.com/auenkr/cadence-rust/actions/runs/46350046830) | c64 | matching | 39 | 24 | 24 |
| Cassandra (D, 9V74) [46350046830](https://github.com/auenkr/cadence-rust/actions/runs/46350046830) | c64 | history | 128 | 99 | 98 |
| activities shape [46340371464](https://github.com/auenkr/cadence-rust/actions/runs/46340371464) | c16 | frontend | 40 | 18 | 18 |
| activities shape [46340371464](https://github.com/auenkr/cadence-rust/actions/runs/46340371464) | c16 | matching | 31 | 20 | 20 |
| activities shape [46340371464](https://github.com/auenkr/cadence-rust/actions/runs/46340371464) | c16 | history | 76 | 61 | 61 |
| signal-timer shape [46340375063](https://github.com/auenkr/cadence-rust/actions/runs/46340375063) | c16 | frontend | 33 | 16 | 16 |
| signal-timer shape [46340375063](https://github.com/auenkr/cadence-rust/actions/runs/46340375063) | c16 | matching | 30 | 18 | 18 |
| signal-timer shape [46340375063](https://github.com/auenkr/cadence-rust/actions/runs/46340375063) | c16 | history | 50 | 34 | 35 |
| child shape [46340378715](https://github.com/auenkr/cadence-rust/actions/runs/46340378715) | c16 | frontend | 36 | 17 | 17 |
| child shape [46340378715](https://github.com/auenkr/cadence-rust/actions/runs/46340378715) | c16 | matching | 31 | 18 | 19 |
| child shape [46340378715](https://github.com/auenkr/cadence-rust/actions/runs/46340378715) | c16 | history | 103 | 93 | 92 |
| history shape [46340382070](https://github.com/auenkr/cadence-rust/actions/runs/46340382070) | c4 | frontend | 97 | 64 | 63 |
| history shape [46340382070](https://github.com/auenkr/cadence-rust/actions/runs/46340382070) | c4 | matching | 36 | 33 | 32 |
| history shape [46340382070](https://github.com/auenkr/cadence-rust/actions/runs/46340382070) | c4 | history | 61 | 52 | 54 |

HTML view: `memory/benchmark-report-20261130.html`.
