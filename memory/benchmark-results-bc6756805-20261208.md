# Paired Go vs all-Rust benchmark (2026-12-08, upstream-master-sync-20261207 bc6756805)

Run: https://github.com/auenkr/cadence-rust/actions/runs/47984200877 (success), head bc675680561a97a61302fe9cd93990378c74ffff. Go baseline = all services Go (pin 1a6c60a63); candidate = Rust Frontend+Matching+History+Worker. MySQL 8.0, tchannel, echo workflow, 1 KiB payload, 1000 workflows/run, 5 paired reps per concurrency.

| Concurrency | Go wf/s | Rust wf/s | Throughput | p50 Go/Rust ms | p95 Go/Rust ms | p99 Go/Rust ms |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 20.309 | 22.502 | +10.80% | 33.3 / 21.6 | 129.0 / 144.0 | 226.9 / 278.1 |
| 16 | 44.178 | 56.911 | +28.82% | 328.0 / 224.2 | 728.4 / 572.2 | 943.6 / 778.6 |
| 64 | 22.327 | 55.238 | +147.40% | 2911.9 / 1133.5 | 5187.2 / 2214.7 | 6353.2 / 3195.8 |

Note: at concurrency 1 Rust p95/p99 are higher than Go (+15 ms / +51 ms) while median and throughput are better.

Rust SHA256: cadence-server 2ff72486c6eb8e4fc6c3a998dcd5fc76f6cf6496982f19b8e5fe97aa47e30b9e, cadence-history d387a790bdc9eba9c5ec9b04b7e40b045a6c35c9eb546e7290a49de32e0df2fb, cadence-worker a72b6d0ac3252a8d8ab42d0d4875d176f1eda3c26483c75ffed6656af2cb620b. Go cadence-server fc34e8fab646f4289e749b191547581d08375b6bb3705d375684e485dcc421dc (also present in the Rust image as tools layer).

## Machine spec
- CPU model: AMD EPYC 9V74 80-Core Processor
- Cores/threads: 2 cores x 2 threads/core; sockets 1
- nproc: 4
- RAM: 15Gi
- Disk (work dir): /dev/root       145G   76G   70G  53% /
- Kernel: 7.0.0-1020-azure
- OS: Ubuntu 26.04.1 LTS
- Runner image: ubuntu26 20261129.15.1; runner name: GitHub Actions 1000011456
- Database: mysql:8.0 sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b
- Container limits (mem/cpu per service):
          4     cpus: 1
          1     cpus: 1.5
          4     mem_limit: "1468006400"
          1     mem_limit: "1887436800"
- rust_services: frontend,matching,history,worker
