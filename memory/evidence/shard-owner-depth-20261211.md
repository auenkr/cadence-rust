# Initialized journal shard depth

This eval follows the 32-owner initialized journal at `9f05c319a90e1aed94efd90e03233ceaf32276ef`. The synthetic workload tests whether additional independent owners raise the observed 19.6k records/s toward the 47,396 records/s required for 3,899 fixed SDK echoes/s on two server CPUs. The dependency's two captured transition fixtures, independent append and mutation acknowledgments, durability flags, fencing and recovery implementation carry forward. [Prior journal evidence](shard-owner-20261211.md)

Each timed cell uses a single closed-loop replay client per owner file, a fixed two-CPU affinity mask, and 6 GiB of initialized capacity divided equally across the owner files. It warms for five seconds and measures for ten, then drains admitted workflows and reopens every file. Timed acknowledgments count each durable append and mutation separately. The p99 cohort contains workflows admitted during measurement and includes their drain latencies. The recovered totals include warmup and drain. [Harness and reproduction](../../evals/benchmark/shard-owner/README.md)

| Hosted run | Head | Conclusion |
| --- | --- | --- |
| [First sweep 48703702932](https://github.com/auenkr/cadence-rust/actions/runs/48703702932) | `a20c3864251a3a4049732485c3a31c6e2904506d` | Passed format, uncached Clippy, eval workspace tests, release build, differential, fault matrix and 11 timing cells. The hosted format changes are applied at the next head. |
| [Clean-source replication 48704854736](https://github.com/auenkr/cadence-rust/actions/runs/48704854736) | `82fabe1669fce6a49cb1f32ca9056d5ad27acbf3` | Passed with an empty format diff, the same optimized binary hash, identical fault output, and 13 timing cells. |
| [Backing-device sweep 48706266754](https://github.com/auenkr/cadence-rust/actions/runs/48706266754) | `c2433a9d73fcffd59d58ff207ec8ad34e4e429ba` | Dispatched. |

## First sweep

The highest sustained rate was 19,580 acknowledged records/s (41.3% of target). Every configured owner recorded acknowledgments in every measured one-second interval. On the guest's `nvme0n1` device, writes plateaued at roughly 19.58k IOPS while average write wait rose from about 1.5 ms at 32 clients to 5.5 ms at 128. Average block-layer queue depth rose from about 29 to 108. The selected pair stayed below 17% busy across all cells. Workflow p99 rose from roughly 57–68 ms to 150–151 ms. The 128-owner process used about 1.5 MiB of resident thread stack and 257 MiB of virtual stack mappings, compared with 0.375 MiB and 64 MiB at 32 owners. [Per-cell device, queue, CPU, memory and recovery data](shard-owner-depth-20261211/48703702932/depth.json)

The fault output matches the dependency byte for byte. After the timing cells drained, reopening verified all 271,047 workflows, 3,294,896 records and 2,481,755 ordered task IDs. The ordered fixture task IDs repeat per synthetic instance. The local route has IDs `35, 36, 37, 40, 45, 49, 52, 56, 57`. Matching fallback has `35, 36, 37, 40, 44, 45, 48, 52, 55, 59, 60`. The real SIGKILL checks recovered no task IDs after the isolated append and recovered `35, 36, 37` after the mutation and before handoff. [Faults](shard-owner-depth-20261211/48703702932/faults.log) · [First run artifact](https://github.com/auenkr/cadence-rust/actions/runs/48703702932/artifacts/16482524213)

## Clean-source replication

The second runner selected CPUs 0 and 1 and used ext4 over `cow-root` (`dm-0`), backed by devices identified as Amazon Elastic Block Store and EC2 NVMe Instance Storage. It measured the combined mapper before the harness could collect individual backing-disk counters. The same optimized binary SHA-256, `0fc9a4f948f015df148d3cd6182c86fd15579483d986be20953aae1e9bc521dc`, reached 33,548 records/s (70.8% of target), already at 32 owners. Every owner acknowledged records in every one-second interval. Each high-depth cell stayed within 0.1% of its bracketed 32-owner baseline. Reopen verified all 581,355 workflows, 7,066,990 records and 5,322,925 ordered task IDs. [Per-cell data](shard-owner-depth-20261211/48704854736/depth.json) · [Device topology](shard-owner-depth-20261211/48704854736/devices.txt) · [Second run artifact](https://github.com/auenkr/cadence-rust/actions/runs/48704854736/artifacts/16483003675)

Each row below is the median over cells at that depth on its runner. The I/O columns use the guest block layer for the device listed, including other activity on that device. The first two cells of the first sweep had additional device write bytes while the acknowledgment and device write IOP rates stayed flat. [First raw snapshot deltas](shard-owner-depth-20261211/48703702932/raw-cells.jsonl) · [Second raw snapshot deltas](shard-owner-depth-20261211/48704854736/raw-cells.jsonl)

| Runner device | Owners | Durable records/s | Write IOPS | Write MB/s | I/O queue | Write wait ms | Workflow p99 ms | Selected CPU busy | Worker stack RSS KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Microsoft NVMe | 32 | 19,577 | 19,580 | 80.2 | 29.0 | 1.48 | 58.3 | 14.0% | 384 |
| Microsoft NVMe | 64 | 19,515 | 19,560 | 89.8 | 56.1 | 2.87 | 88.4 | 14.2% | 768 |
| Microsoft NVMe | 96 | 19,579 | 19,580 | 80.2 | 81.9 | 4.18 | 113.0 | 15.6% | 1,152 |
| Microsoft NVMe | 128 | 19,575 | 19,579 | 80.2 | 107.6 | 5.50 | 150.3 | 16.5% | 1,536 |
| Amazon mapper | 32 | 33,548 | 33,548 | 137.4 | 31.5 | 0.94 | 20.9 | 15.0% | 384 |
| Amazon mapper | 64 | 33,548 | 33,548 | 137.4 | 63.4 | 1.89 | 43.6 | 17.0% | 768 |
| Amazon mapper | 96 | 33,548 | 33,548 | 137.4 | 95.0 | 2.83 | 44.3 | 29.3% | 1,152 |
| Amazon mapper | 128 | 33,548 | 33,548 | 137.4 | 127.1 | 3.79 | 56.9 | 26.5% | 1,536 |

The two-CPU budget at 3,899 workflows/s is 0.513 CPU-ms per workflow. After the previously measured 0.246 CPU-ms native engine and execution encoder, the Amazon 32-owner run projects 0.134–0.139 CPU-ms left when using journal process CPU and 0.154–0.160 using guest busy time. These are about 0.52–0.54 and 0.60–0.62 CPU cores, respectively, at the target rate. At 128 owners, those remainders fall to 0.050–0.051 and 0.072–0.075 CPU-ms. The Microsoft 32-owner cells project 0.092–0.104 and 0.080–0.096 CPU-ms, respectively. The reductions record selected-pair accounting and the historical native CPU range of 0.244–0.292 CPU-ms. The independent measurements are a projection, with separate accounting for process, selected-pair and guest time. Neither runner reached the required storage rate, and the projected remainder still has to cover the other server paths. [Native replay budget](https://github.com/auenkr/cadence-rust/blob/064f932e104b0cb0912ea8dfd7ca2a6d3612c6e2/memory/evidence/history-native-replay-20261211.md)
