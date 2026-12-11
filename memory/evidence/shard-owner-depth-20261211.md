# Initialized journal shard depth

This eval follows the 32-owner initialized journal at `9f05c319a90e1aed94efd90e03233ceaf32276ef`. The synthetic workload tests whether additional independent owners raise the observed 19.6k records/s toward the 47,396 records/s required for 3,899 fixed SDK echoes/s on two server CPUs. The dependency's two captured transition fixtures, independent append and mutation acknowledgments, durability flags, fencing and recovery implementation carry forward. [Prior journal evidence](shard-owner-20261211.md)

Each timed cell uses a single closed-loop replay client per owner file, a fixed two-CPU affinity mask, and 6 GiB of initialized capacity divided equally across the owner files. It warms for five seconds and measures for ten, then drains admitted workflows and reopens every file. Timed acknowledgments count each durable append and mutation separately. The p99 cohort contains workflows admitted during measurement and includes their drain latencies. The recovered totals include warmup and drain. [Harness and reproduction](../../evals/benchmark/shard-owner/README.md)

| Hosted run | Head | Conclusion |
| --- | --- | --- |
| [First sweep 48703702932](https://github.com/auenkr/cadence-rust/actions/runs/48703702932) | `a20c3864251a3a4049732485c3a31c6e2904506d` | Passed format, uncached Clippy, eval workspace tests, release build, differential, fault matrix and 11 timing cells. The hosted format changes are applied at the next head. |
| [Clean-source replication 48704854736](https://github.com/auenkr/cadence-rust/actions/runs/48704854736) | `82fabe1669fce6a49cb1f32ca9056d5ad27acbf3` | Dispatched. |

## First sweep

The highest sustained rate was 19,580 acknowledged records/s (41.3% of target). Every configured owner recorded acknowledgments in every measured one-second interval. On the guest's `nvme0n1` device, writes plateaued at roughly 19.58k IOPS while average write wait rose from about 1.5 ms at 32 clients to 5.5 ms at 128. Average block-layer queue depth rose from about 29 to 108. The selected pair stayed below 17% busy across all cells. Workflow p99 rose from roughly 57–68 ms to 150–151 ms. The 128-owner process used about 1.5 MiB of resident thread stack and 257 MiB of virtual stack mappings, compared with 0.375 MiB and 64 MiB at 32 owners. [Per-cell device, queue, CPU, memory and recovery data](shard-owner-depth-20261211/48703702932/depth.json)

The fault output matches the dependency byte for byte. After the timing cells drained, reopening verified all 271,047 workflows, 3,294,896 records and 2,481,755 ordered task IDs. The ordered fixture task IDs repeat per synthetic instance. The local route has IDs `35, 36, 37, 40, 45, 49, 52, 56, 57`. Matching fallback has `35, 36, 37, 40, 44, 45, 48, 52, 55, 59, 60`. The real SIGKILL checks recovered no task IDs after the isolated append and recovered `35, 36, 37` after the mutation and before handoff. [Faults](shard-owner-depth-20261211/48703702932/faults.log) · [First run artifact](https://github.com/auenkr/cadence-rust/actions/runs/48703702932/artifacts/16482524213)
