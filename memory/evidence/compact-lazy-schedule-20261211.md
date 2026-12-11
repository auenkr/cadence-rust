# Durable benchmark for lazy Schedule dispatch

This experiment applies only the shared Workflow dispatch change from
`83df40407` to the qualified SQLite-only compact package source
`cbfaef1cf53faf18afbe0e02f02fd96ea7f29921`.
Non-Schedule Workflow calls skip building a callback that cloned their
decoded body and caller headers. The existing callback still runs for
redirected Schedule calls.

[Candidate package and restart](https://github.com/auenkr/cadence-rust/actions/runs/48785911112)
is building revision `403492ec49c94e5fb97e856e98868fbc59f7e655` with the
same compact Docker recipe and pinned build images as the
[qualified control](https://github.com/auenkr/cadence-rust/actions/runs/48669912655).
The control ELF is 46,683,920 bytes and its tool-free archive is
14,190,520 bytes. The candidate uses the same SQLite features and
panic unwinding.

[Durable comparison](https://github.com/auenkr/cadence-rust/actions/runs/48786078365)
was dispatched at `501af4f61c9207801936b54f08e9af1270ce3d25`. It checks
that the two runtime trees differ only in the two dispatch source
files, validates both compact archives and live role executable
hashes, and measures four alternating pairs for each of echo and ten
activities. Each pair uses two server logical CPUs, separate SDK CPUs
and fresh disk-backed SQLite databases. The original Go SDK driver and
workload are shared. Throughput, CPU, latency and memory are pending.

## Built package

The package job produced a **46,683,536-byte installed ELF** and a
**14,186,020-byte archive**. Relative to the sealed control, those are
384 and 4,500 bytes smaller. The package retained static PIE, packed
relocations, unwind sections, and the three hardlinked launch names.
The build exit code was zero. The ELF SHA-256 is
`a66090803a5ade9e37417477ac8860309dd4f15f2576638f7fedeeb3c0d98702`.
The archive SHA-256 is
`c101e7472c44021e7e792ff7c9f9c02a3470b0f95dac69d9904d36210fb5864f`.
The [package evidence ZIP](https://github.com/auenkr/cadence-rust/actions/runs/48785911112/artifacts/16523664149)
matched GitHub's SHA-256
`56cb40c26cc46ce653d2a928c8df3483ea6072c7c83f9c1b3d204977dceb454f`.
Standalone recovery and the durable comparisons are still running.

The [package and standalone restart run](https://github.com/auenkr/cadence-rust/actions/runs/48785911112)
concluded **success** at `403492ec49c94e5fb97e856e98868fbc59f7e655`.
The original signal-counter workflow advanced from one to two
completed decisions after SIGKILL of all four roles. Both database
inodes and WAL modes matched before and after restart. All eight
live executable digest checks passed. The original SDK completed 20
follow-up echoes with zero failures. The
[recovery artifact](https://github.com/auenkr/cadence-rust/actions/runs/48785911112/artifacts/16523704467)
ZIP matched SHA-256
`370a4f7f500dfc947672589ef1a8e35851d2fee824fca1602998151cd01bc88f`.

## Saturated durable SDK comparison

The [paired run](https://github.com/auenkr/cadence-rust/actions/runs/48786078365)
concluded **success** at `501af4f61c9207801936b54f08e9af1270ce3d25`.
All 60,000 measured workflows completed and all 128 live executable
digest checks matched the sealed packages. The echo pairs ran
on an AMD EPYC 9V74 and the ten-activity pairs on an AMD EPYC 9V45.
Each shape used two server logical CPUs and separate driver CPUs.

| Median paired change | Echo | Ten activities |
| --- | ---: | ---: |
| Full throughput | +14.41% | +1.64% |
| Middle-half throughput | +9.38% | +5.67% |
| Stack CPU per completion | −3.24% | −4.01% |
| p99 | −2.99% | +0.97% |
| Sampled peak stack cgroup memory | −1.67% | −1.51% |

Three echo pairs saved CPU and gained throughput, but the fourth
used 2.34% more CPU, lost 25.30% throughput and had 27.71% higher
p99. Echo p99 rose in two pairs. In the activity workload, two pairs
lost throughput and two had higher p99. The best lazy Schedule echo
cell reached **92.17/s**, and individual control cells ranged from
48.50 to 90.60/s on the same runner. The uncontrolled rate and
variable tails justify a second comparison at equal admitted load
before interpreting the CPU differences.

[Verified echo artifact](https://github.com/auenkr/cadence-rust/actions/runs/48786078365/artifacts/16525682241)
· [Verified activity artifact](https://github.com/auenkr/cadence-rust/actions/runs/48786078365/artifacts/16525238764)
· [Echo pairs and digest](compact-lazy-schedule-20261211/echo.json)
· [Activity pairs and digest](compact-lazy-schedule-20261211/activities.json)

[Matched-rate follow-up](https://github.com/auenkr/cadence-rust/actions/runs/48792509346)
was dispatched at `d845d8cca45fec2edc7ee4abf865ddb184cf33cc` against
the same two sealed packages. Both lanes run four alternating pairs,
at 40 starts/s for echo and 20 starts/s for ten activities. The gate
checks that every cell's admitted start rate is within 2% of its
target, using the original SDK driver's per-call start timestamps.
