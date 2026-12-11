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
