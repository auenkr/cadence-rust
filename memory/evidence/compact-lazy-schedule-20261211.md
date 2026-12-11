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
