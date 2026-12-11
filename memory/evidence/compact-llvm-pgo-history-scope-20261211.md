# History and persistence profile use for compact SQLite

The previous tuned profile-use build delivered 24.0% and 25.1% median
server CPU savings on echo and ten-activity workflows. The single ELF
grew by 15.74% and its archive by 19.13%. The size attribution put
almost all growth in machine code. [Previous experiment](compact-llvm-pgo-sizing-20261211.md)

This experiment holds the Rust 1.100.1/LLVM 23.1.5 compact recipe,
generic x86-64 ISA, locked source, training profile and benchmark
workloads fixed. It applies the earlier profile-use options to the
`cadence_history` and `cadence_persistence` rustc invocations. The
wrapper filters flags after Cargo constructs the compiler arguments
so the reuse of the sealed instrumentation profile keeps the original
fingerprint inputs. Fat LTO can still optimize across those crate
boundaries. The observed result will be for the complete ELF.

The hosted build records which target compiler invocations received
profile-use flags. It asserts both intended crates use the profile and
checks Frontend, Matching, Worker and the server link root compile
without those flags. As a preflight, the filter was exercised with a
mock compiler on selected and excluded crate names, preserving an
argument containing spaces. The generated recipe was compared against
the control after removing the three wrapper-specific lines. The first
dispatch was superseded after the preflight caught a Dockerfile match
that needed the explicit musl target in its pattern.

The run uses two server logical CPUs, the original Go SDK, disk-backed
SQLite, and four reversed-order pairs for each workload. The sealed
control and training profile are verified by digest. Record measured
ELF and archive bytes, stack CPU per successful workflow, throughput,
tail latency and live executable identities. The inherited workspace
and exact-package gates apply to a candidate that meets the same
comparison criteria as the previous experiment.
[Current hosted run](https://github.com/auenkr/cadence-rust/actions/runs/48739635026)

This is an experiment for package size and CPU efficiency. The
full objective also requires 3,899 durable Go SDK completions/s on two
server logical CPUs. At that rate the server CPU budget is 0.513 ms
per completion. The prior tuned compact candidate still spent about
8.8 CPU-ms per echo. The storage and workflow architecture remain the
largest sources of remaining work.
[Two-CPU baseline and verification](performance-closeout-20261211.md)
