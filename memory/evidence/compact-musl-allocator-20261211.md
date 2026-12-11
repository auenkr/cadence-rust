# musl allocation for the compact SQLite package

The qualified SQLite-only static package enables jemalloc through the
feature that combines the History launcher into the shared executable.
The normal glibc release used a different allocator configuration and
its soak does not measure the musl package. This crossover enables
the same four roles and uses musl's default Rust System allocator by
removing the feature dependency on jemalloc from the combined History
launcher. The hosted compact build rejects any of the jemalloc packages
in the normal dependency graph. The experiment also excludes the optional
jemalloc-specific counters from the compact History memory diagnostic.
[Earlier glibc experiment](https://github.com/auenkr/cadence-rust/blob/324842c6b/memory/server-jemalloc-default-20261115.md)

The sealed control was built at
`cbfaef1cf53faf18afbe0e02f02fd96ea7f29921` and measured 46,683,920 bytes
installed and 14,190,520 bytes compressed. Both packages use the same
pinned Linux amd64 Alpine images, bundled SQLite, static PIE, RELR,
panic unwinding, and hardlinked launch paths. The candidate package
workflow also starts the real roles, kills them and reopens the same
SQLite files with the original Go SDK workflow still in flight.
[Qualified jemalloc package](https://github.com/auenkr/cadence-rust/actions/runs/48669912655)
· [Candidate package and restart](https://github.com/auenkr/cadence-rust/actions/runs/48787107675)
at `698ef58b799fa6ac0f5d4efbd87345c3d4259b26)

The [paired durable benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48787180931)
at `ae5f6909a7193fa19df2dcc3f4cfc801ffc7b61b` compares four alternating
pairs for each of echo and ten activities on two logical server CPUs.
It verifies package and live executable hashes and measures CPU per
workflow, throughput, p99, and sampled peak stack memory on fresh
file-backed SQLite. Both arms use the same pinned Go SDK driver.
Package size, memory and performance are pending.

## Built package

The candidate ELF is **46,294,224 bytes (−0.83%)** and the compressed
archive is **14,060,092 bytes (−0.92%)**. The build asserted the
normal dependency graph excludes jemalloc. It preserved static PIE,
RELR, unwind sections and the three hardlinked launch names.
The ELF's zero-fill `.bss` shrank from 2,168,848 to 31,120 bytes.
Resident memory under load is measured separately by the benchmark.
Standalone recovery and the paired runtime measurement are in progress.

The ELF SHA-256 is
`7fc47efe66326bfa07ad8686b33efd789d813477b55a35c8175d95c594467f7d`.
The archive SHA-256 is
`ec0ba80df2f8aa88cc949e6d5ae8e002cb9b1f333c3ecc678e9b771d73705a05`.
The [package evidence ZIP](https://github.com/auenkr/cadence-rust/actions/runs/48787107675/artifacts/16524734079)
matched GitHub's SHA-256
`63d88256f94e6e5428e3c36306e1703caa9df0776f93fd7802930760c1ee1e0f`.

The [exact-package recovery run](https://github.com/auenkr/cadence-rust/actions/runs/48787107675)
concluded **success** at `698ef58b799fa6ac0f5d4efbd87345c3d4259b26`.
All eight live executable digest checks passed. The signal-counter
workflow advanced from one to two completed decisions after SIGKILL
of all four roles. Both original database inodes and WAL modes were
preserved, and 20 subsequent SDK echoes completed without failures.
The [recovery evidence ZIP](https://github.com/auenkr/cadence-rust/actions/runs/48787107675/artifacts/16525740536)
matched SHA-256
`8bfaf9f8a7647e1d989d8f0b34f87977eb13f211491d1640eee8cf884412a1db`.
