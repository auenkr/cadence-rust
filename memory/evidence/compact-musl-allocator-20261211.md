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
