# Compact Cadence runtime qualification

The candidate is the shared-role Linux amd64 ELF built at `5609836e6d2b11c6fdf6a1c39e01b572160e96ee`. The executable is 65,093,488 bytes (62.08 MiB) and the tool-free hard-link archive is 18,999,852 bytes (18.12 MiB). The qualification downloads and verifies the original archive. It runs the same ELF from three launch names, with separate Frontend, Matching, History and Worker processes. [Original build and packaged SDK smoke](https://github.com/auenkr/cadence-rust/actions/runs/48479857731) · [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48479857731/artifacts/16371431702)

| Original asset | SHA256 |
| --- | --- |
| ELF, all launch names | `f72d88dae520f5ca1e9994a5e94e4f7e01383d86fe1256eb435acba3428a1c6f` |
| tar.xz | `5b0df3689c7e0256c2b31a74c52e9798e197e8bc206e8df34ff301f320e3ab0d` |

## Hosted qualification

| Run | Head | Scope | Conclusion |
| --- | --- | --- | --- |
| [48484345674](https://github.com/auenkr/cadence-rust/actions/runs/48484345674) | `10fd09e2425f0dafdb34d38c83ff8a7b4f7ea5fd` | Three alternating MySQL pairs on one runner and native Ubuntu role help | In progress |
| [48484605496](https://github.com/auenkr/cadence-rust/actions/runs/48484605496) | `78defbeb9a5e9388e1d69d29fa7585798dd87f1a` | First standalone SQLite run | Failed after native service startup. The SDK sample read the service config directory and found no SDK host setting. |
| [48485247088](https://github.com/auenkr/cadence-rust/actions/runs/48485247088) | `0e481aa229103081c6d433b8423aec4422ffffc6` | Standalone Ubuntu and SQLite crash recovery | Success. Existing signaled run progressed and all 20 new SDK echo workflows passed. |

```sh
gh workflow run compact-mysql-runtime.yml --ref t3/compact-mysql-runtime-qualification
gh workflow run compact-sqlite-restart.yml --ref t3/compact-mysql-runtime-qualification
```

The split control builds all three executable files from the compact candidate's exact Rust revision with default release optimization level 3, fat LTO and one codegen unit. It strips the resulting executables. The compact profile uses optimization level `z`, fat LTO, one codegen unit, symbol stripping and one link with `compact-roles`. DynamoDB is excluded from both. These are complete distribution profiles. Optimization level, role linkage and feature unification vary together. Compact also applies the shared jemalloc configuration to Worker, which uses the system allocator in the split control. The split control is not the published DynamoDB-enabled image. Both arms use the same runtime base layers, stripped Go tools, entrypoint, command, schema, dynamic config and process topology. The harness compares resolved Compose configuration after removing the four service image tags. It checks the running role executables through `/proc/<pid>/exe`.

The four service containers and MySQL share two eligible CPUs. Their separate memory limits are 192 MiB Frontend, 192 MiB Matching, 384 MiB History, 128 MiB Worker and 1,024 MiB MySQL, with swap disabled. MySQL has a 1.5-CPU quota. The driver and measurements run on remaining CPUs. Every cell uses a fresh MySQL data volume, default MySQL server options, and verified redo flush, binlog sync and binary logging enabled. The closed-loop Go SDK echo workload uses TChannel, concurrency 128, 1 KiB payloads, 200 warmup workflows and 6,000 measured workflows per cell. Order alternates split/compact, compact/split, split/compact. A pass requires all completed workflows to pass payload checks with zero errors. The sampler records cgroup CPU deltas and the highest simultaneous sum of the five cgroup memory charges during the measured interval. The charged pages include filesystem cache and kernel memory. Peak process RSS has separate accounting. The middle-half rate skips the first and last quarters of measured completions.

## Standalone SQLite recovery

The unchanged archive served all four roles directly on Ubuntu as a static x86-64 PIE, with no Cadence container and no Go service. The schema tool installed the upstream SQLite schema, and the pinned Go SDK signal-counter sample started workflow `signal_counter_a6956393-612d-43b5-a6dc-8a53d08027e8`, run `f5dfb874-3c1f-47b1-b02d-67aaea9d6987`. After its first decision completed, the harness stopped the SDK worker and recorded the pending signal in workflow history. It killed all four Rust services with SIGKILL, restarted them on the same SQLite database files and started a fresh SDK worker. The same workflow run advanced from one to two completed decisions. Both database inodes were preserved. All eight checked running process hashes matched the compact ELF. The fresh TChannel SDK workload completed five warmups and 20 measured workflows with zero errors. [Restart evidence](https://github.com/auenkr/cadence-rust/actions/runs/48485247088/artifacts/16372850587)

## Earlier two-CPU backend comparison

The separate split-executable PostgreSQL versus SQLite comparison at `7a4f2b261049b3de0b22a25938a7ef2ddadd92d4` completed successfully with 24,000 measured workflows and zero errors. It used the same c128 TChannel echo shape and two shared CPUs. PostgreSQL used its default durable local WAL settings. SQLite used on-disk WAL with the bundled build's synchronous default and one connection per store. SQLite had four charged cgroups, while PostgreSQL also charged a database container. Total CPU covers server and database cgroups, with SDK CPU accounted separately. The binary profile, database and runner differ from the compact MySQL comparison. [Run 48473250796](https://github.com/auenkr/cadence-rust/actions/runs/48473250796) · [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48473250796/artifacts/16370580173)

| Pair and order | Full / middle workflows/s | p95 / p99 ms | Stack CPU-ms/success | Stack peak MiB |
| --- | ---: | ---: | ---: | ---: |
| 1 PostgreSQL | 107.26 / 106.90 | 1,984 / 2,074 | 18.07 | 878.2 |
| 1 SQLite | 184.85 / 182.93 | 1,308 / 1,344 | 9.10 | 364.4 |
| 2 SQLite | 185.75 / 183.02 | 1,385 / 1,483 | 9.12 | 369.7 |
| 2 PostgreSQL | 104.07 / 103.33 | 1,525 / 1,573 | 18.66 | 880.2 |

SQLite delivered 1.72× and 1.78× full-window throughput, roughly half the stack CPU per workflow, and 58% less charged peak stack memory with this workload and envelope. These measurements cover one runner, one workload, and SQLite's single-host deployment.
