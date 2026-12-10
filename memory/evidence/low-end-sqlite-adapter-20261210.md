# Serialized History SQLite adapter

The control is `f60a9e220`. The previous hosted capacity run measured 184.85 and 185.75 workflows/s on two logical CPUs with disk-backed SQLite. The current experiment compares two Rust builds with the same SQLite setup and SDK workload. [Prior capacity evidence](low-end-sqlite-capacity-20261210.md)

History's execution store acquires the shard range fence inside the SQLite pool's `BEGIN IMMEDIATE` transaction. The connection mutex remains held through statement execution and commit. On every statement the original adapter allocated the intermediate strings for three SQL replacements, built a vector of owned bind values, and copied each blob and string into that vector before SQLite copied it. The stock rusqlite 0.41.1 statement cache holds 16 entries per connection.

The candidate borrows unchanged SQL and text/blob binds and sets the per-connection prepared statement cache to 64 entries. The shared SQL dialect, bind storage classes, DATETIME format, connection mutex, transaction, and fencing code retain their original semantics. SQLite still owns the bound data while statements execute. The adapter regression test exercises embedded NULs, empty BLOB and TEXT values, and rebinding against a cached statement. [Candidate source](../../rust/crates/cadence-persistence/src/history_sql_sqlite.rs)

| Lane | Head | Hosted run |
| --- | --- | --- |
| Four alternating SDK echo pairs | `1076d20f9dc3c108439aec460be0b076927f4bc7` | [48486433728](https://github.com/auenkr/cadence-rust/actions/runs/48486433728) |
| History CPU profiles | `ab3356edaa9d89ebbd21e71941a95fc4895928a5` | [48486604207](https://github.com/auenkr/cadence-rust/actions/runs/48486604207) |
| Fresh workspace Clippy and tests | `22f7f8f2925ec272f42bf947fab728d1d8f7b548` | [48486348496](https://github.com/auenkr/cadence-rust/actions/runs/48486348496) |
| SDK SIGKILL and same-file restart | `22f7f8f2925ec272f42bf947fab728d1d8f7b548` | [48486352703](https://github.com/auenkr/cadence-rust/actions/runs/48486352703) |
| Reopen SQLite files written by v0.5.0 | `22f7f8f2925ec272f42bf947fab728d1d8f7b548` | [48486356857](https://github.com/auenkr/cadence-rust/actions/runs/48486356857) |

The five heads use the same candidate Rust tree. Dispatch `frontend-matching-benchmark.yml` with `database=sqlite-compare`, `control_ref=f60a9e220`, `rust_services=all`, `trace_decision=low-end-sql`, `mysql_args=none`, `shape=echo`, `repetitions=4`, `concurrency=128`, `requests=6000`, `warmup=200`, and `fresh_build=true`. The diagnostic uses `profile=history` and one pair. Both use the default 1,024-byte payload and no sticky execution. The capacity run does not use the profiling build.
