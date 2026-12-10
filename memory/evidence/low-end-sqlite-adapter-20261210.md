# Serialized History SQLite adapter

The control is `f60a9e220`. The previous hosted capacity run measured 184.85 and 185.75 workflows/s on two logical CPUs with disk-backed SQLite. In those windows History consumed 5.01 and 5.03 CPU-seconds per 1,000 completions, or about 55% of stack CPU. The current experiment compares two Rust builds with the same SQLite setup and SDK workload. [Prior capacity evidence](low-end-sqlite-capacity-20261210.md)

History's execution store acquires the shard range fence inside the SQLite pool's `BEGIN IMMEDIATE` transaction. The connection mutex remains held through statement execution and commit. On every statement the original adapter allocated the intermediate strings for three SQL replacements, built a vector of owned bind values, and copied each blob and string into that vector before SQLite copied it. The stock rusqlite 0.41.1 statement cache holds 16 entries per connection.

The candidate borrows unchanged SQL and text/blob binds and sets the per-connection prepared statement cache to 64 entries. The shared SQL dialect, bind storage classes, DATETIME format, connection mutex, transaction, and fencing code retain their original semantics. SQLite still owns the bound data while statements execute. The adapter regression test exercises embedded NULs, empty BLOB and TEXT values, and rebinding against a cached statement. [Candidate source](../../rust/crates/cadence-persistence/src/history_sql_sqlite.rs)

| Lane | Head | Hosted run |
| --- | --- | --- |
| Four alternating SDK echo pairs | `1076d20f9dc3c108439aec460be0b076927f4bc7` | [48486433728](https://github.com/auenkr/cadence-rust/actions/runs/48486433728) |
| History CPU profiles | `ab3356edaa9d89ebbd21e71941a95fc4895928a5` | [48486604207](https://github.com/auenkr/cadence-rust/actions/runs/48486604207) |
| Two alternating SDK activity-heavy pairs | `cdba56d37950e2438363b0b954ff55fdac2e42a0` | [48489455977](https://github.com/auenkr/cadence-rust/actions/runs/48489455977) |
| Fresh workspace Clippy and tests | `22f7f8f2925ec272f42bf947fab728d1d8f7b548` | [48486348496](https://github.com/auenkr/cadence-rust/actions/runs/48486348496) |
| SDK SIGKILL and same-file restart | `22f7f8f2925ec272f42bf947fab728d1d8f7b548` | [48486352703](https://github.com/auenkr/cadence-rust/actions/runs/48486352703) |
| Reopen SQLite files written by v0.5.0 | `22f7f8f2925ec272f42bf947fab728d1d8f7b548` | [48486356857](https://github.com/auenkr/cadence-rust/actions/runs/48486356857) |

All lanes use the same candidate Rust tree. Dispatch `frontend-matching-benchmark.yml` with `database=sqlite-compare`, `control_ref=f60a9e220`, `rust_services=all`, `trace_decision=low-end-sql`, `mysql_args=none`, `shape=echo`, `repetitions=4`, `concurrency=128`, `requests=6000`, `warmup=200`, and `fresh_build=true`. The diagnostic uses `profile=history` and one pair. The capacity run uses the ordinary optimized build. For the activity-heavy lane, override `shape=activities`, `repetitions=2`, `requests=1500`, `warmup=80`, and `target_rate=15`. Each workflow schedules five sequential and five parallel activities. All lanes use the default 1,024-byte payload and no sticky execution.

## Fresh workspace validation

`rust-ci.yml` succeeded on `22f7f8f2925ec272f42bf947fab728d1d8f7b548` with `clean_target=true` and the workspace selected. The runner set an uncached target under `$RUNNER_TEMP`, ran workspace Clippy with `-D warnings`, and then ran workspace tests. The test step reported 4,093 passes, zero failures and 45 ignored tests, including a pass for the new parameter-rebinding test. [Run](https://github.com/auenkr/cadence-rust/actions/runs/48486348496) · [Hosted step conclusions](low-end-sqlite-adapter-20261210/workspace-ci.json)

## SDK recovery

Both hosted SQLite gates succeeded at `22f7f8f2925ec272f42bf947fab728d1d8f7b548`. They used identical candidate binaries. The fresh debug History SHA-256 was `5d54b7605247faa8dd27bd5c48cba373db6e89b18f6c72b093cd1629d43d2dcd`. Each recovered the original workflow and run ID, confirmed a new `DecisionTaskCompleted`, processed the value 3 in the SDK worker, and completed an SDK echo after recovery. [SIGKILL binary hashes](low-end-sqlite-adapter-20261210/sigkill/rust-binaries.sha256) · [Upgrade binary hashes](low-end-sqlite-adapter-20261210/upgrade/baseline-binaries.sha256)

- In the SIGKILL gate, the SDK worker stopped before the signal was acknowledged and recorded in History. The gate sent SIGKILL to all four Rust processes, confirmed their exit and the presence of a nonempty workflow WAL, and restarted on the same workflow and visibility device/inode pairs. The downloaded artifact matched SHA-256 `ea4bb8658400262f7aa69a500dd51edafec299b407537887c0a3c4871fb99bfc`. [Artifact](https://github.com/auenkr/cadence-rust/actions/runs/48486352703/artifacts/16373910949) · [Signal and decision events](low-end-sqlite-adapter-20261210/sigkill/signal-events.txt)
- The upgrade gate created SQLite state with the pinned published v0.5.0 image, stopped that stack, and reopened both SQLite files with the candidate. Both files kept their original inodes. The downloaded artifact matched SHA-256 `e1b74d714f40960ac95011aeeeb8ea858090ae311ca237d9cb5b9a629729845f`. [Artifact](https://github.com/auenkr/cadence-rust/actions/runs/48486356857/artifacts/16373960153) · [Signal and decision events](low-end-sqlite-adapter-20261210/upgrade/signal-events.txt)
