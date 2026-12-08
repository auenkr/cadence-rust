# Release v0.4.0 (2026-12-09)

All four Cadence servers in Rust (Frontend, Matching, History, Worker); no Go server. Go upstream pin 1942827eb.
Tools (cadence CLI, cadence-sql-tool, cadence-cassandra-tool) stay Go. Deferred: see deferred-scope.md.

Release commit d4a225bc1 (master). Gate SHA 3b501683a; later commits are workflow/memory only
(canary-advanced dispatch inputs, publish workflow now pushes Rust Worker, submodule pin restore).

## Release gate on 3b501683a (all green)
| Lane | Run | Result |
|---|---|---|
| Workspace CI (fmt, clippy, test) | https://github.com/auenkr/cadence-rust/actions/runs/48155885183 | success |
| MySQL drop-in + canary + canary-advanced | https://github.com/auenkr/cadence-rust/actions/runs/48155892302 | success |
| Postgres drop-in + canaries | https://github.com/auenkr/cadence-rust/actions/runs/48155897655 | success |
| Cassandra drop-in + canaries | https://github.com/auenkr/cadence-rust/actions/runs/48155903821 | success on attempt 2 (attempt 1: Rust canary-advanced archived-visibility START_TO_CLOSE timeouts 7/22 > 25% tolerance; same known canary timeout Go also hits, see canary-advanced-flake-20261209.md) |
| SQLite all-Rust | https://github.com/auenkr/cadence-rust/actions/runs/48155910589 | success |
| Replication simulation | https://github.com/auenkr/cadence-rust/actions/runs/48155933730 | success |
| Benchmark, fresh build (EPYC 7763) | https://github.com/auenkr/cadence-rust/actions/runs/48155917371 | success |
| Benchmark, cached (Xeon 6975P-C) | https://github.com/auenkr/cadence-rust/actions/runs/48155923340 | success |

Note: docker drop-in (cadence-samples) lane runs Rust Frontend/Matching/Worker with Go History; canaries, SQLite, replication and benchmark run all-Rust.

## Benchmark (all-Rust vs all-Go, rust_services=frontend,matching,history,worker)
| Runner | c1 | c16 | c64 |
|---|---:|---:|---:|
| EPYC 7763 (fresh) | +19.59% | +58.50% | +184.64% |
| Xeon 6975P-C | +6.85% | +1.94% | +22.64% |
Rust p95/p99 lower than Go at c16/c64 on both. c1 p95 +40 ms on EPYC 7763 (+0.4 ms on Xeon) — under investigation (c1-tail branch).
Rust SHA256 (fresh build): cadence-server 6c65f6320f1f9c6773466a22ae6022fa238ec6498ccb4924595bdc264b5262cc, cadence-history fd5f77495ed82cbba99522e10a4c4f81b259494e663d313da5a039ccb0b256ea, cadence-worker ffe7abec29b0250bf5227a60b7dc6f03212261728423affd2f22c6b86145cfd1.

## Publish
Docker Hub publish tag v0.4.0: https://github.com/auenkr/cadence-rust/actions/runs/48174001465

Release: https://github.com/auenkr/cadence-rust/releases/tag/v0.4.0 (published; images pushed, publish run success).
