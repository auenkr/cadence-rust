# Integrated compact SQLite benchmark and qualification

The test branch is `t3/compact-sqlite-benchmark`. Its Rust tree is `e891d86ccaf49cecba1cf30fb3eb470929a62cde` at integrated source `e156f73d5c84c3f1d8559e74a78a666b666710b7`. It contains the verified SQLite-only startup package from `ab6695376db7982a0f694e7c981903e9785694c2` and the Frontend unary forwarding source from `ad56a7dcd` and `b796c7fd4`. The composed Frontend file has Git blob `964ab3930452ca914a1e6f63fb2baaa292b9fb38`, matching the final verified transport commit. The standard Cargo and Docker build defaults still apply. The SQLite SQL CPU experiment and the temporary Frontend size-comparison workflow are outside this branch.

## Hosted validation

| Run | Head | Scope | Conclusion |
| --- | --- | --- | --- |
| [48492381062](https://github.com/auenkr/cadence-rust/actions/runs/48492381062) | `e156f73d5` | Integrated package, unsupported-backend checks, native SQLite SIGKILL and reopen | Success |
| [48492380863](https://github.com/auenkr/cadence-rust/actions/runs/48492380863) | `e156f73d5` | Fresh uncached default workspace, formatting, Clippy then tests | Success, 4,093 passed and 45 ignored |
| [48492533259](https://github.com/auenkr/cadence-rust/actions/runs/48492533259) | `e156f73d5` | Single-cluster MySQL with Rust Frontend and Go Matching, History and Worker | Success, 299 checks |
| [48492537543](https://github.com/auenkr/cadence-rust/actions/runs/48492537543) | `e156f73d5` | Two-cluster MySQL redirection with separate TChannel and gRPC forwarding phases | 47 passed, 4 known TChannel schedule failures |
| [48492606403](https://github.com/auenkr/cadence-rust/actions/runs/48492606403) | `7c2e9ebff` | Optimized control binaries at original study head and full-feature binaries at integrated head | Success |
| [48493670238](https://github.com/auenkr/cadence-rust/actions/runs/48493670238) | `3096763fb` | Same-runner alternating MySQL control, compact SQLite and full-feature SQLite | In progress |

The first benchmark submission, [48493110554](https://github.com/auenkr/cadence-rust/actions/runs/48493110554), stopped at the SDK hash check before taking measurements. The study applied `gofmt` and exported `GOFLAGS=-buildvcs=false` before the SDK build. The replacement workflow reproduces both settings and matched the original SDK SHA256 `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7`. The intermediate [48493514082](https://github.com/auenkr/cadence-rust/actions/runs/48493514082) was superseded before measurement.

Formatting, Clippy with warnings denied, workspace tests and the additional Worker SQL queue check all passed. Clippy ran before the tests in the fresh target directory `/home/runner/work/_temp/cargo-target-final`. The 59 workspace suites reported 4,093 passed, zero failed and 45 ignored, including the new Frontend route descriptor test. The separate Worker queue regression also passed. [Workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48492380863/artifacts/16377031340)

The integrated single-cluster gate exited 0 with all 299 checks passing. The fresh build and running Frontend both recorded SHA256 `c2e07690d5513d64f1e2db5e898f0f890ce77bc5237a369b4723deb70710ab7c`. [Single-cluster artifact](https://github.com/auenkr/cadence-rust/actions/runs/48492533259/artifacts/16375801907)

The historical two-cluster Go peer rejects reserved application metadata on TChannel-forwarded schedule create and pause. The two follow-on assertions query the missing schedule. The gate sends the schedule CLI calls to Rust Frontend over inbound gRPC while its selected forwarding phase uses outbound TChannel. The shared TChannel forwarding source has the same Git blob `a253ff7fd1ea7f5f59275f679ed7d7cadaaaa724` in the historical control and the integration. Its outbound Thrift call passes selected inbound fields as application headers, and the default forwarding rules allow `rpc-*` names. A later phase configures outbound gRPC and checks cross-cluster workflow start, signal, terminate, describe, history, list and query. The same four schedule rows failed on the Frontend transport control, original candidate and integrated candidate, with all other 47 rows passing. The integrated gate exited 1 and recorded the same executable SHA256 as the green single-cluster gate. [Integrated two-cluster artifact](https://github.com/auenkr/cadence-rust/actions/runs/48492537543/artifacts/16374469825)

The four failing rows are `selected-forward-schedule-create-on-A`, `selected-forward-schedule-lives-on-B`, `selected-forward-schedule-pause-on-A` and `selected-forward-schedule-paused-on-B`. The prior single-cluster mixed gate passed all 299 assertions. [Control](https://github.com/auenkr/cadence-rust/actions/runs/48489411416) · [Frontend transport candidate](https://github.com/auenkr/cadence-rust/actions/runs/48487503716) · [Prior green mixed gate](https://github.com/auenkr/cadence-rust/actions/runs/48489467156)

## Integrated package and native recovery

| Property | Measured value |
| --- | --- |
| Unique installed ELF bytes | 53,964,944 |
| Tool-free tar.xz bytes | 16,551,072 |
| ELF SHA256 | `1ad4421813a6e55481ac48e8e71ae6eb6d86125e8ed55e9af79b66b8cf87c8a3` |
| Archive SHA256 | `fe4f4fbccbfdc3b6880797b8722b738d13b2db062af3c3755dcb22a39ed1c39b` |
| Package image ID | `sha256:0ceaa33679d8c93b1495b219acea7a7c1d90248d742fa3d9f82e660a9e6c8a3b` |

The integrated ELF shaved 501,248 installed bytes and 95,676 archive bytes from the previous independently verified SQLite-only package. The three launch names share one inode, and the static PIE retains packed relocations and unwind metadata. Twelve launch checks confirmed that all four role paths reject Cassandra, MySQL and PostgreSQL when the SQLite-only feature is selected. [Package evidence](https://github.com/auenkr/cadence-rust/actions/runs/48492381062/artifacts/16376612750) · [Tool-free archive](https://github.com/auenkr/cadence-rust/actions/runs/48492381062/artifacts/16376737378)

The hosted Ubuntu native gate verified the archive hash and all eight live executable hashes before and after killing the four Rust services with SIGKILL. Both SQLite databases retained their inodes and WAL journal mode. Signal-counter workflow `signal_counter_b30a6e94-2901-4b48-b6b0-566bfc2281d7`, run `33a063ae-80bf-432d-a1e9-87f3a52c716f`, resumed and advanced from one to two completed decisions. The TChannel SDK then finished five warmups and 20 measured echo workflows with zero failures. [Native recovery evidence](https://github.com/auenkr/cadence-rust/actions/runs/48492381062/artifacts/16377066801)

## Benchmark protocol

The original MySQL study median was 38.99 workflows/s on the default Tokio settings. The original artifact contains executable hashes, Compose settings and logs. The input build reconstructs the original fat-LTO release from `ee30505d7b9f228f50f60a61c9c4e827b264127d`, whose Rust tree matches `9b0e288eced84f32199c65b0ff5f89f1707a8d7a`. The build matched all three ELF hashes from the original study. The parallel integrated full-feature build also passed. [Exact MySQL control binaries](https://github.com/auenkr/cadence-rust/actions/runs/48492606403/artifacts/16379603282) · [Full-feature SQLite binaries](https://github.com/auenkr/cadence-rust/actions/runs/48492606403/artifacts/16380412466) The measurement builds the original SDK driver with Go 1.26.2 and checks its study SHA256. Both SQLite arms use that same driver. The study MySQL 8.0.46 amd64 image is digest-pinned and uses stock TCP, server durability and Cadence pools. The arm-role runtime image IDs and hashes are recorded separately from the original study IDs. [Original protocol and results](low-end-mysql-runtime-20261210.md) · [Original raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48459862965/artifacts/16365622622)

Each cell uses the same TChannel SDK driver and c128 closed-loop echo workload with 200 warmups, 6,000 measured workflows, 1,024-byte payloads and sticky execution off. The measured duration is the elapsed time to complete those 6,000 requests. Three rounds alternate MySQL / compact SQLite / full-feature SQLite and the reverse order. Each cell starts fresh durable storage. SQLite keeps separate disk-backed workflow and visibility databases in WAL mode and uses the verified compact archive ELF for all four role processes. The full-feature arm runs the integrated source with the standard optimized build and the same SQLite configuration. It measures the combined effect of the compact build profile, allocator and selected features on SQLite.

All four Cadence role cgroups use the same CPU affinity and memory caps across the three arms. MySQL adds its original 1.5-CPU quota and 1,024 MiB cap within the shared two-CPU mask, for 1,920 MiB total. SQLite keeps the same four service caps totaling 896 MiB. Each arm has zero container swap. The artifact records effective cgroup limits, CPU-ms per successful workflow, sampled aggregate cgroup memory, measured elapsed time, p95/p99, same-runner ratios and comparable tool-free installed and archive sizes. The SDK and collector run on separate eligible logical CPUs.

To repeat the exact runs while their input artifacts are retained, rerun the linked benchmark and inputs on GitHub Actions. The benchmark workflow pins the input run IDs so it verifies the same package and source. After artifact expiration, rerun Actions runs `48492606403` and `48492381062` to publish fresh input artifacts under the same run IDs, then rerun the measurement.
