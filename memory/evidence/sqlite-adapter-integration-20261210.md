# History SQLite adapter integration

Integration branch `t3/sqlite-adapter-integration` starts at master `c71a2ee8bf177dfde6b255bfe35e566d7dac85e0`. Commit `f23906b28d124552eafe02d55647e82db4b8cc9c` transplants the Rust file from `cf00f2f49` and `22f7f8f29`. The whole Rust tree is `cfe29815aab3dab05b81c2a77f2b0819e584e8b6`, identical to the verified workspace and recovery head `22f7f8f29`, benchmark head `e38ad09f3`, and evidence head `ff63ca525`. The Go gitlink, evals, and overlay scripts also match the recovery head. [Original measurements and recovery evidence](low-end-sqlite-adapter-20261210.md)

The adapter preserves the order of SQL substitutions and the limited-delete rewrite. Unchanged statements follow the original query path with borrowed SQL. Both execute and query stream borrowed text or blob values to rusqlite, preserving SQLite storage classes even for empty values and embedded NULs. Timestamps continue to allocate formatted DATETIME text using the original nanosecond and Go zero-time convention. The production open path configures a bounded 64-entry statement cache per serialized connection. The injected-connection constructor still uses the caller's cache configuration. The existing tests cover SQL overrides and unchanged DELETE fallback, date formatting and zero-time handling, and execute/query inside and outside a transaction. The focused test covers reuse of one prepared statement with embedded-NUL and empty binds.

| Hosted lane | Head | Run |
| --- | --- | --- |
| Fresh workspace formatting, uncached Clippy then workspace tests | `f23906b28` | [48523276768](https://github.com/auenkr/cadence-rust/actions/runs/48523276768), success |
| v0.5.0 data reopen on the integration head | `f23906b28` | [48523324962](https://github.com/auenkr/cadence-rust/actions/runs/48523324962), success |
| Native SDK SIGKILL with the identical Rust, Go and fixture inputs | `22f7f8f29` | [48486352703](https://github.com/auenkr/cadence-rust/actions/runs/48486352703), success |
| Smallest compact package build and native SIGKILL recovery | `9795a6f2b` | [48523451292](https://github.com/auenkr/cadence-rust/actions/runs/48523451292), success |
| Same-runner compact echo A/B | `b0edf84b1` | [48526487120](https://github.com/auenkr/cadence-rust/actions/runs/48526487120), success |

Integration CI passed formatting, then workspace Clippy with warnings denied before workspace tests in the fresh runner target `/home/runner/work/_temp/cargo-target-final`. The Rust cache step was skipped. The 59 test suites reported 4,093 passed, zero failed and 45 ignored. All four History SQLite adapter tests passed, as did the follow-up Worker SQL queue and PostgreSQL pool checks. [Fresh workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48523276768/artifacts/16397831199)

The tested SIGKILL workflow adds an explicit all-four-process kill, a nonempty workflow WAL assertion and device/inode comparisons. Its original debug History SHA256 was `5d54b7605247faa8dd27bd5c48cba373db6e89b18f6c72b093cd1629d43d2dcd`. The integration branch retains a single Rust source commit and reuses this precise gate evidence. The integration-head upgrade passed with the same pinned v0.5.0 image and SDK samples. It preserved workflow database inode `9541193` and visibility database inode `9541194`. Workflow `signal_counter_d1fcef50-ec26-4627-a998-0c5e5d009a88`, run `2d6e3123-f85a-4ce5-b615-00d692cb5f1d`, advanced from one to two completed decisions after reopening those files. Samples and restart both exited 0. All three integration binary SHA256s byte-match the previous SIGKILL and upgrade manifests, so the earlier WAL recovery applies to the exact executables built on the integration head. [Integration upgrade artifact](https://github.com/auenkr/cadence-rust/actions/runs/48523324962/artifacts/16394401834) · [Matching SIGKILL hashes](low-end-sqlite-adapter-20261210/sigkill/rust-binaries.sha256)

## Compact package lane

Experiment branch `t3/sqlite-adapter-compact` starts from exact accepted package head `14fce2a342f0d6f0cf89b336172a2a17001b48c6` and carries the same Rust adapter as commit `34c28ffd9be12a3370466d7affa905f764802095`. Its Rust tree is `e1f8c8cf830a201c8eb9fd719f5f17bb8559cde5`. The package build uses the accepted pinned Rust image, compact target, `COMPACT_FEATURES=sqlite-only`, `COMPACT_LLD_RELR=1`, stripped packaged tools, and the original native recovery gate. The paired workflow uses the accepted control package from [48495313431](https://github.com/auenkr/cadence-rust/actions/runs/48495313431), with control ELF SHA256 `38bf8837685f2ba539b97a41d5ee572ad7585c6e94e732dc1128f50fea3c56db` and archive SHA256 `e41613385afc7294d158caf83a7fa6fca184cb080d3e21cb36eda4571b761be8`. The packages use the same profile and differ in the SQLite adapter. [Accepted control evidence](compact-sqlite-driver-pruning-20261210.md)

The benchmark imports the tested SQLite A/B runner and SDK workload at `e38ad09f3`. It verifies both archive and ELF checksums and uses one runtime base for both images. It runs a 20-workflow smoke on each package, then four reversed-order pairs with a fresh durable SQLite workflow and visibility database in each cell. The c128 TChannel echo workload uses 200 warmups, 6,000 measured completions and a 1,024-byte payload with sticky execution off. The four Cadence processes share two logical CPUs and 896 MiB of memory caps with swap disabled. Collection records both database WAL modes, the linked ELF, actual cgroup constraints, CPU per completion, aggregate sampled peak memory, p99, errors, and package sizes.

The first benchmark preflight stopped when the stock Docker template's unconditional Kafka configuration caused the SQLite-only control to exit. Benchmark commit `b0edf84b1` removes that stanza from the shared SQLite fixture for both arms. Both archives passed verification in the first run and the retry reuses them. [First preflight evidence](https://github.com/auenkr/cadence-rust/actions/runs/48523672102/artifacts/16394234089)

| Compact SQLite package | Installed ELF bytes | Tool-free tar.xz bytes | ELF SHA256 | tar.xz SHA256 |
| --- | ---: | ---: | --- | --- |
| Control | 46,668,048 | 14,182,280 | `38bf8837685f2ba539b97a41d5ee572ad7585c6e94e732dc1128f50fea3c56db` | `e41613385afc7294d158caf83a7fa6fca184cb080d3e21cb36eda4571b761be8` |
| Adapter | 46,668,816 | 14,180,644 | `bfa1c91598fcbf679d7fb457221fad230a3ddb1ed9b139e03266a272922aeb57` | `919fd53137c706273d9a803e10b3936fe45a90c3b74da0d233982416a3ebe9cd` |

The installed ELF grew by 768 bytes and the archive shrank by 1,636 bytes. The candidate retained lld 22.1.3, RELR and unwind metadata. Its packaged ELF passed SHA256 verification at all four live process paths both before and after SIGKILL. The workflow and visibility databases retained inodes `4292998` and `4292999` and both stayed in WAL mode. The open visibility row survived. Workflow `signal_counter_d04f80d6-0f08-4128-b253-9c71a83e4fa6`, run `3f0415b6-b8ad-4006-986e-d08056870047`, advanced from one to two completed decisions after restart. All 20 fresh TChannel Go SDK echoes succeeded. [Package manifest](https://github.com/auenkr/cadence-rust/actions/runs/48523451292/artifacts/16395995715) · [Native recovery evidence](https://github.com/auenkr/cadence-rust/actions/runs/48523451292/artifacts/16396295983)

## Compact paired results and integration decision

The measurement ran on an AMD EPYC 9V74 Ubuntu runner with CPUs 0–1 for Cadence and 2–3 for the SDK and sampler. Both smoke cells and all 48,000 measured workflows completed with zero errors. The downloaded 4,024,408-byte artifact matched SHA256 `b3316a49b3ea9cf3e69a702d8c983c3752c114630aa8ab415b8277abaed2c4d2`. Verification covered executed order, both package ELF hashes in each cell, both database WAL modes, cgroup identity, and successful teardown. The SQLite files lived on disk-backed ext4 with `nobarrier`; the separate SIGKILL gate covers process loss. [Raw A/B artifact](https://github.com/auenkr/cadence-rust/actions/runs/48526487120/artifacts/16397368650) · [Exact cell data](sqlite-adapter-integration-20261210/compact-summary.json) · [Host parameters](sqlite-adapter-integration-20261210/compact-host.json) · [Image and source identity](sqlite-adapter-integration-20261210/compact-sources.txt) · [SDK driver hashes](sqlite-adapter-integration-20261210/compact-drivers.sha256)

| Pair | Arm in executed order | Full / middle wf/s | p99 ms | Stack / History CPU ms per success | Peak MiB | Errors |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Control | 98.46 / 96.21 | 2,302 | 17.83 / 9.73 | 358.94 | 0 |
| 1 | Adapter | 101.99 / 101.65 | 1,989 | 17.61 / 9.36 | 356.37 | 0 |
| 2 | Adapter | 104.49 / 104.62 | 1,967 | 17.21 / 9.18 | 364.63 | 0 |
| 2 | Control | 100.58 / 100.64 | 1,973 | 17.72 / 9.63 | 365.91 | 0 |
| 3 | Control | 99.34 / 98.12 | 2,114 | 17.79 / 9.69 | 362.43 | 0 |
| 3 | Adapter | 100.80 / 100.59 | 1,939 | 17.81 / 9.47 | 365.05 | 0 |
| 4 | Adapter | 100.54 / 98.61 | 1,892 | 18.00 / 9.52 | 369.98 | 0 |
| 4 | Control | 101.79 / 101.31 | 1,980 | 17.52 / 9.54 | 355.90 | 0 |

The median paired differences were **+2.52% full-window throughput**, +3.23% middle-half throughput, −6.37% p99, −0.55% stack CPU, −3.00% History CPU and +0.19% peak sampled memory. Throughput improved in three of four pairs, with changes of +3.58%, +3.89%, +1.46% and −1.23%. History CPU and p99 improved in all four. Stack CPU ranged from −2.88% to +2.71%, and peak memory ranged from −0.72% to +3.96%.

Integrate the single source commit `f23906b28`. The standard build's four pairs gained a median 6.82%, exact-head workspace and v0.5.0 checks passed, and the binaries match the successful SIGKILL/WAL gate. For the opt-in compact package, `34c28ffd9` is also qualified. Its paired throughput gain was modest and varied by pair, with lower History CPU and p99 throughout, zero errors, native crash recovery and a 768-byte installed size increase. The benchmark and package workflow commits remain on the experiment branch.

Master integrated the verified Rust tree in `dc630f576`. The uncached
workspace run on that merge commit used `$RUNNER_TEMP/cargo-target-final`
and passed Clippy followed by workspace tests with 4,093 passed, zero
failed, and 45 ignored. The workspace log archive SHA-256 was
`feb6dfbb118e7a324b14cb5d5cce36e172c2faa23fe60df42ba957899569abd5`.
To reproduce at the original integration source, create a scratch ref
pointing to `f23906b28` and dispatch the same workflows.
[Master workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48530015972) ·
[Master workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48530015972/artifacts/16398819461)

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust --ref "$INTEGRATION_REF" -f clean_target=true
gh workflow run sqlite-e2e.yml --repo auenkr/cadence-rust --ref "$INTEGRATION_REF" -f sqlite_v050_upgrade=true
```

Rerun the original package runs to restore the pinned artifacts after their three-day retention. Then rerun the benchmark.

```sh
gh run rerun 48495313431 --repo auenkr/cadence-rust
gh run rerun 48523451292 --repo auenkr/cadence-rust
gh run rerun 48526487120 --repo auenkr/cadence-rust
```
