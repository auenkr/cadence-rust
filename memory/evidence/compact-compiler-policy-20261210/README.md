# Compact compiler policy on durable MySQL

The original 62.08 MiB shared executable paired against a split release showed median paired changes of −5.3% full throughput, −10.5% middle-half throughput, +36.6% p99 and +5.7% stack CPU per success. That comparison changed compiler policy, executable linkage and Worker allocator together. The matched experiment uses the MongoDB-free RELR source `da97f8500a0b45c76318eed2692212b047e9e460`, whose verified opt-z package was 56,891,280 installed bytes and 17,338,204 compressed bytes. [Original package](https://github.com/auenkr/cadence-rust/actions/runs/48479857731) · [Split vs. shared MySQL comparison](https://github.com/auenkr/cadence-rust/actions/runs/48484345674) · [MongoDB-free RELR qualification](https://github.com/auenkr/cadence-rust/actions/runs/48486994314)

The control uses `opt-level=z` across the build. The candidate sets Cargo package overrides of `opt-level=3` on `cadence-history` and `cadence-persistence`, which contain the workflow execution and durable store paths. All other crates, including the shared link root, retain `z`. Both images share the locked source, pinned Alpine Rust image, `compact-roles` feature set, jemalloc, fat LTO, one codegen unit, symbol stripping, unwind, lld safe identical-code folding and packed relative relocations. A second treatment sets only `cadence-persistence` to `opt-level=2` to limit growth to the package that implements the durable store and serialization paths. It reuses the verified opt-z archive after checking its pinned archive and ELF hashes. Fat LTO can inline or reoptimize code at the link stage. The treatment is the package-level policy and any cross-crate code generation it induces.

The first package job built both arms on one standard hosted Ubuntu runner using a shared Docker recipe and compiler base layer. The persistence-only package uses the same pinned compiler image and recipe in a separate hosted run. It records the actual rustc flags and uses `stat` on the single installed inode and on the deterministic GNU tar/xz archive of its three hard links. SHA256 checks bind the archives to all four running processes. The installed-size target remains **35,578,183 bytes**.

The paired harness is pinned at `32ee56c5ecd5dcad23e14bb26764645e9655cff5`. Its shared topology check expects one executable hash per arm. One Ubuntu runner alternates three pairs of the same TChannel Go SDK echo workload with concurrency 128, 1 KiB payload, 200 warmups and 6,000 measured workflows per cell. Each cell starts fresh MySQL storage and verifies stock durability flags, TCP sessions, per-role resource limits, executable hashes and no process replacement. The stack shares two CPUs and the SDK driver and sampler use the remaining CPUs. The middle rate uses the middle half of workflow completions. Stack CPU includes MySQL and all four Cadence roles and is divided by successful workflows. The native recovery job runs each candidate archive with the pinned signal-counter sample on SQLite WAL, then exercises recovery after killing all four roles and submits 20 new echo workflows through TChannel.

| Run | Workflow head | Scope | Conclusion |
| --- | --- | --- | --- |
| [48494427966](https://github.com/auenkr/cadence-rust/actions/runs/48494427966) | `501f6fb549c4021807f7d46585760446c7b86d2e` | Compiler flags, package byte counts and hashes, paired c128 MySQL and candidate SQLite crash recovery | Packages and SQLite succeeded. The MySQL job stopped at the hard-link check before measurement. |
| [48502444583](https://github.com/auenkr/cadence-rust/actions/runs/48502444583) | `2f0a978e74900b38f2f4f70ae4c4ee9ab874d2a3` | MySQL retry and SQLite recovery using the original packages | In progress |
| [48502653891](https://github.com/auenkr/cadence-rust/actions/runs/48502653891) | `b0b987c6c94f33c84a3bf4c3b23273c2bdfaf04a` | Persistence-only opt-2 package, paired c128 MySQL and SQLite recovery | In progress |
| [48502704194](https://github.com/auenkr/cadence-rust/actions/runs/48502704194) | `b0b987c6c94f33c84a3bf4c3b23273c2bdfaf04a` | Fresh uncached default workspace validation on revised experiment head | In progress |
| [48494435258](https://github.com/auenkr/cadence-rust/actions/runs/48494435258) | `501f6fb549c4021807f7d46585760446c7b86d2e` | Fresh uncached default workspace formatting, Clippy, and tests on the experiment branch | Success. 4,092 passed and 45 ignored. Separate Worker SQL regression passed. |
| [48486997455](https://github.com/auenkr/cadence-rust/actions/runs/48486997455) | `da97f8500a0b45c76318eed2692212b047e9e460` | Fresh uncached default workspace formatting, Clippy, and tests on the exact package source | Success |

The experiment branch workflow used the fresh target `/home/runner/work/_temp/cargo-target-final` and recorded exit code 0 for Clippy, workspace tests and the separate Worker SQL regression. [Workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48494435258/artifacts/16378080021)

## History and persistence opt-3 package

| Policy | Installed bytes | Compressed bytes | ELF SHA256 | Archive SHA256 |
| --- | ---: | ---: | --- | --- |
| opt-z | 56,891,280 | 17,338,204 | `587eaef1a8d6c13bcb21d81d335723e761b345f589c12d2aaa54180f1177fb0e` | `64d536acafad536185d055394f8cb0cc78ad6d57f522a235e60b28d85128806d` |
| History and persistence opt-3 | 77,870,096 | 22,806,952 | `470b8f204b72b33d648892a58bcdf283818ef000b4d2dc665044bcadd89f5b04` | `b96fd312bccc2db557426c092f94d60b0a5270fa516626a7756db0a2524a0aa9` |

The rebuilt control reproduced both hashes from the earlier qualified RELR package. Opt-3 added 20,978,816 installed bytes (+36.9%) and 5,468,748 compressed bytes (+31.5%). It exceeds the installed budget by 42,291,913 bytes. The first MySQL job copied the ELF in one image layer and created its hard links in another. The resulting image failed the hard-link check. The retry installs the binary and creates the hard links in the same layer, using the exact measured archives. [Build manifests and rustc command evidence](https://github.com/auenkr/cadence-rust/actions/runs/48494427966/artifacts/16379104022) · [Verified archives](https://github.com/auenkr/cadence-rust/actions/runs/48494427966/artifacts/16379712880)

The opt-3 candidate passed the native Ubuntu SQLite recovery job. Workflow `signal_counter_ef74cb29-0afb-4c07-90ce-05f01dfd2412`, run `7839368f-3aa6-4b5c-b3b7-e7099b78d288`, went from one to two completed decisions after all four roles received SIGKILL. Both database files kept their inodes and stayed in WAL mode. All eight running process hashes matched the measured ELF, and 20 new TChannel SDK echo workflows succeeded with zero errors. [SQLite recovery artifact](https://github.com/auenkr/cadence-rust/actions/runs/48494427966/artifacts/16379304370)

Re-run the experiment and workspace checks from the branch with GitHub Actions.

```sh
gh workflow run compact-compiler-policy.yml --ref t3/compare-compiler-policy
gh workflow run compact-compiler-policy.yml --ref t3/compare-compiler-policy -f treatment=persistence-o2
gh workflow run rust-ci.yml --ref t3/compare-compiler-policy -f clean_target=true
```
