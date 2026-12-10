# Compact compiler policy on durable MySQL

The original 62.08 MiB shared executable paired against a split release showed median paired changes of −5.3% full throughput, −10.5% middle-half throughput, +36.6% p99 and +5.7% stack CPU per success. That comparison changed compiler policy, executable linkage and Worker allocator together. The matched experiment uses the MongoDB-free RELR source `da97f8500a0b45c76318eed2692212b047e9e460`, whose verified opt-z package was 56,891,280 installed bytes and 17,338,204 compressed bytes. [Original package](https://github.com/auenkr/cadence-rust/actions/runs/48479857731) · [Split vs. shared MySQL comparison](https://github.com/auenkr/cadence-rust/actions/runs/48484345674) · [MongoDB-free RELR qualification](https://github.com/auenkr/cadence-rust/actions/runs/48486994314)

The control uses `opt-level=z` across the build. The candidate sets Cargo package overrides of `opt-level=3` on `cadence-history` and `cadence-persistence`, which contain the workflow execution and durable store paths. All other crates, including the shared link root, retain `z`. Both images share the locked source, pinned Alpine Rust image, `compact-roles` feature set, jemalloc, fat LTO, one codegen unit, symbol stripping, unwind, lld safe identical-code folding and packed relative relocations. Fat LTO can inline or reoptimize code at the link stage. The treatment is the package-level policy and any cross-crate code generation it induces.

The package job builds both arms on one standard hosted Ubuntu runner using a shared Docker recipe and compiler base layer. It records the actual rustc flags and uses `stat` on the single installed inode and on the deterministic GNU tar/xz archive of its three hard links. SHA256 checks bind the archives to all four running processes. The installed-size target remains **35,578,183 bytes**.

The paired harness is pinned at `32ee56c5ecd5dcad23e14bb26764645e9655cff5`. Its shared topology check expects one executable hash per arm. One Ubuntu runner alternates three pairs of the same TChannel Go SDK echo workload with concurrency 128, 1 KiB payload, 200 warmups and 6,000 measured workflows per cell. Each cell starts fresh MySQL storage and verifies stock durability flags, TCP sessions, per-role resource limits, executable hashes and no process replacement. The stack shares two CPUs and the SDK driver and sampler use the remaining CPUs. The middle rate uses the middle half of workflow completions. Stack CPU includes MySQL and all four Cadence roles and is divided by successful workflows. The native recovery job runs the candidate archive with the pinned signal-counter sample on SQLite WAL, then exercises recovery after killing all four roles and submits 20 new echo workflows through TChannel.

| Run | Workflow head | Scope | Conclusion |
| --- | --- | --- | --- |
| [48494427966](https://github.com/auenkr/cadence-rust/actions/runs/48494427966) | `501f6fb549c4021807f7d46585760446c7b86d2e` | Compiler flags, package byte counts and hashes, paired c128 MySQL and candidate SQLite crash recovery | In progress |
| [48494435258](https://github.com/auenkr/cadence-rust/actions/runs/48494435258) | `501f6fb549c4021807f7d46585760446c7b86d2e` | Fresh uncached default workspace formatting, Clippy, and tests on the experiment branch | Success. 4,092 passed and 45 ignored. Separate Worker SQL regression passed. |
| [48486997455](https://github.com/auenkr/cadence-rust/actions/runs/48486997455) | `da97f8500a0b45c76318eed2692212b047e9e460` | Fresh uncached default workspace formatting, Clippy, and tests on the exact package source | Success |

The experiment branch workflow used the fresh target `/home/runner/work/_temp/cargo-target-final` and recorded exit code 0 for Clippy, workspace tests and the separate Worker SQL regression. [Workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48494435258/artifacts/16378080021)

Re-run the experiment and workspace checks from the branch with GitHub Actions.

```sh
gh workflow run compact-compiler-policy.yml --ref t3/compare-compiler-policy
gh workflow run rust-ci.yml --ref t3/compare-compiler-policy -f clean_target=true
```
