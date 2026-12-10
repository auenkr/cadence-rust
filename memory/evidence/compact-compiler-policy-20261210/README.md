# Compact compiler policy on durable MySQL

The original 62.08 MiB shared executable paired against a split release showed median paired changes of −5.3% full throughput, −10.5% middle-half throughput, +36.6% p99 and +5.7% stack CPU per success. That comparison changed compiler policy, executable linkage and Worker allocator together. The matched experiment uses the MongoDB-free RELR source `da97f8500a0b45c76318eed2692212b047e9e460`, whose verified opt-z package was 56,891,280 installed bytes and 17,338,204 compressed bytes. [Original package](https://github.com/auenkr/cadence-rust/actions/runs/48479857731) · [Split vs. shared MySQL comparison](https://github.com/auenkr/cadence-rust/actions/runs/48484345674) · [MongoDB-free RELR qualification](https://github.com/auenkr/cadence-rust/actions/runs/48486994314)

The control uses `opt-level=z` across the build. The candidate sets Cargo package overrides of `opt-level=3` on `cadence-history` and `cadence-persistence`, which contain the workflow execution and durable store paths. All other crates, including the shared link root, retain `z`. Both images share the locked source, pinned Alpine Rust image, `compact-roles` feature set, jemalloc, fat LTO, one codegen unit, symbol stripping, unwind, lld safe identical-code folding and packed relative relocations. A second treatment sets only `cadence-persistence` to `opt-level=2` to limit growth to the package that implements the durable store and serialization paths. It reuses the verified opt-z archive after checking its pinned archive and ELF hashes. Fat LTO can inline or reoptimize code at the link stage. The treatment is the package-level policy and any cross-crate code generation it induces.

The first package job built both arms on one standard hosted Ubuntu runner using a shared Docker recipe and compiler base layer. The persistence-only package uses the same pinned compiler image and recipe in a separate hosted run. It records the actual rustc flags and uses `stat` on the single installed inode and on the deterministic GNU tar/xz archive of its three hard links. SHA256 checks bind the archives to all four running processes. The installed-size target remains **35,578,183 bytes**.

The paired harness is pinned at `32ee56c5ecd5dcad23e14bb26764645e9655cff5`. Its shared topology check expects one executable hash per arm. One Ubuntu runner alternates three pairs of the same TChannel Go SDK echo workload with concurrency 128, 1 KiB payload, 200 warmups and 6,000 measured workflows per cell. Each cell starts fresh MySQL storage and verifies stock durability flags, TCP sessions, per-role resource limits, executable hashes and no process replacement. The stack shares two CPUs and the SDK driver and sampler use the remaining CPUs. The middle rate uses the middle half of workflow completions. Stack CPU includes MySQL and all four Cadence roles and is divided by successful workflows. The native recovery job runs each candidate archive with the pinned signal-counter sample on SQLite WAL, then exercises recovery after killing all four roles and submits 20 new echo workflows through TChannel.

| Run | Workflow head | Scope | Conclusion |
| --- | --- | --- | --- |
| [48494427966](https://github.com/auenkr/cadence-rust/actions/runs/48494427966) | `501f6fb549c4021807f7d46585760446c7b86d2e` | Compiler flags, package byte counts and hashes, paired c128 MySQL and candidate SQLite crash recovery | Packages and SQLite succeeded. The MySQL job stopped at the hard-link check before measurement. |
| [48502444583](https://github.com/auenkr/cadence-rust/actions/runs/48502444583) | `2f0a978e74900b38f2f4f70ae4c4ee9ab874d2a3` | MySQL retry and SQLite recovery using the original packages | Success. All 36,000 measured MySQL workflows and SQLite recovery passed. |
| [48502653891](https://github.com/auenkr/cadence-rust/actions/runs/48502653891) | `b0b987c6c94f33c84a3bf4c3b23273c2bdfaf04a` | Persistence-only opt-2 package, paired c128 MySQL and SQLite recovery | Success. Package, all 36,000 measured MySQL workflows and SQLite recovery passed. |
| [48502704194](https://github.com/auenkr/cadence-rust/actions/runs/48502704194) | `b0b987c6c94f33c84a3bf4c3b23273c2bdfaf04a` | Fresh uncached default workspace validation on revised experiment head | Success. 4,092 passed and 45 ignored. Separate Worker SQL regression passed. |
| [48494435258](https://github.com/auenkr/cadence-rust/actions/runs/48494435258) | `501f6fb549c4021807f7d46585760446c7b86d2e` | Fresh uncached default workspace formatting, Clippy, and tests on the experiment branch | Success. 4,092 passed and 45 ignored. Separate Worker SQL regression passed. |
| [48486997455](https://github.com/auenkr/cadence-rust/actions/runs/48486997455) | `da97f8500a0b45c76318eed2692212b047e9e460` | Fresh uncached default workspace formatting, Clippy, and tests on the exact package source | Success |

Both experiment branch validations used the fresh target `/home/runner/work/_temp/cargo-target-final` and recorded exit code 0 for Clippy, workspace tests and the separate Worker SQL regression. [Initial workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48494435258/artifacts/16378080021) · [Final workflow revision workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48502704194/artifacts/16384375592)

## History and persistence opt-3 package

| Policy | Installed bytes | Compressed bytes | ELF SHA256 | Archive SHA256 |
| --- | ---: | ---: | --- | --- |
| opt-z | 56,891,280 | 17,338,204 | `587eaef1a8d6c13bcb21d81d335723e761b345f589c12d2aaa54180f1177fb0e` | `64d536acafad536185d055394f8cb0cc78ad6d57f522a235e60b28d85128806d` |
| History and persistence opt-3 | 77,870,096 | 22,806,952 | `470b8f204b72b33d648892a58bcdf283818ef000b4d2dc665044bcadd89f5b04` | `b96fd312bccc2db557426c092f94d60b0a5270fa516626a7756db0a2524a0aa9` |

The rebuilt control reproduced both hashes from the earlier qualified RELR package. Opt-3 added 20,978,816 installed bytes (+36.9%) and 5,468,748 compressed bytes (+31.5%). It exceeds the installed budget by 42,291,913 bytes. The first MySQL job copied the ELF in one image layer and created its hard links in another. The resulting image failed the hard-link check. The retry installs the binary and creates the hard links in the same layer, using the exact measured archives. [Build manifests and rustc command evidence](https://github.com/auenkr/cadence-rust/actions/runs/48494427966/artifacts/16379104022) · [Verified archives](https://github.com/auenkr/cadence-rust/actions/runs/48494427966/artifacts/16379712880)

The opt-3 candidate passed the native Ubuntu SQLite recovery job. Workflow `signal_counter_ef74cb29-0afb-4c07-90ce-05f01dfd2412`, run `7839368f-3aa6-4b5c-b3b7-e7099b78d288`, went from one to two completed decisions after all four roles received SIGKILL. Both database files kept their inodes and stayed in WAL mode. All eight running process hashes matched the measured ELF, and 20 new TChannel SDK echo workflows succeeded with zero errors. [SQLite recovery artifact](https://github.com/auenkr/cadence-rust/actions/runs/48494427966/artifacts/16379304370)

## History and persistence opt-3 MySQL result

The six alternating cells ran on one AMD EPYC 9V74 runner. MySQL 8.0.46 reported durability flags `1/1/1` and TCP Cadence sessions. Every cell measured 6,000 successes and zero failures with the expected live executable digests.

| Pair and order | Full / middle workflows/s | p95 / p99 ms | Stack CPU-ms/success |
| --- | ---: | ---: | ---: |
| 1 opt-z | 37.53 / 38.69 | 5,106 / 5,521 | 40.86 |
| 1 opt-3 | 37.70 / 36.51 | 5,545 / 6,850 | 39.68 |
| 2 opt-3 | 42.70 / 42.43 | 4,149 / 4,596 | 40.10 |
| 2 opt-z | 38.07 / 35.07 | 5,497 / 6,082 | 40.23 |
| 3 opt-z | 34.17 / 33.38 | 7,397 / 8,670 | 42.25 |
| 3 opt-3 | 37.75 / 37.11 | 5,238 / 7,188 | 39.58 |

Median paired changes were +10.5% full throughput, +11.2% middle-half throughput, −24.5% p95, −17.1% p99 and −2.9% stack CPU per completion. History CPU per completion fell 8.0% at the median. Full throughput improved and stack CPU per completion fell in every pair. The first pair's middle-half throughput fell 5.6% and its p99 rose 24.1%. The earlier split versus compact comparison used different executables, so these paired results establish the effect of the compiler policy at this shared baseline. [Hosted cell evidence](https://github.com/auenkr/cadence-rust/actions/runs/48502444583/artifacts/16383711271) · [Exact hosted JSON](history-persistence-o3-mysql.json)

## Persistence-only opt-2 package

Persistence-only opt-2 measured 62,635,408 installed bytes and 18,876,404 compressed bytes. It added **5,744,128 installed bytes (+10.1%)** and **1,538,200 compressed bytes (+8.9%)** versus opt-z. Its installed size exceeds the target by 27,057,225 bytes. The build logs show the same Rust 1.100.1 and lld 22.1.3 and the same Rust crate optimization flags except for `cadence_persistence`, which used opt-2. The archives record the ELF SHA256 `3bf398932a55a2cb2f7243742c75b46d67aabccffcfc5f4b3b18fd1ffd4bb425` and tar.xz SHA256 `68c58a42f39b655e5be58255e6f5adc6cd46765ca2ae142073110195eca3b010`. [Package evidence](https://github.com/auenkr/cadence-rust/actions/runs/48502653891/artifacts/16384965010) · [Verified archives](https://github.com/auenkr/cadence-rust/actions/runs/48502653891/artifacts/16384790060)

The opt-2 candidate passed the native Ubuntu SQLite recovery job. Workflow `signal_counter_cd203994-da5b-4c6e-a969-cc8218707b32`, run `d7a2062d-8d41-4ce3-8766-fa8ff202de67`, advanced from one to two completed decisions after SIGKILL of all four Rust roles. Both database inodes and both WAL modes were preserved. All eight process hashes matched the candidate ELF. All 20 new TChannel SDK echo workflows succeeded. [SQLite recovery artifact](https://github.com/auenkr/cadence-rust/actions/runs/48502653891/artifacts/16383861874)

## Persistence-only opt-2 MySQL result

The six alternating cells ran on one AMD EPYC 9V74 runner. Both compiler experiments used identical MySQL image and SDK driver hashes. MySQL 8.0.46 reported durability flags `1/1/1` and TCP Cadence sessions. The six cells used distinct data volumes, and their processes and ELF identities held throughout. Every cell recorded 6,000 successes and zero failures.

| Pair and order | Full / middle workflows/s | p95 / p99 ms | Stack CPU-ms/success |
| --- | ---: | ---: | ---: |
| 1 opt-z | 43.49 / 40.83 | 5,163 / 9,151 | 38.03 |
| 1 opt-2 | 46.45 / 43.60 | 4,265 / 5,917 | 37.80 |
| 2 opt-2 | 47.33 / 48.36 | 3,982 / 4,446 | 36.34 |
| 2 opt-z | 41.88 / 43.83 | 5,063 / 5,823 | 39.41 |
| 3 opt-z | 46.13 / 43.85 | 4,179 / 6,115 | 37.57 |
| 3 opt-2 | 36.12 / 34.08 | 5,761 / 7,326 | 40.86 |

Median paired changes were +6.8% full throughput, +6.8% middle-half throughput, −17.4% p95, −23.6% p99 and −0.6% stack CPU per completion. In the third pair, full throughput fell 21.7%, middle-half throughput fell 22.3%, p99 rose 19.8%, and stack CPU per completion rose 8.7%. The persistence-only policy spent about 27% of the opt-3 installed-byte increase, with weaker consistency across the three pairs. [Hosted cell evidence](https://github.com/auenkr/cadence-rust/actions/runs/48502653891/artifacts/16385174332) · [Exact hosted JSON](persistence-o2-mysql.json)

Both experiments verify SQLite recovery and isolate the compiler policy at the shared package baseline. The opt-3 result provides the clearest improvement in full throughput and CPU per success, with substantial size growth. The persistence-only opt-2 result shows a smaller footprint cost and mixed runtime results. The comparison covers one closed-loop MySQL workload and three pairs per policy. The results leave the default full release and compact size budget unchanged.

Re-run the experiment and workspace checks from the branch with GitHub Actions.

```sh
gh workflow run compact-compiler-policy.yml --ref t3/compare-compiler-policy
gh workflow run compact-compiler-policy.yml --ref t3/compare-compiler-policy -f treatment=persistence-o2
gh workflow run rust-ci.yml --ref t3/compare-compiler-policy -f clean_target=true
```
