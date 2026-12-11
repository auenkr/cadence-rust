# History and persistence profile use for compact SQLite

The previous tuned profile-use build delivered 24.0% and 25.1% median
server CPU savings on echo and ten-activity workflows. The single ELF
grew by 15.74% and its archive by 19.13%. The size attribution put
almost all growth in machine code. [Previous experiment](compact-llvm-pgo-sizing-20261211.md)

This experiment holds the Rust 1.100.1/LLVM 23.1.5 compact recipe,
generic x86-64 ISA, locked source, training profile and benchmark
workloads fixed. It applies the earlier profile-use options to the
`cadence_history` and `cadence_persistence` rustc invocations. The
wrapper filters flags after Cargo constructs the compiler arguments
so the reuse of the sealed instrumentation profile keeps the original
fingerprint inputs. Fat LTO can still optimize across those crate
boundaries. The observed result will be for the complete ELF.

The hosted build records which target compiler invocations received
profile-use flags. It asserts both intended crates use the profile and
checks Frontend, Matching, Worker and the server link root compile
without those flags. As a preflight, the filter was exercised with a
mock compiler on selected and excluded crate names, preserving an
argument containing spaces. The generated recipe was compared against
the control after removing the three wrapper-specific lines. The first
dispatch was superseded after the preflight caught a Dockerfile match
that needed the explicit musl target in its pattern.

The run uses two server logical CPUs, the original Go SDK, disk-backed
SQLite, and four reversed-order pairs for each workload. The sealed
control and training profile are verified by digest. Record measured
ELF and archive bytes, stack CPU per successful workflow, throughput,
tail latency and live executable identities. The inherited workspace
and exact-package gates apply to a candidate that meets the same
comparison criteria as the previous experiment.
[Current hosted run](https://github.com/auenkr/cadence-rust/actions/runs/48739635026)

This is an experiment for package size and CPU efficiency. The
full objective also requires 3,899 durable Go SDK completions/s on two
server logical CPUs. At that rate the server CPU budget is 0.513 ms
per completion. The prior tuned compact candidate still spent about
8.8 CPU-ms per echo. The storage and workflow architecture remain the
largest sources of remaining work.
[Two-CPU baseline and verification](performance-closeout-20261211.md)

## Package verification

The hosted build at `844b64f00c621ef86a1d9f438ce772fd972a2241`
passed. The compiler invocation record verified the two selected crates
and four excluded workspace roles. The build emitted zero PGO warnings.

| Package | Installed bytes | tar.xz bytes |
| --- | ---: | ---: |
| Sealed control | 46,656,912 | 14,188,516 |
| Tuned whole-build PGO | 54,002,960 | 16,902,904 |
| History and persistence PGO | 48,112,656 | 14,895,776 |

The new package is 3.12% larger installed and 4.98% larger compressed
than the sealed control. It saves 5,890,304 installed bytes and
2,007,128 compressed bytes versus the prior tuned package. ELF SHA-256
is `8116575b712357283ce8fca696006483bfbf739c89841cf7d0d18dfb16e4cb7a`.
Archive SHA-256 is
`62eb058a9da13f6f0b6ae86c36fb4e6d61350ceaca72962a491adff2c6283961`.
The Actions ZIP matched its registered SHA-256
`2c641d49d92bb502c01ddf50185d5f6952fee5064e4aa53fc28e22e6743a3ac1`.
[Verified package artifact](https://github.com/auenkr/cadence-rust/actions/runs/48739635026/artifacts/16498867952)

Re-reading the earlier whole-build PGO artifact by role shows where
its CPU savings came from. History saved 1.292 CPU-ms per echo and
5.650 per ten-activity workflow, taking the median paired absolute
difference. Frontend and Matching together saved about 1.464 and 7.564
CPU-ms respectively. These are sums of each role's median paired
difference in the earlier test. The partial-profile comparison will
measure how those roles behave with the narrower compiler scope.
[Whole-build raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48722069535/artifacts/16492004524)

## Paired benchmark result

All 41,600 workflows completed with zero failures. The AMD EPYC 7763
runner used CPUs 0–1 for the four server roles and 2–3 for the SDK and
sampler. The benchmark verified all 128 live ELF hash observations.
The original Go SDK driver SHA-256 was
`0ff0c05279cde0029f6a6f5c108f771c9e38025806822f1149a77160e1cbbec8`.
[Terminal run](https://github.com/auenkr/cadence-rust/actions/runs/48739635026) ·
[Raw evidence](https://github.com/auenkr/cadence-rust/actions/runs/48739635026/artifacts/16500178684) ·
[Reduced evidence](compact-llvm-pgo-history-scope-20261211.json)

| Median paired change | Echo | Ten activities |
| --- | ---: | ---: |
| Stack CPU per completion | −6.02% | −6.01% |
| Throughput | +4.36% | +2.14% |
| p99 | +3.86% | +1.67% |

Server CPU fell in every pair. History accounted for 0.743 CPU-ms of
median paired savings per echo and 3.090 per ten-activity workflow.
The fastest scoped echo cell sustained 112.37 workflows/s and used
14.64 stack CPU-ms per completion. This is 2.9% of the durable
throughput target and about 28.5× its CPU budget. Two echo pairs had
p99 regressions above 10%, with the largest at 12.01%.

The scoped package met the package growth criterion. The CPU gain
fell below the experiment's 10% release-qualification threshold on
both workloads, so workspace and exact-package qualification were
skipped. The experiment remains archived. The two-crate scope avoids
most of the whole-build code growth and captures only a fraction of
the CPU gain. A much larger throughput increase still requires changing
the amount of work per execution across storage and the service path.

The benchmark ZIP matched SHA-256
`cef8e6f88bd649a99a1b7a27d9dc03d7cb85f65459f8a00cf499e5d382dd7807`.
