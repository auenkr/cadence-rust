# Compact SQLite LLVM PGO size tuning

This experiment starts at `0383ac465b3cdf51f5fb267cae90148cbe25fa50`, the archived compact PGO benchmark, on `t3/llvm-pgo-size-tuning`. It reuses source `cbfaef1cf53faf18afbe0e02f02fd96ea7f29921`, rustc 1.100.1 / LLVM 23.1.5, and the generic x86-64 SQLite-only musl recipe. The comparison checks the sealed control ELF and archive, the original PGO ELF, trained profile and SDK digests, and matching source and compiler records. [Original benchmark](compact-llvm-pgo-20261211.md)

The original PGO ELF added 7,472,384 installed bytes. Its `.text` grew by 7,128,368 bytes (95.4% of the ELF increase), `.gcc_except_table` by 254,900, and `.eh_frame` by 150,892. The compressed archive grew by 2,799,504 bytes. The tuning therefore targets executable code expansion first. Rust 1.100.1's `opt-level=z` already emits `minsize` and `optsize`, and LLVM's cold-function attribute pass skips functions with `optsize`. [Control artifact](https://github.com/auenkr/cadence-rust/actions/runs/48711002256/artifacts/16487340196) · [Original PGO artifact](https://github.com/auenkr/cadence-rust/actions/runs/48716449261/artifacts/16489565415) · [Pinned Rust attributes](https://github.com/rust-lang/rust/blob/20ddd0171/compiler/rustc_codegen_llvm/src/attributes.rs#L468-L477) · [LLVM cold-function attributes](https://github.com/llvm/llvm-project/blob/llvmorg-23.1.5/llvm/lib/Transforms/Instrumentation/PGOForceFunctionAttrs.cpp)

The first candidate uses `-icp-max-prom=1` and `-icp-total-percent-threshold=80`. LLVM 23.1.5 defaults to three promoted targets per indirect call site and a minimum 5% share of its total count. The experiment keeps promotion available for a dominant target and retains the remaining PGO transforms. [Pinned LLVM promotion analysis](https://github.com/llvm/llvm-project/blob/llvmorg-23.1.5/llvm/lib/Analysis/IndirectCallPromotionAnalysis.cpp)

Four alternating-order pairs per workload reuse the original same-runner protocol with two CPUs for the stack, disk-backed SQLite WAL/FULL, c128 echo and c64 ten-activity workflows, 1,024-byte payloads, and before/after live ELF checks. The experiment requires material CPU savings of at least 10% median per workload with savings in every pair, both sizes down from the archived PGO build, and the prior 10% growth budgets for size, p95/p99 and RSS and 3% completion-rate budget. Only an eligible candidate advances to fresh Clippy and workspace tests and exact-archive SIGKILL/reopen, original Go History interoperability, and Nehalem launch smoke.

[Hosted comparison 48722069535](https://github.com/auenkr/cadence-rust/actions/runs/48722069535) started at `f6eadd0ea5d0c2542c7d60ad1b66afc0ec6b504c`. The package build passed, and the comparison runner started both workloads.

## Package

| Arm | Installed ELF bytes | Archive bytes | ELF SHA256 | Archive SHA256 |
| --- | ---: | ---: | --- | --- |
| Sealed control | 46,656,912 | 14,188,516 | `ab7a044a7f70d0313a4da190d3fb19c72d2f1629ce4055afe74bee86f1896155` | `67bcbb9906f18fd7284aac164e8bc9435850be6b707e4ad5aedb749a560fbdec` |
| Archived PGO | 54,129,296 | 16,988,020 | `e1c7ebca7e2f84a3a6e0c9d2c72fa4f67ccc7682c4ceeb26e29a649bf64212af` | `289d6c77d907171b99f5c61cd1f401f0bdcb6a55f8762fea2b7fe64d625729c7` |
| Tuned PGO | 54,002,960 | 16,902,904 | `a9907c7529b75ad6edbbe91d3b0b18a411fdc4938af4e3deeb32909cff23de3b` | `876fedd719f916d5cb21004b0ce78a78aa0cfe609ebe0e2208b0c10f278cb0de` |

Tuned PGO reduced the ELF by 126,336 bytes (0.23%) and the archive by 85,116 bytes (0.50%) versus archived PGO. The largest section reductions were `.text` (100,800 bytes), `.gcc_except_table` (19,028 bytes), and `.eh_frame` (4,760 bytes). There are still 7,027,568 excess `.text` bytes versus the control, and both the ELF (+15.74%) and archive (+19.13%) exceed the 10% qualification growth ceiling.

The hosted compiler accepted both tuning flags and emitted zero profile warnings. The archive verified after download. The ELF has static PIE, RELR and unwind records, with no instrumentation sections. Source, toolchain, APK package lists and recipe records match the sealed control. [Build job](https://github.com/auenkr/cadence-rust/actions/runs/48722069535/job/149770629613) · [Tuned package and build evidence](https://github.com/auenkr/cadence-rust/actions/runs/48722069535/artifacts/16491941468)
