# Compact SQLite LLVM PGO experiment

The CI branch `t3/evaluate-llvm-pgo` is based on master at `141a425fb066532408405b952425e1d4b51d2baf`. The SQLite-only single-ELF package is available at `cbfaef1cf53faf18afbe0e02f02fd96ea7f29921` on `t3/grpc-peer-pool-compact`. All package arms build the unchanged Rust tree at that SHA. The experiment adds only CI and evidence tooling to the draft branch.

The first input run `48710395104` and duplicate `48710780289` were canceled. The split evaluation `48710780712` and its duplicate `48711002201` stopped at the canceled input dependency. The consolidated pipeline is [48711002256](https://github.com/auenkr/cadence-rust/actions/runs/48711002256), head `7e2bc35685f7246af832b6d20fc188b472d3d324`.

## Protocol

- The control, generator and candidate use the same pinned Rust Alpine image, musl target, generic x86-64 CPU, `sqlite-only` features, size optimization, fat LTO, one codegen unit, stripping, unwind and LLD ICF/RELR. An explicit Cargo target keeps LLVM instrumentation away from host build scripts. The build verifies a static PIE, packed relocations and unwind metadata. Archives seal one ELF and three hard-linked names. The candidate build enables LLVM missing-profile warnings and checks that no instrumentation sections remain.
- The unchanged Go SDK runs TChannel echo and the existing ten-activity shape with 1,024-byte payloads, sticky execution disabled and 16 and 64 concurrent requests. Two fresh instrumented stacks per shape use 100 warmups and 1,600 echo or 600 ten-activity workflows per concurrency. Every role's live ELF and namespace PID are recorded. SIGTERM lets the four processes exit and emit role-specific `%m-%p` profiles into separate directories for each shape and cell. The LLVM tool's hash and rustc version must agree with the generator build. Every raw profile must have nonzero function counts before merging.
- Candidate and control measurements use separate fresh disk-backed SQLite WAL/FULL workflow and visibility files per cell. The four service cgroups share two logical CPUs and an 896 MiB memory budget, with zero swap. The SDK, CPU sampler and process RSS sampler use the remaining eligible CPUs. Each workload alternates control/candidate and the reverse over four pairs on the same runner. Echo uses 4,000 measured workflows at c128 and ten-activity uses 1,200 at c64, both with 200 warmups. Workload payloads, SDK and CPU/cgroup settings match between arms. Live ELF identity and stable PIDs are checked before and after. The report records stack and SDK CPU per successful workflow, throughput, p95/p99, sampled process RSS, cgroup memory and both package sizes.
- Qualification requires at least 3% median stack CPU savings per shape, improvement in every pair, at most 3% median completion-rate loss and at most 10% median p95/p99/RSS growth. ELF and archive percentage growth may not exceed the smaller shape's median CPU savings or 10%. A promising arm triggers fresh Clippy then workspace tests, exact archive SIGKILL/reopen, SDK runs with original Go History, and launch-name smoke under emulated Nehalem. A failed qualification leaves the candidate unretained.

## Hosted build evidence

The control job passed with rustc `1.100.1 (20ddd0171)` and LLVM `23.1.5`. The archive verified after download and contains 46,656,912 installed ELF bytes and 14,188,516 compressed bytes. The ELF SHA256 is `ab7a044a7f70d0313a4da190d3fb19c72d2f1629ce4055afe74bee86f1896155`. The archive SHA256 is `67bcbb9906f18fd7284aac164e8bc9435850be6b707e4ad5aedb749a560fbdec`. [Control job](https://github.com/auenkr/cadence-rust/actions/runs/48711002256/job/149733985693) · [Control artifact](https://github.com/auenkr/cadence-rust/actions/runs/48711002256/artifacts/16487340196)

The instrumented build also passed, and its archive and ELF checks succeeded on the training runner. The first training job exited before any SDK measurement because Docker reported a bare `argv[0]` for Frontend and the harness required a slash. The retry matches the basename and independently verifies `/proc/<pid>/exe` against the sealed hash. [Instrumented package](https://github.com/auenkr/cadence-rust/actions/runs/48711002256/artifacts/16487431510) · [First training job](https://github.com/auenkr/cadence-rust/actions/runs/48711002256/job/149746284392) · [Retry 48715375353, head 7f33bddb2de2450a046f3acab1d5e0bf81d22562](https://github.com/auenkr/cadence-rust/actions/runs/48715375353)

The retry reached all 8,800 measured training workflows with zero failures and cleanly stopped each stack. LLVM 23.1.5 from rustc 1.100.1 verified 16 nonempty IR profiles from the four roles across four cells and merged 225,464 function records. The instrumented ELF SHA256 is `31b872637273722a449ba5911981158d690b60504fb97dea76b037e6ff02f94a`. The merged profile SHA256 is `4132f8372441030272bf68b8942d2a448c0a22f4451c4423a00e47ae6aa104c0`. The SDK SHA256 is `0ff0c05279cde0029f6a6f5c108f771c9e38025806822f1149a77160e1cbbec8`. The retry's fresh-build job was intentionally skipped and Actions implicitly skipped the downstream use job even after training passed. The following run uses explicit job conditions and the sealed inputs from both completed runs. [Merged profile and role records](https://github.com/auenkr/cadence-rust/actions/runs/48715375353/artifacts/16487588767)

[Comparison run 48716449261](https://github.com/auenkr/cadence-rust/actions/runs/48716449261), head `07774f14dae8e8e0505a6a8118e3cdabb8dab806`, successfully built from the sealed profile. The PGO build used `-Cprofile-use=/pgo/merged.profdata -Cllvm-args=-pgo-warn-missing-function` and emitted no profile warnings. Its stripped static PIE has RELR and unwind metadata and has no LLVM instrumentation sections. The downloaded archive checksummed successfully. Control and candidate source, compiler, linker, Alpine package list and base image records matched.

| Package | ELF bytes | Archive bytes | ELF SHA256 | Archive SHA256 |
| --- | ---: | ---: | --- | --- |
| Control | 46,656,912 | 14,188,516 | `ab7a044a7f70d0313a4da190d3fb19c72d2f1629ce4055afe74bee86f1896155` | `67bcbb9906f18fd7284aac164e8bc9435850be6b707e4ad5aedb749a560fbdec` |
| PGO | 54,129,296 | 16,988,020 | `e1c7ebca7e2f84a3a6e0c9d2c72fa4f67ccc7682c4ceeb26e29a649bf64212af` | `289d6c77d907171b99f5c61cd1f401f0bdcb6a55f8762fea2b7fe64d625729c7` |
| Growth | 7,472,384 (+16.0%) | 2,799,504 (+19.7%) | | |

[PGO job](https://github.com/auenkr/cadence-rust/actions/runs/48716449261/job/149752057678) · [PGO package and build evidence](https://github.com/auenkr/cadence-rust/actions/runs/48716449261/artifacts/16489565415)

## Decision

**Archive this PGO build.** Stack CPU per success fell in all eight pairs. The ten-activity median p95 and p99 each increased by 17.6%, and the completion rate fell in two pairs. Both package sizes exceeded the experiment's 10% growth ceiling. The candidate did not enter release qualification.

The terminal Actions run concluded **success**. The measurement job completed 32,000 echoes and 9,600 ten-activity workflows with zero failures. It used one four-CPU AMD EPYC 9V74 runner, with services on CPUs 0–1 and the SDK and samplers on CPUs 2–3. All 128 before/after executable readings matched the sealed four-role package hashes. The SDK hash matched training, every cell started a separate disk-backed SQLite database pair, and both databases reported WAL before and after. The bundled SQLite default for WAL synchronous was FULL. The runner mounted ext4 with `nobarrier`, which limits what these performance measurements say about physical power loss. [Terminal run](https://github.com/auenkr/cadence-rust/actions/runs/48716449261) · [Measurement job](https://github.com/auenkr/cadence-rust/actions/runs/48716449261/job/149758933487) · [Raw paired evidence](https://github.com/auenkr/cadence-rust/actions/runs/48716449261/artifacts/16489677953)

| Median paired change, PGO relative to control | Echo | Ten activities |
| --- | ---: | ---: |
| Stack CPU per successful workflow | −23.9% | −21.9% |
| Stack + SDK CPU per successful workflow | −21.3% | −19.1% |
| Completed workflows/s | +20.8% | +5.7% |
| Workflow p95 | −24.1% | +17.6% |
| Workflow p99 | −27.5% | +17.6% |
| Peak sampled sum of process RSS | −3.8% | −5.3% |
| Peak sampled aggregate cgroup memory | +5.2% | +1.0% |

| Shape | Pair | Execution order | Stack CPU ms/success, control → PGO | Workflows/s, control → PGO | p95 / p99 ms, control → PGO |
| --- | ---: | --- | ---: | ---: | ---: |
| Echo | 1 | Control → PGO | 13.59 → 10.28 | 120.57 → 147.90 | 1930 / 2296 → 1460 / 1557 |
| Echo | 2 | PGO → control | 12.32 → 9.28 | 88.76 → 157.66 | 4339 / 5060 → 1284 / 1606 |
| Echo | 3 | Control → PGO | 12.02 → 9.20 | 131.64 → 156.51 | 1555 / 1686 → 1185 / 1303 |
| Echo | 4 | PGO → control | 11.88 → 9.40 | 134.00 → 153.27 | 1466 / 1586 → 1300 / 1443 |
| Ten activities | 1 | Control → PGO | 54.44 → 42.12 | 27.97 → 27.80 | 3603 / 4638 → 4874 / 5844 |
| Ten activities | 2 | PGO → control | 53.99 → 42.58 | 29.27 → 25.55 | 3474 / 3886 → 5774 / 7168 |
| Ten activities | 3 | Control → PGO | 54.11 → 42.81 | 28.16 → 31.52 | 3609 / 4282 → 3603 / 4679 |
| Ten activities | 4 | PGO → control | 54.64 → 40.81 | 27.15 → 34.30 | 3469 / 3989 → 2962 / 3505 |

The paired evidence ZIP has registered SHA256 `e506787f3b45eaa5cd63af296cd5779c0ebcca0d8b8b439646087e8ef0318e9d`. The reduced JSON preserves individual pair metrics after the hosted artifact expires. [Pair metrics](compact-llvm-pgo-20261211.json)
