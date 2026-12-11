# x86-64 machine outlining in compact SQLite

The prior qualified SQLite-only Linux amd64 package measured
46,683,920 installed bytes and 14,190,520 bytes compressed. The earlier
installed size target is 35,578,183 bytes. The deployment also has a
3,899 durable SDK workflows/s target on two server logical CPUs.

This experiment starts at the pinned package source
`cbfaef1cf53faf18afbe0e02f02fd96ea7f29921` and adds
`-C llvm-args=-enable-machine-outliner=always` to the existing
size-optimized compact build. On supported x86-64 targets LLVM may
factor repeated machine instruction sequences into common functions.
No Cargo feature, service code, panic policy, or linker recipe changes.
The existing package check verifies static PIE, RELR, unwind and
exception sections. The original Go SDK recovery gate verifies the
live executable and resumes a workflow after killing all four
server roles and reopening the original SQLite files.
[LLVM x86 target implementation](https://github.com/llvm/llvm-project/blob/llvmorg-23-init/llvm/lib/Target/X86/X86InstrInfo.cpp#L10662)

[Package and recovery 48786565552](https://github.com/auenkr/cadence-rust/actions/runs/48786565552)
was dispatched at `70592dbf35e54c58742d69b9480a5e9a0b6ef35e`.
[Sealed compact control 48669912655](https://github.com/auenkr/cadence-rust/actions/runs/48669912655)
was built with the same tools and recipe except for the LLVM pass
option. Installed bytes, archive bytes, and recovery are pending.
A candidate that reduces size still needs a matched durable performance
comparison and validation of unwind behavior before qualification.

[Paired durable comparison](https://github.com/auenkr/cadence-rust/actions/runs/48787739898)
was dispatched at `6a1d039fe3b3e9d4aeb85f274087d43331fb131c`. Its
two jobs use separate runners for echo and ten activities, each with
four same-runner alternating pairs. They pin the two packages by
revision and digest and verify the runtime executable of every role.
The driver uses separate CPUs, and both arms use disk-backed SQLite.

## Installed-size budget

The control's section listing comes from the package evidence ZIP with
SHA-256 `e01e4d1a7f4367fd40c7c0cd4d4c98924f84fadb9df933189cc84201fb9d4dcc`.
It accounts for 33,058,850 bytes of machine code, 3,185,808 bytes of
read-only data, 2,503,552 bytes of relocation-read-only data, and
7,813,416 bytes of unwind and exception tables. The 2,168,848-byte
`.bss` is zero-fill memory and is separate from installed ELF bytes.
The control exceeds the installed budget by 11,105,737 bytes. Closing
that gap through machine code alone would take a 33.6% reduction in
`.text`.
[Verified control sections](https://github.com/auenkr/cadence-rust/actions/runs/48669912655/artifacts/16469210915)

The separate, evaluation-only rustls package measured 41,688,336
installed bytes, of which 29,854,914 bytes were machine code. Even
at that baseline, closing the remaining 6,110,153-byte gap through
machine code alone would take a 20.5% reduction in `.text`.
These are standalone section budgets. The two experiments are not
combined in the hosted comparison.
[Verified rustls sections](https://github.com/auenkr/cadence-rust/actions/runs/48746950259/artifacts/16501359640)

## Built package

The candidate ELF is **46,252,560 bytes (−0.92%)** and the compressed
archive is **15,874,048 bytes (+11.86%)** against the sealed control.
Machine outlining saved 1,966,144 bytes of `.text`. The combined
exception and unwind sections added 1,531,336 bytes. The package
preserved static PIE, RELR, and the three hardlinked launch names.
Standalone recovery and durable SDK timing remain in progress. The
archive growth misses the small-package objective for this candidate.

The ELF SHA-256 is
`1227d6fba9dbaa1c00121ba2a60ce6586b4a14c3d081db62145f6bab152e1da5`.
The archive SHA-256 is
`4bb657ebcc870f54e39baa91f3eed36278b9ad20ff22fa96f709ddf519703a8f`.
The [package evidence ZIP](https://github.com/auenkr/cadence-rust/actions/runs/48786565552/artifacts/16524604273)
matched GitHub's SHA-256
`c2a471c25c4f249d2be5661229d1b02b4024b67e3de6fef738f23e2f1357dae3`.

The [exact-package recovery run](https://github.com/auenkr/cadence-rust/actions/runs/48786565552)
concluded **success** at `70592dbf35e54c58742d69b9480a5e9a0b6ef35e`.
All eight live executable digest checks passed. The signal-counter
workflow advanced from one to two completed decisions after SIGKILL
of all four roles. Both original database inodes and WAL modes were
preserved, and 20 subsequent SDK echo workflows completed without
failures. The
[recovery evidence ZIP](https://github.com/auenkr/cadence-rust/actions/runs/48786565552/artifacts/16526141180)
matched SHA-256
`f8b255e630864bd4dbb555e7bde58c6d5f583c54d6b5f7125b5286b788b44a07`.

## Durable SDK result

The [paired run](https://github.com/auenkr/cadence-rust/actions/runs/48787739898)
concluded **success** at `6a1d039fe3b3e9d4aeb85f274087d43331fb131c`.
All **60,000** measured workflows completed with zero SDK errors.
All **128** live executable checks matched sealed packages. The echo
pairs ran on an AMD EPYC 9V45 and ten activities on an Intel Xeon
6975P-C. Each shape used two server logical CPUs, independent SDK
CPUs, and fresh disk-backed SQLite. Values are median changes
across four matched pairs per shape.

| Metric | Echo | Ten activities |
| --- | ---: | ---: |
| Full throughput | −22.04% | −18.35% |
| Middle-half throughput | −21.08% | −17.85% |
| Stack CPU per completion | +36.15% | +28.93% |
| p99 | +22.42% | +11.40% |
| Sampled peak stack cgroup memory | −0.29% | −2.17% |

Every pair lost throughput and used more CPU per completion.
Median Frontend CPU rose 41.70% for echo and 32.84% for activities.
Matching rose 46.05% and 36.66%, and History rose 30.09% and 23.17%.
The fastest outlined echo cell reached **116.93/s** on two CPUs.
Archive this compiler option as an evaluation. Its compressed
package grew 11.86%, and the throughput regression runs in the
opposite direction from the 3,899/s target.

[Verified echo artifact](https://github.com/auenkr/cadence-rust/actions/runs/48787739898/artifacts/16526510424)
· [Verified activity artifact](https://github.com/auenkr/cadence-rust/actions/runs/48787739898/artifacts/16525274175)
· [Echo pairs and raw ZIP digest](compact-machine-outliner-20261211/echo.json)
· [Activity pairs and raw ZIP digest](compact-machine-outliner-20261211/activities.json)
