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
