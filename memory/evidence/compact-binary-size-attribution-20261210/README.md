# Compact shared ELF attribution

The experiment starts from `5609836e6d2b11c6fdf6a1c39e01b572160e96ee` and runs on the `t3/compact-binary-size-attribution` branch. The compact image installs one x86-64 ELF under three hardlinked launch names for four service roles. The raw target is 33.93 MiB, or at most 35,578,183 bytes. The archive is a separate, tool-free `tar.xz` containing those launch names.

## Hosted results

| Variant | Installed ELF bytes | Tool-free tar.xz bytes | Packaged MySQL SDK |
| --- | ---: | ---: | --- |
| Stripped control | 65,093,488 | 18,999,852 | Passed on the parent build |
| lld, ICF disabled | 65,116,816 | 18,972,208 | Passed |
| lld safe ICF | 65,116,816 | 18,972,208 | Passed |
| lld safe ICF + SQLite macros | 65,109,904 | 18,970,748 | Passed |
| lld safe ICF + RELR | **62,069,392** | **18,842,836** | Passed |

RELR saved 3,024,096 installed bytes (4.65%) and 157,016 compressed bytes (0.83%) against the stripped control. It replaced lld safe ICF's 3,091,752-byte `.rela.dyn` with a 45,848-byte `.relr.dyn`. The two lld safe ICF builds have identical `.text` sizes and retain the unwind and exception tables. The candidate is 59.19 MiB installed, 26,491,209 bytes above the 33.93 MiB target. Its SHA256 is `2242038982de324018661496c6184d27af21c991b9b4b44eb28f416580f3d9b1`. The image verified the three hardlinks and launch commands. The smoke observed all four service processes and passed one warmup and one measured Go SDK echo workflow on MySQL. [Candidate ELF layout](icf-relr/elf-layout.txt) · [Image checks](icf-relr/checks.txt) · [SDK result](icf-relr/smoke-result.txt)

Use `--build-arg COMPACT_APK=lld` and `--build-arg 'COMPACT_RUSTFLAGS=-C link-arg=-fuse-ld=lld -C link-arg=-Wl,--icf=safe,--pack-dyn-relocs=relr'` with the existing compact Docker target to reproduce the opt-in candidate. It uses the base compact feature set, standard bundled SQLite configuration and panic unwinding.

The initial hosted comparison succeeded at head `0ba8ca58aced7c4871c557cf0e02124791e68b38`. Its matrix measured the stripped control, a symbolized control for section and symbol attribution, lld `--icf=safe`, and lld `--icf=safe` with three SQLite macros. Both lld jobs passed the packaged MySQL Go SDK workflow. [Hosted size attribution](https://github.com/auenkr/cadence-rust/actions/runs/48481154863)

Switching to lld added 23,328 installed bytes compared with the stripped control. With safe ICF and with ICF disabled, lld produced the same binary SHA256 and archive size. The SQLite macros saved 6,912 installed bytes and 1,460 compressed bytes against lld safe ICF. The macro variant is exploratory because removing shared-cache support, deprecated entry points and default memory-status accounting changes SQLite capabilities outside the MySQL smoke.

The relocation follow-up succeeded at head `8190209fb2b4c194e730f64726f46feb70f5d2af`. Both lld jobs passed packaged MySQL Go SDK workflows with all four service processes. Alpine 3.24's musl 1.2.6 includes RELR decoding in its runtime linker and static PIE startup code. [Hosted relocation comparison](https://github.com/auenkr/cadence-rust/actions/runs/48482400206) · [Alpine musl recipe](https://github.com/alpinelinux/aports/blob/3.24-stable/main/musl/APKBUILD) · [musl runtime linker](https://github.com/ifduyue/musl/blob/v1.2.6/ldso/dynlink.c) · [musl startup code](https://github.com/ifduyue/musl/blob/v1.2.6/ldso/dlstart.c)

Rerun the linked Actions runs to reproduce their workflow revisions. The jobs use fresh Docker build targets on standard public `ubuntu-latest` runners. Archive bytes use `tar --mtime=@0 --owner=0 --group=0` and `xz -T1 -6` and exclude Go tooling, image layers and database files. Symbol groups use the leading demangled namespace or recognizable C symbol prefixes. Rust monomorphization and LTO inlining can put code under the caller or `core`. Symbol aliases, unnamed bytes, alignment and unwind data also limit comparisons to the installed ELF total.

The original compact build succeeded at `5609836e6d2b11c6fdf6a1c39e01b572160e96ee` and passed the packaged MySQL Go SDK workflow with all four service processes. Its installed and compressed byte counts match the matrix control exactly. Its archived ELF SHA256 also matches the matrix control at `f72d88dae520f5ca1e9994a5e94e4f7e01383d86fe1256eb435acba3428a1c6f`. The original archive SHA256 is `5b0df3689c7e0256c2b31a74c52e9798e197e8bc206e8df34ff301f320e3ab0d`. The archive extraction matched both hosted hashes. [Original compact build](https://github.com/auenkr/cadence-rust/actions/runs/48479857731)

The baseline is a static PIE with 128,797 relative relocations. Its `.rela.dyn` is 3,091,128 bytes, motivating RELR. `.text` is 44,605,047 bytes, `.rodata` is 4,076,816 bytes, and `.eh_frame_hdr`, `.eh_frame` and `.gcc_except_table` together occupy 10,339,688 bytes. The unwind and exception tables are in scope to preserve. See [the archived ELF section and dynamic headers](parent-control-elf.txt).

## Symbol attribution

The symbolized ELF measured 119,773,832 bytes and 30,034,888 bytes as a tool-free archive. GNU `strip --strip-all` reduced that exact ELF to 65,097,584 bytes. That is within one 4,096-byte page of the parent stripped build, and `.text` differs by 1,472 bytes. Using the separately built stripped control avoids attributing compiler and linker layout effects to a size lever.

| Rank | Symbol namespace | Attributed bytes |
| ---: | --- | ---: |
| 1 | `core` and `alloc` | 5,349,098 |
| 2 | `cadence_matching` | 3,576,261 |
| 3 | `cadence_history` | 3,314,884 |
| 4 | `cadence_persistence` | 2,720,604 |
| 5 | `cadence_service_core` | 2,269,207 |
| 6 | `tokio` | 1,911,816 |
| 7 | `librdkafka` recognizable C symbols | 1,876,614 |
| 8 | `cadence_worker` | 1,621,029 |
| 9 | `cadence_proto` | 1,598,016 |
| 10 | `tonic` | 1,215,710 |

The ranking excludes ELF unwind table markers, unknown symbols, and jemalloc's 2,097,272-byte zero-initialized arena map. That map accounts for most of the 2,223,252 bytes under the jemalloc prefix and contributes to runtime BSS. Two OpenSSL AES-GCM symbols and a P-256 table contribute 826,832 bytes on their own and the prefix-based script leaves many OpenSSL symbols ungrouped. The largest named Cadence function in the report is the 423,753-byte `cadence_service_core::frontend_remote_grpc::call` closure. The report includes sized data symbols and named code, with LTO and aliases limiting how closely these estimates track the actual ELF sections. [Group totals](attr-symbols/by-group.txt) · [Largest individual symbols](attr-symbols/top-symbols.txt) · [Jemalloc arena map declaration](https://github.com/jemalloc/jemalloc/blob/e13ca993e8ccb9ba9847cc330696e02839f328f7/src/arena.c#L39)

On the base commit, the separate fresh-target workflow completed successfully and ran Clippy followed by workspace tests. [Hosted base validation](https://github.com/auenkr/cadence-rust/actions/runs/48480430067)
