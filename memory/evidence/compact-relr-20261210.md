# Compact MongoDB-free Cadence with RELR

The opt-in Linux amd64 experiment composes the MongoDB-free compact configuration from `9fd7d7ef0bf8aa98066c956fe6211c46958558e3` with the lld safe identical code folding and packed relative relocations configuration from `8190209fb2b4c194e730f64726f46feb70f5d2af`. Set `COMPACT_LLD_RELR=1` on the `compact` Docker target to select it. The build uses `-C link-arg=-fuse-ld=lld -C link-arg=-Wl,--icf=safe,--pack-dyn-relocs=relr`, size optimization level `z`, fat LTO, one codegen unit, symbol stripping and panic unwind. Frontend and Matching run as separate processes through `cadence-server-real`. History and Worker also run separately through the other two hardlinked launch names.

The installed ELF budget is **35,578,183 bytes**. Download size is measured independently using a tool-free archive containing only the three launch names, with `tar --mtime=@0 --owner=0 --group=0` and `xz -T1 -6`.

| Profile | Unique installed ELF bytes | Tool-free tar.xz bytes |
| --- | ---: | ---: |
| Prior compact with MongoDB, default linker | 65,093,488 | 18,999,852 |
| Prior MongoDB-free compact, default linker | 59,853,936 | 17,493,844 |
| Prior compact with MongoDB, lld safe ICF + RELR | 62,069,392 | 18,842,836 |
| Combined MongoDB-free compact, lld safe ICF + RELR | Pending | Pending |
| SQLite-only startup, lld safe ICF + RELR | Pending | Pending |

[Prior compact baseline](https://github.com/auenkr/cadence-rust/actions/runs/48479857731) · [Prior MongoDB-free package](https://github.com/auenkr/cadence-rust/actions/runs/48482094917) · [Prior MongoDB-free workspace](https://github.com/auenkr/cadence-rust/actions/runs/48482102598) · [Prior linker comparison](https://github.com/auenkr/cadence-rust/actions/runs/48482400206)

## Hosted runs

| Run | Source SHA | Scope | Conclusion |
| --- | --- | --- | --- |
| [48486994314](https://github.com/auenkr/cadence-rust/actions/runs/48486994314) | `da97f8500a0b45c76318eed2692212b047e9e460` | Combined package, MySQL image SDK, native SQLite recovery | In progress |
| [48486997455](https://github.com/auenkr/cadence-rust/actions/runs/48486997455) | `da97f8500a0b45c76318eed2692212b047e9e460` | Default workspace, fresh uncached target | Success. Formatting, Clippy and 4,093 tests passed, 45 ignored. |
| [48487412274](https://github.com/auenkr/cadence-rust/actions/runs/48487412274) | `ab6695376db7982a0f694e7c981903e9785694c2` | SQLite-only startup package, unsupported backend checks, native SQLite recovery | In progress |
| [48487427321](https://github.com/auenkr/cadence-rust/actions/runs/48487427321) | `ab6695376db7982a0f694e7c981903e9785694c2` | SQLite-only branch default workspace, fresh uncached target | In progress |

The first combined package submission, [48486909129](https://github.com/auenkr/cadence-rust/actions/runs/48486909129) at `4ae27bb9e3d39999c28ae010350bf591bfab4485`, failed workflow validation before a job started. Moving archive path resolution to the runner step fixed the workflow. The corresponding [workspace run 48486920814](https://github.com/auenkr/cadence-rust/actions/runs/48486920814) was cancelled in favor of validation at the updated source SHA.

Each package job builds from scratch on GitHub's standard `ubuntu-latest` runner in the public repository. It verifies the hard links, image ELF SHA256, static PIE metadata, nonempty RELR and unwind/exception sections, and hashes the tool-free archive. The combined MySQL image smoke checks the executables of the four running Rust processes through `/proc` and uses the existing TChannel Go SDK echo driver. The following native Ubuntu job downloads the archive built in the same run. It verifies both hashes, installs the pinned Go SQLite schema, and starts all four Rust services using the three launch names. It uses the pinned signal-counter SDK sample and the restart procedure from [48485247088](https://github.com/auenkr/cadence-rust/actions/runs/48485247088). After recording a pending signal, the harness sends SIGKILL to all four Rust processes, preserves both database inodes, checks WAL journal mode before and after restart, and checks the running ELF SHA256 in both phases. The existing run must make another decision and all 20 fresh TChannel echo workflows must pass.

The SQLite-only experiment lives on `t3/compact-sqlite-only`. It keeps the same build profiles and linker flags and selects `COMPACT_FEATURES=sqlite-only-startup`. Compile-time guards remove non-SQLite branches from the shared Matching persistence and semaphore constructors so fat LTO can discard code that becomes unreachable. Driver packages still appear in the Cargo dependency graph. The runtime guard rejects selected non-SQLite default or visibility stores, advanced visibility and DynamoDB overrides. The hosted negative checks run Cassandra, MySQL and PostgreSQL configurations through each role's normal startup path.
