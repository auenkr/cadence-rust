# Compact MongoDB-free Cadence with RELR

The opt-in Linux amd64 experiment composes the MongoDB-free compact configuration from `9fd7d7ef0bf8aa98066c956fe6211c46958558e3` with the lld safe identical code folding and packed relative relocations configuration from `8190209fb2b4c194e730f64726f46feb70f5d2af`. Set `COMPACT_LLD_RELR=1` on the `compact` Docker target to select it. The build uses `-C link-arg=-fuse-ld=lld -C link-arg=-Wl,--icf=safe,--pack-dyn-relocs=relr`, size optimization level `z`, fat LTO, one codegen unit, symbol stripping and panic unwind. Frontend and Matching run as separate processes through `cadence-server-real`. History and Worker also run separately through the other two hardlinked launch names.

The installed ELF budget is **35,578,183 bytes**. Download size is measured independently using a tool-free archive containing only the three launch names, with `tar --mtime=@0 --owner=0 --group=0` and `xz -T1 -6`.

| Profile | Unique installed ELF bytes | Tool-free tar.xz bytes |
| --- | ---: | ---: |
| Prior compact with MongoDB, default linker | 65,093,488 | 18,999,852 |
| Prior MongoDB-free compact, default linker | 59,853,936 | 17,493,844 |
| Prior compact with MongoDB, lld safe ICF + RELR | 62,069,392 | 18,842,836 |
| Combined MongoDB-free compact, lld safe ICF + RELR | **56,891,280** | **17,338,204** |
| SQLite-only startup, lld safe ICF + RELR | **54,466,192** | **16,646,748** |

[Prior compact baseline](https://github.com/auenkr/cadence-rust/actions/runs/48479857731) · [Prior MongoDB-free package](https://github.com/auenkr/cadence-rust/actions/runs/48482094917) · [Prior MongoDB-free workspace](https://github.com/auenkr/cadence-rust/actions/runs/48482102598) · [Prior linker comparison](https://github.com/auenkr/cadence-rust/actions/runs/48482400206)

## Hosted runs

| Run | Source SHA | Scope | Conclusion |
| --- | --- | --- | --- |
| [48486994314](https://github.com/auenkr/cadence-rust/actions/runs/48486994314) | `da97f8500a0b45c76318eed2692212b047e9e460` | Combined package, MySQL image SDK, native SQLite recovery | Success. Package, MySQL and native SQLite recovery passed. |
| [48486997455](https://github.com/auenkr/cadence-rust/actions/runs/48486997455) | `da97f8500a0b45c76318eed2692212b047e9e460` | Default workspace, fresh uncached target | Success. Formatting and Clippy passed. Workspace tests recorded 4,092 passed and 45 ignored; a separate Worker SQL regression passed. |
| [48487412274](https://github.com/auenkr/cadence-rust/actions/runs/48487412274) | `ab6695376db7982a0f694e7c981903e9785694c2` | SQLite-only startup package, unsupported backend checks, native SQLite recovery | Success. Package, 12 unsupported-backend checks and native SQLite recovery passed. |
| [48487427321](https://github.com/auenkr/cadence-rust/actions/runs/48487427321) | `ab6695376db7982a0f694e7c981903e9785694c2` | SQLite-only branch default workspace, fresh uncached target | Success. Formatting and Clippy passed. Workspace tests recorded 4,092 passed and 45 ignored; a separate Worker SQL regression passed. |

The first combined package submission, [48486909129](https://github.com/auenkr/cadence-rust/actions/runs/48486909129) at `4ae27bb9e3d39999c28ae010350bf591bfab4485`, failed workflow validation before a job started. Moving archive path resolution to the runner step fixed the workflow. The corresponding [workspace run 48486920814](https://github.com/auenkr/cadence-rust/actions/runs/48486920814) was cancelled in favor of validation at the updated source SHA.

Each package job builds from scratch on GitHub's standard `ubuntu-latest` runner in the public repository. It verifies the hard links, image ELF SHA256, static PIE metadata, nonempty RELR and unwind/exception sections, and hashes the tool-free archive. The combined MySQL image smoke checks the executables of the four running Rust processes through `/proc` and uses the existing TChannel Go SDK echo driver. The following native Ubuntu job downloads the archive built in the same run. It verifies both hashes, installs the pinned Go SQLite schema, and starts all four Rust services using the three launch names. It uses the pinned signal-counter SDK sample and the restart procedure from [48485247088](https://github.com/auenkr/cadence-rust/actions/runs/48485247088). After recording a pending signal, the harness sends SIGKILL to all four Rust processes, preserves both database inodes, checks WAL journal mode before and after restart, and checks the running ELF SHA256 in both phases. The existing run must make another decision and all 20 fresh TChannel echo workflows must pass.

The SQLite-only experiment lives on `t3/compact-sqlite-only`. It keeps the same build profiles and linker flags and selects `COMPACT_FEATURES=sqlite-only-startup`. Compile-time guards remove non-SQLite branches from the shared Matching persistence and semaphore constructors so fat LTO can discard code that becomes unreachable. Driver packages still appear in the Cargo dependency graph. The runtime guard rejects selected non-SQLite default or visibility stores, advanced visibility and DynamoDB overrides. The hosted negative checks run Cassandra, MySQL and PostgreSQL configurations through each role's normal startup path.

## Combined package result

The combined ELF saved **2,962,656 installed bytes** and **155,640 archive bytes** against the prior MongoDB-free compact package. It exceeds the installed budget by **21,313,097 bytes**. The image confirmed one inode across the three launch names, identical embedded SHA256 values and successful `--help` for all three names. lld 22.1.3 produced a static PIE with no ELF interpreter or needed libraries, a 45,192-byte `.relr.dyn` section, a 6,067,088-byte `.eh_frame` section and a 2,570,348-byte `.gcc_except_table` section. The MySQL smoke verified all four running process hashes against the installed ELF and recorded one warmup and one measured TChannel SDK echo workflow with zero errors.

- ELF SHA256 `587eaef1a8d6c13bcb21d81d335723e761b345f589c12d2aaa54180f1177fb0e`
- Archive SHA256 `64d536acafad536185d055394f8cb0cc78ad6d57f522a235e60b28d85128806d`
- [Package evidence](https://github.com/auenkr/cadence-rust/actions/runs/48486994314/artifacts/16374506963) · [Tool-free archive](https://github.com/auenkr/cadence-rust/actions/runs/48486994314/artifacts/16375045777) · [Fresh workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48486997455/artifacts/16374381206)

## Combined native Ubuntu result

The workflow verified the downloaded archive SHA256 and all three extracted hard links. The pinned signal-counter workflow `signal_counter_52ac4fe8-5280-41f1-934a-ce043cb06544`, run `d4ffe991-135b-4ec8-a8cb-7bc06cf06831`, advanced from one to two completed decisions after all four processes were killed and restarted. Both databases reported `journal_mode=wal` before and after the restart and retained their inodes. All eight running executable hashes matched the archive ELF. The TChannel SDK then completed five warmups and 20 measured echo workflows with zero errors. [Restart evidence](https://github.com/auenkr/cadence-rust/actions/runs/48486994314/artifacts/16375161582)

## Independent SQLite-only package result

The SQLite-only startup profile removed another **2,425,088 installed bytes** and **691,456 archive bytes** relative to the combined package. Both builds used the same Rust image digest `18f976945a72e7862f00f6aa3b3c96e4abb0db4316dbb098498b0eb1b936c915` and lld 22.1.3. The SQLite-only ELF is **18,888,009 bytes** over the installed budget. It retains static PIE, a 44,624-byte `.relr.dyn`, a 5,811,152-byte `.eh_frame`, a 2,390,840-byte `.gcc_except_table` and the three hardlinked launch names.

- ELF SHA256 `800d924c2b8bcb352a737c78f737fd2703b852b4c2c4dcd30f6a4040cdbfbe6d`
- Archive SHA256 `186c097059e50e3c1b5130f096a0612f083f00bdc82bc097886111d31cead766`
- [Package evidence](https://github.com/auenkr/cadence-rust/actions/runs/48487412274/artifacts/16374971313) · [Tool-free archive](https://github.com/auenkr/cadence-rust/actions/runs/48487412274/artifacts/16373548500) · [Fresh workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48487427321/artifacts/16375035762)

Every service rejected Cassandra, MySQL and PostgreSQL through its normal startup command. Each launch exited with status 1 and named the unsupported backend. The native SQLite test verified the archive and all eight running ELF hashes across the two phases, preserved both database inodes and observed WAL mode before and after SIGKILL. Signal-counter workflow `signal_counter_ea39ad05-1753-4dc9-9634-74379546ef0e`, run `1cb7e5dd-8034-4fde-a265-b86c472b8aa8`, advanced from one to two completed decisions. The fresh TChannel SDK echo workload completed five warmups and 20 measured workflows with zero errors. [Native SQLite and backend rejection evidence](https://github.com/auenkr/cadence-rust/actions/runs/48487412274/artifacts/16375200873)

To repeat the exact hosted package workflows and their native recovery jobs, rerun the corresponding source revisions on GitHub Actions.

```sh
gh run rerun 48486994314 --repo auenkr/cadence-rust
gh run rerun 48487412274 --repo auenkr/cadence-rust
```
