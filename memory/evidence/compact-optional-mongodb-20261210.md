# Optional MongoDB compact executable, Linux amd64

The experiment branches from `5609836e6d2b11c6fdf6a1c39e01b572160e96ee`
on `t3/compact-optional-mongodb`. The budget is **35,578,183 bytes**
(33.93 MiB) for the installed Rust ELF. The stripped all-role control
was **355,736,392 bytes** across three Rust ELFs and **127,484,144 bytes**
as a Rust-only tar.gz. The compact tar.xz uses a different compression
format and counts only toward download size. The control's features include
MongoDB and DynamoDB, and its release profile and executable layout differ.
[Full stripped control](release-footprint-20261210.md#same-source-full-feature-release-result)

The same compact profile with MongoDB enabled and DynamoDB excluded
produced a **65,093,488-byte** installed ELF and an **18,999,852-byte**
tar.xz. The packaged MySQL SDK smoke passed. Its ELF SHA-256 was
`f72d88dae520f5ca1e9994a5e94e4f7e01383d86fe1256eb435acba3428a1c6f` and
the archive SHA-256 was
`5b0df3689c7e0256c2b31a74c52e9798e197e8bc206e8df34ff301f320e3ab0d`.
[Compact control run](https://github.com/auenkr/cadence-rust/actions/runs/48479857731)

## Build and capability

The compact Docker target uses
`cargo build --locked --release -p cadence-server --no-default-features --features compact-roles`
with size optimization level `z`, fat LTO, one codegen unit, symbol stripping
and panic unwinding. A single installed ELF has hard-linked History and Worker
launch names. The package smoke verifies four separate Rust processes
and exercises the packaged MySQL image with the existing Go SDK.
The MySQL path uses the existing SQL persistence and schema.

The compact target omits the MongoDB and DynamoDB drivers. It rejects a
selected MongoDB default, basic visibility, advanced visibility, or dynamic
configuration datastore with a disabled-backend error. The ordinary Cargo
build enables MongoDB by default. PostgreSQL and Cassandra remain in the
compact build. The compact package gate covers MySQL.

## Hosted validation

| Run | Source SHA | Result |
| --- | --- | --- |
| [Initial compact package](https://github.com/auenkr/cadence-rust/actions/runs/48481312773) | `78e4056efb08e9f5f42d9094ab05c0bb2f12eab6` | Passed package checks, MySQL SDK smoke and disabled-backend test |
| [Initial fresh workspace](https://github.com/auenkr/cadence-rust/actions/runs/48481323407) | `78e4056efb08e9f5f42d9094ab05c0bb2f12eab6` | Formatting failed before Clippy or tests |
| [Compact package](https://github.com/auenkr/cadence-rust/actions/runs/48482094917) | `9fd7d7ef0bf8aa98066c956fe6211c46958558e3` | Passed package checks, MySQL SDK smoke and disabled-backend test. Exceeded the installed ELF budget. |
| [Fresh default-feature workspace](https://github.com/auenkr/cadence-rust/actions/runs/48482102598) | `9fd7d7ef0bf8aa98066c956fe6211c46958558e3` | Passed formatting, Clippy and workspace tests (4,092 passed, 45 ignored) |

The compact job checks installed hard-link inode identity, embedded SHA-256
checksums, launch-name help, the packaged MySQL SDK workflow, the Cargo
dependency graph, and rejection of MongoDB for the configured roles.
The workspace job starts with a fresh uncached target and runs Clippy before
workspace tests. Both use public `ubuntu-latest` GitHub Actions runners.

## Initial measurement

The initial MongoDB-free package installed a **59,853,936-byte ELF**
(57.08 MiB). This exceeded the installed-size budget by **24,275,753
bytes** and saved **5,239,552 bytes** against the MongoDB-enabled compact
control. The deterministic tool-free archive was **17,498,108 bytes**
(16.69 MiB). The installed hard links and three embedded checksums passed.
The MySQL smoke saw Frontend, Matching, History, and Worker as separate
Rust processes. The existing Go SDK completed its echo workflow.

- ELF SHA-256 `13667661c872b8302dee8fdb0038c0c79497ac3b7fa52b9a6ef4ce2a8e6a5d5e`
- Archive SHA-256 `e0576d46e86efd05b7df6ec1c382834709c5bf7db013487dfe0e46108a80bb0f`
- [Initial run evidence](https://github.com/auenkr/cadence-rust/actions/runs/48481312773/artifacts/16371663213)

## Final measurement

| Metric | Bytes | MiB |
| --- | ---: | ---: |
| Full stripped control, total installed Rust ELFs | 355,736,392 | 339.26 |
| MongoDB-enabled compact control, installed Rust ELF | 65,093,488 | 62.08 |
| MongoDB-free compact candidate, installed Rust ELF | 59,853,936 | 57.08 |
| Installed Rust ELF budget | 35,578,183 | 33.93 |
| MongoDB-free compact candidate, tool-free tar.xz | 17,493,844 | 16.68 |

The final installed ELF was **83.17% smaller** than the full stripped control
and **8.05% smaller** than the MongoDB-enabled compact control. It exceeded
the target by **24,275,753 bytes** (23.15 MiB). The package passed the
installed hard-link, checksum and CLI checks. The Go SDK echo smoke
succeeded with all four Rust service processes. The Cargo graph excluded
MongoDB, and the disabled-backend test passed for all four datastore roles.

- ELF SHA-256 `7ffd98e703c16d9a0b1006deba6956e3b1e2153d241720b985219a407afb7e6c`
- Archive SHA-256 `3a35bf1be4cd005afc70fc46b3ca71c59af42b69fe773b222030c9e94aab1477`
- [Final package evidence](https://github.com/auenkr/cadence-rust/actions/runs/48482094917/artifacts/16373265171)
- [Final tool-free archive](https://github.com/auenkr/cadence-rust/actions/runs/48482094917/artifacts/16372152381)
