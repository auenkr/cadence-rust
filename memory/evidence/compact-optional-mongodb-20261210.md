# Optional MongoDB compact executable, Linux amd64

The experiment branches from `5609836e6d2b11c6fdf6a1c39e01b572160e96ee`
on `t3/compact-optional-mongodb`. The budget is **35,578,183 bytes**
(33.93 MiB) for the installed Rust ELF. The stripped all-role control
was **355,736,392 bytes** across three Rust ELFs and **127,484,144 bytes**
as a Rust-only tar.gz. The compact tar.xz uses a different compression
format and counts only toward download size. The control's features include
MongoDB and DynamoDB, and its release profile and executable layout differ.
[Full stripped control](release-footprint-20261210.md#same-source-full-feature-release-result)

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
| [Initial compact package](https://github.com/auenkr/cadence-rust/actions/runs/48481312773) | `78e4056efb08e9f5f42d9094ab05c0bb2f12eab6` | Running |
| [Initial fresh workspace](https://github.com/auenkr/cadence-rust/actions/runs/48481323407) | `78e4056efb08e9f5f42d9094ab05c0bb2f12eab6` | Formatting failed before Clippy or tests |
| [Compact package](https://github.com/auenkr/cadence-rust/actions/runs/48482094917) | `9fd7d7ef0bf8aa98066c956fe6211c46958558e3` | Running |
| [Fresh default-feature workspace](https://github.com/auenkr/cadence-rust/actions/runs/48482102598) | `9fd7d7ef0bf8aa98066c956fe6211c46958558e3` | Running |

The compact job checks installed hard-link inode identity, embedded SHA-256
checksums, launch-name help, the packaged MySQL SDK workflow, the Cargo
dependency graph, and rejection of MongoDB for the configured roles.
The workspace job starts with a fresh uncached target and runs Clippy before
workspace tests. Both use public `ubuntu-latest` GitHub Actions runners.
