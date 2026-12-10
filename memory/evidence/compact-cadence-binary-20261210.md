# Compact Cadence executable qualification

The opt-in Linux amd64 build uses one Rust executable with three launch
names. `cadence-server-real` starts Frontend or Matching using the existing
service flag. `cadence-history` and `cadence-worker` select their original
launchers by executable name. The all-in-one image still starts four
processes. The compact build uses size optimization, fat LTO, one codegen
unit, symbol stripping, and jemalloc. The compact CI gate covers MySQL.
DynamoDB is disabled for this target. The standard full-feature package
uses the default Docker target and retains DynamoDB.

## Hosted results

The [compact build and MySQL SDK smoke](https://github.com/auenkr/cadence-rust/actions/runs/48479857731)
passed at `5609836e6d2b11c6fdf6a1c39e01b572160e96ee` on standard Ubuntu.
All three packaged launcher names resolved to one inode, passed their
embedded checksum checks, and returned help successfully. The SDK
smoke registered and described a domain and completed its measured echo
workflow after one warmup, with zero failures. The process listing showed
History under `cadence-history`, Matching and Frontend under separate
`cadence-server-real` processes, and Worker under `cadence-worker`.
The gate exercised the auto-setup image and archived the same executable
copied out of that image.

[Fresh workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48480430067)
passed at the same source SHA. The hosted run selected its dedicated
uncached target and passed formatting, workspace clippy, workspace
tests, and the enabled compatibility gates.

| Measurement | Bytes | MiB |
| --- | ---: | ---: |
| Raw shared Rust executable | 65,093,488 | 62.08 |
| Tool-free Rust `tar.xz` | 18,999,852 | 18.12 |
| Stripped full-feature raw reference | 355,736,392 | 339.26 |
| One tenth of the stripped full-feature raw reference | 35,573,639 | 33.93 |

The compact raw file is 81.70% smaller than the recorded full-feature raw
reference, a 5.47× reduction. It is 28.15 MiB above the 10× raw target.
The 339.26 MiB reference comes from a paired same-source full-control
and stripped build at `0eb6aff4cde63b9a6478ea4b8e42b7b96aef2ae8`.
The compact build uses a later source revision and a different feature
set and profile. [Full-reference measurements](release-footprint-20261210.md#same-source-full-feature-release-result)

| File | SHA-256 |
| --- | --- |
| Shared Rust executable | `f72d88dae520f5ca1e9994a5e94e4f7e01383d86fe1256eb435acba3428a1c6f` |
| Tool-free `tar.xz` | `5b0df3689c7e0256c2b31a74c52e9798e197e8bc206e8df34ff301f320e3ab0d` |
| GitHub Actions ZIP containing the `tar.xz` | `7b060b6ba4b393fec1066fdbd1de5ded8e39f316a31a5319650c53551630c467` |

The Actions artifact has three-day retention. [Download the artifact](https://github.com/auenkr/cadence-rust/actions/runs/48479857731/artifacts/16371431702)

The small hosted records are preserved here.
[Archive listing](compact-cadence-binary-20261210/archive.txt)
· [SHA-256 records](compact-cadence-binary-20261210/binaries.sha256)
· [Packaged launcher checks](compact-cadence-binary-20261210/checks.txt)
· [Packaged SDK smoke checks](compact-cadence-binary-20261210/smoke-checks.txt)
· [Byte counts](compact-cadence-binary-20261210/sizes.txt)
· [Source and lockfile](compact-cadence-binary-20261210/source.txt)

## Reproduction

Push the candidate to `t3/compact-cadence-binary` for the
`compact-cadence-binary.yml` Docker build and packaged smoke. Dispatch
fresh workspace CI on the same commit.

```bash
gh workflow run rust-ci.yml --repo auenkr/cadence-rust \
  --ref t3/compact-cadence-binary -f clean_target=true
```

The compact workflow builds the auto-setup image from the compact Docker
target and runs the existing Go SDK echo workflow with MySQL. The
container includes CLI and schema setup tools. Its separate `tar.xz`
contains the Rust executable and two hard links for role selection. The
archive uses XZ level 6 and normalized tar timestamps and ownership.
