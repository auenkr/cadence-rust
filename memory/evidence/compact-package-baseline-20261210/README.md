# Published v0.5.1 Rust package size control

[GitHub Actions run 48480880233](https://github.com/auenkr/cadence-rust/actions/runs/48480880233)
passed on standard Ubuntu at head `5a5f5d3f52754c003a48d37f2ab23ea007851dd1`.
[Artifact 16370089906](https://github.com/auenkr/cadence-rust/actions/runs/48480880233/artifacts/16370089906)
has ZIP SHA-256 `d238495d7b2bda70867b06f6eafefef1fae35f8e0da96def11e87cb1a08a2637`
as reported by GitHub. The committed size and checksum files match the
downloaded artifact. Its published checksums match `original.sha256`.

The workflow pulled Linux amd64
`docker.io/auenkr/server@sha256:106103bd60f616e23cdd865155dc95ca07e31b98ad0563e228439b8a31daf6a5`
and verified the image revision `a66533a4959aaade2a209ef8a8789b04c36be6a8`
and all three published Rust ELF checksums. It measured the same binaries
before and after GNU `strip --strip-all`. Both package measurements use
`tar --mtime=@0 --owner=0 --group=0 -cf - cadence-server-real cadence-history cadence-worker | xz -T1 -6`.

| Variant | Installed ELF bytes | Rust-only tar.xz bytes |
| --- | ---: | ---: |
| Published | 506,715,080 | 95,637,812 |
| Stripped | 355,732,296 | 83,272,260 |
| Reduction | 29.8% | 12.9% |

These figures cover the three Rust executables. The size control verifies
the published files and measures stripping. Packaged SDK qualification
is documented in the [release footprint evidence](../release-footprint-20261210.md).
