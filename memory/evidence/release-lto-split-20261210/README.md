# Full-feature distribution LTO comparison

[GitHub Actions run 48478297717](https://github.com/auenkr/cadence-rust/actions/runs/48478297717)
passed at `a3c56160c0db890538d87f3d3b38a3fc3b811dba`. Both jobs built a
Linux amd64 distribution on fresh standard Ubuntu runners. They used
the same Rust source tree and lockfile, 16 codegen units, DynamoDB support
in Frontend/Matching, History and Worker, and stripping for the Rust
binaries and bundled tools. The four bundled tool hashes match across
both builds. The tool source was the pinned v0.5.1 image.
[Workflow at the measured head](https://github.com/auenkr/cadence-rust/blob/a3c56160c0db890538d87f3d3b38a3fc3b811dba/.github/workflows/release-lto-size.yml)

| Metric | LTO off | ThinLTO | ThinLTO difference |
| --- | ---: | ---: | ---: |
| Frontend/Matching ELF bytes | 126,091,256 | 132,800,272 | +6,709,016 |
| History ELF bytes | 131,982,456 | 139,379,856 | +7,397,400 |
| Worker ELF bytes | 97,662,680 | 101,029,584 | +3,366,904 |
| Total Rust ELF bytes | 355,736,392 | 373,209,712 | +17,473,320 (+4.9%) |
| Rust-only tar.gz bytes | 127,599,630 | 133,750,534 | +6,150,904 (+4.8%) |
| Full compressed OCI layer bytes | 196,565,252 | 202,477,214 | +5,911,962 (+3.0%) |
| Observed image build step | 30m 46s | 54m 50s | +24m 04s |

Both jobs verified the three embedded Rust SHA-256 checksums and passed
the packaged Go SDK echo smoke on MySQL and DynamoDB Local. The gate
checked that all four Rust services were running and recorded one
successful measured workflow with zero failures per backend per job.
The jobs ran on separate hosted runners. Runtime throughput, latency,
recovery, and a full workspace test gate were outside the split run's scope.

The rest of the publish build settings match the LTO-off control. For
package size, the measurements support keeping `RELEASE_LTO=off`. The
published package still needs its own release checks.
[Docker Hub publish workflow](https://github.com/auenkr/cadence-rust/blob/master/.github/workflows/docker-hub-publish.yml)

The workflow measured the Rust archive with
`tar --mtime=@0 --owner=0 --group=0 -cf - cadence-server-real cadence-history cadence-worker | gzip -n -9`.
The OCI figure sums the compressed layer sizes from a local Skopeo
export of the full auto-setup image. Both sums were recomputed from the
archived manifests. The [published tar.xz control](../compact-package-baseline-20261210/)
uses xz compression and the original published binaries.

Both downloaded evidence ZIP SHA-256 values matched GitHub's artifact records.

| Variant | Evidence ZIP | Verified ZIP SHA-256 |
| --- | --- | --- |
| Off | [16370283693](https://github.com/auenkr/cadence-rust/actions/runs/48478297717/artifacts/16370283693) | `f02a3a43a4d5002ef2151a68b9eabc7bfecca0aa922fba6d4dbe9af7d28c2401` |
| Thin | [16373200312](https://github.com/auenkr/cadence-rust/actions/runs/48478297717/artifacts/16373200312) | `a9a02a904cbdd1e98aa534605494f56c219811b7ad40be7eec9d17378ffded77` |
