# Full-feature distribution LTO comparison

[GitHub Actions run 48478297717](https://github.com/auenkr/cadence-rust/actions/runs/48478297717)
at `a3c56160c0db890538d87f3d3b38a3fc3b811dba` builds one Linux amd64
distribution per standard Ubuntu runner. Both jobs use 16 codegen units,
enable DynamoDB in Frontend/Matching, History and Worker, and strip the
Rust binaries and bundled tools. They use the same pinned v0.5.1 image
as the source of the tools. The build argument under comparison is
`RELEASE_LTO`. The control was built in 30m 46s.

| Variant | Frontend/Matching bytes | History bytes | Worker bytes | Total Rust ELF bytes | Rust-only tar.gz bytes | Full compressed local OCI layer bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Off | 126,091,256 | 131,982,456 | 97,662,680 | 355,736,392 | 127,599,630 | 196,565,252 |

The off variant passed the packaged Go SDK echo smoke on MySQL and DynamoDB
Local, with all four Rust services present and one successful measured
workflow per backend. All three packaged Rust checksums matched the image
manifest file. The ThinLTO job was still building when this row was recorded.

The workflow measures the Rust package with
`tar --mtime=@0 --owner=0 --group=0 -cf - cadence-server-real cadence-history cadence-worker | gzip -n -9`.
It sums the compressed layer sizes from a local Skopeo export of the full
auto-setup image. These layer bytes describe the exported image. The Rust
tar.gz uses a different codec from the [published tar.xz control](../compact-package-baseline-20261210/).

[Off job](https://github.com/auenkr/cadence-rust/actions/runs/48478297717/job/148919200143)
· [Off artifact](https://github.com/auenkr/cadence-rust/actions/runs/48478297717/artifacts/16370283693) at
ZIP SHA-256 `f02a3a43a4d5002ef2151a68b9eabc7bfecca0aa922fba6d4dbe9af7d28c2401`,
verified against the GitHub artifact record.
