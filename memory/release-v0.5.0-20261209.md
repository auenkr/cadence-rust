# Release v0.5.0 (2026-12-09)

Source: `15702a33c31865107b42677e6598b825462061b8`.
Go submodule: `1942827eba428917911824b8b701d0ff9861fb73`.
[Release](https://github.com/auenkr/cadence-rust/releases/tag/v0.5.0) · [v0.4.0 comparison](https://github.com/auenkr/cadence-rust/compare/v0.4.0...v0.5.0)

The images package Rust Frontend, Matching, standalone History, and Worker
with the pinned Go CLI and schema tools. The release build adds DynamoDB
features for all three Rust binaries. It uses Cargo's optimized release profile with LTO disabled and 16 codegen units.
MySQL still uses the existing auto-setup path. MongoDB and DynamoDB
deployments use custom service configuration with legacy auto-setup disabled.
The packaged SDK smoke drives the same all-in-one image later pushed to
Docker Hub. The per-service images are derived from the same verified
Rust base and set their service through `SERVICES`.

## Hosted validation

| Lane | Exact head | Run | Conclusion |
| --- | --- | --- | --- |
| Formatting, Clippy then workspace tests in a fresh uncached target | `15702a33c31865107b42677e6598b825462061b8` | [48256159853](https://github.com/auenkr/cadence-rust/actions/runs/48256159853) | Success |
| Packaged MySQL and DynamoDB Local SDK smoke, followed by Docker Hub publish | `15702a33c31865107b42677e6598b825462061b8` | [48256159798](https://github.com/auenkr/cadence-rust/actions/runs/48256159798) | Success |
| DynamoDB Local restart fixtures, including cross-cluster History queue index | `b2364d5b1336e4bd4079284a46a9de634fb2d997` | [48229551543](https://github.com/auenkr/cadence-rust/actions/runs/48229551543) | Success |
| DynamoDB Go SDK restart | `20526378fb95c2f103e9e6bf55c7a9e6f83e3ffd` | [48227317293](https://github.com/auenkr/cadence-rust/actions/runs/48227317293) | Success |
| Planned failover between healthy Rust clusters on DynamoDB Local | `b2364d5b1336e4bd4079284a46a9de634fb2d997` | [48229551693](https://github.com/auenkr/cadence-rust/actions/runs/48229551693) | Success |
| MongoDB Go SDK restart | `e15bb8de64cb5761d781819271bbe608c1a5fbe0` | [48212357289](https://github.com/auenkr/cadence-rust/actions/runs/48212357289) | Success |
| Cassandra guarded purge and legacy fallback | `38fe72d959404161522d274d0465c12318826b54` | [48197875052](https://github.com/auenkr/cadence-rust/actions/runs/48197875052) | Success |

The workspace and packaging runs were dispatched while `master` resolved
to the release source above. Both run records were checked against that
full SHA. Docker Hub publish was
dispatched with `tag=v0.5.0`, `namespace=auenkr`, and `push_latest=false`.

The first publish attempt [48244309689](https://github.com/auenkr/cadence-rust/actions/runs/48244309689)
on `40bb4b185f158a22bb24c2368b8c59691b63a454` built and verified the three feature-enabled binaries.
MySQL registered and described the smoke domain. The harness then called
`docker top` without the PID field required by the Docker daemon, so the
process check failed before the SDK run or registry push. The retry added
the required PID column and enabled shell pipe failure propagation for binary
checksum checks. The optimized image build uses LTO off to fit cold linking
and both smoke cases into the standard runner's job deadline.

## Released image and binary identity

The Linux amd64 image manifests were read from Docker Hub and matched
the publish log. Each config reports the tested release revision and
the intended `SERVICES` selector. The existing Docker Hub alias digests
matched their pre-release values. GitHub lists this release as latest,
and the remote annotated tag peels to the tested release commit.

| Docker Hub image | Manifest digest |
| --- | --- |
| `auenkr/cadence-rust-frontend:v0.5.0` | `sha256:be4e4fd377b8c6282071ec6a56ad884ece54aecb4636be9be8c322a20a58e5e8` |
| `auenkr/cadence-rust-matching:v0.5.0` | `sha256:2a60b88e9393b9f18118d795af1391d56021d4ff8161691a4187f7f7cc8836d8` |
| `auenkr/cadence-rust-history:v0.5.0` | `sha256:221c22f6a947127736dfdef72438e212d81adc349861c56aa339f2dca74e25b0` |
| `auenkr/cadence-rust-worker:v0.5.0` | `sha256:2ff89dde9be45d71f8a24c8573c0ca04483917243aa5b4e249c282cbce4c1769` |
| `auenkr/server:v0.5.0-auto-setup` | `sha256:468bec75e8f77da46b9ac565a495b2b6d32f08e8949a647ac6a5136a6f60d4c8` |

The three installed executables passed the in-image SHA-256 check before
the packaged MySQL and DynamoDB Local Go SDK smoke. Each backend passed
echo workflow and returned payload verification. The retry built the
Rust release image in 30 minutes and 3 seconds, and the SDK smoke
completed in 62 seconds.

| Rust binary | SHA-256 |
| --- | --- |
| `cadence-server` | `34f739b81d22ea61457673bc9e7cc7c6955e1d1cf861ed0467a60bf31cc303d9` |
| `cadence-history` | `2b73ba69ce48a175abb8f17cd41cb5dda6b1307c00c7133f9e521bdd10730e2e` |
| `cadence-worker` | `828817aa470466739a20cd5f70b75b51016a1f02e1494b98cb4b4954b0045cab` |

## Frozen benchmark

The attached report measures source `4c1c0b72405e9671200f344235df800824bad0fe`.
The three paired runs completed 33,000 workflows per arm with zero errors.
The two c64 runner lanes measured 2.86–3.36× median paired throughput
versus Go. At c16, the peak observed Rust median was 77.07 workflows/s.
Fresh c1 p95 was 100.4 ms Rust and 77.7 ms Go. The release source adds
the DynamoDB-only cross-cluster index and release image wiring after that
frozen measurement. [Detailed evidence](evidence/frozen-benchmark-20261209.md) · [HTML report](https://github.com/auenkr/cadence-rust/releases/download/v0.5.0/benchmark-report-frozen-20261209.html)

The downloaded release asset matched the tagged HTML byte for byte.
HTML SHA256 `1282eda747a3f0eb67be877781de67af92fd327a4d26eddab1039b06620a7746`.

[Operational scope](deferred-scope.md) · [Cassandra rollout](cassandra-purge-20261209.md) · [DynamoDB rollout](evidence/dynamodb-large-record-integration-20261209.md) · [Cross-cluster rollout](evidence/dynamodb-cross-cluster-integration-20261209.md)

## Upstream Go scan scope

The upstream Go root and nested-module source scans reported findings in
the pinned Go tree. The nested scan reported GO-2026-6974 and GO-2026-6505
as reachable from upstream `cmd/server`. The v0.5.0 images ship Rust
server processes and selected Go tools. The audit covers upstream source and module graphs plus a CI build of
the upstream Go server. The released Rust and Go tool binaries were
outside the binary scan scope.
[Audit report](evidence/upstream-go-govulncheck-20261209.md) · [Root scan](https://github.com/auenkr/cadence-rust/actions/runs/48253915095) · [Nested scan](https://github.com/auenkr/cadence-rust/actions/runs/48254976725)

## Rust Cargo.lock audit

The hosted audit of the exact release lockfile reported 20 advisory
matches and 8 warnings. High-severity matches include RUSTSEC-2026-0505
(`hickory-proto`) and RUSTSEC-2026-0514 (`hickory-resolver`). This
lockfile audit does not establish runtime reachability or image contents.
[Audit evidence](evidence/rust-release-cargo-audit-48258146862/README.md) · [Hosted run](https://github.com/auenkr/cadence-rust/actions/runs/48258146862)
