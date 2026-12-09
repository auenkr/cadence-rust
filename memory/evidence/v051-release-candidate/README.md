# v0.5.1 release candidate

Candidate source `a66533a4959aaade2a209ef8a8789b04c36be6a8` has Rust tree `37bd4dac437960a58e88866b9218adfe3d683a56`, Go submodule `1942827eba428917911824b8b701d0ff9861fb73`, and `rust/Cargo.lock` SHA-256 `9ff76d07d437c47950871514c09fa9cc8146b0ccc0f9dad9d62f968a4ba1f132`. Evidence is committed after the frozen source, so use the full candidate SHA for artifact provenance. [Candidate source](https://github.com/auenkr/cadence-rust/tree/a66533a4959aaade2a209ef8a8789b04c36be6a8)

## Source and lock assembly

Fast-forward the base to `ef0aa39604bb2ba170f6ea2c577aa0fe376dc61c`, merge Hickory tip `e206e5730e60fb8e3b8f4eadb6ede0c49103a5a9`, and merge SQLite tip `69be3f9b76c513ebae1a8f424b184af777e99bc3`. Git merged the shared manifests and lock without conflicts. All 520 final package records, including dependency edges and checksums, match a complete record from at least one of the three source locks. Every package identity removed from the v0.5.0 lock had already been removed by at least one of the source patches. No resolver update was needed. Final versions include Hickory resolver, proto, and net 0.26.4, rusqlite 0.41.1 and bundled libsqlite3-sys 0.39.1, MongoDB 3.5.1, AWS SDK DynamoDB 1.142.0, and LRU 0.18.5. [Compatible changes](../v051-compatible-dependency-updates/README.md) · [Hickory changes](../v0.5.1-hickory-remediation/README.md) · [SQLite changes](../sqlite-security-v0.5.1/README.md)

Apply SQLite upgrade workflow commits `eff4a338e`, `b3c193ea5`, and `4b9ee4580`, then apply `a66533a49` so the upgrade fixture is opt-in and the original backend SDK modes remain available. Workspace Clippy and tests run with `--locked`. The upgrade lane uses the published v0.5.0 image by digest, records the SQLite file inodes before and after startup, and checks that the same signaled SDK workflow run progresses. The standalone run at `4b9ee4580de272ec10e242bf93e6de0739d25c18` passed before aggregation. [Standalone SQLite upgrade](https://github.com/auenkr/cadence-rust/actions/runs/48266794229)

## Hosted validation

| Gate | Workflow head | Run | Conclusion |
| --- | --- | --- | --- |
| Dual-snapshot RustSec audit | `d09ff8dbb9c3d176542bb457eaf71bb13066e348` | [48281284209](https://github.com/auenkr/cadence-rust/actions/runs/48281284209) | Success |
| Fresh workspace formatting, strict Clippy, tests, and DynamoDB Local restart | Candidate | [48281284902](https://github.com/auenkr/cadence-rust/actions/runs/48281284902) | Success |
| SQLite SDK and service restart | Candidate | [48281284814](https://github.com/auenkr/cadence-rust/actions/runs/48281284814) | Success |
| Published v0.5.0 SQLite in-place upgrade | Candidate | [48281284553](https://github.com/auenkr/cadence-rust/actions/runs/48281284553) | Success |
| MongoDB SDK and database and service restart | Candidate | [48281284638](https://github.com/auenkr/cadence-rust/actions/runs/48281284638) | Success |
| MongoDB Go interoperability | Candidate | [48281284812](https://github.com/auenkr/cadence-rust/actions/runs/48281284812) | Success |
| DynamoDB Local SDK and database and service restart | Candidate | [48281284186](https://github.com/auenkr/cadence-rust/actions/runs/48281284186) | Success |
| Linux and Windows all-feature locked metadata | `468b0b39e31bc8d7ce45bc953823ddbcd219de39` | [48281635411](https://github.com/auenkr/cadence-rust/actions/runs/48281635411) | Success |
| Optimized all-in-one image and Go SDK smoke on MySQL and DynamoDB Local | `468b0b39e31bc8d7ce45bc953823ddbcd219de39` | [48281602742](https://github.com/auenkr/cadence-rust/actions/runs/48281602742) | Success |

Locked Cargo metadata succeeded on Linux and Windows with all features enabled. The inverted dependency trees show that service-core owns the Hickory dependency and that MongoDB 3.5.1 continues to resolve through cadence-persistence without a Hickory edge. The MongoDB interoperability lane passed strict Clippy and seven Rust integration tests, including database restart, Go-written config interoperability, and standalone-server behavior. [Locked metadata evidence](metadata/) · [MongoDB interoperability evidence](mongodb-interop/)

The fresh workspace run passed rustfmt and locked strict Clippy before locked workspace tests with DynamoDB enabled. Across 60 test suites, 4,092 tests passed, zero failed, and 47 remained ignored by the default test invocation. The executed tests included the Tokio resolver lifecycle, live DNS SRV refresh and NXDOMAIN fixture, and DNS provider fixtures. Both DynamoDB Local storage and staging restart fixtures passed in their separate write and read invocations. Worker SQL queue housekeeping, PostgreSQL pool contention, Go Frontend wire decoding, and Matching metrics comparisons also passed. [Workspace evidence](workspace/) · [Workspace checksums](workspace-SHA256SUMS)

The SQLite upgrade reopened the same workflow and visibility files, verified by their inodes, and recorded a second completed decision on the same SDK run. The baseline binary hashes match the published v0.5.0 image evidence. The MongoDB and DynamoDB SDK lanes also advanced an in-flight run after restarting the database, services, and SDK worker. MongoDB preserved the same workflow checkpoint. DynamoDB preserved 18 execution, 68 history, 33 Matching, and 22 visibility records. Both native backend lanes found zero SQLite files. Retained SDK histories have their terminal column padding removed. [SQLite upgrade evidence](sqlite-upgrade/) · [MongoDB SDK evidence](mongodb-sdk/) · [DynamoDB SDK evidence](dynamodb-sdk/)

## RustSec results

The hosted scan verified the requested lock SHA-256 and scanned all 520 packages with cargo-audit 0.23.0. Both terminal and JSON scans exited 0 with no vulnerability matches on the original database `35cac1c5054654c38bccc4e77818412dd03f1f3d` and the database fetched on December 9 `94bf588e60c2b4779286058de56a44d65725d6ec`. The JSON confirms an empty ignore list and no severity, architecture, or OS filters. The downloaded lock exactly matches the candidate, and the raw reports pass the hosted checksum manifest. The same recipe reported 14 vulnerability matches on each snapshot in the earlier positive control. [Raw reports and SHA-256 manifest](audit/) · [Positive control](https://github.com/auenkr/cadence-rust/actions/runs/48266708768)

Both snapshots reported five informational unmaintained warnings.

| Crate | Version | Advisory |
| --- | --- | --- |
| `chrono` | 0.4.45 | [RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543.html) |
| `chrono-tz` | 0.10.4 | [RUSTSEC-2026-0555](https://rustsec.org/advisories/RUSTSEC-2026-0555.html) |
| `paste` | 1.0.15 | [RUSTSEC-2024-0436](https://rustsec.org/advisories/RUSTSEC-2024-0436.html) |
| `rustls-pemfile` | 2.2.0 | [RUSTSEC-2025-0134](https://rustsec.org/advisories/RUSTSEC-2025-0134.html) |
| `unsafe-libyaml` | 0.2.11 | [RUSTSEC-2024-0449](https://rustsec.org/advisories/RUSTSEC-2024-0449.html) |

## Reproduction

Dispatch the service workflows from a test ref pointing to the exact candidate SHA above. Use `sqlite_v050_upgrade=true` for the in-place lane, `mongodb_workflow_store=true` or `dynamodb_workflow_store=true` for the backend SDK lanes, and no overrides for the SQLite SDK lane. Use `clean_target=true` together with either `dynamodb_local=true` for workspace validation or `mongodb_persistence=true` for interoperability. [Integration procedure](../../release-v0.5.1-integration-20261209.md)

The scan and release-fixture workflows check out the full candidate SHA passed to them. Pass the candidate SHA and lock digest as `copies="<candidate-sha>:<lock-sha256>"` to `repro-build-hash.yml` on `t3/v051-integration-scan` for RustSec, or on `t3/recover-v051-release-fixtures` for locked metadata. Dispatch the package smoke wrapper via `docker-hub-publish.yml` on `t3/recover-v051-release-fixtures` with `tag="<candidate-sha>"`. That branch wraps the release image build and smoke steps without Docker Hub credentials or pushes. [RustSec workflow](https://github.com/auenkr/cadence-rust/blob/d09ff8dbb9c3d176542bb457eaf71bb13066e348/.github/workflows/repro-build-hash.yml) · [Metadata workflow](https://github.com/auenkr/cadence-rust/blob/468b0b39e31bc8d7ce45bc953823ddbcd219de39/.github/workflows/repro-build-hash.yml) · [Packaging workflow](https://github.com/auenkr/cadence-rust/blob/468b0b39e31bc8d7ce45bc953823ddbcd219de39/.github/workflows/docker-hub-publish.yml)

## Rollout scope

The packaged image passed the Go SDK echo workflow on MySQL and DynamoDB Local. The smoke wrapper checked out the exact source and verified all three embedded Rust executable hashes. Hosted provenance records the lockfile, Dockerfiles, and smoke harness checksums. [Package provenance and checksums](package/)

The SQLite transition covers stop-and-start recovery against existing v0.5.0 files. MongoDB uses the authenticated direct connection and a local replica set. The DynamoDB lanes use DynamoDB Local in a single cluster. Managed AWS IAM, TTL provisioning, production failover, and reverse upgrades are outside these gates. The RustSec reports cover the Rust lock, with separate Go release security evidence in the repository. [DynamoDB topology and limits](../../dynamodb-workflow-topology-20261209.md)

Publication requires parent approval for the exact candidate SHA. Dispatch the standard release workflow with `tag=v0.5.1`, `namespace=auenkr`, and `push_latest=false`, then record the resulting image digests, embedded binary SHA-256 values, and matching annotated Git tag. [Release procedure](../../release-v0.5.1-integration-20261209.md)
