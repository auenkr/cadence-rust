# SQLite security remediation for v0.5.1

All seven direct `rusqlite` declarations across Matching, Persistence, Server, and Service Core use `0.41.1`. The hosted lockfile resolves it to `libsqlite3-sys 0.39.1`, which bundles SQLite 3.54.1. This satisfies the patched range `>=0.39.0` in RUSTSEC-2026-0459. The dependency retains the bundled feature in all four crates and the hooks feature in Persistence. [RustSec advisory](https://rustsec.org/advisories/RUSTSEC-2026-0459.html) · [Release audit](../rust-release-cargo-audit-48258146862/README.md)

The source change adapts the domain-metadata deadline guard to the mutable, fallible progress-hook API. The guard registers the same 1,000-operation callback, keeps the same lock timeout, and clears the callback on drop. The test exercises interruption followed by a successful query on the same connection. SQLite interoperability still uses the Go schema installer and the existing SQL, page tokens, and transaction settings.

## Aggregate lock update

Apply the source and manifest commits `02df47005c58587be6608196daa1feff7946f2d3` and `5b15c13aa420f350e4df1cf7adf433486b72ead1`. The standalone lock-only commit is `b6e771b0572542fed3eb0154b074b8677043bc06`. For an aggregate branch with other manifest updates, regenerate the lock against that branch's manifests and existing workspace lockfile using the hosted workflow.

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust --ref "$aggregate_branch" -f regen_lock=true
```

The workflow runs `cargo update --workspace` followed by `cargo metadata --locked --format-version 1` from `rust/`. Once the run succeeds, retrieve its `Cargo.lock` artifact and copy it to `rust/Cargo.lock`. Verify the `rusqlite` and `libsqlite3-sys` entries alongside the aggregate's other intended changes. The worker lock has Git blob `2db654659625bdbb289ad9e90ab298a769ba229c` and SHA-256 `71702aece6f87dc622aef48dfd8da03b66ad0aa5e856c083ba5495286829bcda`. [Successful hosted lock generation on `02df470`](https://github.com/auenkr/cadence-rust/actions/runs/48262656555)

## Hosted validation

| Lane | Workflow head | Run | Conclusion |
| --- | --- | --- | --- |
| Clean formatting, Clippy, and Persistence tests | `5b15c13aa420f350e4df1cf7adf433486b72ead1` | [48263217182](https://github.com/auenkr/cadence-rust/actions/runs/48263217182) | Success |
| Standard all-Rust SQLite SDK and restart gate with the Go schema installer | `5b15c13aa420f350e4df1cf7adf433486b72ead1` | [48263218619](https://github.com/auenkr/cadence-rust/actions/runs/48263218619) | Success |
| v0.5.0 to patched SQLite data and pending SDK signal recovery | `b3c193ea51072bd540bc9c533cdd7871a0230d07` | [48265181278](https://github.com/auenkr/cadence-rust/actions/runs/48265181278) | Running |
| `cargo-audit` 0.23.0 against the original RustSec snapshot | `54a0a64fea8f8cabc3712a9ec9488e1b5e20ab4d` | [48263522246](https://github.com/auenkr/cadence-rust/actions/runs/48263522246) | Success |

The clean Persistence job ran Clippy with warnings denied, then passed 526 tests, including the new progress-deadline test, with 25 skipped by default across the unit and integration targets. The workflow's separate PostgreSQL pool wakeup check passed. [Persistence logs](https://github.com/auenkr/cadence-rust/actions/runs/48263217182/artifacts/16263709277)

The scanner verified lockfile blob `2db654659625bdbb289ad9e90ab298a769ba229c` against RustSec DB `35cac1c5054654c38bccc4e77818412dd03f1f3d`. Compared with the release audit, RUSTSEC-2026-0459 was the only advisory removed and there were no added advisories. The scan reported 19 vulnerability findings and 8 warnings. Both scanner formats exited 1 for the remaining findings. The same lockfile blob is present at the source head validated by the Persistence and standard SQLite jobs. The downloaded audit archive matched GitHub's SHA-256 `9addd9a002049a9d5c2aa6df8e3255a7858e23849ff5b6c78240ed9ab8e5fea3` and each retained file passed the artifact checksum manifest. [Audit artifact](https://github.com/auenkr/cadence-rust/actions/runs/48263522246/artifacts/16264940827) · [Raw JSON](audit/cargo-audit.json) · [Status](audit/status.txt) · [Provenance](audit/provenance.txt) · [Checksums](audit/SHA256SUMS)

The standard SQLite workflow created the workflow and visibility databases with the pinned Go `cadence-sql-tool`, then started Rust History, Matching, Frontend, and Worker through their `start --services` entry points. The Go SDK samples completed the helloworld, timer, and child-workflow cases and recorded an execution signal. After the service restart, the SDK completed a second helloworld run and visibility returned both completions from the same SQLite databases. [Binary SHA-256 records](sdk-restart/rust-binaries.sha256) · [SDK gate artifact](https://github.com/auenkr/cadence-rust/actions/runs/48263218619/artifacts/16263762833)

The first in-place upgrade attempt inherited the image's default schema auto-setup, which requested Cassandra settings. The retry disables auto-setup in the baseline container so it uses the SQLite files that the Go schema tool prepares. [First upgrade attempt](https://github.com/auenkr/cadence-rust/actions/runs/48263522201)
