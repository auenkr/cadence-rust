# Upstream Cadence Go nested module vulnerability scan

This run covers the five nested modules excluded from the [root module scan](../upstream-go-govulncheck-48253915095/README.md). Each source pass used the pinned upstream checkout, default build tags on Linux amd64, and the module's own dependency graph with `GOWORK=off`. Relative replacements resolved against the same upstream checkout. [GitHub Actions run](https://github.com/auenkr/cadence-rust/actions/runs/48254976725)

| Module or entry points | Source advisory counts (reachable / package-only / module-only) | Reachable advisory IDs |
| --- | --- | --- |
| `cmd/server` | 2 / 1 / 5 | GO-2026-6974, GO-2026-6505 |
| `common/archiver/gcloud` | 2 / 1 / 5 | GO-2026-6974, GO-2026-6505 |
| `common/dynamicconfig/openfeatureprovider/unleash` | 0 / 0 / 0 | — |
| `common/persistence/sql/sqlplugin/cloudsql-mysql` | 1 / 1 / 5 | GO-2026-6974 |
| `internal/tools` command entry points | 2 / 0 / 23 | GO-2026-5970, GO-2025-3900 |

The advisory counts and reachable IDs for the server and the three plugins were identical with tests included. The test passes analyzed test source and dependencies without executing tests.

CI also built `cadence-server` from `cmd/server/main.go` with upstream's `scripts/build-with-ldflags.sh` under the pinned root `go.work`, which is how upstream builds the executable. The binary scan reported linked symbols for GO-2026-6974 and GO-2026-6505, one package-only advisory, and five module-only advisories. The executable SHA-256 was `6ace5378c641088556ab28ebbae7a194f718b3e2953d09b8cf6096dac4453595`. [Build provenance](server/server-build.txt)

The default `./...` attempt for `internal/tools` exited 2 with “no packages matched the provided patterns.” Its sole file, `tools.go`, has the `tools` build constraint and pins dependencies with blank imports. The successful supplemental pass targeted the twelve corresponding command packages directly using the independent tools module graph and default tags. The exact package arguments appear in [tool-commands-status.txt](tools/tool-commands-status.txt). These findings cover build and development commands.

## Provenance and evidence

- Upstream Cadence Go source `1942827eba428917911824b8b701d0ff9861fb73` and pinned IDL submodule `19b37edb042d365f994161deaa32ef9b7aec29c4`. CI checked the pinned source and checkout status before and after the scans.
- Govulncheck `v1.10.0` built and run with Go `1.26.12` on GitHub-hosted `ubuntu-latest` (image `ubuntu26 20261129.15.1`), with scanner module version and SHA-256 recorded in each module's `provenance.txt`. Go flags included `-mod=readonly`, and the vulnerability database reported its last update as `2026-12-04T21:12:45Z`.
- Workflow head `7205e8b47e50e8c487014fef562892c72dbe375c`, attempt 1, conclusion **success** for all five module jobs. The root scan and benchmark jobs were skipped. JSON scan exit 0 means the scan completed. Text conversion exit 3 indicates reported symbol findings. Per-pass status files record the command, environment, timestamps, and both exit codes.
- Each companion ZIP is the original CI artifact. It contains the raw JSON, readable text, stdout and stderr where applicable, provenance, exit statuses, and a SHA-256 manifest. The downloaded archives and their extracted files were verified against GitHub's artifact digests and the included manifests.

| Module | Evidence | CI artifact ID | Archive SHA-256 |
| --- | --- | --- | --- |
| Server | [Default source](server/source-default.txt), [source with tests](server/source-tests.txt), [binary](server/server-binary.txt), [ZIP](upstream-go-govulncheck-server.zip) | 16260927182 | `918780471c5599cf7b3b2452812a1097e45328883e23090546531a46252a52e1` |
| Gcloud | [Default source](gcloud/source-default.txt), [source with tests](gcloud/source-tests.txt), [ZIP](upstream-go-govulncheck-gcloud.zip) | 16261100644 | `0029e6b9b65ec525b9033e887f0960585bbf7db33c9d671925e5827faec3d34c` |
| Unleash | [Default source](unleash/source-default.txt), [source with tests](unleash/source-tests.txt), [ZIP](upstream-go-govulncheck-unleash.zip) | 16259138991 | `5507b26be43d01e56141cfb75a30c26f87b90a52c3eb1ea63f06ba25cdbdb744` |
| Cloud SQL MySQL | [Default source](cloudsql-mysql/source-default.txt), [source with tests](cloudsql-mysql/source-tests.txt), [ZIP](upstream-go-govulncheck-cloudsql-mysql.zip) | 16260192242 | `ae1502ae839befb16f938aa6c440b5f486e5c53870b3b91b88d93c5df5732353` |
| Tools | [Default source diagnostic](tools/source-default.stderr), [command source](tools/tool-commands.txt), [ZIP](upstream-go-govulncheck-tools.zip) | 16261110545 | `ec7bde0872a177e55cf88ec9447f04ef9b2557b08fedc75c5b48cc0d7873f4c0` |

Dispatch with `gh workflow run repro-build-hash.yml --repo auenkr/cadence-rust --ref t3/scan-go-submodules -f copies=govulncheck-submodules`. The workflow uses the advisory database available at execution time.
