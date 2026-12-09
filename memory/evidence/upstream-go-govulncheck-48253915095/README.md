# Upstream Cadence Go vulnerability scan

Govulncheck found **zero reachable vulnerable symbols**, **zero package-only matches**, and **six module-only findings** in the root Go module. The affected module versions were present in the dependency graph. The corresponding vulnerable packages did not match the analyzed imports. The source scan and text rendering both exited with status 0 and produced no stderr. [GitHub Actions run](https://github.com/auenkr/cadence-rust/actions/runs/48253915095)

| Module-only advisory | Module | Version found |
| --- | --- | --- |
| [GO-2026-6911](https://pkg.go.dev/vuln/GO-2026-6911) | `github.com/mark3labs/mcp-go` | `v0.18.0` |
| [GO-2026-6866](https://pkg.go.dev/vuln/GO-2026-6866) | `golang.org/x/net` | `v0.60.0` |
| [GO-2026-6860](https://pkg.go.dev/vuln/GO-2026-6860) | `golang.org/x/net` | `v0.60.0` |
| [GO-2026-5932](https://pkg.go.dev/vuln/GO-2026-5932) | `golang.org/x/crypto` | `v0.57.0` |
| [GO-2022-0646](https://pkg.go.dev/vuln/GO-2022-0646) | `github.com/aws/aws-sdk-go` | `v1.54.12` |
| [GO-2022-0635](https://pkg.go.dev/vuln/GO-2022-0635) | `github.com/aws/aws-sdk-go` | `v1.54.12` |

## Scope and provenance

- Upstream Cadence Go source `1942827eba428917911824b8b701d0ff9861fb73` and its pinned IDL submodule `19b37edb042d365f994161deaa32ef9b7aec29c4`. CI verified the source checkout before and after scanning. It applied no overlays.
- Root module `github.com/uber/cadence`, scanned from `go/` with `govulncheck -mode=source -scan=symbol -format=json ./...`, `GOWORK=off`, and `-mod=readonly`. Govulncheck matched 308 root packages and scanned 141 modules plus the Go standard library. The scan used Linux amd64 defaults with CGO enabled, default build tags, and no test files.
- Five nested modules were excluded from the scan.
  - `cmd/server/go.mod`
  - `common/archiver/gcloud/go.mod`
  - `common/dynamicconfig/openfeatureprovider/unleash/go.mod`
  - `common/persistence/sql/sqlplugin/cloudsql-mysql/go.mod`
  - `internal/tools/go.mod`
- Govulncheck `v1.10.0` built and run with Go `1.26.12` on GitHub-hosted `ubuntu-latest` (image `ubuntu26 20261129.15.1`). The Go vulnerability database reported its last update as `2026-12-04T21:12:45Z`.
- Scan started at `2026-12-09T07:40:47Z` and finished at `2026-12-09T07:41:04Z`. CI head `c39a2ef6276b15ab9770da739b17fc35f5119d1f`, attempt 1, conclusion **success**. The other jobs in the reused workflow were skipped. [Scan job](https://github.com/auenkr/cadence-rust/actions/runs/48253915095/job/148130824349)

## Saved evidence

- [govulncheck.txt](govulncheck.txt) contains the complete human-readable output, including the scanner's package and module inventory and advisory details.
- [provenance.txt](provenance.txt) records tool and binary details, build settings, timestamps, and exit statuses.
- [upstream-go-govulncheck.zip](upstream-go-govulncheck.zip) is the original CI artifact. It includes `govulncheck.json`, the text output, provenance, stderr files, and a SHA-256 manifest. The downloaded archive matched GitHub's digest `785b8cf7058bca0e3debde4b594f6bddeae8e67b2013a2c8739df804df42af6b` and every extracted file matched the manifest. GitHub retains the artifact for three days. [CI artifact](https://github.com/auenkr/cadence-rust/actions/runs/48253915095/artifacts/16260765409)

The branch-scoped workflow can be rerun with `gh workflow run repro-build-hash.yml --repo auenkr/cadence-rust --ref t3/scan-upstream-go-vulns -f copies=govulncheck`. It uses the advisory database available when dispatched.
