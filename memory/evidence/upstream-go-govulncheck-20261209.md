# Upstream Cadence Go vulnerability scan, 2026-12-09

GitHub Actions scanned upstream Cadence Go commit `1942827eba428917911824b8b701d0ff9861fb73` with IDL submodule `19b37edb042d365f994161deaa32ef9b7aec29c4`. Both runs used Govulncheck `v1.10.0`, Go `1.26.12`, and the Go vulnerability database last updated `2026-12-04T21:12:45Z`. The source results cover default Linux amd64 build tags with CGO enabled. The binary result covers the upstream Go `cadence-server` executable built in CI. Rust, standalone IDL source, other platforms or tag sets, and other shipped executables were outside the scan scope.

| Go module or executable | Symbol findings | Package-only | Module-only | Advisory IDs for symbol findings | Report and archive |
| --- | ---: | ---: | ---: | --- | --- |
| `github.com/uber/cadence` (root) | 0 | 0 | 6 | — | [Report](upstream-go-govulncheck-48253915095/govulncheck.txt), [ZIP](upstream-go-govulncheck-48253915095/upstream-go-govulncheck.zip) |
| `cmd/server` | 2 | 1 | 5 | GO-2026-6974, GO-2026-6505 | [Report](upstream-go-govulncheck-submodules-48254976725/server/source-default.txt), [ZIP](upstream-go-govulncheck-submodules-48254976725/upstream-go-govulncheck-server.zip) |
| `common/archiver/gcloud` | 2 | 1 | 5 | GO-2026-6974, GO-2026-6505 | [Report](upstream-go-govulncheck-submodules-48254976725/gcloud/source-default.txt), [ZIP](upstream-go-govulncheck-submodules-48254976725/upstream-go-govulncheck-gcloud.zip) |
| `common/dynamicconfig/openfeatureprovider/unleash` | 0 | 0 | 0 | — | [Report](upstream-go-govulncheck-submodules-48254976725/unleash/source-default.txt), [ZIP](upstream-go-govulncheck-submodules-48254976725/upstream-go-govulncheck-unleash.zip) |
| `common/persistence/sql/sqlplugin/cloudsql-mysql` | 1 | 1 | 5 | GO-2026-6974 | [Report](upstream-go-govulncheck-submodules-48254976725/cloudsql-mysql/source-default.txt), [ZIP](upstream-go-govulncheck-submodules-48254976725/upstream-go-govulncheck-cloudsql-mysql.zip) |
| `internal/tools` command source | 2 | 0 | 23 | GO-2026-5970, GO-2025-3900 | [Report](upstream-go-govulncheck-submodules-48254976725/tools/tool-commands.txt), [ZIP](upstream-go-govulncheck-submodules-48254976725/upstream-go-govulncheck-tools.zip) |
| Upstream `cadence-server` binary | 2 | 1 | 5 | GO-2026-6974, GO-2026-6505 | [Report](upstream-go-govulncheck-submodules-48254976725/server/server-binary.txt), [ZIP](upstream-go-govulncheck-submodules-48254976725/upstream-go-govulncheck-server.zip) |

Source symbol findings indicate a Go call path. Binary symbol findings indicate that the affected symbols were linked into the executable. Counts are per scan and can include the same advisory in multiple rows. CI built the binary with upstream's `scripts/build-with-ldflags.sh` and root `go.work`. Its SHA-256 was `6ace5378c641088556ab28ebbae7a194f718b3e2953d09b8cf6096dac4453595`. [Binary build provenance](upstream-go-govulncheck-submodules-48254976725/server/server-build.txt)

The root scan excluded tests and all five nested Cadence modules. The nested scan covered each module independently. Including test files produced the same advisory counts and symbol IDs for the server and all three plugins. `internal/tools` has no default-tag package under `./...`, so CI scanned the twelve command packages referenced by its build-tagged `tools.go`. [Root scope](upstream-go-govulncheck-48253915095/README.md) · [Nested scope](upstream-go-govulncheck-submodules-48254976725/README.md)

- Root workflow head `c39a2ef6276b15ab9770da739b17fc35f5119d1f`, conclusion **success**. [Run 48253915095](https://github.com/auenkr/cadence-rust/actions/runs/48253915095)
- Nested workflow head `7205e8b47e50e8c487014fef562892c72dbe375c`, conclusion **success**. [Run 48254976725](https://github.com/auenkr/cadence-rust/actions/runs/48254976725)
- All six saved ZIPs matched GitHub's reported SHA-256 artifact digests. Every archived report and provenance file matched its included SHA-256 manifest. The linked evidence directories record the artifact IDs, checksums, commands, exit statuses, and rerun instructions.
