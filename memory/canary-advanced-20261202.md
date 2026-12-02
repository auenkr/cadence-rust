# Advanced canary validation (2026-12-02)

## Scope

`.github/workflows/canary-advanced.yml` adds a Go-versus-Rust canary with MySQL,
Elasticsearch 7.9.3, Kafka 3.7 (KRaft, PLAINTEXT, auto topic creation), and
filestore history and visibility archival enabled. It runs on pushes to
`canary-advanced` and through `workflow_dispatch`.

The Go image is the behavior baseline. The Rust arm uses the same Go Worker
image layer and generated Go config template as the existing all-in-one image.
Both arms get identical ES/Kafka and archival env, network, and shared
filestore mount. The canary excludes only `workflow.CrossCluster.parent`;
`workflow.searchAttributes`, `workflow.batch`, `workflow.archival.history`,
and `workflow.archival.visibility` are explicitly checked for completed runs
and zero failed, timed-out, terminated, or canceled runs. Artifacts retain the
canary logs, service logs, summaries, archival files, and Rust binary SHA256 for
three days.

## Evidence

Validation is pending the first Actions run on this branch.

| Arm / check | Actions run | Head SHA | Binary SHA256 | Conclusion / finding |
|---|---|---|---|---|
| Go advanced canary | pending | pending | n/a | pending |
| Rust advanced canary | pending | pending | pending | pending |
| rust-ci crate check (only if Rust fix needed) | pending | pending | n/a | pending |

When Go fails an advanced case, preserve the baseline failure in this table and
exclude that case only after inspecting the Go logs. For any Rust-only failure,
compare the relevant Rust path with the upstream Go implementation, fix Rust
parity, dispatch `.github/workflows/rust-ci.yml` for the affected crate, then
rerun both advanced-canary arms. Do not merge this branch to master.
