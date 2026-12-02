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
canary and service logs, summaries, and Rust binary SHA256 for three days. The
filestore output stays on the runner and the canary checks archival through the
visibility and history APIs.

## Evidence

The branch head is `65567867f5060991729db37374b42236776f0d61` (evidence-only
commits after the canary run's checked-out head).

### Initial diagnostic run

[Run 46927396398](https://github.com/auenkr/cadence-rust/actions/runs/46927396398),
head `840acba5ccf13e07cd3d1aab2196b38db0363ee2`, is not parity evidence: the Rust
all-in-one image exited during startup with `Error: kafka topic
cadence-visibility-dev not found`. The required topic and its DLQ are now created
explicitly before starting either arm. Rust binary hashes from that run were:

- cadence-server: `7383164d4ed5937d3566b217241be19e6596c23be63c4a1b1b584f5fbf00fdcf`
- cadence-history: `a94f2536f3c3403b95b7beb85cdaa24e2b962be89eb584bc8afca1d10b1b91e3`

The Go arm reached canary assertions, but its table based result parser produced
the same counts for every type/status and the upload failed with EACCES while
reading archival directories. Those counts cannot establish a Go baseline.
The workflow now uses `workflow listall --print_json`, gives the runner read
access to archival output before upload, and uploads only compact evidence
files. No Go baseline failures have been accepted or excluded yet.

### Harness corrections

The first usable-result attempt also exposed that `workflow listall` does not
accept `--pagesize` (that flag belongs to `workflow list`). Removed the flag.
The Go canary logs additionally showed `Operation is not supported` from search
attribute upserts and batcher operations while the server was started with the
default dynamic config. The upstream ES compose setup selects
`dynamicconfig/development_es.yaml`, whose `system.writeVisibilityStoreName`
and `system.readVisibilityStoreName` point at ES; the advanced canary now uses
that same config. These Go failures are therefore treated as setup artifacts
until the corrected run establishes the baseline.

The corrected run dispatched at head `edd7c8b16b03437ed2fab9d21d8ddb312b5f3cd0`
is in progress: [run 46933823126](https://github.com/auenkr/cadence-rust/actions/runs/46933823126).
An additional `cadence-server` rust-ci dispatch succeeded at head
`bb4587a2d47e8ef7caefb6335be38728e9283a19`:
[run 46934008259](https://github.com/auenkr/cadence-rust/actions/runs/46934008259).
The prior run was canceled by the setup correction and is not final evidence.

| Arm / check | Actions run | Head SHA | Binary SHA256 | Conclusion / finding |
|---|---|---|---|---|
| Go advanced canary | pending | pending | n/a | pending |
| Rust advanced canary | pending | pending | pending | pending |
| rust-ci `cadence-server` | [run 46934008259](https://github.com/auenkr/cadence-rust/actions/runs/46934008259) | `bb4587a2d47e8ef7caefb6335be38728e9283a19` | n/a | success |

When Go fails an advanced case, preserve the baseline failure in this table and
exclude that case only after inspecting the Go logs. For any Rust-only failure,
compare the relevant Rust path with the upstream Go implementation, fix Rust
parity, dispatch `.github/workflows/rust-ci.yml` for the affected crate, then
rerun both advanced-canary arms. Do not merge this branch to master.
