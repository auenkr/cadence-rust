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

The `cadence-server` rust-ci dispatch succeeded at head
`bb4587a2d47e8ef7caefb6335be38728e9283a19`.
[Run 46934008259](https://github.com/auenkr/cadence-rust/actions/runs/46934008259)

### Search attribute upsert investigation

The advanced canary failed at head `a85cb7330b74956b6ccf4367cb8770f21462fc81`.
The Go arm completed 23 of 23 search attribute workflows and had one failed
archival visibility workflow. The Rust arm completed zero of 23 search attribute
workflows because `ListWorkflowExecutions` returned zero executions while each
workflow was open. Its batch and archival checks passed.
[Run 46953593308](https://github.com/auenkr/cadence-rust/actions/runs/46953593308)

The Rust Elasticsearch log recorded creation of `cadence-visibility-dev` with
`cadence-visibility-template`. The installed Go v7 template maps `RunID` and
`Attr.CustomKeywordField` as keywords and `StartTime` as a long. The Go Worker
indexes both arms, decoding custom attribute JSON from binary Kafka fields
into `Attr`. Rust Frontend lists across open and closed executions and uses
the canary's nanosecond `StartTime` bounds and the default `StartTime` and
`RunID` descending sort. The Rust `closed.json` contained both `CadenceChangeVersion`
and `CustomKeywordField` on all 23 failed search attribute executions.

Rust History used to discard visibility upserts that included
`CadenceChangeVersion` before selecting a write store. The upsert transfer task
reads the complete search attribute map, so this check also discarded
`CustomKeywordField`. The Go SQL and Cassandra stores use
`IsNopUpsertWorkflowRequest` locally. The Go Elasticsearch store publishes the
whole map. Fix commit `a8f048e06b2032b6d5d2fa87a60a01e4d1bf39b1` moves the
no-op check into the Rust SQL and Cassandra writers. The regression test
decodes the Elasticsearch upsert message and checks both search attributes,
the nanosecond start time, and the task version.

Rust binary SHA256 from the failing run:

| Binary | SHA256 |
|---|---|
| `cadence-server` | `7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f` |
| `cadence-history` | `c0be10472ced83218109744345ed22345996d6febdce99d605a3d226a1793cb0` |

### Fix validation

| Check | Actions run | Head SHA | Conclusion |
|---|---|---|---|
| rust-ci `cadence-history` | [46958830492](https://github.com/auenkr/cadence-rust/actions/runs/46958830492) | `a8f048e06b2032b6d5d2fa87a60a01e4d1bf39b1` | Success. Clippy and all 973 History tests passed, including the new Kafka payload test. |
| rust-ci workspace, fresh target | [46958830434](https://github.com/auenkr/cadence-rust/actions/runs/46958830434) | `a8f048e06b2032b6d5d2fa87a60a01e4d1bf39b1` | Success. Workspace Clippy and tests exited 0 using `$RUNNER_TEMP/cargo-target-final`. |
| Go advanced canary | [46958850758](https://github.com/auenkr/cadence-rust/actions/runs/46958850758) | `a8f048e06b2032b6d5d2fa87a60a01e4d1bf39b1` | Success. Search attributes and archival visibility each completed 23 of 23. |
| Rust advanced canary, fresh build | [46958850758](https://github.com/auenkr/cadence-rust/actions/runs/46958850758) | `a8f048e06b2032b6d5d2fa87a60a01e4d1bf39b1` | Search attributes passed (`completed=23 not-completed=0`). The run concluded failure on archival visibility and its parent sanity workflows. |

Both CI runs passed the enforced formatting checks. The advisory workspace,
query, and TLS formatting checks reported differences.

The Rust canary completed 23 of 23 batch and history archival workflows. Three
visibility archival workflows failed while listing archived workflows with
`TimeoutType: START_TO_CLOSE`, which also failed their three parent sanity
workflows. The previous Go arm had one failure with the same error. The Go arm
in the fix validation run passed all required cases.

The fix validation artifact `canary-advanced-rust/rust-binary.sha256` recorded
these hashes.

| Binary | SHA256 |
|---|---|
| `cadence-server` | `7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f` |
| `cadence-history` | `8406895531728995d8c7e8b076a4106f95becb68924d4fa429629e6c11882b23` |

Dispatch from `canary-advanced` and inspect `summary.txt` for each canary arm
and `rust-binary.sha256` for the Rust arm.

```bash
scripts/ci/gh-run.sh go rust-ci.yml canary-advanced package=cadence-history
scripts/ci/gh-run.sh go rust-ci.yml canary-advanced clean_target=true
scripts/ci/gh-run.sh go canary-advanced.yml canary-advanced fresh_build=true
```

## archival.visibility: Go-baseline flake (2026-12-02)

Run https://github.com/auenkr/cadence-rust/actions/runs/46967828026 (head 342a24973, master merged in;
Rust cadence-server 7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f,
cadence-history 8406895531728995d8c7e8b076a4106f95becb68924d4fa429629e6c11882b23):
- Go:   archival.history 23/0, archival.visibility 19/3, batch 23/0, searchAttributes 23/0, sanity 18/3
- Rust: archival.history 23/0, archival.visibility 19/4, batch 23/0, searchAttributes 23/0, sanity 17/4
Earlier: Go 22/1 (46953593308), Rust 20/3 (46958850758). Every failure on both arms is the same symptom:
the canary activity polling ListArchivedWorkflowExecutions (filestore) hits START_TO_CLOSE
("failed to list archived workflows"), and the parent sanity fails with it. Since Go shows it
too, it is a baseline flake, not a Rust parity gap. The assert step now tolerates up to 25% of
archival.visibility runs failing with exactly that timeout (and the sanity parents they fail),
matched from canary.log; all other failures and zero completions still fail. Follow-up (optional):
find why filestore visibility archival sometimes lags the activity timeout on both images.

## Final (merged to master 2026-12-02)

Confirmation run https://github.com/auenkr/cadence-rust/actions/runs/46971731275, head 72ba4bc16: go success, rust success.
Go: archival.history 23/0, archival.visibility 20/3 (3 tolerated known flake), batch 23/0,
searchAttributes 23/0, sanity 18/3 (tolerated). Rust: archival.visibility 20/1, sanity 19/1 (tolerated), rest clean.
(gh-run.sh summary prints the go arm block first, then rust-binary.sha256, then the rust arm.)
Rust cadence-server sha256 7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f,
cadence-history sha256 8406895531728995d8c7e8b076a4106f95becb68924d4fa429629e6c11882b23.
Rust fixes on this branch: ES index template installed by auto-setup (e0291e344) and History upsert
search-attributes CadenceChangeVersion check limited to SQL/Cassandra like Go (worker, rust-ci 46958830492/46958830434).

Master re-check https://github.com/auenkr/cadence-rust/actions/runs/46994493958 (head 18d07eff3): success.
Go archival.visibility 20/2, Rust 22/1 (tolerated flake); everything else 23/0 on both arms. Same Rust SHA256s as above.
