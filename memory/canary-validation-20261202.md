# Canary suite is a required validation gate (user requirement 2026-12-02)

Every validation of a Rust change (service completion, drop-in claims, merges to master that touch rust/**) must also run the upstream Go canary suite (go/canary, go/cmd/canary) against the Rust all-in-one image, with the Go image as baseline. A change is not validated unless the Rust arm passes like the Go arm.

How: `.github/workflows/canary.yml` (branch canary-suite until merged). It runs automatically on pushes to any `canary-*` branch that touch rust/** or the workflow; `workflow_dispatch` works once it is on master. Matrix arm go/rust, MySQL, `cadence-canary start --mode all` for 12 min. Rust image = rust/Dockerfile then rust/docker/Dockerfile.auto-setup (the intermediate image alone cannot run multiple services).

Excluded cases (need infra not in the gate): workflow.searchAttributes, workflow.batch (ES), workflow.archival.history/visibility (archival), workflow.CrossCluster.parent (multi-cluster; times out on Go too). Pass = >0 workflow.sanity COMPLETED and 0 FAILED/TIMED_OUT/TERMINATED/CANCELED. Record run URL, head SHA, Rust binary SHA256 and conclusion in memory/evidence/.

First results (run 46840299735, cadence-server 7383164d…, cadence-history a6e8bda2…): Go 21/21 sanity passed; Rust 0/11. Rust fails workflow.signal (signal.external child never closes, WorkflowExecutionAlreadyStarted), workflow.cancellation (child not cancelled) and workflow.reset (timeout, likely blocked by the same signal-delivery bug). Summaries in memory/evidence/canary-20261202/.

## Fixes and passing run (2026-12-02)

Two Rust History bugs found by the canary (no Go-logic change; Rust now matches Go):
1. Signal/cancel transfer tasks read `signal_info`/`request_cancel_info` from the load-time
   snapshot instead of the live `pc_signals`/`pc_cancels` maps, so tasks were dropped
   ("no signal_info"/"no cancel_info"). Fix: `wiring/assembly/queue_deps_transfer_active.rs` (739f7bd6a).
2. Reset of a child workflow failed with "domain cache is not configured for parent domain
   lookup": `OwnedNdcMutableState::new` did not copy `task_gen_env.domains` into the inner
   `typed.task_gen_env`. Fix: `wiring/assembly/ndc_state.rs` (40e4692f0).

Passing run: https://github.com/auenkr/cadence-rust/actions/runs/46887743706 (head 40e4692f0)
- go: success; rust: success, sanity completed=21 not-completed=0, every child test COMPLETED
  (cancellation.external CANCELED and cron CONTINUED_AS_NEW are expected, same as Go).
- cadence-server sha256 7383164d4ed5937d3566b217241be19e6596c23be63c4a1b1b584f5fbf00fdcf
- cadence-history sha256 a94f2536f3c3403b95b7beb85cdaa24e2b962be89eb584bc8afca1d10b1b91e3
- rust-ci (cadence-history) green: run 46887803956.
Merged to master as 2f2a3d0db; master canary re-run 46896263153.

Open question: replay needed the parent-domain name fallback although the history builder writes
parent_workflow_domain_id; check whether it is lost on store/read.

## PostgreSQL and Cassandra compatibility (2026-12-02)

Workflow `canary.yml` supports `workflow_dispatch` database values `postgres` and `cassandra`.
Both cases passed on Go and Rust images (head `3beb2804e78f36c9055b5312c8de86e6205ace37`):

| Database | Run | Rust sanity | Go arm | Rust arm |
| --- | --- | --- | --- | --- |
| PostgreSQL 15 | https://github.com/auenkr/cadence-rust/actions/runs/46926632187 | 21 completed, 0 failed | success | success |
| Cassandra 4.1 | https://github.com/auenkr/cadence-rust/actions/runs/46929873937 | 21 completed, 0 failed | success | success |

The PostgreSQL Rust artifact confirms schema initialization under `/etc/cadence/schema/postgres/`
and its `ps.txt` shows `postgres:15`. The Cassandra Rust artifact confirms schema initialization
under `/etc/cadence/schema/cassandra/` and its `ps.txt` shows `cassandra:4.1`; initial missing
`schema_version` messages are the expected first-run migration path, followed by successful schema
updates. Both runs used the Rust binaries already measured in the MySQL canary:

- `cadence-server`: `7383164d4ed5937d3566b217241be19e6596c23be63c4a1b1b584f5fbf00fdcf`
- `cadence-history`: `a94f2536f3c3403b95b7beb85cdaa24e2b962be89eb584bc8afca1d10b1b91e3`

Artifact directories downloaded locally for review: `~/canary-art/46926632187/{go,rust}` and
`~/canary-art/46929873937/{go,rust}`. No Rust source changed, so no `rust-ci` dispatch was needed.

The initial runs did not cap gate containers' CPU, swap, and PID count. The workflow is being
updated to apply `--memory 1800m --memory-swap 1800m --cpus 1.5 --pids-limit 2048` to both the
database and Cadence containers (Cassandra also keeps `MAX_HEAP_SIZE=1G`). Repeat both database
gates on the workflow-fix commit before considering these results final.

## Database matrix (canary-db-matrix, merged 2026-12-02)

`canary.yml` takes `database=mysql|postgres|cassandra` (Cassandra waits for CQL readiness).
All at head 765dd9faa; Rust cadence-server sha256 7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f,
cadence-history sha256 c0be10472ced83218109744345ed22345996d6febdce99d605a3d226a1793cb0.

| DB | Run | Go | Rust (sanity) |
|---|---|---|---|
| mysql | https://github.com/auenkr/cadence-rust/actions/runs/46957686026 | success | success, 21/0 |
| postgres | https://github.com/auenkr/cadence-rust/actions/runs/46961244238 | success | success, 21/0 |
| cassandra | https://github.com/auenkr/cadence-rust/actions/runs/46942389536 | success | success, 21/0 |

Gotcha: canary.yml has a per-ref concurrency group with cancel-in-progress, so dispatch one
database at a time per branch (a parallel postgres dispatch, 46957662081, was cancelled).
