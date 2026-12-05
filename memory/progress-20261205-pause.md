# Pause checkpoint 2026-12-05 11:30 IST (user request)

## Merged to master today
- 040d3333e pg-list-loop: exact Postgres visibility start_time (EXTRACT float rounding on PG13), CLI rc logging in e2e
- c830548b9 worker-dynconfig-pinot: Go dynconfig module gates, Pinot indexer gate (pinot.migration.enabled), ESAnalyzer Pinot mode
- e2e-canary: docker-dropin-e2e runs canary + canary-advanced in parallel (input canary, default true). First all-Rust canary green: 47381080056
- 89e193e13 paging-parity: in-memory paging callers documented; matching scheduler gate = dynconfig worker.enableScheduler (env removed)
- a6eeaa962 visibility-paging-audit: Go-compatible page token decode, Cassandra time truncation, run-compatibility.py scheduler via dynconfig
- 927b941f0 / bfe061ae3 / e73236b82 / 56f9c767e / 49fa7009e / 99dd53cb3 worker-parity-audit parts 1-6 (see worker-parity-audit-20261205.md)

## Worker branch states
- rust-worker-lanes (XDC replication-simulation, history-es-visibility, archival e2e with Rust worker): paused by message at 11:30, NOT merged; see memory/rust-worker-lanes-20261205.md on that branch for done/left.

## Open items
- canary-advanced (rust) on mysql failed once on workflow.sanity / workflow.visibility / workflow.archival.visibility (run 47471871072); rerun 47478338799 passed; cause unknown.
- Worker parity audit left: tasklist scavenger concurrency limits vs Go; shardscanner aggregators/types/iterator/hooks; executions invariants, timers, data_corruption; failovermanager (rebalance cluster order), domaindeprecation, diagnostics, asyncworkflow, archiver, service.go; scheduler workflow.rs/cron.rs line-level.
- Frontend Scan/Count handlers not compared in depth with Go.
- Cloud SQL connector dialer (IAM/PSC): asked user whether out of scope; no answer yet.
- No Pinot e2e lane.
- Workspace rustfmt cleanup (workspace-format non-gating check fails).
- Release gate: benchmark + all e2e lanes (dropin x3 DB + canary + canary-advanced) before any release.

## rust-worker-lanes at pause (head 4fef17a90, NOT merged)
- Green: history-es-visibility 47392361329; e2e archival mysql 47390960851, cassandra 47390966167; full rust-ci 47480462245 (ca8e3734d).
- replication-sim 47480459679: 4/5 scenarios pass, clusterredirection failed -> fixed (frontend RespondQueryTaskCompleted WorkerVersionInfo), rerun 47485140916 on 911f7b1ef.
- Rust bugs fixed on branch: history 0x59 preamble strip; active-cluster-selection policy persisted on close; passive apply standby tasks; passive close timer tasks; frontend WorkerVersionInfo.
- One-off "corrupted history event batch, eventID is not continuous" in replication default scenario, not reproduced, cause unknown.
- Left: confirm 47485140916, rerun all 5 replication scenarios + full rust-ci on final head, record binary SHA256, drop diag commits if any remain, then merge.
