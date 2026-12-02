# Canary suite is a required validation gate (user requirement 2026-12-02)

Every validation of a Rust change (service completion, drop-in claims, merges to master that touch rust/**) must also run the upstream Go canary suite (go/canary, go/cmd/canary) against the Rust all-in-one image, with the Go image as baseline. A change is not validated unless the Rust arm passes like the Go arm.

How: `.github/workflows/canary.yml` (branch canary-suite until merged). It runs automatically on pushes to any `canary-*` branch that touch rust/** or the workflow; `workflow_dispatch` works once it is on master. Matrix arm go/rust, MySQL, `cadence-canary start --mode all` for 12 min. Rust image = rust/Dockerfile then rust/docker/Dockerfile.auto-setup (the intermediate image alone cannot run multiple services).

Excluded cases (need infra not in the gate): workflow.searchAttributes, workflow.batch (ES), workflow.archival.history/visibility (archival), workflow.CrossCluster.parent (multi-cluster; times out on Go too). Pass = >0 workflow.sanity COMPLETED and 0 FAILED/TIMED_OUT/TERMINATED/CANCELED. Record run URL, head SHA, Rust binary SHA256 and conclusion in memory/evidence/.

First results (run 46840299735, cadence-server 7383164d…, cadence-history a6e8bda2…): Go 21/21 sanity passed; Rust 0/11. Rust fails workflow.signal (signal.external child never closes, WorkflowExecutionAlreadyStarted), workflow.cancellation (child not cancelled) and workflow.reset (timeout, likely blocked by the same signal-delivery bug). Summaries in memory/evidence/canary-20261202/.
