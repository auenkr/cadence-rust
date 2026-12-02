# Matching PostgreSQL production validation probe flake (2026-12-02)

## Root cause

The failed attempt was not the ephemeral listener-port race fixed for the Frontend metrics scrape. Its Go baseline services started and remained alive, and the probe reached the Rust Matching SDK checks. The failure was the paced activity dispatch assertion in `tests/matching-service-compat.cjs`: observed poll latencies were `[9,7,7]` ms, below the required 500 ms cumulative delay for polls 2 and 3. Both Rust Matching members agreed on the task-list owner before the probe, excluding the known owner-split case. Attempt 2 passed on the same head, making this a transient Matching dispatch pacing result, not a port allocation race. This is a Rust service behavior assertion; this change does not weaken or alter it.

Attempt 1 artifacts: `gh run view 46921923160 --attempt 1 --log-failed`; artifact `15629930819`, whose `gate/run/probe.log` reports the pacing assertion and whose `results.json` has `probeExitCode: 1`. Attempt 2 artifact `15632072963` reports `probeExitCode: 0`.

## Revalidation

- Original master head: `3beb2804e78f36c9055b5312c8de86e6205ace37`.
- Requested branch: `fix-matching-pg-probe-flake` (based on `origin/master`).
- Workflow inputs to repeat: `lane=postgres`, `adaptive_retry_only=false`, `adaptive_trace=false`, `matching_gdb_diagnostic=false`.
- Revalidation runs (both still in progress at handoff): [46934962414](https://github.com/auenkr/cadence-rust/actions/runs/46934962414) and [46934964189](https://github.com/auenkr/cadence-rust/actions/runs/46934964189).
- Branch head SHA: `2c48b5e535090c6e799c6399adaf050e6a7b420d`.
