# Live Worker diagnostics report parity

The [failed mixed-cluster run](https://github.com/auenkr/cadence-rust/actions/runs/47777349314) tested source `ab4f81156788c68e9cf36ca1a791e2184a749f56` with pinned Go `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. Its Rust Worker process matched the built binary SHA256 `35e3c85d2e440ec774946a161b5ca20ef248dabf470b52ab69bee11eb5d39462`. The Go control returned exit `0`. The Rust arm returned exit `1` at the `LastOngoingEvent` comparison with the target's penultimate history event.

The `docker-dropin-e2e-out` artifact contains the target history, persisted diagnostics completion and closed query for each arm. In both arms the query equaled the decoded completion. Rust's embedded `DecisionTaskScheduled` event had two extra fields, `version: 0` and `decisionTaskScheduledEventAttributes.attempt: 0`. Removing exactly those fields from the captured Rust report reconciles the penultimate event with its persisted history and yields identical cross-arm reports after the gate's existing per-run normalization.

At the Go pin, `service/worker/diagnostics/invariant/timeout/timeout.go` copies the penultimate `types.HistoryEvent` into the execution timeout metadata. `service/worker/diagnostics/invariant/interface.go` encodes this metadata with `encoding/json`. In `common/types/shared.go`, `HistoryEvent` uses `omitempty` on scalar `eventId`, `version` and `taskId`. `DecisionTaskScheduledEventAttributes` also uses it on scalar `attempt`. Its `startToCloseTimeoutSeconds` is a pointer and a present zero is encoded. The Rust fix applies those scalar omissions in the existing Go JSON serialization mode and the timeout regression test checks the complete embedded event including a present zero duration.

The retry branches directly from the failed SHA and uses the same two sole-Worker arms and assertions. Dispatch `docker-dropin-e2e.yml` with `worker_impl=rust`, `worker_only=true`, `worker_diagnostics=true`, `db=mysql` and `canary=false`. The gate records both the source SHA and live Rust Worker executable SHA256 in its artifact.

The [focused mixed retry](https://github.com/auenkr/cadence-rust/actions/runs/47789150093) and [fresh-target Worker crate Clippy and tests](https://github.com/auenkr/cadence-rust/actions/runs/47789184003) both passed at `2c824d0e42a4e63e85047524686c3ce416583920`. The mixed run's `docker-dropin-e2e-out` artifact records Rust Worker executable SHA256 `11e9a2a9729a2195991f7f003a32b32e759d1c6ec388800c80de18ba499784d3` in `worker-build.txt` and in the live Rust Worker process snapshots before and after the comparison. Both arms exited successfully and `worker-diagnostics.diff` was empty.

## Scanner integration candidate

Branch `t3/integrate-worker-live-query-diagnostics` merges `176610945f1fd6033f6a4723c88e253f2e6e72fa` into scanner integration base `b20334421856eb718d9f11728d9ba693b7450956`. The Rust files and diagnostics report comparator match the diagnostics branch byte for byte. Dispatch input checks and Bash syntax checks confirmed that diagnostics and scanner idle metrics are separate Worker-only modes and the default Worker-only path still runs the restart gate. Both reusable canary jobs retain their parallel E2E wiring. The workflow rejects a dispatch that selects both Worker-only modes.

Both runs below were in progress at handoff. GitHub confirmed that both dispatched against `b2ab3de8349f1ccac8edf5ff372ee9501505867f`.

- Workspace Clippy followed by workspace tests on a fresh uncached target with `clean_target=true`. [Run 47802196631](https://github.com/auenkr/cadence-rust/actions/runs/47802196631)
- Mixed diagnostics comparison with `worker_impl=rust`, `worker_only=true`, `worker_diagnostics=true`, `worker_scanner_idle=false`, `db=mysql`, and `canary=false`. The integrated Rust Worker SHA256 is pending and will be in `docker-dropin-e2e-out/worker-build.txt`. [Run 47802196222](https://github.com/auenkr/cadence-rust/actions/runs/47802196222)
