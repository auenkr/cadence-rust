# Matching PostgreSQL production validation probe flake (2026-12-02)

Attempt 1 of [46921923160](https://github.com/auenkr/cadence-rust/actions/runs/46921923160) failed in the Rust Matching SDK probe at tested head `3beb2804e78f36c9055b5312c8de86e6205ace37`. In artifact `15629930819`, `gate/run/rust-matching/paced-failure-trace.json` shows poll latencies of `[9,7,7]` ms, an activity limiter rate of 1, and agreement on the same task-list owner before polling and after failure. The Go services stayed up. Attempt 2 passed on the same head (artifact `15632072963`).

The probe scheduled activities before the first activity poll reported the 1 task/s rate. Matching could acquire tokens at its default 100,000 task/s rate before any poll arrived. Go's `taskMatcher.Offer` and `MustOffer` acquire a token before handing work to a poller, and Rust's `NativeQueueHandle::offer_sync_observed` and native reader do the same. Both use one bucket per task-list manager and preserve tokens already granted to in-flight offers when a poll lowers the rate. An in-flight sync offer and a buffered task with a previously granted token can both be ready when polling starts. The resized bucket can still supply one token. The precise ordering of old-rate grants was not instrumented in the failed attempt.

The paced activity list is single-partition in this lane. The three-partition overrides apply only to the named partition fixtures. Forwarded offers bypass the receiving parent's limiter in Go and Rust because the originating partition already acquired a token. The probe's reported rate of 1 and stable owner ruled out an unapplied rate or an observed owner split as the explanation for the measured failure. Go has the same timing window by inspection of its dispatch and rate-reporting paths.

The probe now starts the SDK activity poll and verifies the reported backing rate through DescribeTaskList before scheduling any activity. It uses a monotonic clock and completes tasks after measuring all three poll latencies, so completion RPCs cannot refill the bucket between measured polls. It still requires all three expected payloads, at least 500 ms cumulative delay for polls 2 and 3, stable owner agreement, and an activity backing rate of 1. The change is confined to the probe.

## Revalidation

Dispatch `matching-production-validation.yml` on `fix-matching-pg-probe-flake` with `lane=postgres`, `adaptive_retry_only=false`, `adaptive_trace=false`, and `matching_gdb_diagnostic=false`. The workflow builds into a fresh, run-specific Cargo target directory and publishes `binary.sha256`.

- Pre-fix revalidation at `2c48b5e535090c6e799c6399adaf050e6a7b420d`: [46934962414](https://github.com/auenkr/cadence-rust/actions/runs/46934962414), [46934964189](https://github.com/auenkr/cadence-rust/actions/runs/46934964189).
- Fixed probe at `f58dfd69b18fda63097571a9058c3a09fd5f904e`: [46935240707](https://github.com/auenkr/cadence-rust/actions/runs/46935240707), [46935242189](https://github.com/auenkr/cadence-rust/actions/runs/46935242189), [46935243525](https://github.com/auenkr/cadence-rust/actions/runs/46935243525).
