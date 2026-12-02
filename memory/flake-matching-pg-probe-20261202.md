# Matching PostgreSQL production validation probe flake (2026-12-02)

Attempt 1 of [46921923160](https://github.com/auenkr/cadence-rust/actions/runs/46921923160) failed in the Rust Matching SDK probe at tested head `3beb2804e78f36c9055b5312c8de86e6205ace37`. In artifact `15629930819`, `gate/run/rust-matching/paced-failure-trace.json` shows poll latencies of `[9,7,7]` ms, an activity limiter rate of 1, and agreement on the same task-list owner before polling and after failure. The Go services stayed up. The failed Rust binary SHA256 was `37fb34b29d1485f9e461143c3bbb4fc754782b7ee3f853f8b14ac3814fbc7fda`. Attempt 2 passed on the same head (artifact `15632072963`).

The probe scheduled activities before the first activity poll reported the 1 task/s rate. Matching could acquire tokens at its default 100,000 task/s rate before any poll arrived. Go's `taskMatcher.Offer` and `MustOffer` acquire a token before handing work to a poller, and Rust's `NativeQueueHandle::offer_sync_observed` and native reader do the same. Both use one bucket per task-list manager and preserve tokens already granted to in-flight offers when a poll lowers the rate. An in-flight sync offer and a buffered task with a previously granted token can both be ready when polling starts. The resized bucket can still supply one token. The precise ordering of old-rate grants was not instrumented in the failed attempt.

The paced activity list is single-partition in this lane. The three-partition overrides apply only to the named partition fixtures. Forwarded offers bypass the receiving parent's limiter in Go and Rust because the originating partition already acquired a token. The probe's reported rate of 1 and stable owner ruled out an unapplied rate or an observed owner split as the explanation for the measured failure. Go has the same timing window by inspection of its dispatch and rate-reporting paths.

The probe now starts the SDK activity poll and verifies the reported backing rate through DescribeTaskList before scheduling any activity. It uses a monotonic clock and completes tasks after measuring all three poll latencies, so time spent completing tasks does not count toward the delay between polls. It still requires all three expected payloads, at least 500 ms cumulative delay for polls 2 and 3, stable owner agreement, and an activity backing rate of 1.

## Child-partition sync forwarding

The audit also found a Rust parity gap specific to partitioned queues. Go `taskMatcher.Offer` returns before forwarding if the originating partition cannot acquire a token, and `taskListManagerImpl.AddTask` writes the task to the originating backlog. Both Rust add paths previously tried to forward a throttled sync offer, letting the parent accept a task whose child had acquired no token. Commit `fb134083264cd6b844c3f0db7d675b358fce7294` routes throttled offers straight to persistence. The native regression test sets the child's rate to zero and verifies one persisted activity and zero forwarded adds. The original PostgreSQL pacing failure occurred on a single-partition list, where the forwarding path was unavailable.

## Revalidation

Dispatch `matching-production-validation.yml` on a ref containing both fixes with `lane=postgres`, `adaptive_retry_only=false`, `adaptive_trace=false`, and `matching_gdb_diagnostic=false`. The workflow builds into a fresh, run-specific Cargo target directory and publishes `binary.sha256`.

- The parent thread landed both fixes on `master` at `c2e83372c84613375c5bd18321a4fa1b3b027cbb` and deleted the fix branch. The three final PostgreSQL repeats were dispatched against that master SHA after Matching CI passed.
- Clean-target Matching clippy and crate tests (including the zero-rate child regression) passed on `fb134083264cd6b844c3f0db7d675b358fce7294`. [46935508351](https://github.com/auenkr/cadence-rust/actions/runs/46935508351)
- Clean-target workspace clippy, workspace tests and the remaining workflow checks passed on `c2e83372c84613375c5bd18321a4fa1b3b027cbb`. [46957409075](https://github.com/auenkr/cadence-rust/actions/runs/46957409075)

| PostgreSQL run | Tested head | Conclusion | Rust Matching SHA256 |
| --- | --- | --- | --- |
| [46934962414](https://github.com/auenkr/cadence-rust/actions/runs/46934962414) | `2c48b5e535090c6e799c6399adaf050e6a7b420d` | success, pre-fix | `0a7575dd6d0a2d71548b9044e18834b9f55bd9d0c57eff97300dabaf31ddf477` |
| [46934964189](https://github.com/auenkr/cadence-rust/actions/runs/46934964189) | `2c48b5e535090c6e799c6399adaf050e6a7b420d` | success, pre-fix | `0c7d6bf752bddcc9b1d1b292b56a20dcdac5458eb21d6de1989d08f5423e7ec6` |
| [46935240707](https://github.com/auenkr/cadence-rust/actions/runs/46935240707) | `f58dfd69b18fda63097571a9058c3a09fd5f904e` | success, probe fix | `1609f4ca264d9bd8b0d4e70eb403dbdb121947ebe68ed31dc2342aca8fedc85f` |
| [46935242189](https://github.com/auenkr/cadence-rust/actions/runs/46935242189) | `f58dfd69b18fda63097571a9058c3a09fd5f904e` | success, probe fix | `821f7a23215f1e18a64e1035c2672aa42ac95824dcf584a8966b8e2500ab9e9e` |
| [46935243525](https://github.com/auenkr/cadence-rust/actions/runs/46935243525) | `f58dfd69b18fda63097571a9058c3a09fd5f904e` | success, probe fix | `8bf1c880ff15d516d1fadfba834e0a175d3201abf6a93bdf0dead8e3b701535b` |
| [46935573556](https://github.com/auenkr/cadence-rust/actions/runs/46935573556) | `c2e83372c84613375c5bd18321a4fa1b3b027cbb` | success, both fixes | `00e5ea0c63c5f684d740764369cdcdc7041cd42586dd6fd2d7232d21dd23ade3` |
| [46957299279](https://github.com/auenkr/cadence-rust/actions/runs/46957299279) | `c2e83372c84613375c5bd18321a4fa1b3b027cbb` | success, both fixes | `ce3de853de80ebb0b1b9016ce7425446264f72462060d1240e084533557f8bd0` |
| [46957403934](https://github.com/auenkr/cadence-rust/actions/runs/46957403934) | `c2e83372c84613375c5bd18321a4fa1b3b027cbb` | success, both fixes | `4afcf02e6826525d57ad92fbb3b8528567b8796dd8aca628143ed010bf460c98` |
| [46957293086](https://github.com/auenkr/cadence-rust/actions/runs/46957293086) | `c2e83372c84613375c5bd18321a4fa1b3b027cbb` | success, both fixes | `9bcb143b0692e3514b3976d735f5990d7629a9c35dd7a8046d431dd244db1abe` |
