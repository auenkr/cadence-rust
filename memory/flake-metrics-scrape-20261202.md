# Frontend metrics scrape flake

[Original attempt 1](https://github.com/auenkr/cadence-rust/actions/runs/46912780589/attempts/1) failed on master at `3beb2804e78f36c9055b5312c8de86e6205ace37`. The Actions log printed `GATE SUMMARY failed: ['metrics-scrape']`. In [attempt 1's artifact](https://github.com/auenkr/cadence-rust/actions/runs/46912780589/artifacts/15623857911), `gate/run/steps.json` records `ConnectionResetError(104, 'Connection reset by peer')`; the metrics probe workflow started successfully. `gate/run/rust.yaml` configured loopback port 40355 and `gate/run/rust-frontend.log` recorded `Address already in use (os error 98)` on initial startup and several subsequent launches. The artifact does not identify the socket that occupied the port. [Attempt 2](https://github.com/auenkr/cadence-rust/actions/runs/46912780589/attempts/2) used port 55949 and passed all four metrics assertions.

The harness used `bind(..., 0)` to select the metrics port, then closed the socket before launching Frontend. This left the port in the runner's ephemeral range, where another socket could claim it. The harness now allocates the metrics port alongside the other service ports in the 10000–27999 range, checking for collisions while all allocator sockets are held. The scrape makes at most three attempts on transient transport errors. A complete response is subject to all four original assertions. Persistent connection errors still fail the gate.

Go Cadence's `go/common/config/metrics.go` supplies a warning callback to [Tally v3.5.8](https://github.com/uber-go/tally/blob/v3.5.8/prometheus/config.go). Tally invokes that callback and exits the listener goroutine when `net.Listen` fails. Rust's `MatchingMetricsRuntime::start` likewise logs the bind failure and continues service startup. The failure was in the harness's port selection, so the fix changes only the harness.

## GitHub Actions validation

Both runs target `121b09faa54019f5c04f28db07760b3fb7640e3c` on `fix-metrics-scrape-flake`. They use the original PostgreSQL, TChannel, two-History, debug and default queue settings, with `fresh=true` to disable the Cargo cache for validation.

- [Run 1](https://github.com/auenkr/cadence-rust/actions/runs/46933789431) succeeded using metrics port 16470.
- [Run 2](https://github.com/auenkr/cadence-rust/actions/runs/46933794421) succeeded using metrics port 27801.

Both artifacts report exit code 0, `GATE SUMMARY failed: []`, and all four metrics assertions passed without a retry. Both fresh builds produced these SHA256 hashes.

| Binary | SHA256 |
| --- | --- |
| `cadence-server` | `49ef5ac48dfdcdc658e3dd4f15bbdb314d73bdc4be5fb8d48ea66a475b55cdf4` |
| `cadence-history` | `d98f758e2d76fe365567696b98e06416feba071aa29c474039a5a69a8333ba18` |
