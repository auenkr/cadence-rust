# perf-write-overhead — History SQL write-path overhead (2026-11-30)

Branch `perf-write-overhead`, head d5974b2ba (code commit 611ee4e9c).

## Changes (no behaviour change)
1. `engine_cache.rs` WriteCancelGuard: borrows the transfer/timer task slices (`WriteCancelGuard<'a>`)
   instead of cloning both Vecs on every write. Drop still notifies the queues with persistence_error.
2. `tchannel.rs` handle_call: `handle_call` already runs in its own task per call (spawned in
   `connection()`), so the inner `tokio::spawn` was replaced by polling the handler in place with
   `catch_unwind`. Timeout still sends "Request timed out" then lets the handler finish (Go goroutine
   semantics); panics map to the same error string.

## Kept on purpose
- `grpc.rs` `detached()` spawn: tonic drops the request future when the client cancels; Go keeps running
  the handler (context isn't wired through to the write). Removing it would change semantics.
- `min_timeout.rs` `ensure_min_timeout`: a port of Go `ensureMinContextTimeout` (1 s minimum, WithTimeout);
  needed for parity.

## Gates (head d5974b2ba): all success
[rust-ci](https://github.com/auenkr/cadence-rust/actions/runs/46306942375) · [history-mixed-gate mysql](https://github.com/auenkr/cadence-rust/actions/runs/46307002476) · [cassandra](https://github.com/auenkr/cadence-rust/actions/runs/46307006397) · [history-restartgate mysql](https://github.com/auenkr/cadence-rust/actions/runs/46307009913)

## Same-job MySQL c16, 5 reps; old = origin/master (4bf606fea), +aa control
| run | CPU | new hist sha | old hist sha | p95 old→new | A/A p95 | hist CPU-s old→new | wf/s old→new |
|--|--|--|--|--|--|--|--|
| [1](https://github.com/auenkr/cadence-rust/actions/runs/46307013067) | 7763 | aacded595f32 | 075eb5375597 | 345→344 | 341 | 10.3→10.3 | 63.2→63.7 |
| [2](https://github.com/auenkr/cadence-rust/actions/runs/46307016037) | 8573C | 29642975125e | 075eb5375597 | 388→396 | 399 | 7.1→7.0 | 68.6→67.7 |
| [3](https://github.com/auenkr/cadence-rust/actions/runs/46307019449) | 9V74 | aacded595f32 | 53da0a3538ce | 338→340 | 340 | 9.9→9.9 | 64.4→64.5 |

(sha differs per runner via jemalloc LG_VADDR — fixed separately on repro-build-8573c.)

**Verdict: PASS (safe, neutral).** Gates green; every delta is within the A/A spread; no measurable
latency or CPU gain at c16. The removed work is real, but below this benchmark's resolution.
