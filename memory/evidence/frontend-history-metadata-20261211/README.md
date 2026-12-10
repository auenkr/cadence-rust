# Co-located History metadata differential

The experiment starts from origin/master at `f0425018d` and restores the
runtime and harness from prototype head `33985424d`. The branch preserves
the 3,899 durable echoes/s target. No service migration completion is
inferred from these experiments.

## Request selection

The same-process branch requires a `colocated-history` build of
`cadence-server`, `CADENCE_COLOCATED_HISTORY=1`, and exactly the
Frontend, Matching and History roles. Typed dispatch also requires
`CADENCE_LOCAL_HISTORY=1`, a plaintext History listener and resolved
local ownership. Worker retains its own process. The bootstrap seed
must be the advertised History TChannel address, schema must be
installed before startup, and the OpenFeature provider is excluded
because it registers globally. Separate processes keep their own
listeners, identity, discovery and signal lifecycle. Remote peers,
ownership redirects, TLS, and non-gRPC routes keep their existing
transport.

The implementation checks the full outbound metadata map before
dispatch. A single-entry ASCII allowlist, an 8 KiB budget including
per-field accounting, and a 100 ms minimum timeout leave boundary
traffic on the existing gRPC channel. Binary metadata, duplicate
keys, unknown headers, malformed timeouts, dense metadata and uncertain
payloads use that channel unchanged. The six typed methods use the
existing History handler, limiter and ownership fence. A handler
result is evaluated once. The reply guard uses tonic's status
serialization and the observed Hyper/Axum initial header envelope,
with the existing body limits applied separately. The generated
success trailer for these methods contains only a fixed gRPC status.

The same process is still a shared failure domain. A guarded local
call can avoid real HTTP/2 connection state, including a connection
failure that would affect unrelated in-flight streams. The response
differential exercises the 16 KiB header boundary as well as the
separate h2 connection-wide abuse limit. The SQLite gate checks
durable rows, while the transport fixture records admission and uses
a controlled handler for post-cancellation commit timing.

## Hosted runs

| Run | Source | Evidence |
| --- | --- | --- |
| [48626182975](https://github.com/auenkr/cadence-rust/actions/runs/48626182975) | `12b7b21a1` | Restored prototype workspace checkpoint |
| [48628798519](https://github.com/auenkr/cadence-rust/actions/runs/48628798519) | probe `7f5c5ec4d`, binary `b680e4983` | Regression reproduced on prior executable |
| [48628791129](https://github.com/auenkr/cadence-rust/actions/runs/48628791129) | `7f5c5ec4d` | Fresh target with opt-in configuration |
| [48628783055](https://github.com/auenkr/cadence-rust/actions/runs/48628783055) | `7f5c5ec4d` | Guarded immutable release binaries, echo, activities, SIGKILL, mixed History and metadata |
| [48629428721](https://github.com/auenkr/cadence-rust/actions/runs/48629428721) | `e92ea422b` | Fresh workspace including the native Matching redirect fixture |
| [48629622272](https://github.com/auenkr/cadence-rust/actions/runs/48629622272) | `6690a5811` | Compact role coexistence only, on `t3/frontend-metadata-parity-compact` |
| [48630070312](https://github.com/auenkr/cadence-rust/actions/runs/48630070312) | probe `5293dea17`, binary `b680e4983` | Expected differential failure. Wire persisted zero oversized runs and typed persisted one |
| [48630453653](https://github.com/auenkr/cadence-rust/actions/runs/48630453653) | `ff9293ee4` | Workspace with the multiplexed-connection differential |

The first successful reproduction used the same archived binary for
both arms. The 17,000-byte `cadence-client-name` reached the public
TChannel API. With the wire History link, the SDK returned
`deadline-exceeded` and SQLite contained zero rows for the requested
start. The same SDK call on the original typed arm returned a run ID which
matched one execution and one current execution row. The other
accepted calls each had exactly one row in both tables. The harness
treats this historical divergence as an expected failing comparison.
Both live role hashes matched [the manifest](original-binaries.sha256).
[Wire results](original-wire.json) · [Typed results](original-typed.json) ·
[Hosted artifact, ZIP SHA-256 `c79d21b587eb56c69d517fead0e156e0b0bc66b853c3634ccfea2aff018e2fc8`](https://github.com/auenkr/cadence-rust/actions/runs/48630070312/artifacts/16448880576)

## Reproduce

All validation runs on standard public GitHub Actions runners.

```sh
gh workflow run rust-ci.yml --ref t3/frontend-metadata-parity \
  -f clean_target=true -f colocated_history_checks=true
gh workflow run local-history-benchmark.yml --ref t3/frontend-metadata-parity \
  -f shape=all
```

Run `shape=metadata` with the immutable release run ID and the full
source SHA to replay the expanded probe against the exact executable
used in the timing cells. The paired harness verifies the SDK and
server artifact manifests and hashes each live server and Worker
through `/proc`. The mixed gate also verifies live Go History
executables before and after restart.
