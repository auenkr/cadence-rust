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
| [48626182975](https://github.com/auenkr/cadence-rust/actions/runs/48626182975) | `12b7b21a1` | Restored prototype workspace checkpoint passed |
| [48628798519](https://github.com/auenkr/cadence-rust/actions/runs/48628798519) | probe `7f5c5ec4d`, binary `b680e4983` | Regression reproduced on prior executable |
| [48628791129](https://github.com/auenkr/cadence-rust/actions/runs/48628791129) | `7f5c5ec4d` | Fresh target with opt-in configuration |
| [48628783055](https://github.com/auenkr/cadence-rust/actions/runs/48628783055) | `7f5c5ec4d` | Guarded immutable release binaries, echo, activities, SIGKILL, mixed History and metadata |
| [48629428721](https://github.com/auenkr/cadence-rust/actions/runs/48629428721) | `e92ea422b` | Passed fresh workspace including the native Matching redirect fixture |
| [48629622272](https://github.com/auenkr/cadence-rust/actions/runs/48629622272) | `6690a5811` | Compact feature build, role aliases and invalid-topology rejection passed on `t3/frontend-metadata-parity-compact` |
| [48630070312](https://github.com/auenkr/cadence-rust/actions/runs/48630070312) | probe `5293dea17`, binary `b680e4983` | Expected differential failure. Wire persisted zero oversized runs and typed persisted one |
| [48630453653](https://github.com/auenkr/cadence-rust/actions/runs/48630453653) | `ff9293ee4` | Passed fresh Clippy and workspace tests with the multiplexed-connection differential |
| [48631368588](https://github.com/auenkr/cadence-rust/actions/runs/48631368588) | `4779c9d64` | Cancelled after compiling the superseded allowlist on thin LTO |
| [48636367578](https://github.com/auenkr/cadence-rust/actions/runs/48636367578) | harness `1015bbc7b`, binary `7f5c5ec4d` | Rejected oversized starts without rows in both arms. SIGTERM tore down Matching before History. The typed Frontend count exposed the missing default headers |
| [48637002116](https://github.com/auenkr/cadence-rust/actions/runs/48637002116) | `65e5cc354` | Fresh thin-LTO benchmark after adding the bounded SDK defaults |
| [48637009285](https://github.com/auenkr/cadence-rust/actions/runs/48637009285) | `65e5cc354` | Fresh opt-in workspace gate for the same runtime source |
| [48637942168](https://github.com/auenkr/cadence-rust/actions/runs/48637942168) | harness `d3a02cd97`, binary `7f5c5ec4d` | Bootstrap rejection replay using the same launcher and early allowlist |

The fat-LTO release archive contains the same Rust server, Worker and
Go SDK executables for all four jobs. Its source is
`7f5c5ec4d7f8e185fc2ffbfd081cea79355adfb3`. The later Rust changes on the
experiment branch add tests. The replayed durable gate runs on the same
release archive and uses the expanded metadata and graceful-stop checks.
[Binary manifest](guarded-release-binaries.sha256) ·
[Immutable archive, ZIP SHA-256 `d0912962841f420f0748a5212d54439c24f9c1a4d829df21e3765d60e618e6a7`](https://github.com/auenkr/cadence-rust/actions/runs/48628783055/artifacts/16451375375) ·
[Durable replay 48636367578](https://github.com/auenkr/cadence-rust/actions/runs/48636367578)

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

## Live SDK defaults

The first guarded executable rejected the oversized TChannel probe in
both modes and produced identical SQLite row counts. The typed
Frontend counters stayed at zero, although Matching recorded 12,400
typed decision starts in the first echo cell. The benchmark stopped
at its route coverage assertion. Source inspection found that the
TChannel entry point forwards `as` and `cn` as gRPC metadata. The
Go SDK also supplies `cadence-client-feature-flags`. These known
fields use the same byte budget and deadline check in the follow-up
candidate. This keeps the wire path for other metadata.
[Wire results](strict-allowlist-wire.json) ·
[Selected results](strict-allowlist-selected.json) ·
[Graceful-stop order](strict-allowlist-graceful-stop.txt) ·
[Replay artifact, ZIP SHA-256 `30070c7a802a9692ad6e227f6375ef8242e7007ce6feaebfdebe2940a0b4ad39`](https://github.com/auenkr/cadence-rust/actions/runs/48636367578/artifacts/16450428927)

## Transport boundary and compact results

At `e92ea422bc0d5e1553ce5af26cf719f27741029d`, fresh-target Clippy
exited zero before the workspace tests. The run passed 4,095 tests
across 59 suites, with 45 ignored. It also passed the Worker SQL schema
and PostgreSQL pool checks. Exactly 16,383 request header bytes reached
History once per arm. At 16,384 and 16,385, both arms had zero entries
and zero simulated writes. A 12,300-byte binary value exceeded the
limit after base64, and two repeated ASCII values exceeded it together.
Both were rejected before admission. Small binary and repeated cases
used the wire and admitted once. For an admitted request, the body and
trailers-only response limits were observed after one simulated write,
including below, at and above the response header threshold. The
80 ms fallback case and 180 ms typed case both returned the same
cancellation as the control and completed their one detached write.
Native Matching ran one attempt at the old owner and then exactly one
wire attempt at the new owner in both arms.
[Counter output](transport-boundaries.txt) ·
[Workspace logs, ZIP SHA-256 `1c5e5d76de4b7584f5c82b31c38977dd8025fd6bc00cd241273dd603aab11ecd`](https://github.com/auenkr/cadence-rust/actions/runs/48629428721/artifacts/16449221951)

The optional compact build was exercised on a separate validation branch
with both `compact-roles` and `colocated-history` configured. The same
debug ELF identified itself as `cadence-server`, `cadence-history` and
`cadence-worker` through the three role entry points. It rejected
co-location with only Frontend and Matching. Its SHA-256 was
`b056f77349631cdd1ff17ab779de7e29626ae22d23e6e52aace6ac9ed5a15013`.
This checks feature coexistence and entry-point routing.
[Compact smoke logs](https://github.com/auenkr/cadence-rust/actions/runs/48629622272/artifacts/16451085524)

## Remaining transport difference

The final fresh workspace run at
`ff9293ee4b0b0ef427d3dd39554f46f59c29ef08` passed Clippy, then 4,095
tests across 59 suites (45 ignored). It verified an expected difference
using a 70,000-byte error message and a second, already-admitted mutation on
the same HTTP/2 channel. The wire returned `ResourceExhausted` for both
the oversized response and the in-flight sibling. The typed arm returned
`Internal` for the oversized response, and the sibling returned its run
ID over the still-live channel. Each arm admitted two operations and the
fixture observed exactly two simulated writes, including the detached
sibling write after the wire failure.

Keep this implementation eval-only. Matching and Frontend derive retry
behavior from the wire status, so the response approximation can change
what a caller retries. Matching the one oversized-error code would still
leave the other in-flight call with a different outcome. Request metadata
alone cannot identify this case before admission because the error is
produced by the handler. The fixture uses the pinned HTTP/2 stack to
exercise the failure and does not claim a real deployment has emitted
a 70,000-byte History error.
[Counter output](multiplexed-connection.txt) ·
[Final workspace logs, ZIP SHA-256 `400fd56ecfa841310d097661dba0f8eb49a7cb7db819e76dc1de38e2ed5f8a7a`](https://github.com/auenkr/cadence-rust/actions/runs/48630453653/artifacts/16451119236)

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
