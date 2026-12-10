# Co-located Frontend, Matching and History experiment

This branch starts at `554d5c72c97624ef1177c7bde60b9be6518b986c`.
It does not change SQLite database paths, transaction boundaries, task
acknowledgment, or shard fencing. The release comparison uses the original
shared SQLite WAL, independent of the split-WAL experiment.

`CADENCE_COLOCATED_HISTORY=1` with `--services=frontend,matching,history`
uses the standalone History launcher. Its TChannel and gRPC listeners and
distinct Ringpop identity start before Frontend and Matching. The experimental
layout requires the advertised History TChannel endpoint as the only seed
and excludes the process-global OpenFeature registration. The launcher waits
for the History membership subscription and initial shard acquisition before
starting the other two roles. Frontend and Matching drain before History
unregisters typed dispatch and withdraws its membership on graceful shutdown.
Worker stays in a separate process.

`CADENCE_LOCAL_HISTORY=0` is the same-process gRPC control.
`CADENCE_LOCAL_HISTORY=1` can route six workflow RPCs to the same
`GrpcHistory` service and request-admission state as the network listener.
Frontend requires both discovered endpoints to match the registered History
member. Matching uses the normal named gRPC peer resolver and validates the
workflow's shard in History's ring. The real handler still checks ownership
and the persistence range. Configured History TLS, OAuth, an unresolved or
remote peer, a redirect, invalid native strings and oversized requests use
normal transport. A response that exceeds a codec limit returns an error
after the same handler execution. The code keeps Frontend's existing
serialization into the internal request types. Matching's eligible
byte-string requests use the generated typed UTF-8 bridge. Both remove
the protobuf byte stream, HTTP/2, socket work and channel scheduling for
the selected calls. Both retain the gRPC handler's detached mutation
tasks, including their existing write deadlines. History can report
per-method entry counters via SIGUSR1 outside the measured interval.

## Hosted dispatches

| Run | Head | Purpose | Conclusion |
| --- | --- | --- | --- |
| [48609143032](https://github.com/auenkr/cadence-rust/actions/runs/48609143032) | `9ae22e61c` | Co-launch checkpoint | Formatting failed before compilation |
| [48610036800](https://github.com/auenkr/cadence-rust/actions/runs/48610036800) | `b883569d6` | Hosted formatting patch | Passed and applied |
| [48610616907](https://github.com/auenkr/cadence-rust/actions/runs/48610616907) | `a4384688f` | Fresh workspace Clippy and tests | Dispatched |
| [48610666119](https://github.com/auenkr/cadence-rust/actions/runs/48610666119) | `193a9887d` | First benchmark attempt | Superseded by corrected Worker feature selection |
| [48610801730](https://github.com/auenkr/cadence-rust/actions/runs/48610801730) | `b680e4983` | Release paired workloads, diagnostic pair and same-file SIGKILL | Dispatched |
| [48610925485](https://github.com/auenkr/cadence-rust/actions/runs/48610925485) | `b680e4983` | Go History remote churn | Checkout treated the abbreviated SHA as a branch name |
| [48611178760](https://github.com/auenkr/cadence-rust/actions/runs/48611178760) | `b680e4983`, Rust `a4384688f` | Go History remote churn with full source SHA | Dispatched |

The release and fresh workspace runs use the same Rust tree. The mixed gate
exercises the supported remote Go History route with the co-location
environment disabled. It does not qualify a single cluster containing both
a live local History owner and a live remote Go History owner.

## Reproduction

Dispatch from the isolated `t3/frontend-history-colocation` branch at the
corresponding run head. The paired harness verifies the shared immutable
release artifact and hashes the live Cadence binaries in every cell.
Each workload uses two reverse-order pairs on one runner with two service
CPUs and separate SDK CPUs. Both arms use identical release binaries,
fresh disk-backed SQLite databases with Go-installed schemas, SDK
TChannel, c128, 1,024-byte payloads and sticky execution disabled. Echo
measures 6,000 workflows after 200 warmups. The ten-activity shape
measures 1,500 after 100 warmups. The diagnostic pair uses perf on the
same server binary, with raw CPU samples and context-switch counts.
The echo recovery fixture SIGKILLs both Rust processes, checks the same
two SQLite inodes and live executable hashes after restart, and verifies
replay of a signal queued for an existing SDK workflow.

```sh
gh workflow run local-history-benchmark.yml --ref t3/frontend-history-colocation
gh workflow run rust-ci.yml --ref t3/frontend-history-colocation -f clean_target=true
gh workflow run frontend-mixed-gate.yml --ref t3/frontend-history-colocation \
  -f rust_ref=a4384688fd702515d3b9014c01a2d9cd3af0e34b -f fresh=true \
  -f kafka=false -f database=mysql -f two_history=true -f outbound_transport=grpc
```

The prior split-process wire study measured about five Frontend-to-History
and two Matching-to-History calls per echo. Named History transport frames
accounted for about 0.47–0.50 stack CPU-ms per completed workflow. That
estimate excludes unattributed wakeups and overlaps with some shared HTTP/2
frames. Use the paired measurements to quantify the actual removed work.
[Stock three-role CPU and wire attribution](https://github.com/auenkr/cadence-rust/blob/1488a6744/memory/evidence/history-link-transport-20261210.md)
