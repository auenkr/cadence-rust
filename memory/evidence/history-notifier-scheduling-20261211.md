# History event notification scheduling on the fixed SDK workload

The audit branches from master `7f29369eb83f0a6bdac8677eb690472c2057f492`. Both workloads use the pinned Go SDK `v1.4.0-rc.3` over TChannel, 1 KiB payloads, disabled stickiness, and closed-loop concurrency 128. Echo executes one activity. The ten-activity shape executes five serial and five concurrent activities. The driver calls `WorkflowRun.Get`, whose SDK iterator long-polls for the close event with the run ID and history continuation. The four stack processes share two logical CPUs, and the SDK is pinned to the other two. At 3,899 successful workflows/s the entire stack has 0.513 CPU-ms per success. [SDK driver](../../evals/e2e/frontend-gate/benchmark/main.go) · [SDK dependency](../../evals/e2e/frontend-gate/go.mod) · [SDK close-event iterator](https://github.com/uber-go/cadence-client/blob/v1.4.0-rc.3/internal/internal_workflow_client.go#L260)

## Source audit

Rust's History crate inherits workspace edition 2021 and resolves Tokio 1.53.3. The live engine owns a notifier per assembled shard engine. Its adapter synchronously dispatches each notification under the notifier's subscriber-map mutex. The generic notifier also has a 1,000-slot global queue and daemon, but the assembled adapter bypasses that queue. Each successful subscription allocates a one-slot Tokio subscriber channel, an unbounded adapter channel, and one forwarding task. Each accepted event travels first as a shared notification and then, after converting and cloning its identifiers and version histories, as an owned value. The enqueue in the first channel can wake the forwarder, and the send in the second can wake the RPC. Unwatch removes the sender and may wake the waiting forwarder to exit. [Rust workspace](../../rust/Cargo.toml) · [Dependency lock](../../rust/Cargo.lock) · [Adapter](../../rust/crates/cadence-history/src/wiring/assembly/engine_factory.rs#L45) · [Notifier](../../rust/crates/cadence-history/src/events/mod.rs#L380)

Go History uses a service-owned daemon that admits events through a nonblocking 1,000-slot queue and dispatches from that goroutine. Go gives the RPC one one-slot subscriber channel and fans out with a nonblocking send while holding the map transaction. There is no per-subscription relay. Service shutdown stops the Go daemon, and an RPC defers unwatch. Both Go and Rust publish after successful updates and conflict resolution and share the subscribe-then-reload race closure. The Rust RPC uses a drop guard through the reload and select, tests branch membership before returning on an observed close/advance, and on timer expiry returns the last state processed by that RPC. RPC and wire handling accept the same Go SDK continuation. [Go handler lifecycle](../../go/service/history/handler/handler.go#L221) · [Go notifier](../../go/service/history/events/notifier.go#L125) · [Go post-write notification](../../go/service/history/execution/context.go#L904) · [Go long poll](../../go/service/history/engine/engineimpl/poll_mutable_state.go#L238) · [Rust post-write notification](../../rust/crates/cadence-history/src/wiring/assembly/engine_cache.rs#L828) · [Rust long poll](../../rust/crates/cadence-history/src/engine/poll_mutable_state.rs#L206) · [Frontend continuation](../../rust/crates/cadence-frontend/src/workflow_matching.rs#L1150)

A direct read from the original Rust receiver changes effective buffering. The forwarder can drain the one-slot channel into its unbounded output while the RPC reloads or is descheduled. For example, a first event can already be in the output queue when a second event arrives. The existing adapter may admit both, and a direct reader with the first event still in the one-slot queue drops the second. This can affect returned state at timeout and which branch-change error the RPC encounters. Go's subscriber channel alone is one slot, but Go's shared asynchronous admission changes the timing and global drop boundary too. Matching Go's one-slot subscriber type alone cannot establish equivalence for Rust's current delivery. Similarly, a subscriber-presence check taken before dispatch can straddle subscription and recheck. A no-subscriber fast path that preserves dispatch admission must establish absence at the existing mutex and preserve observer behavior and mutation ordering.

## Uninstrumented CPU attribution

[Hosted stock profile](https://github.com/auenkr/cadence-rust/actions/runs/48653931933) succeeded at harness head `483dbe50117fd33d5a336fb3e95f683c228d7ad3` with runtime source `bb2d5c49caebc2828e37eb9ad77b74f5e62e8370`. The three notifier/poll files, update and conflict-resolution producers, and SDK driver are identical at the audit base. The Rust trees differ in Matching History peer code. The [downloaded artifact](https://github.com/auenkr/cadence-rust/actions/runs/48653931933/artifacts/16458639060) matched GitHub's published SHA-256. The stock profile measured 6,000 echoes and 1,800 ten-activity workflows with zero failures on disk-backed SQLite WAL/FULL. The reducer verifies the ZIP hash, maps samples to verified live PIDs, and sums the CPU-clock period once per scope. [Exact samples, tails, and live hashes](history-notifier-scheduling-20261211/stock-cpu.json)

| Sample scope in CPU-ms per successful workflow | Echo | Ten activities |
| --- | ---: | ---: |
| Total server stack, cgroup | 15.128 | 66.525 |
| Detached forwarding task | 0.0155 | 0.1088 |
| All subscription, teardown and forwarding frames | 0.0206 | 0.1317 |
| Notification production and dispatch frames | 0.0120 | 0.0401 |
| All named notifier paths, counted once per sample | 0.0326 | 0.1718 |
| All named notifier and poll paths, including Frontend and History RPCs | 0.0773 | 0.3780 |

The detached task represents 0.10% and 0.16% of cgroup stack CPU. The broader 0.51% and 0.57% group includes the full named RPC paths, which would still execute after collapsing a channel. A deliberately generous sensitivity case assigns ten times that entire broad group to removable CPU. Even with that assumption, the two-CPU ceilings rise only from 132 to 139 echoes/s and from 30.1 to 31.9 ten-activity workflows/s at the stock cgroup cost. This is a sensitivity bound for the sampled paths. Sampling can miss short frames and unlabeled scheduler, allocator, or kernel work. Waking a task can also affect wall latency independently of its sampled CPU. The reported p95 and p99 are stock measurements, with no candidate comparison.

## Hosted operation census

The [operation census](https://github.com/auenkr/cadence-rust/actions/runs/48685962330) succeeded at `155885fb194504cfc6d35dd3aa1451ca07da2862`. The runner rebuilt release History, Frontend, and Matching at the audit base with notifier tracing in History, then verified the running executables and pinned SDK against their SHA-256 digests. The [artifact](https://github.com/auenkr/cadence-rust/actions/runs/48685962330/artifacts/16477810758) matched GitHub's published SHA-256. The census groups by the exact workflow and run IDs returned by the SDK. Warmup and unrelated traffic are excluded from the cohort counts and remain available in the process totals.

| Whole operations per success | Echo (1,000) | Ten activities (350) |
| --- | ---: | ---: |
| Subscriptions | 1 | 1 |
| Forwarding tasks spawned, started, and stopped, each | 1 | 1 |
| One-slot subscriber channels created | 1 | 1 |
| Unbounded adapter channels created | 1 | 1 |
| Notification dispatches | 5.080 | 29.606 |
| Dispatches with no subscriber | 0 | 0 |
| Global queue enqueue attempts | 0 | 0 |
| Successful message sends per channel | 5.080 | 29.606 |
| Messages received per channel | 5.080 | 29.606 |

The operation census saw no subscriber-mailbox send failures and no no-subscriber dispatches, including warmup. Each dispatch was received by the forwarder and then by the poller. The global queue had no traffic, consistent with the assembly source. The forwarding task was initially scheduled once per subscription, apart from later receiver wakes.

The [wake census](https://github.com/auenkr/cadence-rust/actions/runs/48686328693) succeeded at `9936f821b6168fa979fd33859a623cbd9e61a227`. It wrapped each channel's receiver waker and recorded actual callbacks with the measured workflow and run IDs. A callback can signal a message, closure, or cooperative rescheduling, and Tokio may coalesce callbacks into one task poll. The probe covers the two receiver wakers. Task spawn and timer wakes are outside that measurement. [Verified wake artifact](https://github.com/auenkr/cadence-rust/actions/runs/48686328693/artifacts/16477941473) · [Both census reductions, CPU timings, and executable hashes](history-notifier-scheduling-20261211/census.json)

| Wake census per successful workflow | Echo (1,000) | Ten activities (350) |
| --- | ---: | ---: |
| Dispatches | 5.074 | 29.811 |
| Dispatches without a subscriber | 0.002 | 0.003 |
| Messages delivered per channel | 5.072 | 29.806 |
| Forwarder receiver wake callbacks | 6.072 | 30.806 |
| RPC receiver wake callbacks | 5.072 | 29.803 |
| Both receivers' wake callbacks | 11.144 | 60.609 |
| Initial forwarder task schedules | 1 | 1 |

The forwarder received exactly one more callback per workflow than it received messages, consistent with its sender being dropped on unwatch. The RPC received one callback per echo message and one fewer callback than messages across the ten-activity cohort. The latter also recorded one unsuccessful subscriber send among 10,433 attempts, exercising why the drop boundary matters. Across both shapes the wake census had 3 dispatches with no subscriber among 15,508, or 0.019%. The operation census found zero. The probes add diagnostic overhead and the runners used different CPU models, so the timing differences between censuses do not estimate an optimization effect.

Both hosted censuses completed all workflows without failures. Each cell SIGKILLed the four services, restarted them on the same two SQLite WAL database inodes, and verified the completed history and expected activity count for a sampled run. The harness verifies live binaries and the built-in WAL synchronous FULL default. The ext4 mount used `nobarrier`, so these checks cover process-loss recovery. The SDK SHA-256 was `e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970` across the stock profile and both censuses. Release History SHA-256 was `038876948fe82c0b953be7dcde355b65d2171ab99bdfdb5f9588864a713a65e7` for the operation census and `594db5949f6c398cf5f4a2d30401818234bbae49a61033ba2de2df71eb4f49ad` for the wake census.

## Disposition and reproduction

Archive at attribution. Removing the measured forwarding task CPU would save about 0.015 and 0.109 CPU-ms per successful workflow. Even the broader CPU attribution is small against the stack's measured cost, and directly replacing the relay can change which notifications the RPC receives. The no-subscriber path had three potential hits across both censuses. This branch retains the report and verified reductions. The release comparison, Go peer gates and fresh uncached workspace Clippy and tests were conditional on retaining a production candidate.

The [operation census source](https://github.com/auenkr/cadence-rust/tree/155885fb194504cfc6d35dd3aa1451ca07da2862/evals/benchmark/notifier-audit) and [wake census source](https://github.com/auenkr/cadence-rust/tree/9936f821b6168fa979fd33859a623cbd9e61a227/evals/benchmark/notifier-audit) contain the exact harness. Their [hosted workflow](https://github.com/auenkr/cadence-rust/blob/9936f821b6168fa979fd33859a623cbd9e61a227/.github/workflows/notifier-audit.yml) rebuilds the diagnostic binaries on standard Ubuntu. Use the same pinned [media bundle workflow](https://github.com/auenkr/cadence-rust/blob/b1a99c65a7d29914e82874ee1e85133b7677628b/.github/workflows/sqlite-media-wait.yml) to regenerate the runtime bundle after expiry. Supply its new run ID to the census workflow and preserve the bundle hash and source-tree verification. [CPU reducer](history-notifier-scheduling-20261211/profile.py) · [Census reducer](history-notifier-scheduling-20261211/census.py)
