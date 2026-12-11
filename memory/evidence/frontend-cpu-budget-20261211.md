# Frontend echo CPU envelopes

The target is 3,899 sustained durable echo completions/s on two server logical CPUs, or 0.513 CPU-ms per echo for all roles. The earlier durable measurements left about 3.59 CPU-ms per echo outside History. The Frontend sampling run assigned about 90% of its samples to shared or unresolved routes. This isolated experiment starts from origin/master `4a134d7d47eb2e652cc4d763788b1c09f80dd840`. [History replay](history-native-replay-20261211.md) · [Stock Frontend profiles](frontend-cpu-attribution-20261211.md)

## Fixture and scope

The two cases use physical ThriftRW history batches and the matching 11-event SDK histories from the [durable capture](https://github.com/auenkr/cadence-rust/actions/runs/48692072932). The original fixture SHA-256 is `397810b1fc58c125715a6fd2a18a0f90a8f46e89d0f2294f48747f0688c3eb41`. The retained projection keeps workflow and run IDs, batch IDs and bytes, and the complete SDK event log. Its SHA-256 is `7ce78e57f40544fc224bfdce5f58a531cbc195f879a1b3a92080fc6a05708c52`. [Capture source](https://github.com/auenkr/cadence-rust/blob/d2f8d4f3b448e6198c77268b6c8d7a452322abbb/rust/crates/cadence-history/src/wiring/assembly/history_replay_echo.json)

The census weights each block of 1,000 echoes with 922 SDK-local activity handoffs and 78 Matching fallback handoffs. Both paths issue one start, two decision polls, two decision completions, one activity completion and one close-event history read per echo. The fallback adds one delivered activity poll. Reference counts are 7,078 successful public RPCs and 7,078 corresponding outbound peer calls per 1,000 echoes. Another verification call reads full history. The measured replay uses the captured nonsticky task shapes, deadline settings from the pinned SDK, local dispatch request and completion options, and 1,024-byte echo result. A separate high-level Go SDK check runs `ExecuteWorkflow`, `Get` and `GetWorkflowHistory` against each fixture over the public TChannel listener. [Route census](local-activity-dispatch-20261211.md)

The four arms pair real multiplexed Go YARPC TChannel with socket-free dispatch and generated gRPC peers with synchronous typed fixtures. Socket-free dispatch starts at public Thrift argument decode, invokes the same YARPC dispatcher, and serializes the reply. Both peer modes construct the same typed downstream requests and deliver the same shaped replies to the production Frontend. The gRPC mode uses the generated peer servers, protobuf codec, HTTP/2 and loopback TCP. Both roles share the fixture process with Frontend, so their server-side user and system CPU is included. The direct public arm includes the replay task scheduling and argument decoding. Raw-loopback client CPU is outside the server process and runs on a separate affinity pair. Per-core busy and IRQ ticks provide a check for CPU work outside the server process.

The production handler and wrappers run over a preloaded domain and captured History node store. The regular branch reader, blocking work, ThriftRW decoding and response shaping run in all cells. The fixture takes configured endpoint routing and an in-memory domain backend. The request buckets remain enabled with raised limits and the default no-op metrics sink. No durable mutations, real Matching queue, live discovery, parked success-path long polls, external metrics exporters, or competing server work run in the timed cells. The measured close read receives an already-completed reply. The peer CPU delta includes peer transport and dispatch as well as Frontend client transport. The captures anchor the workload, while repeated fake successes measure only the Frontend envelopes.

## Reproduce

```bash
gh workflow run frontend-budget.yml --repo auenkr/cadence-rust --ref t3/frontend-cpu-budget
```

The workflow uses a fresh optimized target on a standard hosted Ubuntu runner. The harness alternates the four cells over four repetitions, warms 1,000 workflows per cell, then measures 20,000 at concurrency 128. Each cell records process CPU ticks, server-core ticks, affinity, the peer and client request counts and source and binary hashes. Socket policy checks cover overlong identity, the minimum poll deadline, and cancellation of a pending Matching poll with the same poller ID, domain and task list. The test-only peer hook never links into the shipped service.

| Run | Head | Result |
| --- | --- | --- |
| [48709028020](https://github.com/auenkr/cadence-rust/actions/runs/48709028020) | `bca6df1d2` | Workflow configuration rejected before runner allocation. |
| [48709109695](https://github.com/auenkr/cadence-rust/actions/runs/48709109695) | `6915d9c81` | Passed capture preflight and original Go SDK build. |
| [48709584252](https://github.com/auenkr/cadence-rust/actions/runs/48709584252) | `e268201cb` | Superseded by the complete harness. |
| [48710909881](https://github.com/auenkr/cadence-rust/actions/runs/48710909881) | `911d9aaea69573e0e894c5a3570357bd3b184ee4` | Passed both Go builds and supplied the Rust and Go formatting patch. The original SDK binary matched the capture hash `e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970`. |
| [48710318738](https://github.com/auenkr/cadence-rust/actions/runs/48710318738) | `04748045d35a91bbebf6bda4d823e137553aca5e` | Frontend test compilation found a generated-service macro lifetime mismatch and a static method-label borrow. Both were corrected on the branch. |
| [48711413821](https://github.com/auenkr/cadence-rust/actions/runs/48711413821) | `90d695ea4` | Workspace Clippy completed type checking and flagged the fixture helper's large `tonic::Status` error type. The helper now follows the generated tonic interface with a scoped lint allowance. |
