# Frontend echo CPU envelopes

The target is 3,899 sustained durable echo completions/s on two server logical CPUs, or 0.513 CPU-ms per echo for all roles. The earlier durable measurements left about 3.59 CPU-ms per echo outside History. The Frontend sampling run assigned about 90% of its samples to shared or unresolved routes. This isolated experiment starts from origin/master `4a134d7d47eb2e652cc4d763788b1c09f80dd840`. [History replay](history-native-replay-20261211.md) · [Stock Frontend profiles](frontend-cpu-attribution-20261211.md)

## Fixture and scope

The two cases use physical ThriftRW history batches and the matching 11-event SDK histories from the [durable capture](https://github.com/auenkr/cadence-rust/actions/runs/48692072932). The original fixture SHA-256 is `397810b1fc58c125715a6fd2a18a0f90a8f46e89d0f2294f48747f0688c3eb41`. The retained projection keeps workflow and run IDs, batch IDs and bytes, and the complete SDK event log. Its SHA-256 is `7ce78e57f40544fc224bfdce5f58a531cbc195f879a1b3a92080fc6a05708c52`. [Capture source](https://github.com/auenkr/cadence-rust/blob/d2f8d4f3b448e6198c77268b6c8d7a452322abbb/rust/crates/cadence-history/src/wiring/assembly/history_replay_echo.json)

The census weights each block of 1,000 echoes with 922 SDK-local activity handoffs and 78 Matching fallback handoffs. Both paths issue one start, two decision polls, two decision completions, one activity completion and one close-event history read per echo. The fallback adds one delivered activity poll. Reference counts are 7,078 successful public RPCs and 7,078 corresponding outbound peer calls per 1,000 echoes. Another verification call reads full history. The fixture sends 5.000 History and 2.078 Matching requests per echo. The earlier live in-process gRPC smoke counted 5.225 History and 2.063 Matching requests per successful echo over an 80-echo window. The fixture covers the successful delivered-task path and a single close-state lookup. [Live link census](in-process-memory-grpc-20261211.md)

The measured replay uses the captured nonsticky task shapes, deadline settings from the pinned SDK, local dispatch request and completion options, and 1,024-byte echo result. A separate high-level Go SDK check runs `ExecuteWorkflow`, `Get` and `GetWorkflowHistory` against each fixture over the public TChannel listener. [Route census](local-activity-dispatch-20261211.md)

The four arms pair real multiplexed Go YARPC TChannel with socket-free dispatch and generated gRPC peers with synchronous typed fixtures. Socket-free dispatch starts at public Thrift argument decode, invokes the same YARPC dispatcher, and serializes the reply. Both peer modes construct the same typed downstream requests and deliver the same shaped replies to the production Frontend. The gRPC mode uses the generated peer servers, protobuf codec, HTTP/2 and loopback TCP. Both roles share the fixture process with Frontend, so their server-side user and system CPU is included. The direct public arm includes the replay task scheduling and argument decoding. Raw-loopback client CPU is outside the server process and runs on a separate affinity pair. Per-core busy and IRQ ticks provide a check for CPU work outside the server process.

The production handler and wrappers run over a preloaded domain and captured History node store. The regular branch reader, blocking work, ThriftRW decoding and response shaping run in all cells. The fixture takes configured endpoint routing and an in-memory domain backend. The request buckets remain enabled with raised limits and the default no-op metrics sink. Timed cells replace durable mutations, the Matching queue, live discovery and parked success-path long polls with ready fixture replies. External metrics exporters and competing role CPU fall outside this envelope. The measured close read receives an already-completed reply. The peer CPU delta includes peer transport and dispatch as well as Frontend client transport. The captures anchor the workload, while repeated fake successes measure only the Frontend envelopes.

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
| [48711375907](https://github.com/auenkr/cadence-rust/actions/runs/48711375907) | `90d695ea47f52bf74bbfd5a690d98b4f7f06bd0b` | Passed release compilation, both SDK and policy checks on both peer modes, and all 16 timing cells. No formatting changes were applied. |
| [48712190904](https://github.com/auenkr/cadence-rust/actions/runs/48712190904) | `5c50472d7b268735f73f7c3c0b7689077618301f` | Successful uncached workspace formatting, Clippy and tests. 4,094 passed, zero failed, and 50 ignored. [Retained exit codes and target](frontend-cpu-budget-48711375907/workspace-48712190904) · [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48712190904/artifacts/16487671204) |

## Measured budget

All 320,000 timed fixture echoes completed, with 2,264,960 public requests and the same number of downstream exchanges. In each of the two public-listener verification cells, the peer counted 23 successful calls before cancellation. Frontend rejected the oversized identity and short poll deadline before either request reached the peer. The parked call brought the count to 24. The dropped public connection led to one Matching cancellation, which carried the original poller ID, domain and task list. The pending count returned to zero. The original Go SDK verified the expected start run ID, decoded 1,024-byte result, 11 event IDs and types, timestamps, and activity and decision links for both histories. [Raw cells](frontend-cpu-budget-48711375907/cells.json) · [Inline peer SDK and policy checks](frontend-cpu-budget-48711375907/socket-inline) · [gRPC peer SDK and policy checks](frontend-cpu-budget-48711375907/socket-grpc)

All four arms ran four times on one AMD EPYC 9V45 runner. Frontend and both fixture peers used logical CPUs 0–1, two SMT siblings. The driver and sampler used logical CPUs 2–3 on the other physical core. User and system columns are independent medians. Ranges show the minimum and maximum across the four repeats.

| Public ingress | Peer exchange | Process CPU-ms per echo | Range | User / system CPU-ms | Fixture echoes/s |
| --- | --- | ---: | ---: | ---: | ---: |
| Socket-free | Typed fixture | **0.501** | 0.480–0.540 | 0.464 / 0.039 | 3,960 |
| TChannel | Typed fixture | **0.713** | 0.684–0.749 | 0.570 / 0.143 | 2,749 |
| Socket-free | Loopback gRPC fixture | **1.109** | 1.086–1.177 | 0.895 / 0.215 | 1,738 |
| TChannel | Loopback gRPC fixture | **1.475** | 1.460–1.505 | 1.116 / 0.359 | 1,295 |

With the public listener held constant, the loopback gRPC peer exchange added **0.758 CPU-ms per echo** (paired range 0.747–0.794). With public sockets absent, it added **0.611** (0.581–0.655). The public listener added **0.215** (0.174–0.233) with the inline peer and **0.357** (0.328–0.393) with gRPC. The median paired interaction was **0.154** (0.101–0.189). The interaction shows that the public ingress cost depends on the peer exchange mode. The peer delta covers request encoding, peer dispatch and reply encoding, transport CPU and scheduling on both ends. The per-core busy sample for the fully wired case was 1.457 CPU-ms per echo versus 1.475 in process accounting. Per-core IRQ and softirq time was 0.073 ms per echo, with possible overlap with process accounting. [Paired differences](frontend-cpu-budget-48711375907/summary.json)

The typed-reply public TChannel arm alone costs **0.713 CPU-ms per echo**, 39% over the entire 0.513 CPU-ms target. Socket-free dispatch with typed replies uses 0.501 ms before production History execution, storage durability or Matching task delivery. These figures describe the tested handler and fixture. The lower envelope still contains production admission, Thrift/JSON conversions, task shaping, asynchronous branch reading and fixture work, so it cannot establish an inherent protocol floor. The extra gRPC work is substantial but eliminating even that entire fixture delta would leave the public arm over budget. The independent History replay used different hardware and sets the scale of History work on that runner.

The experiment supports a structural candidate that reduces repeated peer crossings together with core per-request or history-delivery work. Both transport effects include synthetic peer-side work, and their measured savings require validation with real task delivery and durability. The 0.713 ms inline-peer arm sets the remaining scale of work after an optimistic removal of the entire peer exchange. A joint design can evaluate whether the workflow owner can supply the exact decision history as part of task delivery, eliminating a separate branch read and wake while processing its acknowledged state. Validate the history bounds, version history, deadlines, cancellation, and retry behavior before assigning any savings to that operation. The previous in-memory gRPC experiment reduced durable echo system CPU by 16.33% while median throughput fell 5.17%, which gives a live control for interpreting the fixture peer delta. [In-memory gRPC release comparison](in-process-memory-grpc-20261211.md)

| Measured input or executable | SHA-256 |
| --- | --- |
| Optimized Rust Frontend fixture | `1d51e201436f63b7d15b4b64262c263ee8568e39233da6bf642d1ec2e7690a2d` |
| Original Go SDK echo driver | `e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970` |
| Go YARPC replay and SDK verification driver | `d6347d8016985d5ed7bd359deaaf8619012ebef3e02f5da07bc46856591c7379` |
| Hosted artifact ZIP, verified against the GitHub digest | `dbac63849bbf025387aa55458104b9925dcaafce62c72c09aa815125c296ec13` |

The optimized run used Rust 1.100.1 and Go 1.26.10. Its measurement head precedes the scoped Clippy allowance in `5c50472d7`. That follow-up changes lint handling only. [Hosted artifact](https://github.com/auenkr/cadence-rust/actions/runs/48711375907/artifacts/16485708674) · [Retained evidence](frontend-cpu-budget-48711375907)
