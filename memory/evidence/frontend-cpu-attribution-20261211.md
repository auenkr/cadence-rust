# Frontend request-path CPU on stock durable SQLite

The isolated worktree started at origin/master `6cded571f8c0478a10df5269717f4bd04cb791c4`. The lane profiles Frontend only. It keeps the existing History branch reads, workflow transitions and SDK behavior. The stock tree is `2f9ff9347f9490ebfccb294c7ce3fcbc1f46c127`, also present at `5fd407cc0af5d0a1b125f9d09b4ff9e255749b58`. The hosted benchmark downloads that source's existing optimized, symbolized [release artifact](https://github.com/auenkr/cadence-rust/actions/runs/48657738314/artifacts/16464114579). It verifies the artifact digest published by GitHub, the inner archive digest, the Rust, Go and overlay tree IDs, the exported ELF manifest, and the hashes of the four live processes.

The measurement uses fresh disk-backed SQLite workflow and visibility databases on each cell with WAL, schema version 0.1 and the bundled FULL WAL default. Frontend, Matching, History and Worker processes share two logical CPU IDs and an 896 MiB no-swap cgroup. The original SDK and observer use different logical CPUs. Echo is 6,000 measured workflows after 200 warmups and ten activities is 1,500 after 100. Both use the original client over TChannel, 1,024-byte payloads, concurrency 128 and disabled stickiness. The dispatch builds the frozen SDK with Go 1.26.2, checks SHA-256 `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7`, and runs one recorder-off/on comparison per workload on a different hosted runner. The activity runner uses the reverse order. The recorder takes Frontend software CPU-clock samples with an event period of 2.5 million nanoseconds and DWARF unwinding. Perf data goes to host memory-backed scratch space. Stack-wide cgroup CPU and role-level process ticks are observed between the SDK's measurement markers.

```bash
gh workflow run 448757436 --repo auenkr/cadence-rust --ref t3/frontend-cpu-attribution
python3 evals/benchmark/paired/frontend-cpu-report.py /path/to/unpacked/echo-{control,profile} /path/to/unpacked/activities-{control,profile}
```

| Run | Workflow head | Scope |
| --- | --- | --- |
| [48683542643](https://github.com/auenkr/cadence-rust/actions/runs/48683542643) | `78a865a88` | The stock release passed verification, and all 13,500 measured workflows succeeded. The collector rejected perf's exit code after the recorder wrote 6,968 echo and 9,556 activity samples. The resulting stacks were not exported. |
| [48684316708](https://github.com/auenkr/cadence-rust/actions/runs/48684316708) | `09c944022` | Retry accepting process SIGINT, logging recorder status, and pinning the SDK hash. |

The source audit found four places where Frontend can construct a representation solely to cross its own interfaces.

- Public Thrift dispatch builds a Thrift struct from the wire, creates the corresponding public API type, then converts that type to a JSON object for the local Workflow API. On successful typed replies it consumes the JSON object to reconstruct an API type and emits that type as a Thrift struct. The public SDK wire format constrains the first and last conversion, while admission, authorization, cluster redirection, metering and backend shaping currently consume the intermediate JSON.
- The production backend builds a Thrift envelope even when its selected History or Matching transport is gRPC. On a gRPC request this envelope is decoded into a typed Protobuf message. Several gRPC replies are turned back into Thrift structs even when the typed values are consumed in the same process. This bridge is separate from public ingress, and could be removed on gRPC without touching Go peer wire methods if its measured cost is large enough. A replacement needs to preserve error handling, missing fields, response shaping, and the runtime's choice of internal transport.
- Owner resolution calculates the shard or task-list partition and finds its owner on the cached live ring. The outbound gRPC call then looks up the selected address for the advertised gRPC endpoint, including on shard redirects. A single lookup could return both addresses for the common case. The second lookup currently sees a fresh membership snapshot and also covers retries redirected to a different address.
- Respond operations decode the same task token in metric tags, request preparation and identity validation. Some activity paths decode again for the blob policy, History routing parses only the routing selector from the token, and inline decision handoff can read it again for the next token. Reuse would need to preserve validation and error ordering. The previous lazy schedule callback prototype removed cloning from general dispatch and showed no repeatable CPU or throughput benefit. [Prior callback experiment](frontend-throughput-profile-20261210.md)

The target allows 0.513 stack CPU-ms per completion. On the fastest prior cell, the entire Frontend process cost 2.33 of 7.21 CPU-ms. Even removing all of it would leave 4.88 CPU-ms per workflow, for an idealized two-CPU ceiling of about 410 workflows/s before I/O and scheduling limits. The stock measurement below checks the cost of the specific operations identified in the audit. [Fastest prior cell](unix-grpc-streams-20261211.md)

## Stock results

[Hosted run 48684316708](https://github.com/auenkr/cadence-rust/actions/runs/48684316708) succeeded at `09c944022474130ea0d4d16e10af219722b0c5c5`. All 15,000 measured workflows succeeded. Both databases retained their inodes and WAL mode through each cell. The four process CPU counters sum to stack cgroup CPU within 0.004 CPU-ms per completion in all four cells. Each cell recorded zero quota throttling and OOM events. Echo ran on one AMD EPYC 9V45 runner, and activities used one AMD EPYC 7763 runner. Both runners placed the service stack on CPUs 0–1 and the driver and sampler on CPUs 2–3.

| Workload | Recorder in execution order | Workflows/s | p95 / p99 ms | Frontend CPU-ms/workflow | Stack CPU-ms/workflow |
| --- | --- | ---: | ---: | ---: | ---: |
| Echo | Off | 174.12 | 1,282 / 1,582 | 2.712 | 9.312 |
| Echo | On | 166.45 | 1,486 / 1,609 | 3.055 | 10.032 |
| Ten activities | On | 22.95 | 7,623 / 8,114 | 24.313 | 73.684 |
| Ten activities | Off | 23.87 | 7,319 / 8,083 | 22.953 | 70.728 |

The recorder represented 95.09% and 95.30% of the Frontend process CPU in the sampled echo and activity cells. All 6,972 echo samples and 13,902 of 13,903 activity samples had a usable stack. The recorder returned SIGINT (`-2`) after flushing each file, which explains the first run's rejected result. Frontend CPU increased 12.66% in the echo pair and 5.93% in the activity pair with the recorder running. Full throughput fell 4.41% and 3.85%. The sampled shares describe the recorder-on cells. Their absolute CPU costs below are scaled to the recorder-on process CPU, which provides a generous budget for the audit.

| Disjoint Frontend attribution | Echo CPU-ms/workflow | Ten-activity CPU-ms/workflow |
| --- | ---: | ---: |
| Public Thrift wire decode / encode | 0.010 / 0.011 | 0.063 / 0.091 |
| Public TChannel frame assembly and I/O | 0.035 | 0.262 |
| Adapter and conversion | 0.142 | 1.390 |
| Owner routing | 0.041 | 0.327 |
| Internal RPC | 0.401 | 3.164 |
| Caller context, policy and metrics | 0.414 | 3.134 |
| Shared kernel socket work | 0.396 | 2.952 |
| Other kernel work | 0.464 | 3.589 |
| Frontend-side History branch read | 0.230 | 1.749 |
| Other handler and dispatch | 0.149 | 1.088 |
| Other runtime and unresolved | 0.764 | 6.504 |

Public framing records samples with concrete TChannel symbols. The kernel socket row contains the otherwise unattributed TCP and socket paths, where the stacks do not identify the peer or direction. Internal RPC includes protobuf, Tonic and HTTP/2 work. Kernel labels describe the active sample rather than the full socket cost. The route table reports only stacks that name a single route. Generic workflow dispatch, shared transport tasks, detached branch reads and short stacks often lack a method name. In both captures, about 16% of samples had one frame. Shared or unresolved route attribution was 90.13% for echo and 91.04% for activities. These sample counts are lower bounds on route-specific CPU, and they cannot be used as RPC counts. [Reducer](https://github.com/auenkr/cadence-rust/blob/d2823341c/evals/benchmark/paired/frontend-cpu-report.py) · [Machine-readable route and stage splits](frontend-cpu-attribution-48684316708/report.json)

| Route identifiable by stack symbols | Echo samples | Ten-activity samples |
| --- | ---: | ---: |
| PollForDecisionTask | 263 | 600 |
| RespondDecisionTaskCompleted | 169 | 317 |
| StartWorkflowExecution | 122 | 46 |
| PollForActivityTask | 10 | 195 |
| RespondActivityTaskCompleted | 9 | 40 |
| GetWorkflowExecutionHistory | 30 | 18 |
| Internal mutable-state call mentioned without a public route | 85 | 29 |

## Disposition

Archive this lane with no runtime prototype. The request- and reply-side internal gRPC conversion bridge had identifiable costs of 0.023 and 0.191 CPU-ms per completed echo and ten-activity workflow respectively, summed across both directions in each workload. Each cost was below 0.3% of total stack CPU. The named public Thrift-to-JSON request and JSON-to-Thrift response adapters together cost 0.068 ms per echo and 0.588 ms per ten-activity workflow. A further 0.043 and 0.530 ms respectively appeared in generated visitors deserializing history events from JSON without a recoverable call site. The whole sampled conversion group was 1.42% of echo stack CPU and 1.89% of activity stack CPU. Even removing every sampled conversion, owner-routing, public framing and public wire-codec operation would save only 2.37% and 2.90% of stack CPU, with ideal ceilings rising from 199.35 to 204.20 echoes/s and 27.14 to 27.95 ten-activity workflows/s on the corresponding recorded cells. Those ceilings assume zero CPU for the replacement and include required work. They describe an optimistic calculation for the identified groups and leave unassigned work outside the estimate.

The costlier named stages combine operations the SDK and both downstream services still require, including socket I/O, owner selection, deadline and caller propagation, authorization and metering. The capture did not connect the remaining runtime and allocation samples to a single redundant whole operation. The measured bridge and the possible routing and token reuse do not justify changing the request contract on this evidence. No candidate was built, so there are no candidate release pairs, mixed-peer, SQLite recovery, Clippy or workspace test results for this lane.

| Live executable | SHA-256 in all four cells |
| --- | --- |
| Frontend and Matching | `f9c1feb8c929f751c77611dd85eee7f21f9dba57914c250207996b06d8dc3eae` |
| History | `664cf34df0b72c9b29f84b8c20302381509415cdeaa641a05afec3556a635f82` |
| Worker | `28b7cec2ecaf94e38545e794745feb3645629f773f2444abd5843b965b17e089` |
| Frozen original SDK | `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7` |

The downloaded echo ZIP matched GitHub digest `dd5f8ccb679d7bce0e4dbd1146be1cf55423af7f5d909b3925f9f786135d9eab`. The activity ZIP matched `ad6c34fd774019eea44d9f50f6712b7253be32077e7c550f4a0c94cae57986a7`. The archived branch keeps the symbol stacks, matching manifests, CPU counters, database checks and SDK summaries after artifact expiry. [Archived evidence](https://github.com/auenkr/cadence-rust/tree/d2823341c/memory/evidence/frontend-cpu-attribution-48684316708) The raw archives also contain full sample and latency records. [Echo archive](https://github.com/auenkr/cadence-rust/actions/runs/48684316708/artifacts/16473402896) · [Ten-activity archive](https://github.com/auenkr/cadence-rust/actions/runs/48684316708/artifacts/16474002560)
