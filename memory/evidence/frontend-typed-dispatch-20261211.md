# Typed Frontend replies in the SDK echo fixture

This experiment starts at `75977dc689445fa3963430080d348061faecfc2c` on `origin/t3/frontend-cpu-budget`. The target is 3,899 durable SDK echoes/s on two server CPUs, or 0.513 CPU-ms per echo across all server roles. The dependency measured 0.713 CPU-ms with public TChannel and inline peer fixtures and 0.501 CPU-ms with socket-free dispatch and the same peers. [Dependency measurements](frontend-cpu-budget-20261211.md)

## Dispatch seam

The public TChannel listener decodes the normal Thrift arguments. `yarpc::dispatch_with_transport` then selects the installed `WorkflowApi` and `workflow_api::dispatch_thrift` uses its public request codec. The experiment retains that decode and the same JSON request. The authorizer can use the full public request body for decision poll and history reads. Redirect resolution, tagged metering, wrapper validation, rate limiting, version checks, and the handler's own validation still operate on the existing request. `HandlerApi` scopes the same original headers, caller type, isolation and partition settings, and inbound deadline.

The reply choice occurs after archive selection, poll admission, redirection, backend request preparation, respond identity and result limits, and creation of the outstanding-poll guard. Local decision poll, decision completion, and live history reads return the backend's typed reply through the wrapper and the common public Thrift success encoder. The Matching poll guard and backend's partition-specific poll tracking still cover the underlying call. Forwarded and archived JSON replies continue through the same codec, and the shared exception encoder handles both arms.

The selected routes account for five of the 7.078 public calls per echo. The typed arm removes five response serializations to JSON and five response deserializations from JSON per measured echo, including two decision histories and the close-event read. It also avoids the public JSON decision-field filter twice per echo. Typed task assembly, branch reads, ThriftRW history decoding, payload handling, continuation-token serialization, the public request JSON, and internal gRPC-compatible request and response conversions are still present. Decisions to dispatch activities locally and any returned decision task are shaped by the shared backend logic.

The alternative enters only through the Frontend test build with the loaded fixture and `FRONTEND_BUDGET_HANDLER=typed`. The shared service-core hook is enabled through the Frontend dev-dependency. The release measurement uses the same optimized test executable for both arms.

## Reproduce

```bash
gh workflow run frontend-budget.yml --repo auenkr/cadence-rust --ref t3/frontend-typed-dispatch
gh workflow run rust-ci.yml --repo auenkr/cadence-rust --ref t3/frontend-typed-dispatch -f clean_target=true
```

The measurement places the server and inline peers on the same two logical CPUs, separates the SDK driver and sampler, and alternates control and typed replies with both ingress modes. Each cell warms 1,000 echoes and times 20,000 across four repetitions at concurrency 128. The original Go SDK exercises start, decoded result and full history over TChannel. The public wire oracle compares hashes of the decoded and re-encoded reply structs, including empty polls and hints, a sticky returned decision task, paged history and version-bearing tokens, and validation failures. Both arms use the same elevated rate limits and a one-decision admission limit. The worker replay uses one decision per completion. The oracle verifies that a second decision is rejected before reaching History and that a dropped poll cancels the original Matching request. The timed replay uses fixed worker-side requests and synthetic successful persistence and Matching replies.

| Run | Head | Result |
| --- | --- | --- |
| [48715239521](https://github.com/auenkr/cadence-rust/actions/runs/48715239521) | `75977dc689445fa3963430080d348061faecfc2c` | Passed pinned fixture and Go SDK preflight. |
| [48715598844](https://github.com/auenkr/cadence-rust/actions/runs/48715598844) | `3fb8380235d2416367252e5f44d0f0fd9e21e10d` | Superseded by the comparison with the complete wire and SDK oracles. |
| [48716018141](https://github.com/auenkr/cadence-rust/actions/runs/48716018141) | `3b405c6a37721c779d0bcd6b273c39c6d50e4740` | Passed capture, original SDK and full-history Go observer compilation. |
| [48716224346](https://github.com/auenkr/cadence-rust/actions/runs/48716224346) | `96962e4e9c520c0904b9cf10c0c205b78f7387c6` | Passed formatting preflight and both pinned Go builds. |
| [48716149693](https://github.com/auenkr/cadence-rust/actions/runs/48716149693) | `96962e4e9c520c0904b9cf10c0c205b78f7387c6` | Optimized compilation passed. The oracle expected a declared Thrift exception for a malformed completion token. The production control returned a TChannel error frame instead. The comparison stopped before timing. |
| [48718102354](https://github.com/auenkr/cadence-rust/actions/runs/48718102354) | `8cd804a6e3f661c0747deb80b60fae64b09ee013` | Optimized pairing with the corrected transport-error assertion. |
| [48716407649](https://github.com/auenkr/cadence-rust/actions/runs/48716407649) | `4215928029761439e8bf9a7b52f2169148cbd620` | Fresh workspace validation after applying the hosted formatting patch. |
