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
| [48716149693](https://github.com/auenkr/cadence-rust/actions/runs/48716149693) | `96962e4e9c520c0904b9cf10c0c205b78f7387c6` | Optimized compilation passed. The oracle expected a declared Thrift exception for a malformed completion token. The production control returned a TChannel error frame instead. The comparison stopped before timing. [Failure artifact](https://github.com/auenkr/cadence-rust/actions/runs/48716149693/artifacts/16489650076) |
| [48718102354](https://github.com/auenkr/cadence-rust/actions/runs/48718102354) | `8cd804a6e3f661c0747deb80b60fae64b09ee013` | Passed optimized compilation, public wire and SDK parity, cancellation, and all 16 measurement cells. |
| [48716407649](https://github.com/auenkr/cadence-rust/actions/runs/48716407649) | `4215928029761439e8bf9a7b52f2169148cbd620` | Passed workspace formatting, uncached Clippy and workspace tests at the pre-correction head. The 59 test summaries reported 4,094 passes, zero failures and 50 ignored. |
| [48718826403](https://github.com/auenkr/cadence-rust/actions/runs/48718826403) | `dff2ff1a35b5e98d9e98f5433e4dd947a0753054` | Passed fresh workspace formatting, Clippy, and workspace tests for the code measured in run 48718102354. This head adds only the evidence note. |

## Result

The same standard hosted runner used four logical CPUs on two Intel Xeon Platinum 8573C cores. The server used CPUs 0–1 and the replay driver and CPU sampler used CPUs 2–3. This CPU differs from the AMD EPYC 9V45 used for the dependency's earlier CPU envelope. Use the same-runner pairs for the effect of typed replies.

| Ingress | Handler | CPU-ms per echo | Range | User / system CPU-ms | Fixture echoes/s |
| --- | --- | ---: | ---: | ---: | ---: |
| Public TChannel | JSON control | 1.267 | 1.265–1.292 | 1.119 / 0.153 | 1,554 |
| Public TChannel | Typed replies | 1.106 | 1.103–1.134 | 0.972 / 0.138 | 1,778 |
| Socket-free | JSON control | 1.013 | 0.996–1.023 | 0.970 / 0.041 | 1,949 |
| Socket-free | Typed replies | 0.851 | 0.840–0.863 | 0.815 / 0.036 | 2,323 |

Every public pair saved CPU, with a median of **0.160 CPU-ms per echo (12.62%)** and a range of 0.158–0.165. Socket-free pairs saved a median **0.159 CPU-ms** with a range of 0.155–0.166. The optimized typed cells handled 160,000 echoes and avoided 800,000 public response JSON round trips. Across the 16 cells, both arms completed 320,000 measured fixture echoes and 2,264,960 public and corresponding peer calls. The shared peer mode, workflow mix, payloads, and public framing isolate these savings from peer or tracing changes. [Raw cells](frontend-typed-dispatch-48718102354/cells.json) · [Pairs and medians](frontend-typed-dispatch-48718102354/summary.json)

The two arms produced identical records for 33 public responses and errors, including all returned history pages, their tokens and the malformed completion token's TChannel error. The Go SDK result decoded to the expected 1,024-byte echo in both captured cases. The complete Go SDK history JSON was byte-identical across arms for both 11-event histories. In each arm 27 peer calls served the oracle and SDK, followed by one parked Matching poll and one cancellation carrying its original poller ID, domain and task list. Both arms finished with zero pending polls. [Control oracle](frontend-typed-dispatch-48718102354/verify-control) · [Typed oracle](frontend-typed-dispatch-48718102354/verify-typed)

The public typed fixture still consumes 2.16 times the full server CPU budget. Its socket-free cell also exceeds that budget before real workflow execution, queue delivery and storage durability. The separate History replay used a different runner and measured 0.246 CPU-ms for native History execution and SQL row encoding alone. That provides scale for the remaining work without combining CPU estimates across runners. Keep the reply seam as test-only evidence. A durable implementation of this seam alone would leave the principal throughput gap. Production promotion would also need to qualify JSON normalization differences over the full supported history surface, including archived and raw history, transient decisions, and stored retry-policy floating-point values. [Independent History replay](history-native-replay-20261211.md)

| Input or executable | SHA-256 |
| --- | --- |
| Optimized Rust Frontend fixture | `a723921af385465d683cb0f0339f895e49b52338f2d60624651c8e17366907c9` |
| Original Go SDK echo driver | `e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970` |
| Go replay and full-history SDK observer | `776b8bddc8e2f631766f4a6c2829eb5b71ba12abca6e81619f2a1ef3417b7a5e` |
| Hosted artifact ZIP, verified against the GitHub digest | `620e12799c8385a769a957d4c351604daade1d1433f6d165d7525719dfec1054` |

The measurement used Rust 1.100.1 and Go 1.26.10 on a fresh optimized target. The hosted formatting patch was empty at the measured head. [Hosted artifact](https://github.com/auenkr/cadence-rust/actions/runs/48718102354/artifacts/16490475323) · [Retained evidence](frontend-typed-dispatch-48718102354)


Final workspace validation used `/home/runner/work/_temp/cargo-target-final`. Workspace formatting, Clippy and tests returned exit zero. All 59 test summaries reported 4,094 passes, zero failures and 50 ignored. The workspace ZIP matched GitHub's SHA-256 `52d447192d83924ada0adee4304a37e908220122bef31d6e4796012d5b89a28c`. The format ZIP matched `737b4b9e272b3ffb01509cdd622a7d97183fa7a2371b4607beb038c27898ff11`. [Workspace archive](https://github.com/auenkr/cadence-rust/actions/runs/48718826403/artifacts/16490458198) · [Formatting archive](https://github.com/auenkr/cadence-rust/actions/runs/48718826403/artifacts/16488289973) · [Retained exits and test totals](frontend-typed-dispatch-48718102354/workspace-48718826403)
