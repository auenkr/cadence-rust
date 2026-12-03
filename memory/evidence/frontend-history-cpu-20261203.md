# Frontend CPU on the history workload

## Reproduction

[Run 47027894209](https://github.com/auenkr/cadence-rust/actions/runs/47027894209) succeeded at source `1c1ef3f5ca1649f7babd4bd7a66cad49172f9263`. Inputs were `shape=history requests=20 warmup=2 concurrency=4 repetitions=3 rust_services=frontend,matching,history`, with default payload 1024 bytes, MySQL, TChannel and sticky execution disabled. Frontend cgroup CPU seconds per repetition were 17.434, 17.638 and 17.659 for Go and 24.994, 24.808 and 25.236 for Rust. The median gap was 7.356 CPU-s, or 42%. The Rust Frontend binary SHA256 was `7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f`.

## Source trace

- `tests/frontend-gate/benchmark/main.go` starts the workflow, waits for its close event via the SDK run handle, then executes a `state` query after completion. Each workflow starts 400 activities in batches of 100. The query runs on a worker and forces replay of more than 1,200 events. Decision polls on this non-sticky worker also receive history during the workflow. The benchmark's separate diagnostic history reads happen after the measurement end marker.
- Go SDK v1.4.0-rc.3 uses a close-event `GetWorkflowExecutionHistory` for the run handle and the worker issues further history reads when a decision response includes a page token. The default page size is 1,000 in both servers. Both Frontends fetch decision history through persistence and forward `QueryWorkflow` to History. Rust uses a JSON-valued handler interface between its typed history response and outbound Thrift codec. Go builds the typed decision response with the decoded history directly. Rust also clones the decoded response's entire JSON history while filtering fields in `shape_decision_poll_response`.
- Go's optional raw-history branch reads durable blobs directly. Rust's optional raw path decodes them and collects their bytes via the decoded reader. Raw history is disabled by default and the reproduction does not enable it. The decoded Rust reader also copies raw bytes into a response field discarded by Frontend, separately from the JSON clone.

## Validation

- [Frontend profile](https://github.com/auenkr/cadence-rust/actions/runs/47042678813), head `fc1c502b32c6ddc16c159cbc90448c35f510ead0`. Adds `profile=frontend` using the existing measurement-window perf harness. Success. The Rust source tree is identical to the reproduction. Frame-pointer build Frontend SHA256 `a6950e62133bd037b45165379ca44eb64a69d3fdedc6cf8486be562a4594f12e` (also the control and A/A binary).
- [Fresh-target rust-ci](https://github.com/auenkr/cadence-rust/actions/runs/47042915805), head `623351dbd778be7aa5b838b0d819794f55122b7c`. The patch filters the owned decision-response map in place. Passed formatting, workspace clippy and workspace tests.
- [Unprofiled same-runner comparison](https://github.com/auenkr/cadence-rust/actions/runs/47042919299), head `623351dbd778be7aa5b838b0d819794f55122b7c`, same reproduction inputs plus `control_ref=1c1ef3f5c+aa`. The control is the baseline binary and the fourth arm repeats the candidate to estimate noise. Success. The paired job checks out the workflow ref directly, so this was dispatched on the candidate branch. The initial master dispatch [47042892481](https://github.com/auenkr/cadence-rust/actions/runs/47042892481) was cancelled because its paired job ignores `source_ref`.

## Captured Frontend CPU profile

On AMD EPYC 9V45, Go Frontend CPU seconds were 12.730, 12.614 and 13.212. The Rust profile arm used 18.001, 18.425 and 18.405 seconds. The median gap was 5.675 seconds (+44.6%). The same Rust binary without a profiler had medians of 18.188 (control) and 18.008 (A/A), so the gap persists with the recorder off. The binary still has frame pointers in those arms.

Inclusive weighted perf shares from `paired-benchmark/profile-*-rust-c4.folded`:

| Frame | Rep 0 | Rep 1 | Rep 2 |
|---|---:|---:|---:|
| PollForDecisionTaskResponse serialize to JSON value | 8.39% | 8.35% | 8.45% |
| PollForDecisionTaskResponse deserialize from JSON value | 16.23% | 16.38% | 16.13% |
| shape_decision_poll_response | 4.86% | 5.04% | 5.04% |
| PollForDecisionTaskResponse ToThrift | 2.14% | 1.98% | 2.23% |
| GetWorkflowExecutionHistoryResponse encode_resp | 0.14% | 0.31% | 0.15% |
| history_blob::decode | 14.74% | 14.54% | 14.74% |

The Rust-specific JSON round trip and response shaping account for about 29.6% of sampled Frontend CPU, equivalent to about 5.4 CPU-s at this run's median if the samples represent the cgroup interval. This is the same order as the measured 5.675 CPU-s gap. The Go decision response also decodes persistence history and encodes Thrift, and its native handler does not perform the intervening JSON conversion or field-filter clone. The profile establishes where Rust spends the extra work. Estimating the savings from removing the complete JSON round trip would still require a controlled test. The patch on this branch targets only the filtering clone, so the profile bounds the expected gain to a small portion of the gap.

## Unprofiled same-runner comparison

Run 47042919299 succeeded on AMD EPYC 7763. All 12 arm/repetition combinations completed 20 workflows with zero errors. Candidate Frontend SHA256 was `52af3083ee542f570512feea63981d61ac73a55e6a0e989dad9c9b09576b86ef`. Control SHA256 was `7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f`, matching the original run. History SHA256 was identical for candidate and control (`8406895531728995d8c7e8b076a4106f95becb68924d4fa429629e6c11882b23`).

| Arm | Frontend CPU-s, rep 0 | Rep 1 | Rep 2 | Median CPU-s | Median workflows/s |
|---|---:|---:|---:|---:|---:|
| Go | 24.897 | 22.650 | 22.862 | 22.862 | 0.2333 |
| Rust control | 33.004 | 31.184 | 32.309 | 32.309 | 0.3029 |
| Rust candidate | 30.241 | 29.618 | 29.711 | 29.711 | 0.3167 |
| Rust candidate repeat | 30.287 | 29.201 | 29.702 | 29.702 | 0.3153 |

The median CPU saving was 2.597 seconds (8.0%). Paired reductions were 8.37%, 5.02%, and 8.04%, compared with candidate-repeat differences of −0.15%, +1.43%, and +0.03%. The candidate still used 30.0% more Frontend CPU than Go on this runner. The profile identifies the typed-to-JSON-to-typed response path as the largest remaining Rust-specific cost.
