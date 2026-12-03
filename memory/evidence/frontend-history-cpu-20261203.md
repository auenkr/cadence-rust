# Frontend CPU on the history workload

## Reproduction

[Run 47027894209](https://github.com/auenkr/cadence-rust/actions/runs/47027894209) succeeded at source `1c1ef3f5ca1649f7babd4bd7a66cad49172f9263`. Inputs were `shape=history requests=20 warmup=2 concurrency=4 repetitions=3 rust_services=frontend,matching,history`, with default payload 1024 bytes, MySQL, TChannel and sticky execution disabled. Frontend cgroup CPU seconds per repetition were 17.434, 17.638 and 17.659 for Go and 24.994, 24.808 and 25.236 for Rust. The median gap was 7.356 CPU-s, or 42%. The Rust Frontend binary SHA256 was `7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f`.

## Source trace

- `tests/frontend-gate/benchmark/main.go` starts the workflow, waits for its close event via the SDK run handle, then executes a `state` query after completion. Each workflow starts 400 activities in batches of 100. The query runs on a worker and forces replay of more than 1,200 events. Decision polls on this non-sticky worker also receive history during the workflow. The benchmark's separate diagnostic history reads happen after the measurement end marker.
- Go SDK v1.4.0-rc.3 uses a close-event `GetWorkflowExecutionHistory` for the run handle and the worker issues further history reads when a decision response includes a page token. The default page size is 1,000 in both servers. Both Frontends fetch decision history through persistence and forward `QueryWorkflow` to History. Rust uses a JSON-valued handler interface between its typed history response and outbound Thrift codec. Go builds the typed decision response with the decoded history directly. Rust also clones the decoded response's entire JSON history while filtering fields in `shape_decision_poll_response`.
- Go's optional raw-history branch reads durable blobs directly. Rust's optional raw path decodes them and collects their bytes via the decoded reader. Raw history is disabled by default and the reproduction does not enable it. The decoded Rust reader also copies raw bytes into a response field discarded by Frontend, separately from the JSON clone.

## Validation

- [Frontend profile](https://github.com/auenkr/cadence-rust/actions/runs/47042678813), head `fc1c502b32c6ddc16c159cbc90448c35f510ead0`. Adds `profile=frontend` using the existing measurement-window perf harness. The Rust source tree is identical to the reproduction. Pending.
- [Fresh-target rust-ci](https://github.com/auenkr/cadence-rust/actions/runs/47042915805), head `623351dbd778be7aa5b838b0d819794f55122b7c`. The patch filters the owned decision-response map in place. Passed formatting, workspace clippy and workspace tests.
- [Unprofiled same-runner comparison](https://github.com/auenkr/cadence-rust/actions/runs/47042919299), head `623351dbd778be7aa5b838b0d819794f55122b7c`, same reproduction inputs plus `control_ref=1c1ef3f5c+aa`. The control is the baseline binary and the fourth arm repeats the candidate to estimate noise. Pending. The paired job checks out the workflow ref directly, so this was dispatched on the candidate branch. The initial master dispatch [47042892481](https://github.com/auenkr/cadence-rust/actions/runs/47042892481) was cancelled because its paired job ignores `source_ref`.
