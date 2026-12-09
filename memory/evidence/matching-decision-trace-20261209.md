# Native Matching decision delivery trace

The c128 echo benchmark for v0.5.1 attributed the largest decision tail interval to the time between History receiving the AddDecisionTask acknowledgment and receiving RecordDecisionTaskStarted. MySQL simultaneously approached its 1.5-core quota in the published-image run. This trace measures the elapsed time inside the Matching delivery path while keeping the durability settings and workflow shape fixed. [Prior measurements](v051-throughput-20261209.md)

## Reproduce

On a Matching process, set `CADENCE_TRACE_MATCHING_DECISION=1` and `RUST_LOG=warn,decision_trace=info`. The trace uses the existing `decision_trace` log target. It emits raw-byte-safe hexadecimal workflow, run and task-list identifiers, schedule and allocated task IDs, queue domain, delivery path, retry ordinal, and timing fields. The underlying task-list name includes the partition. Use the persisted queue identity to match enqueue, discovery, reader head and claim. Use workflow, run, schedule and task ID to associate Matching's client attempts. The trace contains neither workflow payloads nor RPC error messages. Task and poll intervals in Matching use monotonic time. Cross-process edges on the shared runner use epoch time and should be treated as estimates.

The `persisted` marker is sampled immediately after the successful append call, on the blocking writer before it signals the reader or acknowledges the append. A reader already scanning can observe the newly visible row first. Preserve signed deltas to make that race visible. `reader_discovered` timestamps the completed scan before admission. `reader_head` timestamps the task entering the dispatch loop, before dispatch checks, rate limiting and poller handoff. `poll_registered` and `poll_wait_ended` bracket the local dispatcher wait. Counts reconstructed from those intervals show registered waits on the queue, which may include pollers for other isolation groups. `history_attempt` is the entry to the resolved transport call, before encoding/readiness and send. A dropped attempt can lack a return marker. The extractor excludes ambiguous chains from the relevant distributions and reports coverage.

```sh
gh workflow run frontend-matching-benchmark.yml --ref t3/matching-throughput-trace \
  -f trace_decision=matching-ab -f service=all \
  -f rust_services=frontend,matching,history,worker -f requests=1000 \
  -f warmup=100 -f repetitions=2 -f concurrency=128 -f mysql_args=none \
  -f fresh_build=true
gh workflow run rust-ci.yml --ref t3/matching-throughput-trace \
  -f package=cadence-matching -f clean_target=true
```

The trace benchmark alternates off/on then on/off across four fresh MySQL databases on one standard runner using the same all-Rust binary hashes in every arm. Both arms enable History's existing trace so the measured overhead is incremental to that logging. The SDK keeps its default pollers, sticky execution stays disabled, and the echo payload is 1,024 bytes. The workload validates each echo. The benchmark artifact retains raw logs, hash and image evidence, per-arm resources, and the phase summary for three days.

Download `frontend-matching-paired-benchmark-echo` and run `python3 tests/frontend-gate/benchmark/matching-trace.py <artifact-dir> <workflow-head-sha>`. Matches across services use workflow ID, run ID and schedule ID rather than nearest timestamps. The previous History trace artifact exercised this identity join and reproduced all 2,000 measured decision chains across 1,000 workflows. [Prior trace artifact](https://github.com/auenkr/cadence-rust/actions/runs/48296776563/artifacts/16286425551)

## Hosted validation

| Run | Head | Validation |
| --- | --- | --- |
| [48308169900](https://github.com/auenkr/cadence-rust/actions/runs/48308169900) | `685936630a2d1882099316cbdca7905602f60d02` | Format check failed and stopped Clippy and tests. Applied the hosted formatter changes. |
| [48308425888](https://github.com/auenkr/cadence-rust/actions/runs/48308425888) | `8fa9d891d99af0f4c9ad3c00bbcbbe1045b69f34` | Success. Fresh-target formatting, Clippy and cadence-matching tests passed, with 1,031 library tests passing and two ignored. The integration suites passed. |
| [48308640135](https://github.com/auenkr/cadence-rust/actions/runs/48308640135) | `681b562f100ba2daee7d8b04086f96f0168f19de` | Cancelled and superseded by the corrected build after workspace Clippy caught a visibility regression. |
| [48310703701](https://github.com/auenkr/cadence-rust/actions/runs/48310703701) | `040757c5b6b9c73a0826a690968b1bdfce507631` | Workspace Clippy failed because the new module declaration inadvertently made `matching_domain_uuid` private. Restored its prior visibility. |
| [48312076368](https://github.com/auenkr/cadence-rust/actions/runs/48312076368) | `9c20671484b159763584cbaba2679013f4f48ade` | Success. Workspace Clippy completed before the workspace tests in the fresh CI target. Interoperability checks passed. |
| [48312084201](https://github.com/auenkr/cadence-rust/actions/runs/48312084201) | `9c20671484b159763584cbaba2679013f4f48ade` | Corrected same-image c128 trace off/on pairs, pending. |
