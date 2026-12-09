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
| [48312084201](https://github.com/auenkr/cadence-rust/actions/runs/48312084201) | `9c20671484b159763584cbaba2679013f4f48ade` | Success. All four c128 cells, artifact checks and trace extraction passed. |

## Measured c128 trace

The standard Ubuntu runner was GitHub Actions 1000012294, Intel Xeon 6975P-C, with four vCPUs and 15 GiB RAM. All four cells completed 1,000 workflows with zero errors. The eight MySQL snapshots confirmed version 8.0.46 and `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`, `log_bin=1`. Each cell had a distinct MySQL container. Both trace arms used image `sha256:60c17f5be63ace00ee0c48fc9c86d7fce5bf209d5a037a1a4740cbc0180d7bdd` with MySQL image `sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b`. [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48312084201/artifacts/16293018190)

| Binary | SHA256 |
| --- | --- |
| Frontend and Matching | `32232350ff033d18bbe9f9f0508bd361cca66c92af64f8ff024c725308d878d1` |
| History | `c0213efe9a69617e7f261f9589a41098f4c002d3caba45482677130d15019491` |
| Worker | `04f82c7724297864563f4f6eeb8cc0b491c9a51ee22ce2b1903cf633be788a08` |
| SDK workload driver | `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7` |

The 9.4 MB artifact was downloaded and the extractor reproduced the hosted summary byte for byte. Its SHA256 is `c2ccaebd01bb210cc4722b2cea8c33ab42cd6e9162f24904a94c12910b06c46a`. The summary preserves the full phase distributions, source trees, image IDs, measurement file hashes and per-cell trace coverage. [Verified extraction](v051-throughput/matching-trace.json)

| Pair and execution order | Workflows/s | Workflow p95 / p99 ms | Matching CPU-s / 1,000 | MySQL cores | MySQL throttled periods |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1, off | 55.42 | 3,353 / 3,578 | 1.908 | 1.486 | 164 of 181 |
| 1, on | 50.62 | 3,535 / 3,896 | 2.090 | 1.499 | 195 of 198 |
| 2, on | 52.71 | 3,375 / 3,549 | 2.173 | 1.486 | 177 of 190 |
| 2, off | 51.62 | 3,601 / 3,958 | 1.952 | 1.502 | 191 of 194 |

Matching tracing raised Matching CPU per workflow by 9.6% and 11.3% in the two pairs. Its whole-workload effect moved in opposite directions with order. Throughput changed by −8.65% and +2.10% and p99 by +8.91% and −10.34%. Treat the traced cells as phase evidence. MySQL consumed roughly its full 1.5-core quota, with quota throttling in 91–98% of periods. The 1.502-core estimate reflects the short-window counter and timing boundary. This confirms a strong shared capacity constraint under these conditions.

Each column below has 50 decisions from the slowest 5% of workflows in a trace-on cell. Values are p50 / p95 milliseconds. The cross-process History receive edge uses same-runner wall time.

| Phase | Pair 1, decision 1 | Pair 1, decision 2 | Pair 2, decision 1 | Pair 2, decision 2 |
| --- | ---: | ---: | ---: | ---: |
| History Add acknowledgment → started RPC received | 1,860 / 1,965 | 1,771 / 1,954 | 1,728 / 1,804 | 1,531 / 1,729 |
| Persisted → reader discovery | 0.64 / 1.41 | 0.82 / 1.79 | 0.79 / 1.78 | 0.95 / 1.97 |
| Reader discovery → dispatch head | 1,845 / 1,929 | 1,761 / 1,918 | 1,715 / 1,794 | 1,518 / 1,715 |
| Dispatch head → poll claim | 9.71 / 51.41 | 7.85 / 38.36 | 7.51 / 48.37 | 7.14 / 53.17 |
| Poll claim → History transport attempt | 0.066 / 0.181 | 0.080 / 0.220 | 0.064 / 0.196 | 0.059 / 0.160 |
| Transport attempt → History receive | 0.55 / 1.32 | 0.61 / 1.98 | 0.64 / 1.31 | 0.57 / 1.50 |
| History transport attempt → result at Matching | 13.68 / 57.94 | 11.21 / 53.70 | 12.54 / 54.76 | 12.13 / 54.25 |

All 200 tail decisions had complete persisted chains with zero polls registered on their queue when they reached the dispatch head. The claiming poll registered after the head event in all 200 cases, and its registration-to-claim p95 was 0.21–0.38 ms across the four columns. Across all measured trace-on decisions, 3,238 were persisted and fully joined, 761 were sync matches, and one had an ambiguous claim. The claiming poll arrived after the dispatch head for 3,229 of 3,238 joined persisted decisions. All logged decision claims were local to the root task list and none were forwarded. Earlier offers drain through the serial dispatch head as pollers arrive, so the main decision-tail interval is reader backlog behind that head. Fast discovery and transport entry confirm that reducing the MySQL read interval or outgoing transport overhead would target much smaller measured intervals. MySQL saturation can still constrain how quickly poll RPCs return and send the next poll.

The smallest causal test is two versus four **decision** pollers on the same c128 echo workload, with two activity pollers in both arms. Hold the server image, fresh database per cell, quotas, durability, sticky setting, warmup and request count fixed. Compare the History acknowledgment-to-receive distribution, workflow tails, throughput and MySQL CPU per completion. Extra pollers may reduce the backlog while aggregate throughput remains near the MySQL ceiling.

## Runtime experiment with two and four decision pollers

Run 48321636321 passed at workflow head `c0176690989fe5513ca2f37f05f9124530c5735e` on standard Ubuntu runner GitHub Actions 1000012295, AMD EPYC 9V74. Both arms used the same released Linux amd64 v0.5.1 binaries from `auenkr/server@sha256:106103bd60f616e23cdd865155dc95ca07e31b98ad0563e228439b8a31daf6a5`. The SDK's activity poller count remained two. The run held the settings above fixed, including History trace in both arms. MySQL used the same image hash and reported the same durability values in all eight snapshots. [Run](https://github.com/auenkr/cadence-rust/actions/runs/48321636321) · [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48321636321/artifacts/16296155094)

```sh
gh workflow run frontend-matching-benchmark.yml --ref t3/matching-throughput-trace \
  -f trace_decision=poller-ab -f service=all -f rust_services=frontend,matching,history,worker \
  -f source_ref=oci:auenkr/server@sha256:106103bd60f616e23cdd865155dc95ca07e31b98ad0563e228439b8a31daf6a5 \
  -f requests=1000 -f warmup=100 -f repetitions=2 -f concurrency=128 -f mysql_args=none
```

| Pair and execution order | Workflows/s | Workflow p95 / p99 ms | MySQL CPU-s / 1,000 | MySQL throttled periods | MySQL prepared executions |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1, two decision pollers | 65.78 | 2,739 / 3,100 | 18.38 | 22 of 153 | 71,797 |
| 1, four decision pollers | 65.53 | 2,703 / 3,142 | 19.55 | 43 of 153 | 73,508 |
| 2, four decision pollers | 61.80 | 3,917 / 4,611 | 20.15 | 74 of 161 | 73,162 |
| 2, two decision pollers | 78.35 | 2,384 / 2,761 | 15.70 | 4 of 128 | 69,816 |

Each cell completed 1,000 workflows with zero errors. Four decision pollers increased MySQL CPU per completion by 6.3% and 28.4% and increased prepared executions in both pairs. Prepared execution counts include warmup and follow-up. Workflow p99 rose 1.4% and 67.0%, while throughput changed by −0.4% and −21.1%. The trace placed the wait in the backlog behind the dispatch head. Adding pollers gave no repeatable improvement in decision schedule-to-start latency. The two-poller cells varied by 19% in throughput even on the same runner, so the size of the second pair's regression is uncertain. Four pollers produced no repeatable gain and added database work in both pairs. These data support keeping the default count and prioritizing attribution of MySQL work per successful workflow.

The benchmark driver SHA256 was `c9f2017bbd8e9e375a787d6fb147c3765754331a8da34469ede47eed60b46eb3`. The published Frontend/Matching, History and Worker binary SHA256s were `cd7e1bc3d149a74089ca7a0b34847544a89868e8d848dbbccd50e01c64f4e052`, `ae463f6090b79200008ed4a514a1bb9eab84631213401155c9dedf28abb0795e` and `3aca7e6dd20afcaace5755e5e6a077b0c396264bbef6852dac887946fb34b8cf`. Re-running the extractor on the downloaded 6.7 MB artifact reproduced summary SHA256 `35f11f945dc3443198065cb919c1c0c4ab9c4b090ef0722ae4765c1663963d93`. This published-image experiment uses a different host and build from the native Matching trace. Interpret only the same-runner paired differences. [Verified experiment extraction](v051-throughput/matching-poller-ab.json)
