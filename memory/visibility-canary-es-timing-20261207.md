# Advanced canary Elasticsearch timing capture

[Run 47772980234](https://github.com/auenkr/cadence-rust/actions/runs/47772980234) passed both arms on `cf170ea77ffa79f104f33cf776c3b29b65caddf7`. Both `visibility-es-timings.jsonl` files were zero bytes. Both settings updates returned `{"acknowledged":true}`, but collection opened an empty output file and then exited with grep status 2 because `/usr/share/elasticsearch/logs/*slowlog.json` did not exist. The collection step allowed errors. The [ES 7.9.3 Docker Log4j configuration](https://github.com/elastic/elasticsearch/blob/v7.9.3/distribution/docker/src/docker/config/log4j2.properties#L22) uses Console appenders with ESJsonLayout for both slowlog categories. The already-uploaded `elasticsearch.log` captured that console output in each arm.

| Arm | Kafka records for ordinary visibility | ES indexing records, relevant / total | ES search records, relevant / total |
| --- | ---: | ---: | ---: |
| Go | 92 | 71 / 4,784 | 115 / 710 |
| Rust | 95 | 95 / 5,794 | 115 / 710 |

The original Rust server SHA256 was `f8406f7ebbf31aca92a92aa58d5e1adf414c934877ca04fa2eb0f519dec07bde`. See `rust-binary.sha256` in the Rust arm artifact for History and Worker hashes.

The opt-in retry checks the acknowledged slowlog update and reads back the effective settings. It extracts original JSON events from the existing Docker log snapshot, matching ordinary `/workflow.visibility` events on `cadence-visibility-dev`. Indexing records retain the document ID, source and KafkaKey. Search records retain the WorkflowID query, elapsed time and per-shard hit count. Join Kafka partition-offset to KafkaKey and use WorkflowID to correlate query attempts.

Each arm reports verified settings, Docker log read status and both slowlog counts in its job summary and `visibility-es-capture-health.txt`. Incomplete capture fails the opt-in diagnostics step and still uploads partial evidence. The canary workload, assertions, tolerated archival timeouts and ES refresh configuration are unchanged.

Local checks parsed the workflow YAML and checked embedded Bash syntax. Replaying the patched extraction on both downloaded console logs produced the counts above. Missing search rows, missing logs, failed Docker log reads and failed settings verification each produced incomplete status. No Cargo, Go or Docker commands ran locally.

```sh
gh workflow run canary-advanced.yml --repo auenkr/cadence-rust \
  --ref visibility-canary-es-timing-20261207 -f minutes=12 -f visibility_timings=true
```

[Retry 47783191991](https://github.com/auenkr/cadence-rust/actions/runs/47783191991) is in progress at handoff on `68f4f983bc821ef3cab7b39cd73df41f5e9e1c41`. Its conclusion, live capture counts and Rust binary SHA256 are pending. After completion, check both capture health reports and the Rust arm's `rust-binary.sha256`.
