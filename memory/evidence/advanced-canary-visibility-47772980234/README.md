# Advanced canary open visibility timing audit

Both arms passed on head `cf170ea77ffa79f104f33cf776c3b29b65caddf7`. The 23 completed ordinary visibility workflows per arm each had a first Kafka record, a corresponding open document indexing record, and a first open search with exactly one matching hit across five shards. The original ordinary visibility miss did not recur. This audit covers `workflow.visibility`. [Instrumented run 47772980234](https://github.com/auenkr/cadence-rust/actions/runs/47772980234)

The Rust arm had one additional workflow at the collection boundary. Workflow ID `cadence.canary.cron-workflow.sanity-2026-12-07T08:32:56Z/workflow.visibility`, run `43e0b638-8010-4d98-994a-144c72be90a7`, published `KafkaKey=0-5885` at 08:32:56.282 UTC and indexed at 08:32:56.476 UTC. The job began collecting results at 08:32:56.672 UTC, before the workflow's two-second sleep could elapse. The open lookup and terminal outcome are unobserved. The TSV includes this row with blank search fields and excludes it from the completed-workflow ranges below. [Rust job](https://github.com/auenkr/cadence-rust/actions/runs/47772980234/job/146473530224)

## Observed timing

Ranges are minimum–maximum in milliseconds. Medians are in parentheses. Each cell includes the same 23 completed workflows in its arm. The TSV keeps all 47 workflow IDs, run IDs, first Kafka keys, indexing timestamps, and search evidence.

| Interval | Go | Rust |
| --- | ---: | ---: |
| Workflow start → first Kafka record | 14.508–49.605 (22.927) | 3.614–8.329 (5.773) |
| First Kafka record → first open indexing log | 10–984 (401) | 181–955 (379) |
| Workflow start → first open indexing log | 36.152–1017.143 (418.162) | 188.129–962.839 (383.854) |
| First open indexing log → request construction | 1267.560–3191.992 (2149.155) | 1076.782–1869.596 (1658.272) |
| Workflow start → request construction | 2091.020–3415.222 (2342.288) | 2024.356–2090.433 (2041.917) |
| First open indexing log → matching shard log | 1271–3197 (2160) | 1343–1906 (1681) |
| Workflow start → matching shard log | 2095.488–3556.162 (2350.331) | 2045.773–2305.839 (2069.699) |

Each completed workflow had one observed open query. The four zero-hit shard lines in each group belong to that same successful search. For example, Rust `0-9` indexed 955 ms after Kafka record creation. The canary constructed the query 1076.782 ms after that indexing log. Shard 3 logged its hit 266.218 ms after request construction. Go `0-11` had the latest matching hit by workflow age, 3556.162 ms after start, including 753.460 ms between request construction and the hit log. These intervals include normal canary scheduling and the planned sleep. [Per-workflow correlation](correlation.tsv)

## Comparison with the original miss

Run `47471871072` failed on head `fd24063b9f8bbd30717153a422fa2df7da9599f6`. The original Go advanced arm passed with 23 ordinary visibility completions. The Rust advanced arm had 22 completions and one failure. The failed workflow, `cadence.canary.cron-workflow.sanity-2026-12-05T04:11:01Z/workflow.visibility` (run `5ed66b1c-f189-4fd4-b8aa-a0e2e01aed1d`), started at 04:11:01.754732839 UTC. The activity logged zero open results at 04:11:03.872 UTC, about 2117.267 ms after start. A later query found the closed document, with a recorded workflow close time of 04:11:03.898307824 UTC. The close time is the workflow event time. The original artifacts have no matching Kafka record capture, indexing slow log, or Elasticsearch shard search trace. They leave the delay's stage unresolved. [Original run](https://github.com/auenkr/cadence-rust/actions/runs/47471871072) [Original Rust job](https://github.com/auenkr/cadence-rust/actions/runs/47471871072/job/145522109463)

All 23 observed Rust requests in the instrumented run were constructed by workflow age 2090.433 ms. Two matching shard records appeared after age 2117.267 ms. The original timestamp is a client error log after the response, while the instrumented timestamps mark request construction and shard query logging. A direct latency comparison across those endpoints cannot localize the original miss. The original and instrumented artifacts record identical Rust binary SHA256 values.

| Binary | SHA256 |
| --- | --- |
| cadence-server | `f8406f7ebbf31aca92a92aa58d5e1adf414c934877ca04fa2eb0f519dec07bde` |
| cadence-history | `89538bb39680ff2f306967ca3aa762c89016f9a7793bc5607b8c51330e8a09bf` |
| cadence-worker | `de17a884d2b5f93df3dda1fea8fc51b04b025eb39ffdbb284024f7517f247b4f` |

## Reproduction and evidence limits

The timing-file collector attempted to read `/usr/share/elasticsearch/logs/*slowlog.json` and reported that the files were missing in both jobs. The dedicated `visibility-es-timings.jsonl` files are empty. The earlier `docker logs elasticsearch` snapshot, uploaded as `elasticsearch.log`, includes the slow log lines on container stdout. The Kafka captures contain 92 Go and 95 Rust records for the ordinary workflow IDs. Both consumers read partition 0 from the earliest offset and reported a timeout after reading the available records. [Go job](https://github.com/auenkr/cadence-rust/actions/runs/47772980234/job/146473529875) [Rust job](https://github.com/auenkr/cadence-rust/actions/runs/47772980234/job/146473530224) [Collector at instrumented head](https://github.com/auenkr/cadence-rust/blob/cf170ea77ffa79f104f33cf776c3b29b65caddf7/.github/workflows/canary-advanced.yml)

[correlate.py](correlate.py) starts with the first Elasticsearch indexing log for each open workflow/run, then joins its document's `KafkaKey` to the Kafka partition and offset and verifies it is the earliest offset for that workflow ID. For searches it checks the domain, the exact workflow ID and the open predicate (no `CloseStatus`). It groups identical request sources and verifies the five distinct shards and the single hit. Query construction time comes from the lower bound of the `StartTime` filter plus the canary's five-minute tolerance. The index settings reported the default one-second refresh interval in both arms. [Canary source](https://github.com/auenkr/cadence-rust/blob/cf170ea77ffa79f104f33cf776c3b29b65caddf7/go/canary/visibility.go)

Kafka `CreateTime` comes from the producer record and leaves broker acknowledgement, consumer delivery, and bulk queue times unmeasured. The indexing slow log records document processing. The matching shard log shows the document was searchable by the time that shard evaluated the query. The exact refresh time is unavailable, and the scheduled lookup provided no intermediate open probes. The cross-component deltas use each runner's recorded UTC timestamps and millisecond log precision. These are timings from one instrumented run per arm with a scheduled lookup. The data leave the cause of the original miss unresolved.

From this directory, replay against the preserved [source excerpts](source-excerpts.tar.gz) after the GitHub Actions artifacts expire. The archive retains ordinary-workflow slow log lines verbatim, Kafka timings and consumer output, settings, filtered closed rows, and the original activity error and corresponding closed row.

```sh
scratch=$(mktemp -d)
tar -xzf source-excerpts.tar.gz -C "$scratch"
python3 correlate.py "$scratch/instrumented" > "$scratch/replayed.tsv"
diff -u correlation.tsv "$scratch/replayed.tsv"
```

To replay directly against the full Actions artifacts, use the same parser with the instrumented download directory.

```sh
gh run download 47772980234 --pattern 'canary-advanced-*' --dir "$scratch/full"
python3 correlate.py "$scratch/full" > "$scratch/full.tsv"
diff -u correlation.tsv "$scratch/full.tsv"
```
