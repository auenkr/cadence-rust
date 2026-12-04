# Visibility paging audit (2026-12-05) branch visibility-paging-audit
| Go | Rust | Verdict |
|---|---|---|
| sql_visibility_store.go listWorkflowExecutions (token default, empty rows, next-token rule `lastStart-earliest>0`) | visibility_reader::list_executions | match |
| deserializePageToken (json.Unmarshal into struct) | deserialize_page_token | DIVERGED: Go accepts RFC3339 numeric offsets, absent/null Time (zero time), `null` token; Rust rejected. FIXED + test page_token_decodes_like_go_json |
| serializePageToken (JSON Time RFC3339Nano, RunID) | serialize_page_token | match (byte compat; field order Time,RunID via json! sorted map: "RunID" before "Time"? serde_json default BTreeMap -> RunID first; JSON key order is irrelevant to Go decode) |
| sqlplugin mysql/postgres/sqlite SelectFromVisibility templates, ORDER BY start_time DESC, run_id; placeholder order | build_list_query | match; PG time_col exact integer math (earlier fix) |
| cassandra/visibility.go processQuery paging state passthrough | visibility_cassandra::page | match |
| UnixNanoToDBTimestamp (truncating /1e6) | `/1000` on micros | DIVERGED (div_euclid for negatives). FIXED |
| cassandra page size passed through | Rust rejects <=0 with BadRequest | kept: frontend validates page size before the store; not reachable |
| error text for bad tokens | Internal("invalid visibility page token") vs Go raw json error | cosmetic, both internal-service errors |
| tests/run-compatibility.py CADENCE_ENABLE_SCHEDULER | now dynamic-config admin update worker.enableScheduler=true | FIXED |
Not audited in depth: frontend ListWorkflowExecutions/Scan/Count handlers (query-based; unsupported on SQL like Go).
## CI
(see below)
Code head a62f7e2b8 (all runs on it):
- rust-ci cadence-persistence https://github.com/auenkr/cadence-rust/actions/runs/47403564787 success
- rust-ci full workspace https://github.com/auenkr/cadence-rust/actions/runs/47403577730 success
- docker-dropin-e2e mysql/rust canary=true https://github.com/auenkr/cadence-rust/actions/runs/47403583447 success
- docker-dropin-e2e postgres/rust canary=true https://github.com/auenkr/cadence-rust/actions/runs/47403588901 success
- docker-dropin-e2e cassandra/rust canary=true https://github.com/auenkr/cadence-rust/actions/runs/47403593486 success
