# Frontend Scan and Count parity, 2026-12-09

Go reference is the pinned `go/` submodule. Branch base is `b640d028eff023281f7ee5dfa31d6553cc31ec4d` on `origin/master`.

| Go reference | Rust path | Audit |
|---|---|---|
| `service/frontend/api/list_workflow_handlers.go` — shutdown, request validation, query validation, domain cache, request envelope, response | `cadence-frontend/handler_workflow.rs` and `workflow_backend.rs` | The live handler now runs the visibility validator before resolving the domain, including on basic stores. Scan forwards page size and token. Count forwards only domain and query. |
| `common/types/mapper/thrift/shared.go` — WorkflowExecutionInfo | `cadence-thrift/convert.rs` | Preserve explicit Go Thrift values for false IsCron, zero HistoryLength, and the empty legacy task-list name. The first ES probe exposed missing IsCron on Rust's Scan responses. |
| `service/frontend/api/request_validator.go` — domain, default Scan size for nonpositive values, advanced result-window limit | `cadence-frontend/request_validator.rs` | Existing domain and page-size rules agree. Added live cases for default and oversized pages and missing domain with an invalid query. |
| `common/elasticsearch/validator/queryValidator.go` — trim, parse, recurse predicates, validate order, prefix custom fields | `cadence-frontend/es_query.rs` and `ProdSearchAttributes` | Live validity policy uses `frontend.enableQueryAttributeValidation` and current search attributes. Nonempty whitespace-only queries now return Go's `Invalid query.` |
| `common/persistence/sql/sql_visibility_store.go` and `nosql/nosql_visibility_store.go` — unsupported query-based Scan/Count | `cadence-frontend/workflow_visibility.rs` | MySQL, PostgreSQL, SQLite and Cassandra return the same BadRequest for valid query-based requests. Domain and query validation precede that result. No store attempts token decoding in that path. |
| `sql/sql_visibility_store.go` — legacy SQL List pagination token | `cadence-persistence/visibility_reader.rs`, `cadence-api/go_json.rs` | Return the JSON/time decode text. Frontend metering treats this as the uncategorized internal error Go emits. Covers malformed syntax, token and field types, date parsing, null and repeated keys. Live PostgreSQL probe separately calls ListOpen for this token path. |
| `.gen/go/cadence/cadence.go` — generated `WrapResponse`; YARPC TChannel and HTTP transport | `cadence-service-core/{workflow_api,yarpc}.rs`, `cadence-matching/tchannel.rs` | Internal failures for visibility RPCs lack a declared Thrift exception. Carry the original message to the transport, as Go does. TChannel emits an unexpected system error. YARPC HTTP emits 500 with the `unknown` error code. |
| `elasticsearch/es_visibility_store.go`, `common/elasticsearch/client.go` and v7 client — Scan scroll | `cadence-frontend/es_query.rs`, `es_visibility.rs` | First request builds the unsorted query. Continuation passes scroll ID. Node-unavailable retry reuses the original request's query, which is empty on continuation. Count and Scan preserve the quoted field in custom BETWEEN, as in Go. Scan clears the scroll at EOF and only emits a token for a full page. |
| `elasticsearch/es_visibility_store.go` — Count | `cadence-frontend/es_query.rs`, `es_visibility.rs` | Wrap and constrain queries by domain, convert times and close status, omit sort/window, reject order-only query at store parsing step, call the index Count endpoint. |
| `common/elasticsearch/page_token.go` — streamed JSON with UseNumber, unvalidated opaque scroll ID | `cadence-api/go_json.rs`, `cadence-frontend/es_query.rs` | Process input-order field names case-insensitively, accept null, preserve the raw spelling of ill-typed numeric fields, and report token syntax and Go field-type errors. |
| `pinot/pinot_visibility_store.go` and `common/pinot/pinot_client.go` — Scan reuses List, Count query, Pinot response and offset | `cadence-frontend/pinot_visibility.rs`, `cadence-service-core/pinot/{query,page_token,client,store}.rs` | Go-compatible Frontend query rewrite now feeds the existing Pinot prefix-stripping parser. Count drops ordering. Scan uses the same filter-free search, raw hit count and offset as List. Token error type and text corrected. Live Pinot coverage was outside the requested gate. |
| `service/frontend/wrappers/{ratelimited,metered}/api_generated.go` — visibility quota and per-operation request/domain/error/latency metrics | `cadence-frontend/wrappers/{ratelimited,metered,metrics_sink}.rs` | Both names use the visibility limiter and distinct metering scopes with the domain and inbound tags. Invalid query errors enter the same Frontend request and error metrics scopes. |
| `common/persistence/visibility_hybrid_manager.go` — primary, DB fallback and optional shadow read | `cadence-frontend/workflow_visibility.rs` | Query operations read from the first store and issue a best-effort read to the second configured store. Unsupported DB query operations pass through admission using the existing Frontend persistence limiter. Advanced query operations share their store limiter with legacy reads. |
| `common/persistence/{elasticsearch,pinot}/*_metric_clients.go`, `wrappers/metered/visibility_generated.go` — store metrics | `cadence-frontend/workflow_visibility.rs`, shared metrics exporters | Added query store request, latency and error metrics with the Go operation names, DB tags, advanced domain tags and rollups. ES uses Go's Mid1ms24h buckets. DB bad requests, including unsupported Scan/Count, emit the specific error counter. |


## Reproduce

Run on GitHub Actions in the public repository. The focused mixed gate runs an all-Go cluster, then stops it and starts Go History, Matching and Worker with Rust Frontend on the same PostgreSQL database and, for the second run, the same Elasticsearch index. The Go SDK seeds closed executions with custom attributes. Compare full execution records, count values, page sizes and termination, and error type and text. Scan execution ordering and opaque scroll IDs may vary.

```sh
branch=t3/scan-count-parity-20261209
scripts/ci/gh-run.sh dispatch rust-ci.yml "$branch" clean_target=true
scripts/ci/gh-run.sh dispatch frontend-mixed-gate.yml "$branch" database=postgres-scan-count fresh=true es=false kafka=false
scripts/ci/gh-run.sh dispatch frontend-mixed-gate.yml "$branch" database=postgres-scan-count fresh=true es=true kafka=true
```

Evidence artifacts include the gate head, Go submodule head, Rust binary SHA256, both response documents, steps, and process commands and logs.

## Runs

Initial PostgreSQL and PostgreSQL/Elasticsearch gates on `2418597b951f3205ef0b60f8901140293a8bc618` were dispatched before the later token and DSL audit changes.

- PostgreSQL [48159086417](https://github.com/auenkr/cadence-rust/actions/runs/48159086417) cancelled before start after the candidate changed.
- PostgreSQL/Elasticsearch [48159085772](https://github.com/auenkr/cadence-rust/actions/runs/48159085772) failed after both stacks answered requests. Rust binary SHA256 `c92f18356ed73f6bba0d3edd3d7743bdbfc9b13b09783ba4d180a77d82b0b3c5`. Malformed tokens and page boundaries agreed. Go returned zero hits for custom BETWEEN, included IsCron=false in execution records, and reported order-only Count syntax position 33. The branch incorporates corrections for each observed difference.
- Formatting [48162144126](https://github.com/auenkr/cadence-rust/actions/runs/48162144126) succeeded on `7f01d9f0280d6ddc06e2365bae985e3850f8333c`. Applied the generated workspace patch. [48162976023](https://github.com/auenkr/cadence-rust/actions/runs/48162976023) generated the same formatting patch. Both were formatting-only runs.
- The Elasticsearch oracle [48162139126](https://github.com/auenkr/cadence-rust/actions/runs/48162139126) on `7f01d9f0280d6ddc06e2365bae985e3850f8333c` passed all 38 recorded steps. Rust binary SHA256 `9028d008c9ef3d0edb4eb92fdc24afc202e1678cc535d65d2e622b78df53bc43`.
- The PostgreSQL oracle [48162139441](https://github.com/auenkr/cadence-rust/actions/runs/48162139441) on the same head and binary failed because the Go domain cache was still refreshing after registration. The driver now waits for Count to reach the expected SQL unsupported-operation result before recording observations.
- Fresh workspace [48163727155](https://github.com/auenkr/cadence-rust/actions/runs/48163727155) on `73d65133510e62f6131860e7a6397bf722d25937` passed formatting and failed the Matching rollup audit before clippy. Moved the Elasticsearch and Pinot names to Frontend's rollup lookup and retained the shared exporter adapter.

### Final implementation head

Runs below checked `eb64c869179d112549742269312db85a924cbf8e` against Go `1942827eba428917911824b8b701d0ff9861fb73`. Both live lanes built and ran Rust binary SHA256 `4b784a6c5d2f0955bfab99a85a8d59ed4c08ee147d142d4b40fb435dbb7a2427` using fresh target directories. The attached Go and Rust observation documents were equal in both lanes.

| Lane | Result | Run |
|---|---|---|
| PostgreSQL alone | Success, 39 steps and 30 matched observations. Includes the exact malformed SQL token message inside the SDK's internal status. | [48165418631](https://github.com/auenkr/cadence-rust/actions/runs/48165418631) |
| PostgreSQL with Elasticsearch | Success, 38 steps and 29 matched observations. Includes indexed custom attributes, invalid query and token errors, and complete paginated Scan results. | [48165418591](https://github.com/auenkr/cadence-rust/actions/runs/48165418591) |
| Fresh workspace | Success, including formatting, clippy and workspace tests in the uncached target directory, and the workflow's integration checks. | [48165386204](https://github.com/auenkr/cadence-rust/actions/runs/48165386204) |

The PostgreSQL SQL store returned `invalid character 'x' looking for beginning of object key string` for `{x`. Both SDK clients observed `code:internal message:cadence internal uncategorized error, msg: invalid character 'x' looking for beginning of object key string`. Elasticsearch returned `BadRequest` with `unable to deserialize page token. err: invalid character 'x' looking for beginning of object key string` on both stacks.

The live comparison uses the existing Go SDK over Thrift/TChannel. PostgreSQL exercises basic visibility and Elasticsearch exercises advanced visibility. MySQL, SQLite, Cassandra, and Pinot are covered here by source audit and Rust unit tests for their shared paths.
