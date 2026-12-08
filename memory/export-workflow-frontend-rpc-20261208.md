# ExportWorkflowExecution Frontend RPC port (2026-12-08)

Source: `go/service/frontend/api/export_workflow.go` (pinned Go 1a6c60a63).
Source branch: `t3/export-workflow-frontend-rpc-cand-20261208` at `2a2ab61e4`, based on `42408fdf8`. Integration branch: `upstream-master-sync-20261207`.

## Ported behavior
- Validation order: nil request, empty domain, `CheckExecution`.
- Page size `<=0 || >1000` -> 1000. First page: History GetMutableState, zombie
  state rejected, last version-history item, `lastEventID` range check, else a
  running workflow stops at the last stop event. Later pages: JSON token checked
  for domain/cluster/workflowID/runID. Raw branch read min=1..token.MaxEventID.
- `noMore && !found` -> BadRequest "LastEventID %d not found in the history".
- Raw batch bytes preserved; checksum = CRC32-IEEE little endian using the existing workspace `crc32fast` dependency. Response version 1.

## Files
- Logic + unit tests: `rust/crates/cadence-frontend/src/workflow_export.rs`
- Wiring: handler_workflow.rs (op enum, validation), workflow_backend.rs
  (dispatch, current cluster), workflow_matching.rs (HistoryAccess raw read,
  GetMutableState).
- Wrappers: accesscontrolled (Read), clusterredirection + redirection_runtime
  (forwarded, field `execution`), metrics_sink, ratelimited (User), metered.
- Transports: cadence-api types, cadence-thrift convert/service,
  cadence-service-core workflow_api codec, cadence-matching grpc.rs
  (route `/api/v1/workflows/export`), cadence-proto convert/client.rs +
  frontend_remote_grpc.rs forward arm.

## Validation
The source and first integrated CI runs cancelled on rustfmt output. The [fresh Frontend retry](https://github.com/auenkr/cadence-rust/actions/runs/47955491944) passed formatting, Clippy and package tests at `9f7ad5d1febde6a0f10b14a3e232e9a0fe0e1a9d`.

- [MySQL with gRPC outbound to Go History](https://github.com/auenkr/cadence-rust/actions/runs/47954691499) passed at `52ccdc137c48303cd9adee04f0617d803ae1b62b`. The public gRPC route returned both raw history batches in order with the expected CRC32. The malformed continuation returned the pinned Go error. Built and launched Rust server SHA256s matched at `40a2fea415a4dacd62d90e92abef92d155cd98e08caf974a6043d2d16415e439`.
- [MySQL with TChannel outbound to Go History](https://github.com/auenkr/cadence-rust/actions/runs/47956412161) adds public gRPC checks for a running execution without a stop event and an explicitly present zero `last_event_id` at `8ff1c58c4`.
