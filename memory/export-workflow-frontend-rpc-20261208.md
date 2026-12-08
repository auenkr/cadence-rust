# ExportWorkflowExecution Frontend RPC port (2026-12-08)

Source: `go/service/frontend/api/export_workflow.go` (pinned Go 1a6c60a63).
Branch: `t3/export-workflow-frontend-rpc` (candidate branch below). Base 42408fdf8.

## Ported behavior
- Validation order: nil request, empty domain, `CheckExecution`.
- Page size `<=0 || >1000` -> 1000. First page: History GetMutableState, zombie
  state rejected, last version-history item, `lastEventID` range check, else a
  running workflow stops at the last stop event. Later pages: JSON token checked
  for domain/cluster/workflowID/runID. Raw branch read min=1..token.MaxEventID.
- `noMore && !found` -> BadRequest "LastEventID %d not found in the history".
- Raw batch bytes preserved; checksum = CRC32-IEEE little endian (hand-rolled to
  avoid a Cargo.lock change). Response version 1.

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
Nothing was compiled on the host (CI only). See CI result appended below.
