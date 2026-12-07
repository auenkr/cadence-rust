# Worker diagnostics parity audit, 2026-12-07

Compared Rust `cadence-worker/src/diagnostics{.rs,/}` and the diagnostics startup branch in `src/service.rs` with Go gitlink `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. Sources include `service/worker/diagnostics`, `service/worker/service.go`, `cmd/server/cadence/server.go`, and the pinned Go SDK v1.4.0-rc.3. Reproduce the source review with `git -C go show bb4833c865311f2e22eb6dfe73cad52b53dbaf4b:service/worker/diagnostics/parent_workflow.go` and the corresponding paths for activities, invariants and module startup.

## Findings and changes

- The two workflows, three activities, task list, system domain and query name agree. The starter now exposes the initialized report while the child runs and returns the same `DiagnosticsStarterWorkflowResult` envelope that the query returns after completion. Nested Cadence enum values in query and completion reports use Go JSON string names. Absent activity and child results preserve Go's zero values. A successful analytics activity may complete without a payload, and a publish failure logs the starter IDs and still allows the report to complete.
- The activity decisions use 10s schedule-to-close and 5s each for schedule-to-start and start-to-close, with no retry policy. The starter inherits the parent domain, task list and timeouts for the child and uses the SDK's generated child ID. History requests carry a 1,000-event page size, all events, no long poll and archival disabled. Rust preserves the execution pointer and the Go error prefix. The current frontend client bean has timeout and metric wrappers, with no retry wrapper on this path. Empty byte tokens terminate gRPC pagination. The poller root-cause request leaves `include_task_list_status` false, as Go does.
- Reviewed the five invariant check branches and root-cause assembly. Checks run in timeout, failure, retry, timeout-risk and antipattern order, with a cap of ten per invariant. Timeout and failure supply root causes. Retry reports invalid attempt/expiration settings and heartbeat intervals; timeout risk reports the configured timeout cap and missing heartbeats. Cron continue-as-new precedes burst detection so it survives the issue cap.
- Diagnostics is unconditional after replication startup. Rust now checks that Frontend recognizes the system domain, treats missing/invalid domain as a startup error, and starts ten decision plus ten activity poll loops sharing registrations. The optional messaging client keeps the advanced-visibility gate. Analytics uses the diagnostics application's main topic and workflow ID key with the JSON payload. Producer lookup now accepts configurations without a DLQ.
- The workflow metrics use the domain and `all` latency series, with per-domain started and success counters. History fetch and analytics publish now emit their respective client request, latency and error metrics. Both latency histograms use Go's low-resolution bucket metadata.

## Validation

Regression coverage extends the diagnostics replay cases in `src/sdk/tests.rs` for activity options and inputs, pending/completed query payloads, usage input, terminal output after success/failure, and latency metric tags. The timeout activity fixture also checks the JSON string form in the report.

Dispatch the public standard-runner package gate with `gh workflow run rust-ci.yml -R auenkr/cadence-rust --ref t3/worker-diagnostics-parity -f package=cadence-worker -f clean_target=true`. Package CI results and mixed-cluster evidence remain pending.

## Open runtime differences

- Mixed-cluster validation still needs to exercise a real Frontend diagnosis request across paged history, an execution whose diagnostics started with a Go Worker, a worker restart during diagnosis, and analytics with Kafka both available and unavailable.
- The shared Rust SDK still lacks Go's sticky workflow caching, activity context deadline propagation, and SDK tracer/worker-poller metrics. Full replay recreates a workflow's wall-clock stopwatch and may emit the started counter more often. The workflow-time histogram survives replay. Each Rust poll loop also processes its own tasks, while Go separates polling concurrency from execution slots.
- Go initializes a Sarama producer with broker discovery before publishing. Rust creates a lazy librdkafka producer, so some broker failures can surface during publish instead of optional producer creation. A live Kafka comparison remains open.
- The Rust analyzer is defensive on some malformed event sequences where Go panics or assumes contiguous event IDs. The normal history path assumes server-ordered contiguous events. The worker's shared SDK and Frontend API were outside this module audit.
