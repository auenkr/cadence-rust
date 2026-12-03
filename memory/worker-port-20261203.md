# Worker port (branch worker-port) — 2026-12-03/04

## CI evidence
- Full workspace after merging worker-core: run 47168446262 SUCCESS
- Indexer + Kafka + dynconfig wiring, package=cadence-worker: https://github.com/auenkr/cadence-rust/actions/runs/47174071118 SUCCESS, head 70a360ff2
- Replicator metrics/disabled clusters: https://github.com/auenkr/cadence-rust/actions/runs/47181933103
- TL scavenger runs: https://github.com/auenkr/cadence-rust/actions/runs/47184331380 , https://github.com/auenkr/cadence-rust/actions/runs/47185606672
- Full workspace at b618d3ce3: https://github.com/auenkr/cadence-rust/actions/runs/47186803371 SUCCESS
- Earlier failed run 47172809756 (clippy; fixed)

## Module checklist (Go service/worker sub-package: ported / tested / missing)
- indexer (indexer.go, esProcessor.go, migration_indexer.go): PORTED; unit tests (decode/doc, after routing, dup key); wired in service.rs; missing: metrics, mixed e2e with Kafka+ES
- messaging/kafka consumer + ack manager + DLQ: PORTED; unit-tested only
- dynamic config (file-based): PORTED (dynconfig.rs)
- replicator: DONE 2026-12-04 (31d957a9c+lock). cadence-worker/src/replicator/runner.rs: worker joins Ringpop as `cadence-worker` (TChannel rpc.port default 7939), owner check via Ring over members' matching_host, remote AdminApiClient GetDomainReplicationMessages (10s), apply via PersistedFrontendDomainManager (describe(uuid) warms cache first), throttle retry 1s up to worker.replicationTaskMaxRetryDuration (10m), BadRequest(Invalid) not retried, DLQ via new DomainMetadataPersistence::enqueue_domain_replication_dlq_message (mysql/postgres/cassandra; ThriftRW 0x59 payload), cursor kept when DLQ fails. replication_convert::domain_in now maps full proto Domain. CI: persistence 47177105780 OK, service-core 47177112921 OK, worker 47180119057 OK. 5ee92ca88: disabled remote clusters skipped (Go NewMetadata), replicator metrics ported (src/metrics.rs, scope DomainReplicationTask; CI 47181933103 OK). Not yet: mixed-cluster XDC test.
- scanner/fixer: workflows registered. TL scavenger PORTED 2026-12-04 (3800ee1d3, e8dcb9a0c): scanner/tasklist_scavenger.rs (32-slot executor, defer cap 10000, retryForever 250ms..30s while alive, delete retry only on throttle, orphan cleanup, gauges), started from service.rs start_scanner when default store is SQL and worker.taskListScannerEnabled; persistence ListTaskList/GetOrphanTasks (mysql/postgres, 549c9f53e). Gap: Go passes domain name from domain cache to persistence calls (rate-limit tags only), not ported. TODO: history scavenger, shardscanner scanner/fixer (needs common/reconciliation + blobstore port ~3.8k Go lines), fixer worker.
- archiver: registered; daemon start NOT PORTED
- batcher, domaindeprecation, parentclosepolicy: RUN
- scheduler, esanalyzer, failovermanager, asyncworkflow, diagnostics: NOT PORTED for startup
- persistence factory for worker: DONE 662cbf8ea (src/persistence.rs WorkerStores: executions, history_v2, domain_metadata, task_store; SQL or Cassandra; no blobstore yet)

## Image note
rdkafka needs librdkafka build deps (cmake, build-essential, libssl-dev; libsasl2-dev for SASL) in rust/Dockerfile builder stage. Not edited.

## 2026-12-04 reconciliation (step 3)
- Ported common/reconciliation: entity, invariant manager, store/blobstore writer+iterator, file blobstore, fetchers+retryer, domain cache, invariants (HistoryExists, InactiveDomainExists, OpenCurrentExecution, ConcreteExecutionExists, MismatchedRecords, HistoryInvalid, TimerInvalid).
- Simplifications: retention sampling ignored; timer paging has no store token (JSON ts/task_id token); history client single routed call.
- CI: 47190484704 success; 47192443099 fail (clippy, fixed); 47194134029 fail (clippy, fixed); 47194972547 SUCCESS at 3aff1fb6d.
- LEFT: StaleWorkflow invariant; step 4 shardscanner (scanner/fixer workflows, activities, aggregators, query handlers, executions/timers scanners, fixer worker wiring in service.rs); final full-workspace CI.

## 2026-12-04 shardscanner progress (head 5d29397f7)
- Done: types+aggregators (48a73f64c), pagination iterator + ShardScanner/ShardFixer (607ca03e4), in-module workflow.Go dispatcher + Go err.Error() strings (5d29397f7, scanner/shardscanner/coroutine.rs).
- CI cadence-worker clippy+test PASS: https://github.com/auenkr/cadence-rust/actions/runs/47199096577 (607ca03e4), https://github.com/auenkr/cadence-rust/actions/runs/47199827432 (5d29397f7). query/tls/workspace-format exit 1 are pre-existing, unrelated lanes.
- LEFT: activities.rs (config/scanShard/corruptedKeys/fixerConfig/fixShard/emitMetrics), hooks.rs (concrete/current/timers), workflows.rs (scanner+fixer, query handlers, Go getBatchIndices with batchSize 0 => one batch), service.rs wiring per Go Scanner.Start; helpers needed: tagged gauge in metrics.rs, dynconfig bool_domain, CadenceClient visibility_api.
- Gaps to document: channel uses core.signals buffer (name collision with external signal of same name); SDK ActivityFailure::generic JSON-encodes details while Go sends raw bytes (decoder accepts both); TimeoutType names mapped from proto ints; Go nil timer iterator panics -> Rust error; query JSON map key order.
