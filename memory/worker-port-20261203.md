# Worker port (branch worker-port) — 2026-12-03/04

## CI evidence
- Full workspace after merging worker-core: run 47168446262 SUCCESS
- Indexer + Kafka + dynconfig wiring, package=cadence-worker: https://github.com/auenkr/cadence-rust/actions/runs/47174071118 SUCCESS, head 70a360ff2
- Earlier failed run 47172809756 (clippy; fixed)

## Module checklist (Go service/worker sub-package: ported / tested / missing)
- indexer (indexer.go, esProcessor.go, migration_indexer.go): PORTED; unit tests (decode/doc, after routing, dup key); wired in service.rs; missing: metrics, mixed e2e with Kafka+ES
- messaging/kafka consumer + ack manager + DLQ: PORTED; unit-tested only
- dynamic config (file-based): PORTED (dynconfig.rs)
- replicator: DONE 2026-12-04 (31d957a9c+lock). cadence-worker/src/replicator/runner.rs: worker joins Ringpop as `cadence-worker` (TChannel rpc.port default 7939), owner check via Ring over members' matching_host, remote AdminApiClient GetDomainReplicationMessages (10s), apply via PersistedFrontendDomainManager (describe(uuid) warms cache first), throttle retry 1s up to worker.replicationTaskMaxRetryDuration (10m), BadRequest(Invalid) not retried, DLQ via new DomainMetadataPersistence::enqueue_domain_replication_dlq_message (mysql/postgres/cassandra; ThriftRW 0x59 payload), cursor kept when DLQ fails. replication_convert::domain_in now maps full proto Domain. CI: persistence 47177105780 OK, service-core 47177112921 OK, worker 47180119057 OK. Not yet: metrics, mixed-cluster XDC test; remote_endpoints does not filter disabled clusters.
- scanner/fixer: workflows registered; daemon start NOT PORTED
- archiver: registered; daemon start NOT PORTED
- batcher, domaindeprecation, parentclosepolicy: RUN
- scheduler, esanalyzer, failovermanager, asyncworkflow, diagnostics: NOT PORTED for startup
- persistence factory for worker: MISSING

## Image note
rdkafka needs librdkafka build deps (cmake, build-essential, libssl-dev; libsasl2-dev for SASL) in rust/Dockerfile builder stage. Not edited.
