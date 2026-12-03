# Worker port (branch worker-port) — 2026-12-03/04

## CI evidence
- Full workspace after merging worker-core: run 47168446262 SUCCESS
- Indexer + Kafka + dynconfig wiring, package=cadence-worker: https://github.com/auenkr/cadence-rust/actions/runs/47174071118 SUCCESS, head 70a360ff2
- Earlier failed run 47172809756 (clippy; fixed)

## Module checklist (Go service/worker sub-package: ported / tested / missing)
- indexer (indexer.go, esProcessor.go, migration_indexer.go): PORTED; unit tests (decode/doc, after routing, dup key); wired in service.rs; missing: metrics, mixed e2e with Kafka+ES
- messaging/kafka consumer + ack manager + DLQ: PORTED; unit-tested only
- dynamic config (file-based): PORTED (dynconfig.rs)
- replicator (domain replication processor): decision helpers only; MISSING remote admin client, membership ownership, persistence apply, DLQ
- scanner/fixer: workflows registered; daemon start NOT PORTED
- archiver: registered; daemon start NOT PORTED
- batcher, domaindeprecation, parentclosepolicy: RUN
- scheduler, esanalyzer, failovermanager, asyncworkflow, diagnostics: NOT PORTED for startup
- persistence factory for worker: MISSING

## Image note
rdkafka needs librdkafka build deps (cmake, C toolchain, libssl-dev, libsasl2-dev optional) in rust/Dockerfile builder stage. Not edited.
