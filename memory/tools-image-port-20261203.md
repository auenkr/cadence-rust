# Tools + Go-free image port (2026-12-03, branch `port-tools-image`)

## What was ported
- `go/tools/common/schema` + `go/tools/sql` (mysql/postgres admin queries) + `go/tools/cassandra/cqlclient.go`
  -> `rust/crates/cadence-persistence/src/schema_tool.rs` (setup/update tasks, versioned dir
  resolution incl. squash shortest path, manifest + MD5, whitelist, Go error/log texts).
  No Cargo.lock change: MD5 and version regexes are hand-written; env defaults are applied
  manually (clap has no `env` feature here).
- Bins in `rust/crates/cadence-server/src/bin/`: `cadence-sql-tool`, `cadence-cassandra-tool`
  (same flags, aliases, env vars, quiet/exit semantics; urfave single-dash long flags accepted),
  `cadence` (minimal CLI: `domain register` / `domain describe` over gRPC, Go defaults:
  retention 3d, global_domain=true unless `--gd`). Other CLI commands are NOT ported.
- Not supported: sqlite plugin in sql-tool; Cassandra protocol versions other than 4 (driver limit).

## Image
- `rust/Dockerfile` final stage is now `alpine:3.24` (same as upstream's base, musl bins), not the
  Go image. It copies dockerize (v0.9.3), go/schema, go/config/{dynamicconfig,credentials},
  go/docker/{config_template.yaml,entrypoint.sh,start-cadence.sh}, all Rust bins.
  `GO_IMAGE` build arg is no longer needed (`docker build -f rust/Dockerfile -t cadence-rust:ci .`).
- cadence-history stays a separate binary behind `cadence-server-dispatch.sh`: merging would
  require a joint crate/feature/jemalloc refactor of two large crates for no functional gain;
  the shim is 9 lines and keeps the upstream `cadence-server ... --services=` contract.
- Worker: only Go binary left, in `rust/docker/Dockerfile.auto-setup` (`cadence-server-go` from
  GO_IMAGE). Switch `CADENCE_WORKER_IMPL=auto|rust|go` in `start-cadence-all.sh`; `auto` uses a
  Rust `cadence-worker` binary when present (hook for branch `worker-port`).

## Validation
- rust-ci cadence-persistence: https://github.com/auenkr/cadence-rust/actions/runs/47171327580 success (b1034939)
- rust-ci cadence-server: https://github.com/auenkr/cadence-rust/actions/runs/47169804030 success (85dbbc0a)
- New workflow `.github/workflows/rust-image-tools-e2e.yml` (mysql/postgres/cassandra, no-Go
  check, auto-setup twice for restart idempotency, domain register/describe via Rust CLI).
  Runs on push to `tools-e2e-*` until merged. Run: see below.
- docker-dropin-e2e.yml / docker-hub-publish.yml build lines updated (no GO_IMAGE for rust image);
  not re-run yet; docker-hub-publish was NOT dispatched (it pushes).
