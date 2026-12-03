# Go-free-server Rust image (2026-12-03/04, branch `port-tools-image`)

## Scope (user change 2026-12-04)
Do NOT port the Go tools. `cadence`, `cadence-sql-tool`, `cadence-cassandra-tool` stay Go binaries.
A Rust port of the schema tools + minimal CLI was written (commits 5c0c..b1034939, CI green:
runs 47171327580, 47169804030) and then reverted from the branch diff; recover from git history
if ever needed (`git show b1034939:rust/crates/cadence-persistence/src/schema_tool.rs`).

## Image
- `rust/Dockerfile` final stage = own `alpine:3.24` (same base as upstream, musl bins), not the Go
  image. From the Go image stage (`GO_IMAGE`) it copies only: dockerize, cadence, cadence-sql-tool,
  cadence-cassandra-tool, /etc/cadence/{schema,dynamicconfig,credentials,config_template.yaml},
  /docker-entrypoint.sh, /start-cadence.sh. No Go server binary.
- Builder adds alpine equivalents of cmake/build-essential/libssl-dev/libsasl2-dev
  (cmake, build-base, openssl-dev, cyrus-sasl-dev) for rdkafka in branch worker-port.
- cadence-history stays a separate binary behind `cadence-server-dispatch.sh` (merging = joint
  crate/feature/jemalloc refactor of two large crates, no functional gain; shim keeps the
  upstream `cadence-server ... --services=` contract).
- Worker: only Go server binary, in `rust/docker/Dockerfile.auto-setup` (`cadence-server-go`).
  Switch `CADENCE_WORKER_IMPL=auto|rust|go` in `start-cadence-all.sh`; `auto` prefers a Rust
  `cadence-worker` binary when present (hook for worker-port). When it lands, delete the GO_IMAGE
  lines in Dockerfile.auto-setup.

## Validation
- rust-ci cadence-server: https://github.com/auenkr/cadence-rust/actions/runs/47178142662
- docker-dropin-e2e: https://github.com/auenkr/cadence-rust/actions/runs/47178149664
- docker-hub-publish NOT dispatched (it pushes); its build steps are unchanged (same commands).

Results (head 41a779f7e): rust-ci cadence-server success; docker-dropin-e2e success (image
sha256:e5159e9e..., 169.6MB; cadence-server ec6ca3db..., cadence-history 7c23c7e0...; all SDK
samples + mid-run restart OK). Not run: an all-in-one Dockerfile.auto-setup e2e for every DB
(dropin-e2e covers mysql split compose only); docker-hub-publish build (it would push).
