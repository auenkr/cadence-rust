# worker-integrate (2026-12-04)

Branch `worker-integrate` = origin/master + origin/worker-port (f987f4b36), merged with no conflicts. worker-archiver was NOT merged
(sdk/coroutine.rs vs scanner/shardscanner/coroutine.rs are both left as they are).

## Changes
- rust/Dockerfile: builds `-p cadence-worker` (chef cook + build), installs /usr/local/bin/cadence-worker and adds it to
  /etc/cadence/cadence-server.sha256. Builder apk now also installs `bash zlib-dev zlib-static`, because the rdkafka-sys
  configure step needs bash (before this, the build failed with "env: can't execute 'bash'").
- rust/docker/cadence-server-dispatch.sh: `--services=worker` -> cadence-worker.
- .github/workflows/docker-dropin-e2e.yml: new `worker_impl` input (go|rust, default go). With rust, the worker container
  uses cadence-rust:ci (the compose diff then has 3 image lines). New step "Worker checks": container running,
  /proc/1/exe, no panic, and cadence-sys-tl-scanner is present in cadence-system. The restart step now also restarts worker.
- Rust worker bug fix (found by e2e): Go `Service.ensureDomainExists`/`registerSystemDomain` was a DescribeDomain RPC
  that only logged. It is now ported line by line: DomainManager.GetDomain by name, then on NotFound CreateDomain with the
  fixed system domain ID, 7d retention, emitMetric, local, current cluster, failover version EmptyVersion(-24). Other errors
  are fatal. AlreadyExists counts as success. This applies to cadence-system and, when the batcher is enabled, to cadence-batcher.
  (rust/crates/cadence-worker/src/service.rs)

## CI
- rust-ci full workspace (merge head): https://github.com/auenkr/cadence-rust/actions/runs/47213658743 success
- rust-ci cadence-worker (after domain fix): https://github.com/auenkr/cadence-rust/actions/runs/47222987993 success
- e2e worker_impl=go (default lane): https://github.com/auenkr/cadence-rust/actions/runs/47216451048 success
- e2e worker_impl=rust, failed on missing cadence-system (led to the fix): https://github.com/auenkr/cadence-rust/actions/runs/47216444643
- e2e worker_impl=rust after the fix: https://github.com/auenkr/cadence-rust/actions/runs/47223001347 success
  cadence-worker sha256 787545189990a001508f4b4603aca91f1b0032e6d92f1963fba9fd99204404a0. Worker log: registers
  cadence-system and cadence-batcher, ringpop join OK, and scanner, replicator, domaindeprecation, batcher and
  parentclosepolicy started. cadence-sys-tl-scanner-workflow ran to COMPLETED. All SDK samples passed, and so did the
  frontend+matching+worker restart.

## Left
- Archival: the e2e compose has no archival, and the Rust worker reports "archiver not started: not ported" (worker-archiver branch).
- Modules not ported: fixer, diagnostics, failovermanager, asyncworkflow.
- The e2e uses a single DB (MySQL). Cassandra/Postgres worker lanes are not run.
