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

## Session 2 (2026-12-04): merge worker-archiver, Rust default, archival e2e
- Merged origin/worker-archiver (conflicts in membership/metrics/service/scanner resolved). The shardscanner coroutine runner
  is unified onto sdk/coroutine.rs (SignalChannel::send + mark_unblocked); scanner/shardscanner/coroutine.rs keeps only go_error_string.
- service.rs: local `cluster_name` (it shadowed `current_cluster()`), ensure_domain_exists for system and batcher kept.
- Rust worker is the default (rust/docker/Dockerfile.auto-setup no longer has GO_IMAGE/cadence-server-go).
- e2e workflow: new `db` (mysql|postgres|cassandra) and `archival` inputs, plus domainDefaults archival URIs and filestore modes
  (Go history refuses to start with archival enabled and no domainDefaults URI/provider).
- BUG FOUND by e2e (archival lane showed no pollers): the Rust worker client (`cadence-worker/src/client.rs`) sent every gRPC
  request without a deadline, and the Rust frontend returns InvalidArgument "Context timeout is not set." for long polls (as
  Go does). Fix: `req()` sets 10s, `req_long()` sets 150s for polls, as in the Go client. Poll loops now log each distinct
  error once.
- CI at head e92ab347b:
  - rust-ci full workspace: https://github.com/auenkr/cadence-rust/actions/runs/47262081780 success
  - e2e rust worker, mysql, archival on: https://github.com/auenkr/cadence-rust/actions/runs/47262077011 success
  - e2e rust worker, mysql, archival off: https://github.com/auenkr/cadence-rust/actions/runs/47267335093 success
  - e2e rust worker, postgres, archival on: https://github.com/auenkr/cadence-rust/actions/runs/47267326041 success
  - e2e rust worker, cassandra, archival on: https://github.com/auenkr/cadence-rust/actions/runs/47267330657 FAILURE
  - control, GO worker, cassandra, archival off: https://github.com/auenkr/cadence-rust/actions/runs/47273449617 FAILURE (same cause)
  - Cassandra cause (not worker related): Rust matching returns Internal "DefaultDomainCache encounter case where domain exists
    but cannot be loaded" for polls on any domain (even cadence-samples), also with the Go worker. The bug is in Rust matching's
    domain cache on Cassandra (rust/crates/cadence-matching/src/matching_engine_context_native.rs ~701,
    matching_control_context_native.rs ~371). Belongs to the matching service parity work, not fixed here.

## Left
- Cassandra lane: Rust matching domain cache cannot load Cassandra domains (see above).
- Modules not ported: fixer (log says so), and any others the worker logs as not ported.

## Session 3 (2026-12-04): postgres SDK-sample hang
- Hang: docker-dropin-e2e db=postgres worker_impl=rust at 8ff69e6eb stuck in "Run SDK samples" until the 90 min cap
  (47339829549 and one earlier rerun). Logs: all sample workers ran, helloworld/timer workflows started and the timer
  workflow completed; system-wfs-all was empty; the Rust frontend logged ~14k dynamic-config read warnings (~5/s) for
  45 min, i.e. the CLI `workflow list --more` kept calling the frontend without returning. No panic or DB error.
- Root cause NOT conclusively identified (no diff in postgres visibility/list code between e92ab347b and 8ff69e6eb;
  suspect an intermittent CLI list call that never returns). Mitigation d7928e2a5: sample step `timeout-minutes: 20`
  and every CLI call wrapped in `timeout 60` (a stuck list call is killed and retried by wait_for).
- Cassandra at 8ff69e6eb: go worker https://github.com/auenkr/cadence-rust/actions/runs/47339818401 success;
  rust worker https://github.com/auenkr/cadence-rust/actions/runs/47339823678 success; full CI
  https://github.com/auenkr/cadence-rust/actions/runs/47339835946 success.
- At d7928e2a5 (workflow change only):
  - postgres rust worker https://github.com/auenkr/cadence-rust/actions/runs/47355978113 success
  - postgres rust worker (repeat) https://github.com/auenkr/cadence-rust/actions/runs/47365963088 success
  - mysql rust worker https://github.com/auenkr/cadence-rust/actions/runs/47365970613 success
  - rust-ci full workspace https://github.com/auenkr/cadence-rust/actions/runs/47365979525 success
