# Stable release qualification, 23 December 2026

The starting revision was `07d1ddb4720221839770e7170e47fb32beb3a175`.
[Previous results](../four-service-20261222/README.md) supersede the three
Matching gaps listed in the [earlier audit](../stable-candidate-20261222/README.md).
The immediate-deletion visibility archival loss and variable 100 starts/s
latency still need investigation. The previous MySQL measurements shared
two logical CPUs across the database and servers. The paired benchmark
requires both Rust and Go to meet the target. Record the two arms separately
as well as the overall conclusion.

## Release checks

- [Initial audit](https://github.com/auenkr/cadence-rust/actions/runs/51401971260)
  at `898e3b23ee397ec49dd3e4dcb8f39182b9419470` failed workflow validation.
  The runner context was unavailable in job-level environment variables.
- [RustSec audit](https://github.com/auenkr/cadence-rust/actions/runs/51402084441)
  at `db4f2a9765182a11558e5864d07f4d075a35f410` uses step-level paths.
  Run `gh workflow run rustsec-release.yml --ref master`. The lockfile
  SHA-256 is `9ff76d07d437c47950871514c09fa9cc8146b0ccc0f9dad9d62f968a4ba1f132`.
- [Image rehearsal](https://github.com/auenkr/cadence-rust/actions/runs/51402434769)
  at `c85e72e304066cf32de166d7e3e154c1f87d944c` uses
  `gh workflow run docker-hub-publish.yml --ref master -f verify_only=true -f push_latest=false`.
  It skips Docker Hub login and both push steps. The packaged SDK check requires
  the same domain and first workflow history to survive a server restart and
  a second SDK workflow to complete on both MySQL and DynamoDB Local.

The audit passed. The downloaded artifact checksums verified and its lockfile
matched the working copy byte for byte. Both [baseline](baseline-summary.md)
and [current](current-summary.md) scans covered 520 packages and returned
zero vulnerability matches and five unmaintained warnings. See the
[scanner and database revisions](provenance.txt).

## Visibility close path

Go's `processCloseExecutionTaskHelper` and Rust's
`process_close_execution_locked` load mutable state before recording closure.
The independent deletion timer can remove that state before either reads it.
The [immediate deletion diagnostic](../four-service-20261222/README.md#archival-timing-on-mysql)
failed on both servers. Keep positive retention where archives matter.

The new ownership change only affects a loaded record. If archival is off,
the visibility writer receives the original allocation. With archival on and
a sampled visibility write, persistence still runs first and the archive
receives the same data. No retention or deletion ordering changed.

## Integrated candidate

Source `b13209b67faa6e149e89f18b3c6d47e41393ad4c` has Rust tree
`7d2b6989145f57fa57616302a80baa5bd185a857` and Go submodule
`1942827eba428917911824b8b701d0ff9861fb73`. The proposed version is
v0.6.0. Git and Docker Hub had no such versioned tags at preflight.
The image rehearsal above predates the integration. Its results do not
qualify these binaries.

- Frontend carries the decoded StartWorkflowExecution input and memo size
  out of validation. SignalWithStart still decodes the typed signal request,
  including its additional fields. Empty memo maps retain the 48-byte charge.
  The first worker implementation used a second base64 parser. It failed
  [Clippy](https://github.com/auenkr/cadence-rust/actions/runs/51405077080)
  at `4b7977290` and was replaced during integration.
- History reuses owned visibility fields in transfer tasks, SQL rows and
  parameter binding. An activity or decision transfer reads routing data
  after lock release without cloning the whole execution. Sticky fallback
  reads the current execution again. Integration formatting failed at
  [8c3a1a917](https://github.com/auenkr/cadence-rust/actions/runs/51404544128)
  and the [subsequent format job](https://github.com/auenkr/cadence-rust/actions/runs/51405973276)
  passed with the correction.
- [Persistence and History package evidence](../four-service-20261222/README.md#mysql-workflow-transaction-row-decoding)
  covers streamed MySQL reads and workflow limiter cache sweeps.
- [Harness CI](https://github.com/auenkr/cadence-rust/actions/runs/51402423846)
  passed at `c85e72e304066cf32de166d7e3e154c1f87d944c`. The
  [SQLite upgrade harness](https://github.com/auenkr/cadence-rust/actions/runs/51405474572)
  passed static checks at `b72e69913501daa9d67f86c949a276589ebd7eea`.
  The new lane pins the v0.5.1 all-in-one image by digest and checks the
  original workflow run and database file identities across the upgrade.

### Candidate workflow dispatches

All dispatches below used master at the integrated source above. Use
`gh workflow run WORKFLOW --ref BRANCH` on a branch at that commit, with
each input passed using `-f`. The capacity comparison uses eight SDK pollers,
History pools of 20 and 8, three repetitions, and MySQL arguments
`--innodb-flush-log-at-trx-commit=2 --sync-binlog=0` on both arms.
Those are benchmark settings. They relax durability and are unsuitable as
a general production recommendation.

| Run | Workflow | Inputs |
| --- | --- | --- |
| [51406373414](https://github.com/auenkr/cadence-rust/actions/runs/51406373414) | rust-ci.yml | clean_target=true |
| [51406379596](https://github.com/auenkr/cadence-rust/actions/runs/51406379596) | sdk-matching-benchmark.yml | service=all stage=capacity rate=100 fresh_build=true worker_pollers=8 history_idle=20 visibility_idle=8 repetitions=3 mysql_args as above |
| [51406386676](https://github.com/auenkr/cadence-rust/actions/runs/51406386676) | sqlite-e2e.yml | sqlite_v051_upgrade=true |
| [51406392739](https://github.com/auenkr/cadence-rust/actions/runs/51406392739) | rustsec-release.yml | defaults |
| [51406400986](https://github.com/auenkr/cadence-rust/actions/runs/51406400986) | docker-dropin-e2e.yml | db=mysql worker_impl=rust archival=true canary=true |
| [51406653973](https://github.com/auenkr/cadence-rust/actions/runs/51406653973) | matching-live-tests.yml | lane=all |
| [51406661259](https://github.com/auenkr/cadence-rust/actions/runs/51406661259) | rust-ci.yml | clean_target=true dynamodb_local=true |
| [51406668152](https://github.com/auenkr/cadence-rust/actions/runs/51406668152) | sqlite-e2e.yml | mongodb_workflow_store=true |
| [51406675524](https://github.com/auenkr/cadence-rust/actions/runs/51406675524) | sqlite-e2e.yml | dynamodb_workflow_store=true |
