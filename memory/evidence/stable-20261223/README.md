# Stable release qualification, 23 December 2026

The starting revision was `07d1ddb4720221839770e7170e47fb32beb3a175`.
[Previous results](../four-service-20261222/README.md) supersede the three
Matching gaps listed in the [earlier audit](../stable-candidate-20261222/README.md).
The immediate-deletion visibility archival risk and variable 100 starts/s
latency remain documented limits. The previous MySQL measurements shared
two logical CPUs across the database and servers. The paired benchmark
requires both Rust and Go to meet the target. The ledger reports the two arms separately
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
  at `4b7977290a483f52d89fd37e611858c8bb1c4cc5` and was replaced during integration.
- History reuses owned visibility fields in transfer tasks, SQL rows and
  parameter binding. An activity or decision transfer reads routing data
  after lock release without cloning the whole execution. Sticky fallback
  reads the current execution again. Integration formatting failed at
  [8c3a1a917456888b2dcc9c80da2a7fb0e8df3eb9](https://github.com/auenkr/cadence-rust/actions/runs/51404544128)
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

### Validation correction

Revision `1378cc6580fe816f8474536e2b6433761e2c51db` replaces the test-only
request ID with a UUID required by the Go-compatible Start validator.
It also requires the packaged CLI to report a registered domain before
the SDK starts, including after restart. The CLI exit status alone is
insufficient. The diff from the integrated source is one test literal,
the release smoke script and this evidence file. No production Rust code
changed. The earlier mixed runs remain scoped to their original commit.

The [initial rehearsal](https://github.com/auenkr/cadence-rust/actions/runs/51402434769)
was superseded by the corrected smoke script. Runs 51406373414 and
51406661259 were cancelled before workspace testing. The default push
build 51406981010 was redundant with the clean dispatch. The
[corrected harness](https://github.com/auenkr/cadence-rust/actions/runs/51406980662)
passed. [The first integrated audit](https://github.com/auenkr/cadence-rust/actions/runs/51406392739)
also passed. Its artifact ID is 17692874116.

| Run | Workflow | Inputs |
| --- | --- | --- |
| [51407033472](https://github.com/auenkr/cadence-rust/actions/runs/51407033472) | rust-ci.yml | clean_target=true |
| [51407039611](https://github.com/auenkr/cadence-rust/actions/runs/51407039611) | rust-ci.yml | clean_target=true dynamodb_local=true |
| [51407045484](https://github.com/auenkr/cadence-rust/actions/runs/51407045484) | docker-hub-publish.yml | verify_only=true push_latest=false |
| [51407051709](https://github.com/auenkr/cadence-rust/actions/runs/51407051709) | rustsec-release.yml | defaults |
| [51407733880](https://github.com/auenkr/cadence-rust/actions/runs/51407733880) | docker-dropin-e2e.yml | db=postgres worker_impl=rust archival=true canary=true |
| [51407739909](https://github.com/auenkr/cadence-rust/actions/runs/51407739909) | docker-dropin-e2e.yml | db=cassandra worker_impl=rust archival=true canary=true |
| [51407747107](https://github.com/auenkr/cadence-rust/actions/runs/51407747107) | rust-ci.yml | mongodb_persistence=true |

The [candidate security audit](https://github.com/auenkr/cadence-rust/actions/runs/51407051709)
passed on `1378cc6580fe816f8474536e2b6433761e2c51db`. The 12 checksums
verified. The lockfile and both summary files matched the initial scan byte
for byte. [Candidate provenance](candidate-provenance.txt) identifies the
source tree, release lock, scanner and both advisory databases.

## Mixed-service results

[Executable SHA-256 ledger](binaries.csv) records the run and artifact
identities. Native backend tests start all four Rust services. The Go SDK
runs outside the cluster.

- [MongoDB restart](https://github.com/auenkr/cadence-rust/actions/runs/51406668152)
  succeeded on `b13209b67faa6e149e89f18b3c6d47e41393ad4c`. Run
  `f37b61ee-9df4-4868-8333-7ef617d94806` advanced from one to two completed
  decisions after the database, services and application worker restarted.
  The MongoDB checkpoint matched byte for byte. The SQLite file list was empty.
- [SQLite upgrade](https://github.com/auenkr/cadence-rust/actions/runs/51406386676)
  succeeded on `b13209b67faa6e149e89f18b3c6d47e41393ad4c`. The baseline was
  `auenkr/server@sha256:799c018c584110f3cd041e3d8139271eaa132b3e71fa981e508583ea638c960d`.
  The database inodes remained 9541193 and 9541194. The original run
  `e53fbbc4-2f2b-410d-b3e6-70d283b228fd` advanced from one to two completed
  decisions after the candidate reopened those files.
- [DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/51406675524)
  succeeded on `b13209b67faa6e149e89f18b3c6d47e41393ad4c`. Counts before and
  after restart agreed for execution (18), history (68), Matching (33) and
  visibility (22). There were zero SQLite files. The original run
  `9e9284e0-39c0-43c7-afd6-2bf4c813f19c` advanced from one to two completed decisions.
- [Matching live dependencies](https://github.com/auenkr/cadence-rust/actions/runs/51406653973)
  succeeded on `b13209b67faa6e149e89f18b3c6d47e41393ad4c`. SQLite, MySQL,
  Cassandra and Go peer lanes all supplied the same source SHA and exit
  status zero. The peer lane includes the pinned Go shard distributor
  handlers and delivery to Go History.
- [MongoDB interoperability](https://github.com/auenkr/cadence-rust/actions/runs/51407747107)
  succeeded on `1378cc6580fe816f8474536e2b6433761e2c51db`. The artifact
  contains successful Go seed and verification exits and seven passing Rust
  tests across interoperability, standalone and replica restart.

## Clean workspace qualification

[Default workspace](https://github.com/auenkr/cadence-rust/actions/runs/51407033472)
succeeded on `1378cc6580fe816f8474536e2b6433761e2c51db`. Artifact 17696042379
records Clippy and test exits of zero. The locked workspace ran under
`/home/runner/work/_temp/cargo-target-final` with 4,114 passed, zero failed
and 35 ignored. Tests covered malformed base64 and empty memo fields, signal
input accounting, validated start size, sticky fallback, closed visibility
ownership with and without archival, SQL row buffers and limiter sweep timing.

[Additional capacity](https://github.com/auenkr/cadence-rust/actions/runs/51413409364)
and [fixed load and recovery](https://github.com/auenkr/cadence-rust/actions/runs/51413417507)
were dispatched at `1378cc6580fe816f8474536e2b6433761e2c51db` with the same
benchmark inputs as above, using fresh builds. The first uses
`stage=capacity rate=25,50` and the second `stage=fixed-recovery rate=5`.

[Workspace with DynamoDB](https://github.com/auenkr/cadence-rust/actions/runs/51407039611)
succeeded at the same source. Artifact 17696407652 records 4,114 passed,
zero failed and 37 ignored. Both clean builds recorded the same source
and dedicated target path, Clippy and test exits of zero, and a passing
Worker SQL check. Artifact 17696561637 separately passed the DynamoDB
Local write, restart read, staging write and staging read tests.

[Packaged rehearsal](https://github.com/auenkr/cadence-rust/actions/runs/51407045484)
succeeded on `1378cc6580fe816f8474536e2b6433761e2c51db`. The optimized image
verified all three executable checksums. Both MySQL and DynamoDB Local
ran all four server processes, completed an SDK echo before and after a
server restart and returned the original completion event at event ID 11.
Docker Hub login and pushes were disabled.

## Fixed arrivals

[Arrival ledger](arrivals.csv) retains both implementations, the underlying
run and artifact, exact source revision and SHA-256 of the four running
services. The paired workflow enforces the latency and backlog limits on
both implementations. Each arm must complete the expected requests without
errors, have a valid load generator, meet p99 at or below one second, and
finish the arrival window with at most 1% outstanding (minimum two).

[Run 51406379596](https://github.com/auenkr/cadence-rust/actions/runs/51406379596)
on `b13209b67faa6e149e89f18b3c6d47e41393ad4c` had a **failed paired gate**.
Both arms completed 9,000/9,000 on an EPYC 9V45. Rust met all targets in each
repetition at 100 starts/s. Completion p99 was 182, 440 and 486 ms, with 8,
8 and 9 outstanding. Go missed both limits in all three repetitions with
p99 of 34.24, 36.19 and 29.78 seconds and 2,054, 2,053 and 1,889 outstanding.
All six generators were valid. The measurement stage exited zero with no
runner errors. The suite exited one. The three sets of Rust process hashes
matched their build manifest.

[Repeat 51417260716](https://github.com/auenkr/cadence-rust/actions/runs/51417260716)
uses the identical 100 starts/s inputs on the corrected release source
`1378cc6580fe816f8474536e2b6433761e2c51db`.

[Fixed load and recovery](https://github.com/auenkr/cadence-rust/actions/runs/51413417507)
succeeded on `1378cc6580fe816f8474536e2b6433761e2c51db`. At 5 starts/s
both arms completed all 450 measured workflows per stage. Ordinary Rust
completion p99 was 39.9–40.7 ms. Each recovery repetition blocked MySQL
inbound TCP for three seconds, then both arms met the recovery criterion
in the first full five-second window. The recovery rows missed the
ordinary one-second latency target during the fault, as reported in the
ledger. There were no measurement errors.

[The lower-rate runner](https://github.com/auenkr/cadence-rust/actions/runs/51413409364)
lost communication with GitHub in job 158863233728 and returned no artifact.
This is a failed run without a measurement. The [replacement](https://github.com/auenkr/cadence-rust/actions/runs/51428628737)
uses the same source and inputs with the benchmark binary cache enabled.

The 100/s [repeat](https://github.com/auenkr/cadence-rust/actions/runs/51417260716)
**failed** on an EPYC 9V74. All three Rust runs completed 3,000/3,000 but
missed both latency and outstanding-work limits. Completion p99 ranged from
13.23 to 22.85 seconds, with 981–1,576 outstanding at arrival end. The first
Go arm had 1,942 start-to-close timeouts and exited one. Both later Go arms
completed all 3,000 but missed the targets. The Rust process hashes matched
the build manifest, the first EPYC 9V45 run and the fixed/recovery runs.

The two 100/s trials provide six Rust measurements, three meeting both
limits and three missing both. On the 9V74 host Rust decision schedule-to-start
p99 was 6.93–11.62 seconds compared with 63–138 ms on the 9V45. The services
and MySQL averaged approximately 1.93–1.97 logical CPUs on the former and
1.63–1.65 on the latter during collection. This comparison includes the drain
period. It cannot isolate CPU model, contention or the effect of a single
optimization. Neither paired workflow passed. Do not provision for 100/s
based on the faster runner.

The [lower-rate replacement](https://github.com/auenkr/cadence-rust/actions/runs/51428628737)
on `1378cc6580fe816f8474536e2b6433761e2c51db` had a **failed paired gate**.
The EPYC 7763 runner used the identical Rust binaries as the fresh builds,
verified against each running process. All 12 generators were valid, with
no workflow errors. Both stage executions exited zero. Go missed the 50/s
latency and backlog limits in all three repetitions, so the suite exited one.

| Starts/s | Rust correct | Rust p99 ms | Rust outstanding | Go correct | Go p99 ms | Go outstanding |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 25 | 2,250/2,250 | 93–106 | 0–1 | 2,250/2,250 | 126–134 | 1–2 |
| 50 | 4,500/4,500 | 123–126 | 3–4 | 4,500/4,500 | 16,941–21,817 | 684–828 |

## Drop-in and archival checks

The [canary case ledger](canaries.csv) counts closed required workflows
and direct children for the basic and advanced suites. A visibility probe
checks its own execution. The filestore diagnostic separately checks
whether a visibility file with matching close time and run fingerprint
was present for each archived history at collection.

- [MySQL](https://github.com/auenkr/cadence-rust/actions/runs/51406400986)
  passed all jobs at `b13209b67faa6e149e89f18b3c6d47e41393ad4c`. The
  sample and restart exit was zero. Each implementation completed 248
  basic and 336 advanced executions with zero incomplete cases. Both
  completed 23 visibility probes and 20 history probes. On the zero-day
  domain, 130 of 131 Rust history files and 129 of 129 Go files had a
  matching visibility file. The unmatched Rust history closed at Unix
  nanosecond 1798054000544977656 and was archived 2,966,464 ns later.
  The two-minute jitter range permits immediate deletion. This remains
  a risk with zero-day retention even when all required canaries pass.
- [PostgreSQL](https://github.com/auenkr/cadence-rust/actions/runs/51407733880)
  passed all jobs at `1378cc6580fe816f8474536e2b6433761e2c51db`. Both
  completed 248 basic executions. Rust completed 338 advanced executions
  and Go 336. All 130 archived Rust histories had a visibility match.
  Go had 128 of 129 paired, with a history archived 9,158,134 ns after
  closure missing its visibility match.
- [Cassandra](https://github.com/auenkr/cadence-rust/actions/runs/51407739909)
  passed all jobs at `1378cc6580fe816f8474536e2b6433761e2c51db`. Each arm
  completed 248 basic and 336 advanced executions. Rust paired 127 of 127
  and Go paired 130 of 130 archives.

Across three backends the 12 basic and advanced canary jobs completed
3,506 required executions and reported zero incomplete executions in 156
case rows. All six advanced arms completed 23 visibility probes apiece.
Each backend's drop-in and two Rust canary jobs used identical executable
hashes across both source revisions. These are separate from the packaged
DynamoDB-enabled image build. Immediate archival remains unsafe on zero-day
domains. Use positive retention and monitor both archive types.

## Release decision

Proceed with the requested stable v0.6.0 release at
`1378cc6580fe816f8474536e2b6433761e2c51db`. This revises the earlier
decision to hold for 100/s. The [benchmark protocol](../../../evals/benchmark/fixed-arrival/README.md)
defines capacity as the highest tested rate meeting all limits. Rust reached
50/s across all three repetitions on the measured host. Both 100/s results
and the failed paired comparisons remain in the evidence. No target or
workload was relaxed. These short samples cannot supply a production SLO.

The decision rests on clean workspace checks, unchanged public protocol
definitions, live Go interoperability, in-place upgrade and restart,
fault recovery, canaries and the packaged image tests. It does not certify
zero-day archival. Retention behavior remains aligned with the Go reference.

The [versioned image run](https://github.com/auenkr/cadence-rust/actions/runs/51433900664)
was dispatched at that exact commit using `tag=v0.6.0 namespace=auenkr
push_latest=false verify_only=false`. Docker Hub returned 404 for each
versioned tag before dispatch. Git had no v0.6.0 tag.

## Versioned images

[Publish run 51433900664](https://github.com/auenkr/cadence-rust/actions/runs/51433900664)
succeeded on `1378cc6580fe816f8474536e2b6433761e2c51db`. The three executable
hashes matched the rehearsal exactly. Both SDK restart tests read back
event 11 as WorkflowExecutionCompleted. Docker Hub returned the same five
index digests as the push log. The Linux amd64 manifests were resolved
from each published index. The moving tags were left unchanged.

| Image | Index digest | Linux amd64 digest |
| --- | --- | --- |
| `auenkr/cadence-rust-frontend:v0.6.0` | `sha256:904e9530a4810d6984bce96c9de59b680ccb06e423babac71abbfed472cd0df9` | `sha256:f441b443fb2d65b413395dc990a0706079cda2360ac025caca5711b142b91886` |
| `auenkr/cadence-rust-matching:v0.6.0` | `sha256:e0d5cf704570cb9c06cad9dd242be85b97144b333059c618b1e3bf8206902930` | `sha256:cda8c47e3a465da16ad3da6b37f6a2d750c6dcd5887a53d1de0ae3892e2dfade` |
| `auenkr/cadence-rust-history:v0.6.0` | `sha256:8d6e6effe817b5c51fca5d1d8046213c171d8dbb8ffd6bd47d840d021998aa0f` | `sha256:d2f5f168d6d6c8c1e89c9e25831932f2f01c570c81573de20ad7c61a3acb29d5` |
| `auenkr/cadence-rust-worker:v0.6.0` | `sha256:32b8e32502520ea02f224da4b309ce1259d1402c1c6496add1473b18ed30ec5e` | `sha256:719a3f41dc83294ea1bfce36c6011849f943ca652bac11937ca1f58044a6c4ac` |
| `auenkr/server:v0.6.0-auto-setup` | `sha256:9bfd828aba1ee3b6bb08004ce070aa5252d6abc5c987c9e5e5e6e315ad1ce804` | `sha256:3b0fe843525085b2c65b5bf7146e27ab48c195c7a57dd954ab6dba112060868c` |

## Publication verification

The [published quickstart](https://github.com/auenkr/cadence-rust/actions/runs/51441940985)
passed at `76e7767213819514ae22a978fc3ed3d4ffd35bcf` using the pinned
all-in-one digest. The demo domain survived restart. Both SDK workflows
completed and event 11 in the original history was WorkflowExecutionCompleted.

GitHub published [v0.6.0](https://github.com/auenkr/cadence-rust/releases/tag/v0.6.0)
at 2026-12-23 21:29:10 UTC. The latest-release API returned v0.6.0 with
draft and prerelease both false. Remote annotated tag object
`76205e649c8419d4ad9ede8dddff88e13b4fbc21` peels to the tested source
`1378cc6580fe816f8474536e2b6433761e2c51db`. That source predates the image
digest. Use the release asset or the current master Compose file, since
the example at the source tag still selects v0.5.1.

The two assets were downloaded from GitHub after publication. The checksum
verified and the downloaded Compose file matched the tested quickstart
byte for byte. Its SHA-256 is
`934a51ea251e2a4e963b19ac168121003cbdf1469347dcb0c68fe4ca24643c17`.
