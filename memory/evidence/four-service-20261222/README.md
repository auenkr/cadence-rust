# Four-service benchmark qualification

The previous fixed-arrival harness at bcefbecf kept the Go system Worker even
for `service=all`. Its results remain historical mixed-cluster evidence.
The new benchmark builds cadence-worker alongside cadence-server and
cadence-history and checks the executable hashes in all four containers.
The external Go SDK workload stays identical across arms.

## Matching

[Workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/51103817573)
on `e6ab741731e6fb0d7d964b2d11ba27986ca582b7` passed Clippy and 4,105 workspace
tests with zero failures and 36 ignored. The separate Worker SQL check also passed.
[Live Matching](https://github.com/auenkr/cadence-rust/actions/runs/51106137310)
passed SQLite, MySQL, Cassandra and Go peer tests on that revision.
The [binary manifest](live-hashes.csv) retains the hashes from each lane.

- Local queues track the number of actual appends per domain, task list and task type.
  An untouched queue reports IDs 1–100,000. Draining it preserves the allocated range.
  Legacy snapshots lack counters, so restoration starts with the outstanding entry count.
  The durable queue path continues to use its existing leases and acknowledgement manager.
- The shared Matching request boundary preserved the typed details of 14 direct
  and 14 wrapped errors, including the wrapped source chain.
- The pinned Go TestNewConfig has 60 dynamic settings, two operational settings and
  seven constructor fields. Revision `597596240e7828c310bb02a5e63f88a1f997458a`
  replaces the last ignored placeholder. Live manager, reader and scaler tests
  exercise bound providers. Other checks use typed overlay readers and constructor
  defaults. They do not simulate every setting in a running cluster.

## Benchmark protocol

Each repetition starts a fresh MySQL database. The SDK sends a workflow with
one 10 ms activity and 1 KiB of payload for 30 seconds after a 10-second warmup.
All services and MySQL share two CPU cores. The SDK application worker and
generator each have their own core. Both arms use four History shards.
A passing capacity step requires three complete repetitions, a valid generator,
zero errors, p99 at most one second and at most max(2, 1% of arrivals) outstanding.
A workflow that drains late can be correct and still miss this target.

The [16-poller run](https://github.com/auenkr/cadence-rust/actions/runs/51097635947)
uses `e683bfd72b5d523e2d3054040171ea41e81ab2c0` at 25, 50 and 100 starts/s.
The [32-poller trial](https://github.com/auenkr/cadence-rust/actions/runs/51109412063)
uses `597596240e7828c310bb02a5e63f88a1f997458a` at 100 starts/s.
These runs use different revisions and runners. Any difference cannot be
attributed solely to the poller count.

## Canary diagnosis

The [PostgreSQL Go advanced canary](https://github.com/auenkr/cadence-rust/actions/runs/51106923204/job/157816698478)
on `e6ab741731e6fb0d7d964b2d11ba27986ca582b7` failed its strict gate.
One of 23 search-attribute workflows returned zero executions for the expected
workflow ID and keyword. The corresponding sanity parent also failed.
Artifact 17568647561 identifies child run `731dd4fc-6239-48a6-869f-5e87be8591c1`.
The [Go-only repeat](https://github.com/auenkr/cadence-rust/actions/runs/51111663689)
keeps the original query, timing and assertions.

## Clean workspace and live fixtures

[Clean CI](https://github.com/auenkr/cadence-rust/actions/runs/51108561285)
on `597596240e7828c310bb02a5e63f88a1f997458a` used
`/home/runner/work/_temp/cargo-target-final`. Clippy and workspace tests
both exited 0. The workspace passed 4,107 tests with no failures and 35
dependency-specific tests ignored. All three former Matching gap tests now
have active coverage. The default workspace run excludes integration fixtures
that depend on provisioned databases, Go peers or captured histories.

The [PostgreSQL Go repeat](https://github.com/auenkr/cadence-rust/actions/runs/51111663689)
passed all 23 search-attribute cases and all 20 completed sanity parents.
The failure in the original run remains unexplained.

The first [DynamoDB restart run](https://github.com/auenkr/cadence-rust/actions/runs/51109423086)
passed writes and timed out after 90 seconds during the post-restart read.
The [Cassandra semaphore probe](https://github.com/auenkr/cadence-rust/actions/runs/51115350029)
queried the bucket before the ownership maps converged. The two hosts reported
different owners. The probe now checks the 64 existing keys plus that bucket
before racing the two grants. It still requires agreement after the grant,
exactly one acquired token and one queued request.

## Initial all-Rust measurements

[Per-repetition measurements](results.csv) include each running process hash.
Run 51097635947 recorded three alternating pairs at each completed rate. Its
fixed and recovery job passed. Both servers completed 450/450 in each stage
and recovered in the first qualifying five-second window. The capacity job
hit the 90-minute limit before producing the 100 starts/s stage.

| Starts/s | Rust correct | Rust p99 range | Go correct | Go p99 range |
| ---: | ---: | ---: | ---: | ---: |
| 5 | 450/450 | 35–37 ms | 450/450 | 57–67 ms |
| 25 | 2,250/2,250 | 94–109 ms | 2,250/2,250 | 143–166 ms |
| 50 | 4,500/4,500 | 167–239 ms | 4,466/4,500 | 54.6–60.0 s |

At 50 starts/s all three Rust repetitions individually met the latency,
backlog and correctness targets. The paired step failed because the Go runs
reported start-to-close timeouts. These are diagnostic samples from a
cancelled job, not a passing release gate.

## Targeted reruns

[Fresh DynamoDB CI](https://github.com/auenkr/cadence-rust/actions/runs/51116148065)
on `f54796bd07e47bac41c516d7c0ecc398b559d3f5` passed Clippy and 4,107 tests,
with zero failures and 37 ignored before dedicated fixtures. The post-restart
read finished in 45.29 seconds with the same 90-second timeout. Both staging
phases passed. This revision only changes documentation relative to 597596240.

On that same revision, the following dedicated checks passed.

- [History and PostgreSQL dependency tests](https://github.com/auenkr/cadence-rust/actions/runs/51115229322)
- [MongoDB persistence](https://github.com/auenkr/cadence-rust/actions/runs/51115235639)
- [Worker rebalance replay](https://github.com/auenkr/cadence-rust/actions/runs/51115244525) and [system workflow replay](https://github.com/auenkr/cadence-rust/actions/runs/51115258680)
- [S3 and GCS multipart checkpoints](https://github.com/auenkr/cadence-rust/actions/runs/51115284834)
- [Cassandra queue purge with fenced and legacy writers](https://github.com/auenkr/cadence-rust/actions/runs/51115293713)

[The updated semaphore gate](https://github.com/auenkr/cadence-rust/actions/runs/51118659269)
and [evaluation harness checks](https://github.com/auenkr/cadence-rust/actions/runs/51118656831)
passed on `b6378a4f38ad89bfc64e400907e516611e108a15`. That change orders the
test setup and leaves the Rust source identical to 597596240. Both running
Matching processes matched the binary built for the test, SHA-256
`160ec3d73ec614ba5df3fa429c8acbdeaaeaf6ab7f19697ff3f232a801ba2b63`.

## Candidate tuning

[32 pollers and four History shards](https://github.com/auenkr/cadence-rust/actions/runs/51109412063)
passed fixed load and recovery. At 100 starts/s, Rust completed 9,000/9,000
eventually. Between 1,498 and 2,214 workflows remained outstanding at the end
of each arrival window against an allowance of 30. Completion p99 was 37.3–47.3 s
and decision schedule-to-start p99 was 25.6–30.3 s. History used about 0.86 CPU
cores and MySQL used 0.74–0.77, while the Rust system Worker used less than 0.004.
The Go baseline completed 236/9,000. Neither deployment met the target.

## Final comparison and release decision

**Release held.** All three candidate settings missed the 100 starts/s target
in at least two of three repetitions. The best consistently passing rate tested
was **50 starts/s**. This is a short synthetic test on two shared CPU cores.
It does not establish production capacity or a maximum sustainable rate.

The following trials used the same three Rust executable hashes from source
`597596240e7828c310bb02a5e63f88a1f997458a`. Each used the same polling
configuration for both server implementations. Runner hardware varied.
The [measurements](results.csv) include stage exit codes, the full binary
hashes, correct workflow counts and backlog for every saved repetition.
A failed paired stage can include individually successful Rust samples.

| SDK pollers | History shards | Rust p99 at 50/s | Rust p99 at 100/s by repetition | 100/s passes |
| ---: | ---: | ---: | --- | ---: |
| [16](https://github.com/auenkr/cadence-rust/actions/runs/51123249752) | 4 | 111–114 ms | 0.19 s, 6.66 s, 10.11 s | 1/3 |
| [16](https://github.com/auenkr/cadence-rust/actions/runs/51123257555) | 8 | 91–98 ms | 38.67 s, 37.38 s, 30.48 s | 0/3 |
| [32](https://github.com/auenkr/cadence-rust/actions/runs/51109412063) | 4 | untested | 47.29 s, 42.23 s, 37.29 s | 0/3 |

With 16 pollers and four shards, both implementations finished all 4,500
workflows at 50/s. Go p99 was 155–163 ms. At 100/s, Rust finished all
9,000 after draining, but 461 and 700 workflows remained outstanding in the
two missed repetitions. Go finished 617/9,000 correctly. Decision dispatch
is a priority for profiling. In the two slow Rust repetitions, p99 time from
decision scheduling to start rose to 3.27 and 5.18 seconds.

The [earlier revision repeat](https://github.com/auenkr/cadence-rust/actions/runs/51118520082)
completed its missing measurements on the original binaries. At 50/s Rust
passed all repetitions. At 100/s one Rust repetition recorded 1,156
start-to-close timeouts. All three exceeded the latency limit. The
[harness follow-up](https://github.com/auenkr/cadence-rust/actions/runs/51126708429)
on `b06a4133455948ba62fe45ae17ae210c02124903` passed evaluation checks.
It lets the resource collector finish writing diagnostics after a failed
measurement without changing the failure result.

## End-to-end and canary coverage

[MySQL](https://github.com/auenkr/cadence-rust/actions/runs/51106150697),
[PostgreSQL](https://github.com/auenkr/cadence-rust/actions/runs/51106923204)
and [Cassandra](https://github.com/auenkr/cadence-rust/actions/runs/51106307878)
passed Docker SDK workflow and restart checks, basic canaries and advanced
canaries on `e6ab741731e6fb0d7d964b2d11ba27986ca582b7`. These predate the
shared queue constants and final configuration tests. No new image was released.

The final 12 canary jobs covered 156 required case records with 3,505 completed
workflows and zero required failures. The Go PostgreSQL advanced job passed
on its second attempt (artifact 17576367625). The Rust MySQL basic job ran
out of time on its first attempt after a long build. Its repeat used cached
binaries and the full test duration (artifact 17576172790). The [case ledger](canaries.csv)
also includes the original Go failure and the standalone Go repeat.
Exclude artifacts 17568647561 and 17571636047 when reproducing the totals.

See the [Actions ledger](runs.csv), [canary and E2E hashes](canary-hashes.csv)
and [live fixture hashes](live-hashes.csv) for provenance. The Actions ledger
reports the final attempt of each workflow and both attempts for the clean eight-poller run. Original failures and superseded
runs are retained in the notes and records above.

## History connection reuse experiment

[Harness CI](https://github.com/auenkr/cadence-rust/actions/runs/51131896026)
passed on `01739d75d5cce0b91c505cad57a35bc3620d7817`. Three paired trials
at 100 starts/s vary only History's default and visibility MySQL idle pool
limits. The SDK workflow now checks both arms' latency and backlog targets
in addition to measurement completeness. The initial three trials predate
this stricter workflow exit check and require per-repetition review.

[Per-repetition evidence](pool-results.csv) includes the rendered History
configuration and service hashes. Each configuration matched in all six
containers across the three pairs. All three experiments used the same
cached Rust executables on source 597596240, four shards and 16 SDK pollers.

| Default / visibility idle | CPU model | Rust correct | Rust p99 | Go correct | Go p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| [20 / unchanged](https://github.com/auenkr/cadence-rust/actions/runs/51131970262) | EPYC 7763 | 9,000 | 33.5–36.3 s | 1,023 | 65.2–92.6 s |
| [20 / 8](https://github.com/auenkr/cadence-rust/actions/runs/51131975474) | Xeon 6975P-C | 9,000 | 120–125 ms | 9,000 | 21.3–22.7 s |
| [40 / 16](https://github.com/auenkr/cadence-rust/actions/runs/51131982885) | EPYC 9V74 | 9,000 | 17.6–18.5 s | 7,499 | 53.7–62.1 s |

With 20 / 8 the Rust arm recorded 29–58 new database connections per
3,000 measured workflows. It had 7–9 unfinished workflows at the end of
arrivals, below the limit of 30. Go still had 1,378–1,516. Each arm
eventually finished every workflow in this trial. The job finished green
under the old collection rules, but it fails paired qualification. The
[stricter checks](https://github.com/auenkr/cadence-rust/actions/runs/51133573246)
passed their unit tests. CPU models varied between runs, so this comparison
cannot isolate the effect of the pool settings.

### Rechecking the 20 / 8 setting

Both standard-runtime tests below ran on EPYC 7763 runners. They use the
strict SDK workflow on 7ae9b8c2b, the same cached server binaries as above,
and a fresh MySQL database per arm. Each row counts three repetitions.

| Starts/s | Correct per arm | Rust p99 | Go p99 | Paired result |
| ---: | ---: | ---: | ---: | --- |
| [5](https://github.com/auenkr/cadence-rust/actions/runs/51135777720) | 450/450 | 39–42 ms | 63–68 ms | Pass |
| [25](https://github.com/auenkr/cadence-rust/actions/runs/51135764065) | 2,250/2,250 | 94–101 ms | 137–149 ms | Pass |
| [50](https://github.com/auenkr/cadence-rust/actions/runs/51135764065) | 4,500/4,500 | 128–145 ms | 20.8–21.7 s | Fail |

The 5/s job also tested a three-second database interruption. Both arms
completed all 450 additional workflows and recovered in the first five-second
window every time. The normal latency target includes the outage in the raw
CSV, so use the recovery window column for these rows.

At 50/s, 3–4 Rust workflows and 786–798 Go workflows remained outstanding.
The limit was 15. The collector recorded 47–74 MySQL prepares per Rust
repetition and 99,745–100,030 per Go repetition. These are observed counts
across the whole database and include sampling and background work.

A separate [single-thread trial](https://github.com/auenkr/cadence-rust/actions/runs/51137812973)
on d927ce749 set GOMAXPROCS and TOKIO_WORKER_THREADS to 1 in both arms.
The Xeon Platinum 8573C runner measured 22.5–29.2 s Rust p99 and 61.3–65.1 s
Go p99 at 100/s. Rust finished 9,000/9,000 correctly and Go finished
4,255/9,000. Neither arm passed. The setting remains off by default.

### Clean build and current canaries

[Clean 100/s run](https://github.com/auenkr/cadence-rust/actions/runs/51137600862)
on EPYC 9V45 rebuilt the same three Rust executables with matching hashes.
Both arms completed 9,000/9,000. Only the third Rust repetition qualified.
The strict workflow correctly failed the job even though the runner completed
each measurement. The 20 / 8 configuration still needs validation under load.

| Repetition | Rust p99 | Outstanding (limit 30) | Rust decision wait p99 | Go p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 9.03 s | 697 | 4.71 s | 42.45 s |
| 2 | 15.60 s | 1,160 | 8.06 s | 57.41 s |
| 3 | 212 ms | 9 | 66 ms | 52.46 s |

The two slow Rust repetitions recorded 3,072 and 4,235 MySQL task inserts.
The fast one had no recorded task insert counter. Each processed 3,000
workflow starts. This association alone cannot establish whether persistence
caused the backlog or the backlog caused more tasks to reach persistence.

[MySQL](https://github.com/auenkr/cadence-rust/actions/runs/51133910550),
[PostgreSQL](https://github.com/auenkr/cadence-rust/actions/runs/51133917231)
and [Cassandra](https://github.com/auenkr/cadence-rust/actions/runs/51133924907)
passed SDK samples, restart, basic and advanced canaries on their first
attempt at `7ae9b8c2bff6fd8bdece690da2146bfcff2fc2cd`. Each E2E run
selected the Rust system Worker. This revision has the same Rust source tree
as 597596240. The [12 canary jobs](current-canaries.csv) recorded 156
required case rows with 3,513 completions and zero failures. The counts
were 1,172 for MySQL, 1,171 for PostgreSQL and 1,170 for Cassandra.
All nine [Rust build manifests](current-canary-hashes.csv) agree across
the three E2E and six Rust canary jobs.

## Matching handoff and database writes

All [four trials](matching-results.csv) used 16 SDK pollers, four History
shards and the 20 / 8 History pool settings. The Go and Rust services used
the same settings within each pair. A blank task insert counter means MySQL
did not report that counter. The per-run CPU model matters when comparing
between rows.

| Change from the 10 ms local wait and default Matching pool | CPU | Starts/s | Rust correct | Rust p99 | Go correct | Go p99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| [50 ms local wait](https://github.com/auenkr/cadence-rust/actions/runs/51239382107) | EPYC 7763 | 50 | 4,500/4,500 | 142–152 ms | 4,500/4,500 | 38.9–39.7 s |
| [50 ms local wait](https://github.com/auenkr/cadence-rust/actions/runs/51239371784) | EPYC 7763 | 100 | 9,000/9,000 | 46.6–52.7 s | 2,138/9,000 | 61.5–111.7 s |
| [150 ms local wait](https://github.com/auenkr/cadence-rust/actions/runs/51239377033) | Xeon 6975P-C | 100 | 9,000/9,000 | 119–131 ms | 9,000/9,000 | 27.8–28.3 s |
| [16 idle Matching connections](https://github.com/auenkr/cadence-rust/actions/runs/51239857435) | EPYC 9V74 | 100 | 9,000/9,000 | 18.0–23.5 s | 4,337/9,000 | 60.7–63.3 s |

The two 100/s trials on EPYC recorded 4,000–4,678 Rust task inserts per
3,000 workflows. Peak sampled decision backlog ranged from 1,290 to 2,823.
No paired trial passed. The Xeon trial had similar Rust latency to the
10 ms wait on the same CPU model. These results do not justify changing
the Matching defaults. The first three runs record the requested dynamic
configuration. The [subsequent harness](https://github.com/auenkr/cadence-rust/actions/runs/51239787748)
also compares the actual file inside each container with the requested file.

[Evidence validation tests](https://github.com/auenkr/cadence-rust/actions/runs/51242468885)
cover mismatched service names, absent or incorrect Worker hashes, and missing
or short interruption timestamps. Both the suite and the comparison report
now check all four process hashes and require a three-second MySQL outage
before accepting recovery.

### Eight SDK pollers

The [stricter recovery gate](https://github.com/auenkr/cadence-rust/actions/runs/51242531948)
passed with the original 16 pollers. The six recorded outages lasted
3.012–3.018 seconds. Each server completed all 450 workflows during the
recovery trial and recovered in the first five-second window each time.

The [eight-poller trial](https://github.com/auenkr/cadence-rust/actions/runs/51242739267)
on Xeon 6975P-C retained the 20 / 8 History pools and default Matching
settings. At 50 starts/s, Rust p99 was 110–111 ms and Go p99 was 143–152 ms.
Both passed all three repetitions. At 100 starts/s, Rust p99 was 118–125 ms
and Go p99 was 21.0–22.1 s. Both servers completed all 9,000 workflows.
Rust had 7–9 outstanding at measurement end. Go had 1,438–1,469.

At 100 starts/s the two shared cores provide 20 CPU-ms per arrival.
Across the four services and MySQL, Rust consumed about 14 CPU-ms per
workflow and Go about 26 CPU-ms, including drain time. MySQL alone used
about 7 and 12 CPU-ms respectively. The Go arm prepared 223,246–224,072
statements per repetition versus 138–170 in the Rust arm. These counts
include background work. They help explain the reference server's queue
growth but do not establish the impact of any particular driver change.

### Clean eight-poller repeat and release decision

GitHub [lost contact with the first runner](https://github.com/auenkr/cadence-rust/actions/runs/51246094689/attempts/1)
before it uploaded any measurements. The [second attempt](https://github.com/auenkr/cadence-rust/actions/runs/51246094689/attempts/2)
built the binaries from scratch and measured three alternating pairs per rate
on an EPYC 7763. The live Rust executable hashes matched the cached Xeon
trial for all four services. Both trials used the same SDK workload and pool
settings. Different hosts preclude attributing the gap to a single cause.

| Starts/s | Arm | Correct | Completion p99 | Outstanding at end | Repetitions passing |
| ---: | --- | ---: | ---: | ---: | ---: |
| 50 | Rust | 4,500/4,500 | 125–129 ms | 3–5 | 3/3 |
| 50 | Go | 4,500/4,500 | 16.4–16.7 s | 648–658 | 0/3 |
| 100 | Rust | 9,000/9,000 | 29.4–30.3 s | 1,907–1,980 | 0/3 |
| 100 | Go | 1,168/9,000 | 64.4–64.8 s | 2,881–2,895 | 0/3 |

Go reported 7,832 start-to-close timeouts at 100/s. Rust recorded no workflow
errors but spent 33.5–34.0 CPU-ms per workflow including MySQL and drain time,
above the available 20 CPU-ms per arrival. Even the successful 50/s Rust runs
used 24.4–24.9 CPU-ms per workflow on this runner. At 100/s, decision wait
alone reached 15.5–15.9 s at p99. More idle connections and changes to poller
counts or Matching wait times have not established repeatable performance.
The [measurements](matching-results.csv) and [harness checks](https://github.com/auenkr/cadence-rust/actions/runs/51246301024)
support keeping the existing defaults and withholding a release.

## Borrowed SQL execution fields

Revision `dac5f71b42c5088ee97fcf4fc8267e1d81394bf7` borrows the execution
fields from a snapshot or mutation during SQL writes. Updates previously
copied the execution metadata and blobs into a temporary snapshot, then
cloned it again. Inserts also copied unrelated state maps and task lists.
The writer now reuses the validated key and sets the insert timestamp only
on the SQL representation. It keeps the SQL statements, lock order, transaction
boundaries and SDK wire format intact.

[Push CI](https://github.com/auenkr/cadence-rust/actions/runs/51275003362)
and [clean workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/51275185832)
passed. Clean CI ran Clippy followed by workspace tests in
`/home/runner/work/_temp/cargo-target-final`. All three exit files
(Clippy, tests and Worker SQL queue) report zero. The workspace had
4,108 passes, no failures and 35 ignored tests. The new regression test
checks byte equivalence for ThriftRW and ThriftRW Snappy with version
histories, checksums, a 4 KiB execution context and zero or supplied timestamps.

[MySQL mixed recovery](https://github.com/auenkr/cadence-rust/actions/runs/51275199094)
passed 434 steps with no failures. This interoperability test intentionally
used a Go Worker with Rust Frontend, Matching and two Rust History hosts.
It exercised primary loss, loss of both History hosts and MySQL restart.
Built and launched SHA-256 values agreed in artifact 17637509952.

| Executable | SHA-256 |
| --- | --- |
| cadence-server | `55959f3d896ef77937a4048a3b0677ea42adac37a103c08388642f82ae9a65cc` |
| cadence-history | `714725b53b9eb6ae80d84460b8c8b947ab1bb7857077986cb38dc0398f8c7ee9` |

### SQL diagnostics on the previous binaries

[Default cache](https://github.com/auenkr/cadence-rust/actions/runs/51274414173)
and [2,048 cache entries](https://github.com/auenkr/cadence-rust/actions/runs/51276939331)
used the same prior source 597596240, eight SDK pollers and the 20 / 8 History
pools. Both failed paired qualification at 100 starts/s. MySQL general logging
was enabled for about five seconds, with only one pair per rate. These are
diagnostic samples, excluded from release capacity estimates.

The [read counts](sql-read-samples.csv) show 254 Rust activity map reads
at 50 starts/s and 917 at 100 starts/s on the same EPYC 9V45 host.
On a different EPYC 9V74 runner with the larger cache, 496 activity map
reads coincided with 410 task reads and worse latency. Query counts reflect
different amounts of work completed during the sample. They do not establish
a cache benefit. No cache default changed.

### Persistence fixtures

All four runs used source `dac5f71b42c5088ee97fcf4fc8267e1d81394bf7`.
The [binary ledger](sql-dependency-hashes.csv) records the artifact IDs and SHA-256 values.

- [SQLite upgrade](https://github.com/auenkr/cadence-rust/actions/runs/51278587833) passed samples and restart with the v0.5.0 database.
- [MongoDB](https://github.com/auenkr/cadence-rust/actions/runs/51278583098) passed Go seed and verification, Rust interoperability, restart and standalone cases.
- [History and PostgreSQL](https://github.com/auenkr/cadence-rust/actions/runs/51278577828) passed the TChannel, native persistence and TLS checks.
- [DynamoDB Local](https://github.com/auenkr/cadence-rust/actions/runs/51278593316) passed write, restart read and both staging phases. The uncached feature build passed Clippy and 4,108 workspace tests with no failures and 37 ignored tests.

### MySQL advanced canary investigation

[Attempt 1](https://github.com/auenkr/cadence-rust/actions/runs/51275520749/job/158390331237)
failed one of 23 Rust visibility archival checks. Child
`456a2023-77d0-4b84-a98c-bf9981bb37b9` timed out after 180 seconds.
Parent `f7f6cef2-cbc3-4ca7-a12e-5a09a293535d` failed as a consequence.
Artifact 17642442456 contains 137 visibility files. The first batch has
five files and the next 22 have six each. One history filename lacks a
corresponding visibility run-hash suffix. The file index does not identify
the cause or establish when that history was archived. The two-minute
deletion jitter allows a zero-second delay in both implementations.
The checks still require every enabled case to pass. Subsequent canary
reports include failed run IDs and timestamps. Advanced archives list the
relative path, byte count and modification time in Unix seconds.

## SQL candidate arrival rates

The four Rust services from `dac5f71b4` used identical executable hashes
in [the lower-rate run](https://github.com/auenkr/cadence-rust/actions/runs/51286858580),
[the fresh build](https://github.com/auenkr/cadence-rust/actions/runs/51275191986)
and [recovery](https://github.com/auenkr/cadence-rust/actions/runs/51286865167).
Each row combines three 30-second windows. The ranges show the p99 from
each repetition, measured from the scheduled arrival. See
[raw results](matching-results.csv) and [recovery results](pool-results.csv).

| Starts/s | Runner CPU | Rust correct | Rust p99 | Go correct | Go p99 | Both pass |
|---:|---|---:|---:|---:|---:|---|
| 25 | EPYC 9V74 | 2,250/2,250 | 90–108 ms | 2,250/2,250 | 110–119 ms | Yes |
| 50 | EPYC 9V74 | 4,500/4,500 | 113–119 ms | 4,500/4,500 | 242–305 ms | Yes |
| 100 | EPYC 7763 | 9,000/9,000 | 28.17–28.46 s | 1,391/9,000 | 64.15–64.41 s | No |

At 100/s Rust still had 1,879–1,882 workflows outstanding at the end
of each window. Including MySQL it used 32.58–32.66 CPU-ms per workflow,
above the 20 CPU-ms available on two cores at this rate. Go recorded
7,609 start-to-close timeouts. Runner differences limit comparisons
between rates. The candidate remains unreleased.

At 5/s each implementation completed all 450 fixed and 450 interrupted
requests. After the three-second interruption Rust recovered in five
seconds each time and Go in six, five and five seconds. The recovery
check allows the interruption to affect latency.

## SQL candidate comparison at 64 concurrent requests

[Run 51275180587](https://github.com/auenkr/cadence-rust/actions/runs/51275180587)
rotated Go, Rust control `77f567b9651f1124bcd4a735b2f95921a2830b8b`
and candidate `dac5f71b42c5088ee97fcf4fc8267e1d81394bf7` on one runner.
All four service image IDs matched their respective arm in each repetition.
See the [build hashes](sql-paired-hashes.csv) and [individual results](sql-paired.csv).
Each arm completed all 4,500 measured echo workflows over three repetitions
of 1,500 with 100 warmups, 1 KiB payloads, MySQL 8.0 and sticky execution off.

| Median per run | Workflows/s | p50 | p99 | Service CPU-ms per workflow |
|---|---:|---:|---:|---:|
| Go | 50.22 | 1,372 ms | 2,054 ms | 17.34 |
| Previous Rust | 51.72 | 1,379 ms | 1,789 ms | 11.33 |
| SQL candidate | 53.55 | 1,391 ms | 1,710 ms | 10.78 |

Throughput improved by 5.57%, 3.90% and 0.71% against the Rust control
in the corresponding repetitions. The first pair had slightly worse p99
and the second slightly worse p50. This small sample cannot establish a
general speedup. The CPU totals cover only the four services. The driver
waits for completions to issue more work, so this comparison cannot replace
the fixed arrival rate checks above.

## SQL candidate canary results

The final 12 basic and advanced jobs for Rust and Go across
[MySQL](https://github.com/auenkr/cadence-rust/actions/runs/51275520749),
[PostgreSQL](https://github.com/auenkr/cadence-rust/actions/runs/51277072916)
and [Cassandra](https://github.com/auenkr/cadence-rust/actions/runs/51277078341)
reported 3,512 completions and zero incomplete workflows over 156 case rows.
MySQL and PostgreSQL each contributed 1,170 and Cassandra contributed 1,172.
The three drop-in sample and restart jobs also passed. All Rust binary
manifests match across those runs, including retries.

- The [case ledger](sql-canaries.csv) retains MySQL artifact 17642442456
  with two failures. The totals above count replacement 17643419237 instead.
  The retry passed 23 visibility archival and 20 parent runs.
  [Another advanced run](https://github.com/auenkr/cadence-rust/actions/runs/51287879951)
  passed both implementations. The first failure remains unexplained.
- Cassandra advanced Rust attempt 1 exhausted 85 minutes during startup
  after a cold build. Artifact 17645745465 has [hashes](sql-canary-hashes.csv)
  and no cases. Attempt 2 ran the full suite using the cached build.
  The drop-in workflow now prepares binaries before both canary suites so
  the same cold build need not run twice inside the test windows.

### MySQL instrumentation diagnostic

[Run 51294598990](https://github.com/auenkr/cadence-rust/actions/runs/51294598990)
used the same four Rust executables at 100 starts/s and added
`--performance-schema=OFF` to MySQL for both stacks. On a Xeon Platinum
8573C, Rust completed 9,000/9,000 with p99 20.28–21.08 seconds and
1,437–1,469 outstanding. Go completed 6,761/9,000 correctly. Neither
stack passed. Different CPUs prevent attributing changes to instrumentation.
[Diagnostic rows](performance-schema-off.csv) are separate because the
performance schema counters are unavailable in this configuration.

### Cassandra startup race

In the [additional drop-in run](https://github.com/auenkr/cadence-rust/actions/runs/51293901274),
artifact 17647198357 shows that the basic Go canary registered
`canary-archival-domain` at 09:13:35.709 UTC on December 23. At
09:13:35.710 the Go Worker exited on a domain metadata condition failure
at `service/worker/service.go:247` during registration of `cadence-batcher`.
The canary client subsequently reported connection refused. Both Rust
canaries and the advanced Go canary passed. The new preflight checks both
`default` and `cadence-batcher` through gRPC before starting test traffic.
A stopped container or expired readiness deadline now fails setup. This
orders the test client after initialization. The upstream server still has
the same behavior for concurrent domain registration.

## Canary readiness verification

The Cassandra drop-in sample and restart job in 51293901274 passed
with Rust Worker and archival enabled. The overall workflow failed
because of the basic Go startup failure above. The preparation job
used an existing cache. Its cold build path remains unverified.

At `995eddd4c42596545254e873c6b925dbbd7f2e4e` the [evaluation harness](https://github.com/auenkr/cadence-rust/actions/runs/51298764700)
passed. Both implementations then passed every enabled case on the first
attempt in each of six independent workflows with the new readiness check.
The [156 case rows](ready-canaries.csv) cover 3,508 completed executions
and zero incomplete executions. All six [Rust manifests](ready-canary-hashes.csv)
match the SQL candidate. These totals exclude all earlier attempts.

| Database | Basic | Advanced | Completed across both stacks |
|---|---|---|---:|
| MySQL | [Pass](https://github.com/auenkr/cadence-rust/actions/runs/51299059797) | [Pass](https://github.com/auenkr/cadence-rust/actions/runs/51299066718) | 1,171 |
| PostgreSQL | [Pass](https://github.com/auenkr/cadence-rust/actions/runs/51299073233) | [Pass](https://github.com/auenkr/cadence-rust/actions/runs/51299087909) | 1,168 |
| Cassandra | [Pass](https://github.com/auenkr/cadence-rust/actions/runs/51298787475) | [Pass](https://github.com/auenkr/cadence-rust/actions/runs/51298792780) | 1,169 |

These runs do not resolve the earlier MySQL archival failure or the
100 starts/s qualification failure. Keep the release on hold.

## Owned MySQL buffers

Rust source `74b8d326d974b009c31a14c5c69e0bb3e35d97ea` moves encoded
execution, state map and buffered event parameters into the MySQL driver
and takes each selected column once. The other drivers use the existing
slice interface. Statement text, transaction boundaries, null handling and
error mapping are unchanged. [Clean CI](https://github.com/auenkr/cadence-rust/actions/runs/51310320716)
ran Clippy and workspace tests in `_temp/cargo-target-final`. Artifact
17655191303 records 4,109 passed, zero failed, 35 ignored, and a separate
successful Worker SQL check. The new unit test checks parameter order,
values and allocation identity. [MySQL mixed recovery](https://github.com/auenkr/cadence-rust/actions/runs/51310337793)
and [MySQL drop-in with Rust Worker](https://github.com/auenkr/cadence-rust/actions/runs/51310660687)
passed. The latter also exercised the cold shared canary build.

The [clean 100/s run](https://github.com/auenkr/cadence-rust/actions/runs/51310343865)
on EPYC 9V45 completed 9,000/9,000 workflows correctly in each stack.
Rust p99 values were 2,110, 429 and 4,199 ms with 149, 18 and 305
outstanding respectively. Go p99 ranged from 32.0 to 48.3 seconds.
Only the second Rust repetition met the targets. This is a failed gate.

### Logical CPU placement

[Run 51307805478](https://github.com/auenkr/cadence-rust/actions/runs/51307805478)
tested the previous SQL candidate on EPYC 9V74. The runner reported two
physical cores with sibling pairs 0/1 and 2/3. Earlier references to two
shared cores describe two logical CPUs. The standard service pool on
2/3 shares a physical core. The alternate pool on 1/3 shares each core
with a client. The two placements have the same CPU quotas.

| Placement | Rust p99 range | Go correct | Rust correct |
|---|---:|---:|---:|
| Standard | 20.23–24.14 s | 3,068/9,000 | 9,000/9,000 |
| Alternate | 15.03–21.13 s | 9,000/9,000 | 9,000/9,000 |

Neither placement met the 100/s target. The alternate suite ran second.
Changes in host load may have contributed. The capacity report excludes
the alternate placement.

### Archival timing on MySQL

The [immediate deletion diagnostic](https://github.com/auenkr/cadence-rust/actions/runs/51323206574)
uses jitter range 1, which disables delay on the zero-day test domain.
The [ordinary canary](https://github.com/auenkr/cadence-rust/actions/runs/51323211757)
uses range 2. The timing report matches the last history event timestamp
and run fingerprint suffix to visibility files in domain subdirectories.
A missing pair means no matching file at collection time. The six external
workflows per cycle include more than the visibility probe alone.

| Setting | Arm | Artifact | Histories paired | Visibility probes passed |
|---|---|---:|---:|---:|
| Immediate | Go | 17659557070 | 129/138 | 21/23 |
| Immediate | Rust | 17659043184 | 117/138 | 21/23 |
| Ordinary | Go | 17657704904 | 128/128 | 23/23 |
| Ordinary | Rust | 17660031713 | 131/131 | 23/23 |

Each immediate arm also failed two parents. Unpaired histories had file
modification times 10–65 ms after closure on Go and 1–48 ms on Rust.
The timer can delete mutable state before the close transfer reads it.
The evidence is consistent with that race but cannot reconstruct the
earlier MySQL timeout. Zero delay remains possible at range 2. No server
ordering, retention or durability changes were made. Disregard timing
CSVs from before `352238943`, which missed the domain subdirectory.

### Owned buffer benchmark results

[Lower rates](https://github.com/auenkr/cadence-rust/actions/runs/51327503301),
[recovery](https://github.com/auenkr/cadence-rust/actions/runs/51327507663)
and [100/s](https://github.com/auenkr/cadence-rust/actions/runs/51310343865)
used identical Rust executables in every repetition. See
[measurements and running hashes](owned-results.csv). The recovery gate
uses time to a healthy five-second window after the three-second MySQL
interruption. Ordinary latency targets apply to steady traffic.

| Starts/s | Correct per stack | Rust p99 | Go p99 | Paired result |
|---|---:|---:|---:|---|
| 5 | 450/450 | 41–44 ms | 62–69 ms | Pass |
| 5 with interruption | 450/450 | 3.37–3.40 s | 3.56–3.71 s | Both recovered in 5 s each time |
| 25 | 2,250/2,250 | 88–98 ms | 103–113 ms | Pass |
| 50 | 4,500/4,500 | 110–114 ms | 139–150 ms | Pass |
| 100 | 9,000/9,000 | 0.43–4.20 s | 32.05–48.29 s | Fail |

The [same-runner comparison](https://github.com/auenkr/cadence-rust/actions/runs/51310414520)
rotated Go, `dac5f71b4` and `74b8d326d` with 64 concurrent requests.
Each arm completed 4,500/4,500. Median throughput was 41.88, 62.13 and
62.42 workflows/s respectively. The [paired ratios](owned-paired.json)
ranged from −1.35% to +0.80% with a median of +0.42% for the candidate
versus the previous Rust build. This does not demonstrate a consistent
throughput gain. The allocation test directly verifies buffer reuse.

The other two [PostgreSQL](https://github.com/auenkr/cadence-rust/actions/runs/51327493051)
and [Cassandra](https://github.com/auenkr/cadence-rust/actions/runs/51327498959)
drop-in runs passed the sample and restart jobs plus all eight basic and
advanced canaries. With MySQL this covers all 12 ordinary jobs. The
diagnostic immediate deletion failures and 100/s failures remain open.

The two MySQL timing tests recorded these identical release binaries.

| Executable | SHA-256 |
|---|---|
| cadence-server | `33f5343098dc132d97adcbed62e0b9909a85ee98547f6a085f26efb5a8c406d1` |
| cadence-history | `db767aba51c187a0956fb387a4d976486ae7726506749207856509e076256083` |
| cadence-worker | `16fc77a76b442e9d49b4991f71b6ca6a5a2846aa4020f67482cd564df37ad668` |

### MySQL workflow transaction row decoding

`967de1585f70801b0aeec91d06a591bd14890629` changes the MySQL SQL transaction
adapter to decode query rows as they arrive. Workflow transaction reads usually
return zero or one row; this avoids first collecting driver `Row` objects and
then allocating the persistence rows. SQL text, bind values, lock order,
transaction boundaries, commit behavior and error categories are unchanged.
The SQLite workflow conformance test also verifies that a failed condition
leaves the execution row unchanged before a subsequent valid update commits.

[Persistence CI](https://github.com/auenkr/cadence-rust/actions/runs/51404430718)
passed formatting, Clippy and the `cadence-persistence` package tests on that
SHA. No dedicated before/after CPU benchmark was run, so the expected reduction
in per-query allocation cost is not quantified.

## History workflow cache sweep

Commit `b213bb0d96f9adbc451c2e3d48337132dcdaba51` changes the History
workflow ID cache so the common cache-hit path does not scan every cached
workflow to expire entries. Expiration sweeps run at most once per second;
the requested expired entry is removed immediately, and expired entries are
pruned before capacity eviction. The regression test verifies the sweep
cadence. This is a code-path optimization and has not yet been measured in
the 100 starts/s mixed-cluster benchmark.

[History crate CI](https://github.com/auenkr/cadence-rust/actions/runs/51403864393)
on commit `b213bb0d96f9adbc451c2e3d48337132dcdaba51` passed formatting,
Clippy and tests: 1,003 passed, zero failed and one ignored. The hosted run
conclusion was success. No local Cargo or Go validation was run.
