# Repeatable SDK benchmark

The baseline runs all four services in Go. The comparison replaces Matching, Frontend or History individually, or all four services including the system Worker with `service=all`.
The `--service history` lane builds the standalone `cadence-history` executable
using `evals/benchmark/fixed-arrival/Dockerfile` and installs it at the drop-in server path. Both
lanes preserve the Go image layout, schema helper and configuration. `source_ref`
can pin a migrated implementation independently of the harness; the manifest
records both source and harness commits. This benchmark is independent of the older closed-loop Frontend+Matching harness.
Do not combine its numbers with those historical results.

## Initial pipeline

`driver/` uses the pinned existing Cadence Go SDK over TChannel. One workflow
runs one deterministic echo activity with a controlled 10 ms delay and a 1024-byte
payload. Both arms run the same executable, workflow, SDK settings, worker
capacity (128 activity and decision executions), task polling settings, and
non-sticky execution. Change these defaults only as an explicit scenario change.
Production workload distributions were not supplied; these are synthetic inputs.

The generator schedules each arrival against an absolute monotonic deadline.
It never waits for a workflow to finish before scheduling another. Each scheduled
ID gets a JSONL ledger entry, including start success, run ID, result verification,
expected/observed result SHA256, client timeout/error and generator scheduling delay. A 10,000-inflight safety bound
**records a dropped arrival and fails**, rather than throttling starts. Warmup
uses the same arrival process and drains before measurement. Measurement drains
for at most the per-execution two-minute client budget after arrivals end.

The worker runs in a separate process pinned to one CPU, the generator and
collector on another, with Cadence and MySQL restricted to two other CPUs. This
requires a four-CPU standard public Actions runner. Cadence services each have
identical 1 CPU/1400 MiB limits and MySQL has 1.5 CPU/1800 MiB. CPU sets intentionally
oversubscribe the service pool equally in both arms; this is a small-runner
benchmark, not a production sizing recommendation. The Go SDK activity/decision worker drives the application in both arms.
It runs outside the server and is separate from the system Worker.

Each arm destroys and recreates MySQL, including schema setup using the same Go
image and schema, and registers the same fresh domain. Record the resolved Compose
file, generated service configs, dynamic configs, image IDs, process inventories,
DB container identity, runner CPU details, source commit, SDK lock hash, driver
hash and **actual Rust executable SHA256**. Binary hash comes from the actual
container image, not a source or image tag. Use `-f fresh_build=true` to bypass the image cache for final evidence.

After every successful completion the driver pages its history and checks exactly
one activity start/completion, at least two decisions, and no failed/timed-out
tasks. Schedule-to-start samples use History event timestamps; activity duration
uses started/completed events. History audit RPCs add identical diagnostic load
to both arms; the client in-flight bound includes them. Completion latency ends
before the audit and includes generator delay. Start latency includes SDK retries.

`report.py` rejects missing/duplicate ledger entries, wrong results, warmup errors,
missing task samples, invalid latency, and excessive generator lag. Reports include
p50/p95/p99/p999, starts/completions per arrival-window second, History-timestamp
activity throughput, and outstanding executions at the arrival-window end.
The complete raw ledger, including drained completions, is available in the
three-day CI artifact; it is not committed to Git. Low
sample-count p999 values are not statistically strong tail estimates.

`collect_resources.py` uses a warmup-excluding baseline handshake and end marker.
It measures cumulative container CPU, sampled cgroup memory, summed process RSS
(shared pages may count twice), network bytes and cgroup v2 block I/O bytes for
all services **and MySQL**. It also records one-second resource time series and
five-second MySQL global operation/connection counters and aggregate Performance
Schema statement wait. Observer SQL contributes a small, identical load; aggregate
wait provides a mean, not query latency percentiles. Collection includes the completion drain and history
audits; it must not be described as precisely the arrival window. CPU averages
use the actual collection interval. Missing v1 disk/RSS values remain null.

## Run on Actions

Repository must remain public; only standard `ubuntu-latest`, 90-minute job limit,
three-day artifacts and cancellation of superseded runs are used. No local Cargo,
Go builds/tests or mixed gates. From the repository root:

```sh
# Existing registered entry point, initial fixed 5/s, 10s warmup, 30s measurement:
gh workflow run frontend-matching-benchmark.yml --ref master -f sdk_openloop=true
# Dedicated workflow with explicit load settings
gh workflow run sdk-matching-benchmark.yml --ref master \
  -f rate=5 -f warmup=10 -f duration=30 -f repetitions=1 -f repetition_offset=0
```

Generated binaries (`bin/`) and all run output (`evidence/`) are ignored by Git.
Keep only the harness source, SDK dependency locks, scenarios, configuration and
workflow definitions in the repository. Logs, ledgers, resource samples, reports,
provenance and watcher state remain local or in three-day CI artifacts.
`compact_evidence.py` can export smaller local summaries for review; the watcher
never commits or pushes generated files. Archive artifacts outside Git before
expiry when longer retention is needed.
`ci.sh` records its final exit even on error. `run.py` records subprocess commands,
exits and logs and always tears down database/service containers. It alternates
Go/Rust order by repetition index. Use odd offsets to start with Rust.

A full pair needs **80 minutes of traffic alone** at 600s warmup / 1800s measurement
per arm. Image builds and readiness can exceed the 90-minute CI limit. The short
workflow defaults deliberately validate the pipeline only. Do not reduce warmup
and then describe it as the full protocol. A build/runtime artifact handoff or
separate per-arm jobs with verified equivalent runner hardware is needed before
running three full pairs. Large image artifacts must fit the free storage quota;
this implementation does not publish images or allocate paid storage.

## Interpreting results

This smoke workload covers one synthetic activity. Compare resources at equal verified completion throughput and capacity at equal error and latency targets. Record all failed runs and variation across repetitions. Short runs cannot establish sustained capacity or a memory trend. The manifest lists unavailable metrics, including server retry counts and queue backlog age.

## Select a service

With the desired commit checked out locally and pushed to GitHub, run the same workload against it, replacing only
one service in the Rust arm:

```sh
gh workflow run frontend-matching-benchmark.yml --ref master \
  -f sdk_openloop=true -f service=history -f sdk_repetitions=3 \
  -f source_ref="$(git rev-parse HEAD)"
```

Use `service=matching`, `service=frontend` or `service=history`. Separate service
runs can run in parallel; workflow concurrency groups include the service.
Each job runs its Go/Rust arms sequentially on the same runner.
To watch and download compact local results:

```sh
python3 evals/benchmark/fixed-arrival/watch-benchmark.py <run-id> --service history
```

## Run the four-service comparison

From a checkout of the pushed revision, start one rate at a time on Actions.
Building the three Rust executables can take more than 40 minutes. Combining
several rates in a fresh build can exhaust the 90-minute job limit before
the last measurement is saved.

```sh
gh workflow run frontend-matching-benchmark.yml --ref master \
  -f source_ref="$(git rev-parse HEAD)" -f fresh_build=true \
  -f sdk_openloop=true -f sdk_suite=true -f service=all \
  -f sdk_repetitions=3 -f worker_pollers=16 -f history_shards=4 \
  -f capacity_rates=50
```

Repeat with `capacity_rates=25` and `capacity_rates=100` for the other steps.
Use `fresh_build=false` for tuning with the cached binaries. Compare
`manifest.running_sha256` for all four services before combining measurements.
Each job starts at 5 starts/s for fixed load and recovery or runs its specified
capacity steps. Check `target_met` on every capacity repetition. A successful
job can record a latency miss, and a failed or cancelled job can still contain
useful diagnostic samples.

## Workload and acceptance criteria

Set `sdk_suite=true` on `frontend-matching-benchmark.yml` with `sdk_openloop=true`
and `service=matching|frontend|history|all`. Each lane pairs its Rust deployment
with All Go on the same runner. Actions splits the suite into two jobs to keep
each under 90 minutes. Download both the `fixed-recovery` and `capacity`
artifacts and keep their summaries in separate directories. Compare each
Rust measurement with the Go baseline from its own job.
Fixed and recovery stages use three alternating
fresh-database repetitions. Capacity uses `sdk_repetitions`, which defaults to one.
`all` runs Rust Frontend, Matching, History and system Worker. The harness
checks each running executable against its image and records SHA-256 hashes
for every repetition. Earlier runs without a Rust Worker hash used a Go Worker. Use an exact `source_ref`.

The suite preserves the earlier 10s warmup / 30s measured, 1 KiB/10ms one-activity
protocol. Fixed load is 5 starts/s. Capacity adds fresh-database steps at 25 and
100 starts/s; a step requires zero workflow errors, valid open-loop generation,
completion p99 <=1000ms and at most max(2, 1% of arrivals) outstanding at the end.
The maximum passing tested step is a bounded smoke estimate, not proof of
long-term sustainability. The latency/error targets are synthetic, not production SLOs.

Recovery repeats 5 starts/s and blocks MySQL TCP input for 3 seconds, 10 seconds
after collector readiness. The host uses `nsenter`/`iptables` in MySQL's network
namespace; local-socket SQL observation continues. Rules are removed in `finally`.
Recovery time ends at the first complete healthy five-second arrival window
with all workflows correct and completion latency <=1s. It is censored when
no such window fits before arrivals end. Fault timestamps are recorded.

`suite-summary.json` contains aggregates, per-service resources, hashes,
configuration and correctness counts. The suite artifact also includes build
logs, the harness revision, driver hashes and the exit code when available.
Only standalone smoke mode uploads raw per-workflow evidence.

## Compare downloaded suite results

Place each downloaded `suite-summary.json` in its own subdirectory of `downloads/`. Save a JSON array of Actions run records in `statuses.json`. Each record needs `url`, `conclusion` and `headSha`. Use `[]` if those records are unavailable.

```sh
python3 evals/benchmark/fixed-arrival/compare_suite.py downloads \
  --statuses statuses.json --output comparison.md
```

The report keeps each input suite separate. It reads the source and harness revisions, measurement duration, repetition count and offset from each stage manifest. A failed stage, incomplete repetition set, invalid generator or incorrect workflow prevents a passing rate and suppresses performance medians. Recovery counts show the observed healthy windows separately. Missing metrics remain unavailable. Historical reports under `reports/` describe only their original source revisions.

## Four-service qualification on GitHub Actions

Run the SDK workflow on the public project with three fresh database pairs.
This example uses the [four-service SQL candidate settings](../../../memory/evidence/four-service-20261222/README.md#sql-candidate-arrival-rates).
The Rust arm runs Frontend, Matching, History and the system Worker. The Go
SDK application worker and traffic generator are external clients in both arms.

**Benchmark only.** These MySQL flags weaken crash durability. Keep them out of
production and recovery tests that need to prove durability after power loss.

```sh
gh workflow run sdk-matching-benchmark.yml --ref master \
  -f service=all -f stage=capacity -f rate=100 -f repetitions=3 \
  -f source_ref=dac5f71b42c5088ee97fcf4fc8267e1d81394bf7 \
  -f worker_pollers=8 -f history_idle=20 -f visibility_idle=8 -f fresh_build=true \
  -f 'mysql_args=--innodb-flush-log-at-trx-commit=2 --sync-binlog=0'
```

Use separate runs at 25 and 50 starts/s and a separate `stage=fixed-recovery`
run (fixed at 5 starts/s). The suite always uses 10 seconds of warmup and
30 seconds of measurement. Omit `source_ref` to test the current branch tip.
Optional `history_idle` and `visibility_idle`
set the two History MySQL idle pool limits identically in both arms.
Use `matching_idle` to set only the Matching default store's idle limit.
Leave all three blank for the original configuration. The harness checks
the rendered settings and records a configuration hash for each tuned service.

The SDK workflow requires every Go and Rust repetition to meet its target.
Download `sdk-all-benchmark-capacity` and inspect `suite-summary.json`
for arrival validity, errors, completion p99, outstanding work and process hashes.
Recovery requires a full healthy five-second window after connectivity returns.
The separate exploratory paired workflow can record a capacity miss as a
completed measurement. Check each repetition before drawing conclusions.

### Check CPU placement

Add `-f compare_smt=true` to the SDK capacity command to run a second
diagnostic suite on the same runner. The regular suite keeps its original
logical CPU order. On runners with two pairs of sibling threads, the second
suite swaps the SDK worker with one service CPU so the two service CPUs
switch between sharing one physical core and spanning both cores. The
generator stays pinned. Both placements have the same logical CPU limits.
Compare `manifest.thread_siblings` and `manifest.cpu_affinity` in
`suite-summary.json` and `alternate-smt/suite-summary.json`. The diagnostic
runs second and can also reflect changes in host load. Either suite can fail
the job. Never substitute the diagnostic result for the regular suite.
