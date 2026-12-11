# SDK echo client capacity

The frozen benchmark remains in [the paired benchmark](../../e2e/frontend-gate/benchmark/main.go).
This directory adds an opt-in benchmark for the same 1,024-byte TChannel echo.
It calls the pinned public Cadence Go SDK's `ExecuteWorkflow` and `WorkflowRun.Get`,
runs the original workflow and activity functions, compares the result bytes,
and uses the original worker options and timeouts. Non-sticky execution is the default.
The separate build tag leaves the frozen entry point, source, and build recipe available.

The [hosted workflow](../../../.github/workflows/sdk-client-capacity.yml) records the
source and binary identities. The frozen capacity probe varies stack and SDK
CPU affinity independently. The pprof cell samples only the measured workflows.
The current Go and Rust comparison runs the frozen, accounting-only, and
tagged drivers against fresh MySQL-backed deployments, then tests both task-list
policies at a common offered rate derived from the slower frozen run. The
Rust compatibility image uses a fresh target and thin LTO with 16 codegen units.

Run `gh workflow run sdk-client-capacity.yml -f mode=harness` to check formatting,
driver vet/tests, both driver builds and the Python completion-window checks.
The `compare` and `probe` modes run the corresponding server-backed experiments.
Acceptance of the 3,899 completions/s target additionally needs the real
durable server under the two-CPU constraint and a qualified client deployment.

## Fixed-arrival invocation

On a hosted runner, build the tag from `evals/e2e/frontend-gate` using the same Go toolchain
as the frozen build.

```bash
go build -trimpath -tags sdkcapacity -o /tmp/cadence-sdk-capacity ./benchmark
```

With a real Cadence Frontend reachable only on loopback or a private network
and a registered domain, launch from the repo root. In this example the
server and persistence stack use logical CPUs 0 and 1. Five two-CPU clients
use logical CPUs 2–11. Use actual disjoint CPU sets and record their topology.

```bash
python3 evals/benchmark/sdk-capacity/launch.py \
  --driver /tmp/cadence-sdk-capacity --out /tmp/sdk-echo-4000 \
  --cpus '2,3;4,5;6,7;8,9;10,11' --queues unique \
  --rate 4000 --seconds 30 --warmup 40 --concurrency 128 \
  --minimum-rate 3899 --max-generator-p99-ms 10
```

The example offers 4,000 starts/s to permit measuring 3,899 completions/s
even with workflows still finishing at the window boundary. Qualification
requires the minimum rate over both the full window and its middle half,
the generator lag limit, zero drops, zero SDK errors, and a complete slow/fast
history audit. The ledger also reports successful completions after the window,
end-to-end latency from actual SDK start, scheduled-to-result latency,
generator lag, per-second starts/completions, and per-client CPU usage.
Percentiles are computed once over the merged samples. Rate is global,
including when it is indivisible by the shard count. Each shard takes
sequence numbers `shard, shard + shards, ...`, with one deadline per
global sequence number.

The default unique task list gives each worker its own queue within a run.
Select `--queues shared` to concentrate work on one task list and let all
workers poll it. Go/Rust comparisons must use the same policy, sticky setting,
worker count, payload, warmup, and in-flight bound. Changing the queue policy
can change Cadence routing and server load. Each client's pending bound
includes starts waiting for a worker slot and workflows awaiting SDK results.
A full bound records a drop in the corresponding arrival slot. The
driver drains all admitted work and SDK errors before writing the ledger.
The slowest 5% and up to 20 fast successful workflows receive the original
history-gap audit after the measurement window.

The frozen result remains the comparison reference. The fixed-arrival mode
adds explicit arrival scheduling and per-workflow ledger records. The
target arithmetic test exercises the scheduler only. Durable rates require
successful SDK workflow results from a real persistence-backed Cadence stack.

## More client CPUs than one runner offers

Use a machine with sufficient spare CPUs or provision private client hosts
adjacent to the server. One standard public GitHub runner used by this
workflow supplies four logical CPUs. Its two remaining client CPUs can
verify behavior at an achievable rate. The design makes no cross-job
network connection on GitHub Actions.

For a private multi-host run, start the same tagged binary on each client
with one stable shard index, the total shard count, and identical
`-rate`, `-duration`, `-warmup`, `-concurrency`, endpoint, domain,
and SDK settings. Use a validated common clock and record offsets before
and after the run. Give each process its own local `-ready`, `-barrier`,
and `-output` paths. Wait for every ready marker, then atomically publish
the same future Unix-nanosecond epoch into each barrier file. Allow at
least one second after the last client sees the file. Retain every process's
exit status, exact command, affinity, and binary digest. Collect the ledgers
and perform the global history audit through the same private Frontend.

```bash
python3 evals/benchmark/sdk-capacity/aggregate.py --queues unique \
  --summary summary.json --tail-selection tail-selection.json \
  --minimum-rate 3899 --max-generator-p99-ms 10 shard-*.json
/tmp/cadence-sdk-capacity capacity -endpoint "$PRIVATE_FRONTEND" \
  -audit tail-selection.json -output tail-history.json
```

Require successful aggregation and history audit. Record the fixed two-CPU
server configuration, its binary digests, and its stack and persistence
counters independently of client resource use.
