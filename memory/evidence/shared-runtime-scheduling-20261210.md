# Wire-only Tokio runtime scheduling on two CPUs

The branch starts at origin/master `4f2881ed73db34891e522f8482519b183a3d173d`. The archived `33985424d` gRPC arm already ran History and the combined Frontend/Matching launcher on a shared Tokio runtime. Its published release result compared gRPC against an in-process typed call path. The earlier study also recorded the shared-runtime gRPC arm at 110.05 server context switches and 16.77 CPU migrations per echo. It did not vary runtime placement. This lane holds the service launchers and gRPC listeners, dialing, encoders and handlers fixed while varying where their asynchronous tasks execute. [Archived experiment](https://github.com/auenkr/cadence-rust/blob/33985424d/memory/evidence/frontend-history-colocation-20261210.md)

The experimental binary exposes three modes. Split runs three service processes. Isolated hosts the same three service launchers in one process with three independent two-worker Tokio executors. Shared hosts those launchers on one two-worker Tokio executor. The normal service entry points still use their existing launchers. The all-Rust Worker process stays separate in all modes. A single release executable is used for Frontend, Matching and History, including the split control. Its History launcher is the same library as standalone History. The experiment uses the server's standard Tokio blocking-pool policy in all arms, including split History, so launch placement is the variable. The standalone History binary itself normally sets a 64-thread minimum cap and a two-second blocking-thread keepalive timeout.

Each benchmark job alternates split, isolated, shared, shared, isolated, split. Echo uses 6,000 measured completions and 200 warmups. Ten activities uses 1,500 and 100. The original SDK driver uses TChannel to Frontend, c128, a 1,024-byte payload, and sticky disabled. Internal service calls are gRPC. Each arm starts with the same configuration and fresh Go-installed disk-backed SQLite schema, with the stock FULL synchronous build option and one connection per store. A single container shares both stack CPUs, the 896 MiB memory ceiling and zero swap across all service processes. The SDK and sampler have disjoint affinity from the stack. Measurement starts after warmup and records both SQLite WAL/inode snapshots, live executable hashes, effective thread masks, cgroup resources, per-process CPU, sampled thread counts, runnable averages, context switches and migrations.

## Hosted runs

| Run | Head | Scope | State |
| --- | --- | --- | --- |
| [48639231016](https://github.com/auenkr/cadence-rust/actions/runs/48639231016) | `a3fbfa3ac` | Initial release checkpoint | Cancelled after finding a stale launcher name reference in the source |
| [48639288879](https://github.com/auenkr/cadence-rust/actions/runs/48639288879) | `694646f73` | Immutable release binary inputs | In progress |
| [48639997676](https://github.com/auenkr/cadence-rust/actions/runs/48639997676) | `0c69642e3` | Hosted formatting | Passed, patch applied at `00e8758a1` |
| [48640072582](https://github.com/auenkr/cadence-rust/actions/runs/48640072582) | `f1f173259` | Runner preflight and feature-enabled Clippy | Failed only on an unused import |
| [48640102996](https://github.com/auenkr/cadence-rust/actions/runs/48640102996) | `f1f173259`, Rust `694646f73` | Normal mixed MySQL SDK gate with pinned Go History and Worker and two History hosts | Passed all 312 checks |

| [48641149134](https://github.com/auenkr/cadence-rust/actions/runs/48641149134) | `f6076c625` | Retried runner preflight and feature-enabled Clippy | Passed, exit 0 |
| [48641593787](https://github.com/auenkr/cadence-rust/actions/runs/48641593787) | `00cdba7f6` | Build unoptimized smoke binaries and run the first SDK check | Build passed, sampler failed to trim procfs scheduler keys |
| [48644190393](https://github.com/auenkr/cadence-rust/actions/runs/48644190393) | `35d073310`, Rust `00cdba7f6` | Same-binary smoke replay with procfs fix | 180 SDK echoes passed. The runtime thread name matcher needed correction |
| [48644773997](https://github.com/auenkr/cadence-rust/actions/runs/48644773997) | `1aebe4d83`, Rust `00cdba7f6` | Smoke replay with Tokio thread counting | Passed all three layouts and all 180 echoes |
| [48644679498](https://github.com/auenkr/cadence-rust/actions/runs/48644679498) | `6011464ca`, Rust `00cdba7f6` | Same-file queued SDK recovery and listener-start fault | Passed |
| [48644617464](https://github.com/auenkr/cadence-rust/actions/runs/48644617464) | `35d073310`, Rust `00cdba7f6` | Pinned Go ownership replay using debug Rust binaries | In progress |

The feature-enabled Clippy log archive SHA-256 is `031b77dfdb0df7034d5dfd9dfa7f5f4abb561eda6aec91fe16da4b25ff283177`. The retry removed the unused import and retains the release probe's executable logic. [Runner and Clippy logs](https://github.com/auenkr/cadence-rust/actions/runs/48641149134/artifacts/16452713932)

The normal mixed gate used the debug Rust server SHA-256 `9427fd4b589167198249dbdb2ea402da2838d59b0e0b7633c6742e3131c2d161` at `694646f738ce168c4f660e59ce9cad4d211eec83`, with original Go source `1942827eba428917911824b8b701d0ff9861fb73`. The SDK completed 1,113 workflows during Go History churn and passed the Frontend restart workflow check. The archive SHA-256 is `422abd28e487d6d0bea397cba4a846d2aeab16ba5aeb216fa3ac2a411326786c`. This gate ran the normal launch path, and a separate SQLite gate covers the shared runtime with a live Go History peer. [Mixed SDK artifact](https://github.com/auenkr/cadence-rust/actions/runs/48640102996/artifacts/16453568420) · [Retained mixed gate evidence](shared-runtime-scheduling-20261210/normal-mixed/)

The unoptimized smoke used server SHA-256 `c38b6cdb2aa052a2e3d6d28a3483d6e5fa413ce85751bd2528a660a59fcf02ac` and Worker SHA-256 `e44eff4aaa64c4572daf1e5fcec708dd5dd791afa81245a5e684da5ac18201b1`. The three c4 cells each completed 60 SDK echoes. Cgroup software perf counted 190.2, 193.8 and 128.3 context switches per completion for split, isolated and shared. Migrations were 26.2, 27.3 and 16.3. The summed per-process peak Tokio thread counts were 31, 35 and 16, including blocking threads and the separate Worker. The smoke validates measurement and launch plumbing. It uses one short, unoptimized cell per layout. [Smoke archive, ZIP SHA-256 `a2e36a6415d7302c4d30d2eca249bf3b2ab76146ff9b80f076acd104878f842b`](https://github.com/auenkr/cadence-rust/actions/runs/48644773997/artifacts/16455620911)

On the same debug binary, each crash-restart layout and the shared graceful restart retained the original database device and inode and advanced the queued SDK signal's original workflow from one to two completed decisions. Each restarted stack also completed 20 new SDK workflows. Occupying the Matching gRPC port made the shared process report the matching listener bind failure with exit 1 after History logged shutdown completion. [Recovery archive, ZIP SHA-256 `9afe61e3b4f9d5fb5444167ba678aa9dc03e310cc89ff801b91f73acc0843746`](https://github.com/auenkr/cadence-rust/actions/runs/48644679498/artifacts/16455741863)

The following commands replay each workload on the immutable release artifact.

```sh
branch=t3/shared-runtime-scheduling
source=694646f73
source=$(git rev-parse "$source")
for shape in all mixed tune-echo tune-activities; do
  gh workflow run local-history-benchmark.yml --ref "$branch" \
    -f "shape=$shape" -f artifact_run_id=48639288879 -f "binary_source=$source"
done
```

The tuning replay pairs the same shared process and executable with one or two asynchronous Tokio workers. Both arms retain both CPUs, the same blocking-pool limits and the separate two-worker runtime in the Worker process. It tests whether one asynchronous worker leaves more CPU for the blocking work identified by the prior History scheduler instrumentation.

The echo recovery fixture queues a signal while the SDK worker is stopped and proves that its workflow remains on the original run while a new decision completes after the service processes reopen the original SQLite files. Split, isolated and shared receive SIGKILL. A separate shared replay verifies a successful orderly stop and the same recovery. The startup failure fixture deliberately occupies Matching's configured gRPC port and checks that the startup error is returned and History finishes shutdown. The mixed run adds a pinned original Go History peer to the shared runtime, exercises SDK echo traffic across both owners, waits for full Rust ownership after a Go SIGKILL, and verifies complete ownership after the same Go executable rejoins.

## Source audit

History keeps its TChannel identity as the sole bootstrap seed and signals readiness after its Ringpop feed and initial shard acquisition. The supervisor starts Matching and Frontend through their normal per-role launchers. On planned shutdown it requests Frontend drain, then Matching drain and membership withdrawal, then History shutdown. An unexpected launcher/task exit returns an error after requesting shutdown from the remaining roles. Storage and shard recovery live below these launcher changes. The probe excludes OpenFeature because its process-global registration cannot be initialized once per role. The same YAML supplies identical static forwarding rules. This experiment does not qualify configurations with competing globals.

Every runtime is multi-threaded because History's existing synchronous persistence bridges call `block_in_place`, which can hand off a Tokio worker core to a replacement thread. Existing gRPC admission, Matching queues, SQLite pool limits, and deadlines remain in the respective normal launchers. Shared placement combines blocking pools as well as async worker cores, so total Tokio thread counts can exceed the async worker budget. Thread counters sampled from Linux procfs are lower bounds for thread churn. Process CPU and cgroup counters cover the full measurement even for tasks which finish between samples. A normal service shutdown owns its task cleanup. On cancellation, a blocked synchronous persistence call can outlive its async caller under the original Tokio and persistence policies.

The target leaves 0.513 stack CPU-ms per durable completion. The archived wire profile attributed 8.91% of server running time to broad scheduler/wakeup frames, or roughly 0.65 of 7.759 total stack CPU-ms per echo. Removing all that attributed work would still imply roughly 281 completions/s if the remaining cost were CPU-bound. This is an attribution-based estimate for the archived runner, not a bound on all scheduling interactions. Earlier SQLite work measured about 9.5 History worker-core handoffs per c128 echo. Moving selected History reads to a dedicated SQLite executor retired roughly 15–17% of those handoffs and shifted median full throughput by only +0.50% for echo and +0.07% for ten activities. [Prior SQLite executor experiment](https://github.com/auenkr/cadence-rust/blob/f2876bdc61222c31a7d22d2ed1a80f3e3bc7a333/memory/evidence/history-sqlite-executor-20261210.md)
