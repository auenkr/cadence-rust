# Frontend CPU profiling on durable SQLite

This lane starts from master `27ec956b1e2b367ce7a5d2485420ba727ad3c4b9`. It reuses the SDK workload, SQLite schema bootstrap, disk-backed WAL settings, cgroup budgets, TChannel client, and measurement markers from hosted run [48473250796](https://github.com/auenkr/cadence-rust/actions/runs/48473250796). The reference run measured 2.601–2.604 Frontend CPU-ms per successful workflow.

## Profile dispatch

Hosted run [48507262660](https://github.com/auenkr/cadence-rust/actions/runs/48507262660) is running at `b5f5e52f8b6c1efeb3024b12b83d5a6f267b0224`. Reproduce from that workflow head with:

```bash
gh workflow run frontend-matching-benchmark.yml --ref t3/frontend-throughput-profile \
  -f database=sqlite-frontend -f rust_services=all -f profile=frontend -f mysql_args=none \
  -f shape=echo -f repetitions=2 -f concurrency=128 -f requests=6000 -f warmup=200 \
  -f sticky=false -f payload_bytes=1024
```

Each cell provisions fresh workflow and visibility databases. Each pair uses the same symbolized, frame-pointer build for recorder-off and recorder-on cells. The profiler samples the Frontend container process tree with the software CPU clock at 199 Hz. The collector reports per-role cgroup CPU per successful workflow. Throughput and tails in the recorder-on cells quantify the tax of sampling relative to the recorder-off cells. Both builds use fat LTO and one codegen unit. Production candidate comparisons use the default release build without the profiling flags.

## Candidate dispatches

Candidate `8df0b173f81407ff010e7759ca07600997c4c979` defers construction of the Thrift local schedule callback until schedule redirection has selected it. The previous dispatch built the callback for every request reaching the installed workflow API, cloning the request tree, the application state, and caller headers. The redirected schedule RPC still receives the same owned callback and borrowed request context. The candidate changes two service-core files and uses the existing transport, routing, authorization, admission, deadlines and retry behavior.

| Workflow | Hosted run | Conclusion |
| --- | --- | --- |
| Four alternating release A/B pairs, same runner | [48507905070](https://github.com/auenkr/cadence-rust/actions/runs/48507905070) | Running |
| Fresh clippy, then workspace tests | [48507904966](https://github.com/auenkr/cadence-rust/actions/runs/48507904966) | Running |
| Fresh MySQL SDK gate with Rust Frontend and Go Matching, History, and Worker | [48507905163](https://github.com/auenkr/cadence-rust/actions/runs/48507905163) | Running |

For A/B, use the benchmark dispatch above with `profile=0`, `repetitions=4`, `fresh_build=true`, and `control_ref=27ec956b1e2b367ce7a5d2485420ba727ad3c4b9`. Only the Frontend runtime image varies. All other services run from the control image throughout. The SDK driver and SQLite schema tool are shared. The candidate pairs also record each service process's lifetime high-water RSS through the end of its cell, including startup and warmup. The cgroup memory peaks cover the measured interval.
