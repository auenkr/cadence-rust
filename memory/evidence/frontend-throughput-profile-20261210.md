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

Candidate `b142df6a3ed320b0a667aaf8763f758e35734031` defers construction of the Thrift local schedule callback until schedule redirection has selected it. The previous dispatch built the callback for every request reaching the installed workflow API, cloning the request tree, the application state, and caller headers. The redirected schedule RPC still receives the same owned callback and borrowed request context. The candidate changes two service-core files and uses the existing transport, routing, authorization, admission, deadlines and retry behavior.

| Workflow | Hosted run | Conclusion |
| --- | --- | --- |
| Four alternating release A/B pairs, same runner | [48508200100](https://github.com/auenkr/cadence-rust/actions/runs/48508200100) | Running |
| Fresh clippy, then workspace tests | [48508194707](https://github.com/auenkr/cadence-rust/actions/runs/48508194707) | Success |
| Fresh MySQL SDK gate with Rust Frontend and Go Matching, History, and Worker | [48508198444](https://github.com/auenkr/cadence-rust/actions/runs/48508198444) | Success |

The initial candidate `8df0b173f81407ff010e7759ca07600997c4c979` failed the workspace formatting check before clippy. The corrected candidate applies the runner's rustfmt output. The original A/B and mixed runs were cancelled to keep the comparison and validation on the corrected SHA. [Formatting check](https://github.com/auenkr/cadence-rust/actions/runs/48507904966)

For A/B, use the benchmark dispatch above with `profile=0`, `repetitions=4`, `fresh_build=true`, and `control_ref=27ec956b1e2b367ce7a5d2485420ba727ad3c4b9`. Only the Frontend runtime image varies. All other services run from the control image throughout. The SDK driver and SQLite schema tool are shared. The candidate pairs also record each service process's lifetime high-water RSS through the end of its cell, including startup and warmup. The cgroup memory peaks cover the measured interval.

The MySQL gate passed all 299 steps. Its built and running debug Frontend SHA-256 both read `c8099daa5d141d6c137a868863f236d4afbf4476c6a13ff4d540de0c56f73b6a`. The archived service inventory confirms Go History, Matching, and Worker and one Rust Frontend. The download matched the registered artifact SHA-256 `3c5be46cefa86f70fa68a350caab207e241d83908c831972e5c54c6e59ad0006`. Reproduce with `gh workflow run frontend-mixed-gate.yml --ref t3/frontend-throughput-profile -f rust_ref=b142df6a3ed320b0a667aaf8763f758e35734031 -f fresh=true -f go_matching=true -f database=mysql -f kafka=false`. [Mixed gate artifact](https://github.com/auenkr/cadence-rust/actions/runs/48508198444/artifacts/16385940144)

The workspace run used the fresh `cargo-target-final` runner directory. Clippy and then workspace tests both exited zero. The test log has 4,092 passes, zero failures and 45 ignored tests across 59 summaries. Schedule dispatch and caller-context tests passed. The downloaded log archive matched the registered SHA-256 `adcaeecf4cd435666192e537947aa62430facfda0d65a90f6cf73e9b9bdc24a2`. Reproduce with `gh workflow run rust-ci.yml --ref t3/frontend-throughput-profile -f clean_target=true`. [Workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48508194707/artifacts/16385778839)
