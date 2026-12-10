# Frontend CPU profiling on durable SQLite

This lane starts from master `27ec956b1e2b367ce7a5d2485420ba727ad3c4b9`. It reuses the SDK workload, SQLite schema bootstrap, disk-backed WAL settings, cgroup budgets, TChannel client, and measurement markers from hosted run [48473250796](https://github.com/auenkr/cadence-rust/actions/runs/48473250796). The reference run measured 2.601–2.604 Frontend CPU-ms per successful workflow.

## Profile dispatch

Hosted run [48507262660](https://github.com/auenkr/cadence-rust/actions/runs/48507262660) succeeded at `b5f5e52f8b6c1efeb3024b12b83d5a6f267b0224`. Its Rust tree matches the pinned master control. Run the following from that workflow head.

```bash
gh workflow run frontend-matching-benchmark.yml --ref t3/frontend-throughput-profile \
  -f database=sqlite-frontend -f rust_services=all -f profile=frontend -f mysql_args=none \
  -f shape=echo -f repetitions=2 -f concurrency=128 -f requests=6000 -f warmup=200 \
  -f sticky=false -f payload_bytes=1024
```

Each cell used fresh workflow and visibility databases. Both arms used the same symbolized, frame-pointer build. The sampler attached to the Frontend container process tree with the software CPU clock at 199 Hz. The collector measured per-role cgroup CPU per successful workflow. The production candidate comparison uses the default release build without the profiling flags. Both build modes use fat LTO and one codegen unit.

All 24,000 workflows succeeded. The AMD EPYC 9V74 runner assigned logical CPUs 0 and 1 to the cluster and CPUs 2 and 3 to the SDK and collector. No Cadence cgroup recorded quota throttling. The earlier 2.60 CPU-ms baseline was from an Intel Xeon runner using a release build without the profiling flags.

| Pair | Recorder | Workflows/s | Middle-half workflows/s | p95 / p99 ms | Frontend CPU-ms/workflow | Stack CPU-ms/workflow | Peak stack MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Off | 127.81 | 123.68 | 1,954 / 2,355 | 3.138 | 11.483 | 366.04 |
| 1 | On | 128.09 | 132.81 | 1,932 / 2,259 | 3.245 | 11.617 | 376.21 |
| 2 | On | 133.10 | 136.12 | 1,878 / 2,110 | 3.296 | 11.761 | 368.90 |
| 2 | Off | 124.33 | 130.06 | 2,062 / 2,478 | 3.104 | 11.403 | 369.28 |

Recorder-on Frontend CPU increased by 3.4% and 6.2% in the two pairs. Measured throughput also increased by 0.2% and 7.1%. That spread limits throughput inference from the profiled cells. The cgroup CPU covers the full measurement interval, while perf represented 18.57 and 19.35 CPU-s from 3,696 and 3,850 samples.

| Frontend symbol group | Pair 1 | Pair 2 |
| --- | ---: | ---: |
| TChannel call task, including downstream handlers | 46.54% | 45.56% |
| TChannel frame assembly, parsing and writes | 8.36% | 8.34% |
| Inbound Thrift wire decode / reply encode | 0.49% / 0.46% | 0.36% / 0.34% |
| Workflow Thrift args to JSON / JSON results to Thrift | 1.46% / 2.76% | 1.09% / 2.10% |
| Header forwarding and context construction | 2.38% | 2.36% |
| Admission, authorization and version checks | 3.08% | 2.88% |
| Outgoing History gRPC methods and typed codec | 5.25% | 5.32% |
| Shared outbound HTTP/2 connection | 15.96% | 16.16% |
| Frontend-side History branch read | 13.80% | 13.38% |
| Local schedule callback drop | 0.22% | 0.13% |

The shares are inclusive and may overlap. The History gRPC row counts History-specific symbols. The HTTP/2 row includes connections to other services and cannot be assigned to History from these stacks. The local History-read row runs in the Frontend process and is separate from the History process's CPU. The drop frame directly identifies the schedule callback. Fat LTO inlines parts of its construction and the visible generic clone frames also come from other request paths. The profile therefore cannot measure the full cost of the removed work.

The archived runtime Frontend SHA-256 is `63185c58f157ffef60d19274c1c61e3a7175df6488f49fb3ec060de225ddc550`. The SDK driver SHA-256 is `82c24d811f95644ca5680f2c615ef6058f505449da447d3ba8c666102b237277`, identical to the earlier reference. The download matched artifact SHA-256 `fb28f8fae2d5b1a7a755ff8784bde1f5dac808ddbcf54ce1c3afca7c758a7d40`. The artifact contains the two flamegraphs, raw benchmark results, commands and runtime identities. The adjacent evidence directory preserves folded stacks, symbol tables, per-cell resource summaries and hashes. [Profile artifact](https://github.com/auenkr/cadence-rust/actions/runs/48507262660/artifacts/16390552720)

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
