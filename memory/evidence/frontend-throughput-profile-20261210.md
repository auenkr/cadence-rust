# Frontend CPU profiling on durable SQLite

This lane starts from master `27ec956b1e2b367ce7a5d2485420ba727ad3c4b9`. It reuses the SDK workload, SQLite schema bootstrap, disk-backed WAL settings, cgroup budgets, TChannel client, and measurement markers from hosted run [48473250796](https://github.com/auenkr/cadence-rust/actions/runs/48473250796). The reference run measured 2.601–2.604 Frontend CPU-ms per successful workflow.

## Profile dispatch

Hosted run [48507262660](https://github.com/auenkr/cadence-rust/actions/runs/48507262660) succeeded at `b5f5e52f8b6c1efeb3024b12b83d5a6f267b0224`. Its Rust tree matches the pinned master control. To reproduce exactly, dispatch from a remote scratch branch pointing to that recorded workflow head.

```bash
gh workflow run frontend-matching-benchmark.yml --ref "$PROFILE_REF" \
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

```bash
python3 memory/evidence/frontend-throughput-profile-summarize.py \
  memory/evidence/frontend-throughput-profile-48507262660/*.folded.gz
```

## Candidate dispatches

Candidate `b142df6a3ed320b0a667aaf8763f758e35734031` defers construction of the Thrift local schedule callback until schedule redirection has selected it. The previous dispatch built the callback for every request reaching the installed workflow API, cloning the request tree, the application state, and caller headers. The redirected schedule RPC still receives the same owned callback and borrowed request context. The candidate changes two service-core files and uses the existing transport, routing, authorization, admission, deadlines and retry behavior.

| Workflow | Hosted run | Conclusion |
| --- | --- | --- |
| Four alternating release A/B pairs, same runner | [48508200100](https://github.com/auenkr/cadence-rust/actions/runs/48508200100) | Success |
| Fresh clippy, then workspace tests | [48508194707](https://github.com/auenkr/cadence-rust/actions/runs/48508194707) | Success |
| Fresh MySQL SDK gate with Rust Frontend and Go Matching, History, and Worker | [48508198444](https://github.com/auenkr/cadence-rust/actions/runs/48508198444) | Success |

The initial candidate `8df0b173f81407ff010e7759ca07600997c4c979` failed the workspace formatting check before clippy. The corrected candidate applies the runner's rustfmt output. The original A/B and mixed runs were cancelled to keep the comparison and validation on the corrected SHA. [Formatting check](https://github.com/auenkr/cadence-rust/actions/runs/48507904966)

For A/B, point the scratch branch at the recorded candidate SHA and use the benchmark dispatch above with `profile=0`, `repetitions=4`, `fresh_build=true`, and `control_ref=27ec956b1e2b367ce7a5d2485420ba727ad3c4b9`. Only the Frontend runtime image varies. All other services run from the control image throughout. The SDK driver and SQLite schema tool are shared. The candidate pairs also record each service process's lifetime high-water RSS through the end of its cell, including startup and warmup. The cgroup memory peaks cover the measured interval. Use the same candidate ref for both validation commands below.

The MySQL gate passed all 299 steps. Its built and running debug Frontend SHA-256 both read `c8099daa5d141d6c137a868863f236d4afbf4476c6a13ff4d540de0c56f73b6a`. The archived service inventory confirms Go History, Matching, and Worker and one Rust Frontend. The download matched the registered artifact SHA-256 `3c5be46cefa86f70fa68a350caab207e241d83908c831972e5c54c6e59ad0006`. Reproduce with `gh workflow run frontend-mixed-gate.yml --ref "$CANDIDATE_REF" -f rust_ref=b142df6a3ed320b0a667aaf8763f758e35734031 -f fresh=true -f go_matching=true -f database=mysql -f kafka=false`. [Mixed gate artifact](https://github.com/auenkr/cadence-rust/actions/runs/48508198444/artifacts/16385940144)

The workspace run used the fresh `cargo-target-final` runner directory. Clippy and then workspace tests both exited zero. The test log has 4,092 passes, zero failures and 45 ignored tests across 59 summaries. Schedule dispatch and caller-context tests passed. The downloaded log archive matched the registered SHA-256 `adcaeecf4cd435666192e537947aa62430facfda0d65a90f6cf73e9b9bdc24a2`. Reproduce with `gh workflow run rust-ci.yml --ref "$CANDIDATE_REF" -f clean_target=true`. [Workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48508194707/artifacts/16385778839)

## Release comparison and disposition

All 48,000 workflows succeeded across four alternating pairs on one Intel Xeon 6975P-C runner. Each cell started with fresh SQLite databases under the same two-CPU budget. The SDK driver hash matched the reference and profile runs. No Cadence container recorded quota throttling. The control Frontend CPU ranged from 2.592 to 2.609 CPU-ms per workflow, consistent with the earlier 2.60 measurement.

| Pair | Arm | Workflows/s | Middle-half workflows/s | p50 / p95 / p99 ms | Frontend CPU-ms/workflow | Stack CPU-ms/workflow | Peak stack MiB | Frontend RSS high-water MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Control | 181.40 | 181.10 | 674 / 1,285 / 1,334 | 2.599 | 9.198 | 369.44 | 65.66 |
| 1 | Candidate | 183.82 | 181.15 | 788 / 1,542 / 1,587 | 2.617 | 9.253 | 365.71 | 65.71 |
| 2 | Candidate | 183.48 | 181.03 | 626 / 1,074 / 1,126 | 2.610 | 9.195 | 364.17 | 66.79 |
| 2 | Control | 185.28 | 184.09 | 702 / 1,379 / 1,580 | 2.602 | 9.107 | 365.71 | 65.43 |
| 3 | Control | 181.80 | 178.38 | 598 / 1,075 / 1,365 | 2.609 | 9.230 | 363.76 | 65.60 |
| 3 | Candidate | 183.23 | 180.85 | 610 / 1,109 / 1,145 | 2.605 | 9.216 | 367.32 | 65.43 |
| 4 | Candidate | 180.35 | 177.37 | 848 / 964 / 996 | 2.632 | 9.270 | 372.70 | 65.20 |
| 4 | Control | 185.36 | 182.59 | 637 / 1,211 / 1,381 | 2.592 | 9.046 | 367.22 | 66.66 |

Median paired changes were −0.09% in throughput, −0.82% in middle-half throughput, +0.49% in Frontend CPU, +0.78% in stack CPU, and −0.09% in Frontend RSS high-water. Frontend cost rose in three of four pairs. The candidate's p99 fell in three pairs and rose in one, while p50 rose in three pairs. This workload showed no durable throughput or CPU gain, so the branch retires the runtime change and preserves the harness and evidence. The profiles leave larger costs in shared HTTP/2 I/O and Frontend-side History reads. The recorded stacks do not identify redundant work in either path that can be removed while preserving peer selection, request deadlines and history read semantics.

| Running binary | Control SHA-256 | Candidate SHA-256 |
| --- | --- | --- |
| Frontend | `a00132b43bf2500110ff2af900a51619417307dfed08ce7823af6cd93b98d1ae` | `09064b017343730d95b7bb720a4d1ffc9411d2ff9fbaa4eafe593078798de5d2` |
| Matching | `a00132b43bf2500110ff2af900a51619417307dfed08ce7823af6cd93b98d1ae` | Same |
| History | `240a9c343d853cc598f94b068c68f4682a052eb09ed467a4bd33d024dae1f132` | Same |
| Worker | `9dfe36b9c659231ad57bf8bceeb7929d83daf1d36ee17afa1a9c17a521fe7ec7` | Same |

The download matched the registered SHA-256 `d1270d87ee297723f22f87730cdf89e7a8fbba605fb5d82a5b10f441bb867d64`. The raw artifact includes all result samples, container identities, runtime hashes, commands, WAL checks, and per-role RSS. The adjacent evidence directory preserves the summaries and binary manifests. [Release comparison artifact](https://github.com/auenkr/cadence-rust/actions/runs/48508200100/artifacts/16392163942)
