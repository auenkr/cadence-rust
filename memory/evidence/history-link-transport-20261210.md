# Internal History transport on two CPUs

This lane starts from master `8701b9c02fc0aeb1bf8dac5f258500318622bb93` with the verified SQLite adapter. The Frontend-only profile showed about 16% shared outbound HTTP/2 and about 5.3% History-specific gRPC and codec stacks. Those groups overlap. The shared HTTP/2 group also handles other services. [Earlier profile](frontend-throughput-profile-20261210.md)

The first hosted dispatch uses the established durable SQLite SDK workload. Its plaintext History capture counts Frontend and Matching gRPC request HEADERS by method and new TCP streams from each role between the SDK's measurement markers. Capture is present in both alternating arms to isolate recorder overhead. Per-role perf attaches to Frontend, Matching and History in the profiled arm. The SDK driver, role affinity, cgroup limits, workload and file-backed WAL settings are identical within a pair. Packet captures are temporary because they can carry request metadata and payloads.

Matching resolves History ownership on every call. The resolved gRPC path currently builds a new lazy channel for every invocation and on typed ownership redirects. Frontend already has a shared address-keyed channel cache. The candidate under evaluation would reuse the Matching connection for a resolved peer while continuing to look up ownership for each call and redirect. The same gRPC path, codec and metadata would continue to serve Go and Rust peers.

| Stage | Source | Hosted run | Status |
| --- | --- | --- | --- |
| Initial observer checkpoint | `e81364f43f393e74a2384ee1f936915d9a0e1f4e` | [48535345203](https://github.com/auenkr/cadence-rust/actions/runs/48535345203) | Superseded |
| Stock transport, observer on both arms and three-role perf in alternating arm | `ff4ffdf37` | [48535788997](https://github.com/auenkr/cadence-rust/actions/runs/48535788997) | Failed decoding the first capture. SDK cell succeeded. |
| Initial channel-cache workspace check | `ca685e0dcf81e94e52d54d1ba21c099dd9aa1480` | [48535886375](https://github.com/auenkr/cadence-rust/actions/runs/48535886375) | Hosted rustfmt reported one line wrap. Clippy and tests did not start. |
| Initial channel-cache matched release pairs | `ca685e0dcf81e94e52d54d1ba21c099dd9aa1480` | [48535886180](https://github.com/auenkr/cadence-rust/actions/runs/48535886180) | Superseded by exact formatted source |
| Initial mixed Go History restart gate | `ca685e0dcf81e94e52d54d1ba21c099dd9aa1480` | [48535886244](https://github.com/auenkr/cadence-rust/actions/runs/48535886244) | Superseded by exact formatted source |
| Channel-cache fresh Clippy and workspace tests | `abd777def31280f1c0cbd13ba2b61f56e0e7742b` | [48536270766](https://github.com/auenkr/cadence-rust/actions/runs/48536270766) | Success, 4,093 tests passed, 45 ignored |
| Channel-cache alternating isolated Matching release pairs | `abd777def31280f1c0cbd13ba2b61f56e0e7742b` | [48536270990](https://github.com/auenkr/cadence-rust/actions/runs/48536270990) | Success, 48,000 workflows. CPU gain with mixed throughput and tails. |
| Channel-cache Go History churn with Rust Frontend and Matching | `abd777def31280f1c0cbd13ba2b61f56e0e7742b` | [48536270769](https://github.com/auenkr/cadence-rust/actions/runs/48536270769) | Success, 312 checks |

The cache holds up to 64 peer addresses with least-recently-used eviction. Client clones share it, and changing the History TLS configuration starts a new cache. Resolve and retry still use live Ringpop ownership. Reuse keeps the existing Tonic connector, gRPC headers and codecs, message limits, per-call admission and attempt logic. Tonic reconnects a failed connection on a subsequent invocation without adding an application-level retry. TChannel selection and bootstrap routing continue through their existing branches. The native control fixture checks that three different RPC methods through one client and a clone use one actual accepted TCP connection.

After downloading an artifact, run the paired reducer on its `paired-benchmark` directory. It computes per-pair relative changes and medians, normalizes perf's CPU-clock period by successful completions, and reports overlapping groups as inclusive measurements. History-specific groups identify typed call sites and visible codec frames. Shared HTTP/2 and kernel groups can include other upstream or downstream traffic, and asynchronous wakeups outside a transport stack stay in the role-wide scheduler measurement. A symbol sample shows where CPU ran and the wire observer identifies who sent the traffic.

```bash
python3 memory/evidence/history-link-transport-summarize.py PROFILE/paired-benchmark unprofiled profiled
python3 memory/evidence/history-link-transport-summarize.py RELEASE/paired-benchmark control candidate
```

## Routing and recovery checks

The cache keys on the gRPC endpoint returned by the resolver. Resolving the workflow key takes a current membership snapshot before every operation attempt. A typed `ShardOwnershipLostError` resolves the new owner's named endpoint from a fresh snapshot within the same deadline. The selected address then goes through the same cache lookup as the initial peer. The scope is the gRPC connector. Request metadata, message limits, error classification and the caller deadline around the queued RPC are applied outside its lock. Tonic 0.12.3 shares its transport buffer across channel clones and rebuilds the connection when the previous connection stops being ready. Multiplexing shares flow control and outage impact across the peer's requests, so the unit and mixed-SDK recovery tests exercise different parts of the behavior.

The recovery branch adds a test-only extension to the two-peer typed redirect fixture. It checks accepted sockets for both the redirecting peer and the owner across calls from a client and its clone. It then shuts the owner down, binds a different test server to the same endpoint, and checks that the same client returns the new owner's response and reuses its new socket. The mixed gate separately uses SIGKILL on a Go History host during SDK execution. The fixture does not change the candidate binary logic qualified at `abd777def`.

| Supplemental check | Source | Hosted run | Status |
| --- | --- | --- | --- |
| Extended redirect/reconnect fixture, first pass | `f9878f37786b309aa5ac91673f92a0ace51fae61` | [48537802045](https://github.com/auenkr/cadence-rust/actions/runs/48537802045) | Hosted formatting requested two call-chain wraps. Clippy and tests did not start. |
| Extended redirect/reconnect fixture, hosted formatting applied | `ec6f8b4ff725e8ed8e618d6d14003fdccaef8f88` | [48538017796](https://github.com/auenkr/cadence-rust/actions/runs/48538017796) | Success, 1,136 tests passed, 14 ignored |

### MySQL mixed SDK gate

[Run 48536270769](https://github.com/auenkr/cadence-rust/actions/runs/48536270769) passed on hosted Ubuntu. The artifact `frontend-mixed-gate` (ID `16403111602`) ZIP SHA-256 matched GitHub's digest `f710527ce1249e925dc53cf1b436a1442a9d06283000a1b5603756e2ea41fedf`. Both the Rust and gate checkout in `commit.txt` are `abd777def31280f1c0cbd13ba2b61f56e0e7742b`. The build, gate and lane exit files are zero. `binary.sha256`, `logs/rust-binary.sha256` and the build and live `/proc/15946/exe` hashes in `logs/matching-runtime.sha256` agree at `8d3241c884acc897613f1dc53ad61bf170c704171f4cdbf3a750e97d4c7fba68`.

The service stack and command files show Rust Matching, Rust Frontend, one Go History/Worker process and a second Go History process. The mixed artifact hashes the live Rust Matching process. It identifies the other roles by executable path, service arguments and service health checks. During active SDK traffic the second Go History host was killed, the primary stayed live, the secondary listened after restart and the churn handshake completed. The SDK recorded 1,373 completed workflows during churn, cancellation checks passed, and the Rust Frontend restart was followed by a successful signal and workflow completion. Matching and both Go History processes were live after the SDK driver returned zero. The gate summary has 312 checks and zero failures. The churn probe reports total workflows across the fault window. It does not count reuse or reconnects per History peer.

### Focused redirect and same-address reconnect

[Run 48538017796](https://github.com/auenkr/cadence-rust/actions/runs/48538017796) passed workspace formatting, Matching Clippy and Matching tests. `rust-ci-logs` (artifact `16403382726`) matched the published ZIP SHA-256 `5e444d51b7bfd4920ce122eeecfa7761c34ee49ae25a4625e6223d89073326a6`. The artifact pins source `ec6f8b4ff725e8ed8e618d6d14003fdccaef8f88` and contains zero exits for Clippy and tests. It reports 1,136 passes, zero failures and 14 ignored tests across 22 summaries. The enhanced redirect test passed, as did the existing shared attempt-budget, deadline cancellation, terminal status, and byte-preserving single-attempt control tests.

### Fresh workspace validation

[Run 48536270766](https://github.com/auenkr/cadence-rust/actions/runs/48536270766) passed formatting, then Clippy and workspace tests at `abd777def31280f1c0cbd13ba2b61f56e0e7742b`. The run selected the dedicated `/home/runner/work/_temp/cargo-target-final` directory and the cache step was skipped. The `rust-ci-logs` ZIP (artifact `16402844452`) matched the published SHA-256 `f4a4978f0510cf9a293108477fdf8314bd4873e57ccfe12579e36a619be70f01`. Clippy and tests exited zero. The test log reports 4,093 passes, zero failures and 45 ignored tests across 59 summaries. The `workspace-format` ZIP (artifact `16401255812`) matched the published SHA-256 `4e1592b031f5c101350e3569e73a8345ffd31449ed969aebca913796ecd5c64d` and records exit zero.

### Release control build

The control job in [run 48536270990](https://github.com/auenkr/cadence-rust/actions/runs/48536270990/job/149116637064) completed its fresh release build on hosted Ubuntu in 58 minutes. The downloaded `rust-control-binaries` ZIP (artifact `16404459277`) matched the registered SHA-256 `a37be56f6eadceed7e684c7ec58b1fcbe6f1aeb08c96800d7fe8dbb2521c7d13`. Its manifest pins `8701b9c02fc0aeb1bf8dac5f258500318622bb93`, whose Rust tree is identical to the profiled stock source at `ff4ffdf37`. The release archive's server, History and Worker executable SHA-256 values are `bb3d040a9bcfa092c55f60629b8f8002f441fd91cdde85ae0698c4863b0562aa`, `a59248a81692d4b3a1d8b9619e9e6d40eacfc99ec05b7fc3c80ae40e9584d962` and `f36250ef188ca6b120417406befea0dfefed38a7086cafafaa8379c466c3a11a`, respectively. An executable becomes benchmark evidence when the paired job confirms that its running process uses the expected bytes in each cell.

### Validation dispatches

To replay the exact candidate, use an isolated ref at `abd777def31280f1c0cbd13ba2b61f56e0e7742b`. Run the commands on the public repository's hosted runners.

```bash
gh workflow run rust-ci.yml --ref "$CANDIDATE_REF" -f clean_target=true
gh workflow run frontend-mixed-gate.yml --ref "$CANDIDATE_REF" \
  -f rust_ref=abd777def31280f1c0cbd13ba2b61f56e0e7742b -f fresh=true \
  -f database=mysql -f two_history=true -f outbound_transport=grpc
gh workflow run rust-ci.yml --ref "$FIXTURE_REF" -f package=cadence-matching
```

Use `ec6f8b4ff725e8ed8e618d6d14003fdccaef8f88` for the fixture ref. To verify a retained artifact, read the expected digest with `gh api repos/auenkr/cadence-rust/actions/artifacts/<id> --jq .digest`, save the ZIP returned by `gh api repos/auenkr/cadence-rust/actions/artifacts/<id>/zip`, then compare its `sha256sum` before extracting.

### Stock profile capture failure and retry

[Run 48535788997](https://github.com/auenkr/cadence-rust/actions/runs/48535788997) completed the first unprofiled SDK cell at `ff4ffdf37f3a892aac8022b1af8e320e1f4df9d5`. All 6,000 workflows succeeded at 118.01 workflows/s. The runtime hashes agree with the symbolized image manifest for all four roles. Both SQLite stores reported WAL at schema 0.1. The failure occurred immediately afterward when the unprivileged `tshark` process could not read the capture opened by privileged `tcpdump`. The main artifact `16407152092` matched its published ZIP SHA-256 `3ff1c1a73fc2b12ab5c2b90e03cc71967bf57928531e45bc7e5dd4b619c24fd3`. It contains a partial performance sample without a matched arm or decoded wire counts.

The retry pre-creates the capture with mode `0600` under the runner-owned temporary directory on `/dev/shm`. It keeps the observer, placement and workload in both arms. [Run 48550031018](https://github.com/auenkr/cadence-rust/actions/runs/48550031018) uses the isolated stock profile ref at `6df1954d6b78d829fcbb608aa4991a5ad35da3f8`, whose Rust tree `cfe29815aab3dab05b81c2a77f2b0819e584e8b6` is identical to the first dispatch's. Its build may reuse matching Docker layers. The parallel release comparison remains on the original candidate and control.

```bash
gh workflow run frontend-matching-benchmark.yml --ref "$STOCK_PROFILE_REF" \
  -f service=matching -f database=sqlite-frontend -f rust_services=all \
  -f profile=history-links -f trace_decision=history-wire -f mysql_args=none \
  -f shape=echo -f repetitions=2 -f concurrency=128 -f requests=6000 \
  -f warmup=200 -f sticky=false -f payload_bytes=1024 -f fresh_build=false
```

### Four alternating release pairs

[Run 48536270990](https://github.com/auenkr/cadence-rust/actions/runs/48536270990) succeeded at `abd777def31280f1c0cbd13ba2b61f56e0e7742b`. The paired evidence ZIP (artifact `16410289849`) matched the published SHA-256 `b46010a2a2f8ca71d8e901e30567742c06dbbb42601a69d5c6117a1bc31954f0`. Both release images were freshly built. The AMD EPYC 9V74 runner assigned two CPUs to the four service processes under the same 896 MiB, zero-swap limit and two other CPUs to the SDK and sampler. The closed-loop Go SDK used TChannel for 6,000 measured echo workflows plus 200 warmups per cell at concurrency 128, with 1,024-byte payloads and sticky execution disabled. The SDK driver SHA-256 was `82c24d811f95644ca5680f2c615ef6058f505449da447d3ba8c666102b237277` throughout.

All eight cells successfully ran 6,000 workflows with zero SDK failures. Every cell recreated the workflow and visibility databases as disk-backed SQLite. In all cells both stores reported WAL and schema 0.1 before and after the workload, and the runtime binaries advertised SQLite's full WAL synchronization default. No service cgroup indicated quota throttling or OOM. The release workload ran without packet or perf recorders. The source and image manifests, every live `/proc/1/exe` checksum, and each Docker process PID and role argument agree. Matching alone changed from the control's `bb3d040a9bcfa092c55f60629b8f8002f441fd91cdde85ae0698c4863b0562aa` to `f2267519fb3db0074c938a9d5b33af8ea105a4d44e4a4e2d1875de0f39480c84`. Frontend, History and Worker ran the pinned control binaries in both arms.

| Pair | Full workflows/s, control → candidate | Middle-half workflows/s | Matching CPU-ms/workflow | Cluster CPU-ms/workflow | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 90.19 → 85.79 | 85.79 → 90.08 | 2.082 → 1.625 | 12.543 → 11.534 | 3,590 → 4,055 |
| 2 | 89.46 → 88.61 | 90.31 → 93.09 | 2.024 → 1.684 | 11.915 → 11.795 | 3,225 → 3,745 |
| 3 | 69.15 → 92.00 | 70.76 → 86.51 | 2.051 → 1.565 | 12.406 → 11.152 | 6,490 → 3,401 |
| 4 | 79.78 → 70.05 | 78.16 → 63.66 | 2.193 → 1.648 | 13.122 → 12.340 | 5,334 → 5,667 |

The median paired changes were −22.83% in Matching CPU, −7.00% in cluster CPU, −2.92% in full throughput, +4.03% in middle-half throughput, +7.16% in p50, −2.53% in p95 and +9.60% in p99. Both CPU measures improved in all four pairs. Full throughput declined and p99 increased in three pairs. Middle-half throughput improved in three pairs, with enough variation between pairs to prevent a consistent workflow improvement. Archive the cache implementation at the tested source SHA and retain the positive CPU result. The recovery branch restores the stock Matching runtime and preserves the harness and evidence.

```bash
gh workflow run frontend-matching-benchmark.yml --ref "$CANDIDATE_REF" \
  -f service=matching -f database=sqlite-frontend -f rust_services=all \
  -f control_ref=8701b9c02fc0aeb1bf8dac5f258500318622bb93 -f fresh_build=true \
  -f profile=0 -f trace_decision=false -f mysql_args=none -f shape=echo \
  -f repetitions=4 -f concurrency=128 -f requests=6000 -f warmup=200 \
  -f sticky=false -f payload_bytes=1024
python3 memory/evidence/history-link-transport-summarize.py \
  memory/evidence/history-link-transport-48536270990 control candidate
```

### Decoder retry and preflight

The first retry [48550031018](https://github.com/auenkr/cadence-rust/actions/runs/48550031018) reproduced the same `tshark` path-permission error at `6df1954d6b78d829fcbb608aa4991a5ad35da3f8`, despite pre-creating the capture as the runner. Its first SDK cell completed 6,000 workflows at 159.53 workflows/s with zero errors. All four running binary hashes matched the first profile attempt. The main ZIP (artifact `16411881099`) matched its published SHA-256 `a111103e869027bedaaced325f7701039e24d52ba410ae1cb5972a50bc89315f`. These first cells ran on separate runners and provide no paired performance estimate.

[Run 48559793501](https://github.com/auenkr/cadence-rust/actions/runs/48559793501) retries the same stock Rust tree and workload at `3fc777c3d8653c40eec33a2e7bcc17eb884d724e`. The observer streams the private capture to `tshark` on stdin after SDK measurement. It checks the reader and decoder separately. The hosted job passed its loopback capture and decoder preflight before the release build. Use this source SHA for `$STOCK_PROFILE_REF` when replaying the profile recipe.

### Stock three-role attribution

[Run 48559793501](https://github.com/auenkr/cadence-rust/actions/runs/48559793501) completed all 24,000 SDK workflows at `3fc777c3d8653c40eec33a2e7bcc17eb884d724e`. Artifact `16418330253` matched its published ZIP SHA-256 `824b2ff9ff6c8e04bab1f243fc59f30cbe280d4da1ecd6ee28ec10fa4e6c1ab8`. The Intel Xeon 6975P-C runner used two service CPUs, no quota throttling or OOM, and the same SDK driver hash as the release comparison. Both arms ran identical, symbolized binaries. The per-cell executable hashes were checked against the image manifest and running role arguments. Frontend and Matching used `dbf29aa0a98aaef3d0c317489595fa4bf49172f9956d0de54f71c21f77a9762d`, History used `4df1e46ac39dccaef4ab0182a4fd748debc44ae46e552de102d873ce14657703`, and Worker used `a25997ca6a0469be8ad3c3a1bbc8ac10a49bb29640d6b57296fdbea639d6a449`. Both SQLite stores reported WAL at schema 0.1 in every cell.

Enabling the three CPU-clock recorders reduced median throughput by 5.49% and increased median measured cluster CPU per workflow by 5.49% across the two pairs. Those deltas measure the profiler's perturbation with the wire observer present in both arms. The full release comparison used neither recorder.

| Role | Profiled cgroup CPU-ms/workflow | History-specific transport share | HTTP/2 client share | HTTP/2 server share | Socket share |
| --- | ---: | ---: | ---: | ---: | ---: |
| Frontend | 2.797–2.811 | 2.39–2.60% | 15.75–16.21% | 0.00% | 9.22–9.84% |
| Matching | 1.673–1.680 | 2.37–2.96% | 13.58–14.28% | 25.05–25.16% | 15.68–15.84% |
| History | 5.298–5.377 | 6.94–7.00% | 1.51–1.88% | 10.46–11.21% | 4.74–4.96% |

Shares refer to sampled CPU-clock weights. The groups overlap and shared HTTP/2 includes traffic to other services. The observer recorded two Matching `RecordDecisionTaskStarted` request headers per completion, and Frontend sent one `StartWorkflowExecution`, two `RespondDecisionTaskCompleted`, one `RespondActivityTaskCompleted` and roughly one `PollMutableState`. These are decoded header counts within the measurement windows. Matching's `tcp_v4_connect` frames account for 3.05–3.23% of its sampled CPU-clock weight. The run's `tcp_connections_opened` field is invalid because it compared the textual `tcp.flags.syn` field to the literal `1`, which missed SYNs emitted in display format. The private raw capture was deleted after reduction.

The validated CPU measurements and original wire summary are preserved in the adjacent directory. [Run 48572268992](https://github.com/auenkr/cadence-rust/actions/runs/48572268992) retries the stock profile at `310236a2d74d88a152536d6a526448c1538a121e` with the same Rust tree. It uses the numeric TCP flag mask to count initial SYNs, deduplicates retransmitted SYNs by stream ID and passed the hosted preflight with an actual loopback SYN. The counter repair is independent of the release decision.

```bash
python3 memory/evidence/history-link-transport-summarize.py \
  memory/evidence/history-link-transport-48559793501 unprofiled profiled
```

### Corrected stock TCP counts

[Run 48572268992](https://github.com/auenkr/cadence-rust/actions/runs/48572268992) succeeded at `310236a2d74d88a152536d6a526448c1538a121e` with all 24,000 SDK workflows passing. Artifact `16424921592` matched the published ZIP SHA-256 `4466a47ec26c5c04260c33531c4928347ee0a923397a5e198ed302f782658338`. All live executable hashes were identical to those in the earlier Intel three-role profile, and every container's running process matched its assigned role. The AMD EPYC 9V74 runner kept the same two service CPUs, driver, WAL settings, and cgroup limits. Both WAL stores reported schema 0.1, zero service quota throttling or OOM was observed, and all four capture logs reported zero kernel packet drops.

| Pair | Arm | Frontend → History initial TCP streams | Matching → History initial TCP streams | Matching decision-start headers | Matching activity-start headers |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Unprofiled | 0 | 12,467 | 12,060 | 407 |
| 1 | Profiled | 0 | 12,408 | 12,063 | 345 |
| 2 | Profiled | 0 | 12,494 | 12,138 | 356 |
| 2 | Unprofiled | 0 | 12,388 | 12,019 | 369 |

Stock Matching opened 2.065–2.082 new streams to History per completed workflow. In each cell the stream count equals the sum of observed decision-start and activity-start headers. Frontend sent History RPCs in the same windows over connections it opened before measurement. These measurements concern the stock image. The separately verified cache fixture establishes reuse and reconnect behavior for the candidate. The release pairs establish a CPU saving and mixed workflow performance.

The corrected profile run's median recorder effect was −10.66% full throughput and +6.86% cluster CPU per completion, with substantial variation between pairs. Use the earlier Intel run's archived folded stacks for reproducible symbol attribution and this run's adjacent `verified-identities.json` for the corrected wire counts. The candidate remains archived at `abd777def31280f1c0cbd13ba2b61f56e0e7742b`. The recovery branch retains the stock runtime, capture fixes and experiment evidence.
