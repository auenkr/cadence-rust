# Cadence frozen post-port benchmark, 2026-12-09

Source commit `4c1c0b72405e9671200f344235df800824bad0fe`.

The highest observed Rust median was 77.07 workflows/s at c16 on lane A. Measure future optimizations against the frozen Rust control on the same runner and load.

The Go SDK ran 1,000 measured closed-loop echo workflows per arm with 10 warmups, 1 KiB payload, TChannel and sticky execution disabled. The four Cadence services were all Go or all Rust. Arms alternate order and each arm gets a fresh MySQL 8.0 data volume. Every service has 1 CPU and 1,400 MiB. MySQL has 1.5 CPUs and 1,800 MiB. Memory-plus-swap limits match memory limits, and all five containers use a 2,048 PID cap. The MySQL command uses image defaults. Successful-only timing includes workflow completion and payload verification.

Throughput and latency summaries are medians of per-repetition results. Paired ratios are computed within each repetition and their range shows observed variability. These runs define the frozen Rust throughput baseline for follow-up changes. Ratios against pinned Go describe an external comparison.

## Runs and verification

- Lane A · AMD EPYC 9V45 96-Core Processor, 4 vCPU, 15Gi RAM · ubuntu26 20261129.15.1; runner name: GitHub Actions 1000012191 · Fresh (--no-cache) · success, hosted and local evidence verification passed · 15,000 successes and zero errors in each arm. [48231368648](https://github.com/auenkr/cadence-rust/actions/runs/48231368648) · [Artifact 16254367557](https://github.com/auenkr/cadence-rust/actions/runs/48231368648/artifacts/16254367557) (`sha256:67cecf2d17e3d5083c27d7e7c164d4209d2f1e5086c34c3963890cb0fb6c7399`).

- Lane B · AMD EPYC 9V74 80-Core Processor, 4 vCPU, 15Gi RAM · ubuntu26 20261129.15.1; runner name: GitHub Actions 1000012192 · Cache-enabled, compile step ran · success, hosted and local evidence verification passed · 15,000 successes and zero errors in each arm. [48231372680](https://github.com/auenkr/cadence-rust/actions/runs/48231372680) · [Artifact 16254304741](https://github.com/auenkr/cadence-rust/actions/runs/48231372680/artifacts/16254304741) (`sha256:57c54c7b3336334f768d0b892e67e2b92798e10934ae77de9686748ed47dbdc3`).

- Lane C · AMD EPYC 9V74 80-Core Processor, 4 vCPU, 15Gi RAM · ubuntu26 20261129.15.1; runner name: GitHub Actions 1000012193 · Fresh (--no-cache) · success, hosted and local evidence verification passed · 3,000 successes and zero errors in each arm. [48231377278](https://github.com/auenkr/cadence-rust/actions/runs/48231377278) · [Artifact 16253816085](https://github.com/auenkr/cadence-rust/actions/runs/48231377278/artifacts/16253816085) (`sha256:e022d1f7c47b16c691cd65847c3d7b01bce39e3c768d175259f9c116ead76780`).

Go overlay tree `a0e933f966ecb3e995d736b320fccbba5d1fc258` is pinned by the frozen commit and applied by the workflow. The artifacts record the Go gitlink, Rust tree, benchmark driver tree and the checked-out commit.

| Input | Git object |
| --- | --- |
| go_tree | `1942827eba428917911824b8b701d0ff9861fb73` |
| rust_tree | `72ce4ad07d3ea8e40dc44f5780597f52ea8de761` |
| driver_tree | `1838abfd6a295b7693beae534ed3067246c025e5` |

The workflow records installed hashes for Go, Rust Frontend/Matching and Rust History. Rust Worker has a build-record hash and its runtime process path and immutable image ID were verified. The artifact excludes the executables, so local verification checks the hosted records.

| Lane | Binary or image | SHA256 |
| --- | --- | --- |
| A | Go server | `1bacf2b3eb8ee224e235deb2f71b2178491f00cdc76cc986ea74e2a598aae98d` |
| A | Rust Frontend / Matching | `2c8cb7d582386febedb713ddaf72c27154c114a9f0a72d424199ef35a79d1e26` |
| A | Rust History | `83c9c4b91cd07ff6f7ee1d682ecbe70b18e6a1435def2a878fb70ea1d2628fee` |
| A | Rust Worker (build record) | `b6ffe9cf82241dbcf8034556a6a96789b9162ad42578620ec8a19a12226bf026` |
| A | SDK driver | `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7` |
| A | CLI | `99fa6b519306aa8102d9dea7a898fbd784f558086355926b00b250016c06b8a9` |
| A | Go image | `sha256:a47a3a759a824a79e28e5b0d23ba2b8e0cd57608d3d543932a872ceb7a65a736` |
| A | Rust image | `sha256:abfd355fb5ebf50708bda9685d7a024284d63da8eca125f8f2f66402605c615d` |
| A | MySQL image | `sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b` |
| B | Go server | `1bacf2b3eb8ee224e235deb2f71b2178491f00cdc76cc986ea74e2a598aae98d` |
| B | Rust Frontend / Matching | `2c8cb7d582386febedb713ddaf72c27154c114a9f0a72d424199ef35a79d1e26` |
| B | Rust History | `83c9c4b91cd07ff6f7ee1d682ecbe70b18e6a1435def2a878fb70ea1d2628fee` |
| B | Rust Worker (build record) | `b6ffe9cf82241dbcf8034556a6a96789b9162ad42578620ec8a19a12226bf026` |
| B | SDK driver | `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7` |
| B | CLI | `99fa6b519306aa8102d9dea7a898fbd784f558086355926b00b250016c06b8a9` |
| B | Go image | `sha256:84f8af66a9cdeb509bdc7472719e220857403362e0851f204802eaa91b3cefc4` |
| B | Rust image | `sha256:f628d092d750b706851479fb94d170cf0b6f22cb7e11136431a2c3248fa98628` |
| B | MySQL image | `sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b` |
| C | Go server | `1bacf2b3eb8ee224e235deb2f71b2178491f00cdc76cc986ea74e2a598aae98d` |
| C | Rust Frontend / Matching | `2c8cb7d582386febedb713ddaf72c27154c114a9f0a72d424199ef35a79d1e26` |
| C | Rust History | `83c9c4b91cd07ff6f7ee1d682ecbe70b18e6a1435def2a878fb70ea1d2628fee` |
| C | Rust Worker (build record) | `b6ffe9cf82241dbcf8034556a6a96789b9162ad42578620ec8a19a12226bf026` |
| C | SDK driver | `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7` |
| C | CLI | `99fa6b519306aa8102d9dea7a898fbd784f558086355926b00b250016c06b8a9` |
| C | Go image | `sha256:8090b5aed0c0a39bab8af1c0a448f5cfc1419ec06469c352058f8d03c89ebdf0` |
| C | Rust image | `sha256:165f4827903b238055670ea00715a4570fc0ac1ff2e09e3844b557d868df784e` |
| C | MySQL image | `sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b` |

## Throughput and completion latency

| Lane | Load | wf/s Go / Rust | p95 ms Go / Rust | p99 ms Go / Rust | Median paired R/G | Paired R/G range | Rust wins |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A | c1 | 23.74 / 24.95 | 77.7 / 100.4 | 109.3 / 110.0 | 1.064× | 0.994–1.109× | 4/5 |
| A | c16 | 53.50 / 77.07 | 410.6 / 297.6 | 467.0 / 325.6 | 1.466× | 1.238–1.703× | 5/5 |
| A | c64 | 21.28 / 73.61 | 4282.2 / 1316.8 | 5251.2 / 1393.2 | 3.363× | 2.533–3.781× | 5/5 |
| B | c1 | 17.80 / 22.54 | 130.0 / 117.1 | 244.6 / 210.6 | 1.306× | 1.015–1.528× | 5/5 |
| B | c16 | 29.03 / 57.96 | 1189.2 / 525.1 | 1696.6 / 834.7 | 2.049× | 1.644–2.326× | 5/5 |
| B | c64 | 19.32 / 54.70 | 5414.3 / 2266.1 | 6386.5 / 2937.7 | 2.861× | 2.315–2.916× | 5/5 |
| C | c128 | 36.61 / 55.31 | 5587.9 / 4638.2 | 5992.9 / 5164.4 | 1.634× | 1.088–1.677× | 3/3 |

| Lane | Load | wf/s range Go / Rust | p95 ms range Go / Rust | p99 ms range Go / Rust | Paired p95 R/G range | Paired p99 R/G range |
| --- | --- | --- | --- | --- | --- | --- |
| A | c1 | 22.49–24.71 / 24.26–25.41 | 74.6–98.9 / 99.0–101.0 | 103.4–113.7 / 108.1–111.7 | 1.022–1.350× | 0.951–1.080× |
| A | c16 | 46.77–59.64 / 73.11–84.91 | 368.9–472.1 / 261.4–396.0 | 407.7–528.7 / 290.7–446.3 | 0.578–1.074× | 0.571–1.095× |
| A | c64 | 19.51–23.80 / 60.30–77.92 | 4088.2–5299.7 / 1083.2–1595.7 | 4373.4–7434.1 / 1147.8–1671.5 | 0.216–0.390× | 0.164–0.382× |
| B | c1 | 14.35–19.39 / 19.02–25.07 | 113.4–201.7 / 101.7–170.6 | 218.6–360.8 / 172.6–389.3 | 0.589–1.313× | 0.584–1.592× |
| B | c16 | 27.19–33.65 / 45.30–68.94 | 902.7–1395.2 / 384.0–880.4 | 1110.7–1947.7 / 563.6–1167.3 | 0.307–0.740× | 0.334–0.688× |
| B | c64 | 18.42–23.63 / 46.94–64.66 | 4523.2–6158.8 / 1690.9–2653.3 | 5430.0–8115.8 / 2358.2–3360.1 | 0.351–0.501× | 0.400–0.530× |
| C | c128 | 33.86–42.32 / 46.05–61.40 | 5508.5–7048.7 / 3947.7–5004.6 | 5850.7–7501.7 / 4618.4–5585.7 | 0.658–0.896× | 0.745–0.883× |

B versus A median throughput moved by c1 -25.0% Go and -9.7% Rust, c16 -45.7% Go and -24.8% Rust, c64 -9.2% Go and -25.7% Rust. All recorded binary SHA256s match between A and B. The MySQL image ID matches. Both lanes compiled the Rust binary. Each arm comparison is paired within one runner. The between-runner deltas include runner variability.

Lane B versus lane A, change in each arm's medians

| Load | wf/s Go / Rust | p95 Go / Rust | p99 Go / Rust |
| --- | --- | --- | --- |
| c1 | -25.0% / -9.7% | +67.2% / +16.6% | +123.8% / +91.5% |
| c16 | -45.7% / -24.8% | +189.6% / +76.5% | +263.3% / +156.3% |
| c64 | -9.2% / -25.7% | +26.4% / +72.1% | +21.6% / +110.9% |

## CPU, throttling and peak memory

CPU is the measured cgroup counter delta per 1,000 successes. MySQL CPU and throttling use the adjacent cgroup snapshots and its average cores use SDK elapsed time. Peak memory is the median sampled cgroup peak across repetitions (50 ms samples). MySQL was sampled only at the boundaries, so its peak memory is unavailable. Throttled seconds are cumulative cgroup time.

Lane A, c64. Closest to the CPU quota by arm were Go history (94% of quota, 25.785 s throttled) and Rust mysql (88% of quota, 0.396 s throttled). Lane B, c64. Closest to the CPU quota by arm were Go history (68% of quota, 10.754 s throttled) and Rust mysql (63% of quota, 0.095 s throttled).

| Lane | Load | Container | CPU s/1,000 Go / Rust | Avg cores Go / Rust | Throttled s Go / Rust | Peak MiB Go / Rust |
| --- | --- | --- | --- | --- | --- | --- |
| A | c1 | history | 15.963 / 6.746 | 0.393 / 0.163 | 0.000 / 0.000 | 75.3 / 72.0 |
| A | c1 | mysql | 17.694 / 11.135 | 0.437 / 0.270 | 0.000 / 0.000 | — / — |
| A | c1 | frontend | 6.296 / 3.666 | 0.153 / 0.089 | 0.000 / 0.000 | 35.8 / 16.9 |
| A | c1 | matching | 3.804 / 2.292 | 0.094 / 0.056 | 0.000 / 0.000 | 33.9 / 24.3 |
| A | c1 | worker | 0.165 / 0.154 | 0.004 / 0.004 | 0.000 / 0.000 | 28.6 / 63.4 |
| A | c16 | history | 14.205 / 8.744 | 0.745 / 0.670 | 0.000 / 0.000 | 102.6 / 95.2 |
| A | c16 | mysql | 20.583 / 18.655 | 1.066 / 1.364 | 0.005 / 0.372 | — / — |
| A | c16 | frontend | 5.054 / 3.245 | 0.271 / 0.248 | 0.000 / 0.000 | 39.1 / 18.7 |
| A | c16 | matching | 3.239 / 2.454 | 0.172 / 0.188 | 0.000 / 0.000 | 35.8 / 23.5 |
| A | c16 | worker | 0.085 / 0.053 | 0.005 / 0.004 | 0.000 / 0.000 | 29.2 / 63.4 |
| A | c64 | history | 44.362 / 9.347 | 0.942 / 0.718 | 25.785 / 0.008 | 112.1 / 114.6 |
| A | c64 | mysql | 26.914 / 19.877 | 0.586 / 1.320 | 0.010 / 0.396 | — / — |
| A | c64 | frontend | 5.571 / 3.073 | 0.120 / 0.235 | 0.000 / 0.000 | 45.3 / 23.5 |
| A | c64 | matching | 3.796 / 2.306 | 0.083 / 0.177 | 0.000 / 0.000 | 36.2 / 23.9 |
| A | c64 | worker | 0.171 / 0.054 | 0.004 / 0.004 | 0.000 / 0.000 | 31.0 / 63.4 |
| B | c1 | history | 17.818 / 6.237 | 0.306 / 0.141 | 0.000 / 0.000 | 75.3 / 69.8 |
| B | c1 | mysql | 19.976 / 11.605 | 0.352 / 0.259 | 0.000 / 0.000 | — / — |
| B | c1 | frontend | 6.815 / 3.287 | 0.113 / 0.073 | 0.000 / 0.000 | 36.2 / 17.0 |
| B | c1 | matching | 4.083 / 1.976 | 0.068 / 0.043 | 0.000 / 0.000 | 34.7 / 24.9 |
| B | c1 | worker | 0.225 / 0.144 | 0.004 / 0.003 | 0.000 / 0.000 | 29.6 / 63.3 |
| B | c16 | history | 16.803 / 9.669 | 0.497 / 0.556 | 0.012 / 0.009 | 98.8 / 91.0 |
| B | c16 | mysql | 24.105 / 16.151 | 0.707 / 0.976 | 0.000 / 0.090 | — / — |
| B | c16 | frontend | 5.485 / 3.299 | 0.162 / 0.190 | 0.000 / 0.000 | 39.4 / 18.7 |
| B | c16 | matching | 3.683 / 2.489 | 0.108 / 0.143 | 0.000 / 0.000 | 35.7 / 23.5 |
| B | c16 | worker | 0.142 / 0.071 | 0.004 / 0.004 | 0.000 / 0.000 | 30.4 / 63.3 |
| B | c64 | history | 34.686 / 10.677 | 0.682 / 0.586 | 10.754 / 0.027 | 105.8 / 109.5 |
| B | c64 | mysql | 27.255 / 16.713 | 0.540 / 0.939 | 0.020 / 0.095 | — / — |
| B | c64 | frontend | 5.643 / 3.369 | 0.110 / 0.183 | 0.000 / 0.000 | 45.6 / 23.6 |
| B | c64 | matching | 3.938 / 2.554 | 0.078 / 0.136 | 0.000 / 0.000 | 36.0 / 24.3 |
| B | c64 | worker | 0.192 / 0.066 | 0.004 / 0.004 | 0.000 / 0.000 | 30.9 / 63.3 |
| C | c128 | history | 14.471 / 8.800 | 0.527 / 0.484 | 0.001 / 0.003 | 96.8 / 93.2 |
| C | c128 | mysql | 21.173 / 15.089 | 0.775 / 0.913 | 0.061 / 0.091 | — / — |
| C | c128 | frontend | 5.074 / 3.078 | 0.185 / 0.174 | 0.000 / 0.000 | 51.0 / 29.7 |
| C | c128 | matching | 3.283 / 2.287 | 0.120 / 0.129 | 0.000 / 0.000 | 34.2 / 27.1 |
| C | c128 | worker | 0.120 / 0.059 | 0.004 / 0.003 | 0.000 / 0.000 | 27.9 / 63.1 |

## c128

All three c128 pairs completed. Closest to the CPU quota by arm were Go history (53% of quota, 0.001 s throttled) and Rust mysql (61% of quota, 0.091 s throttled). Lane C matches lane A's binary SHA256s and MySQL image ID. Lanes B and C use the same CPU model on distinct runners. Rust medians were 54.70 at c64 and 55.31 at c128 workflows/s. Go medians were 19.32 and 36.61 workflows/s. The SDK driver runs on the same host and its CPU was unmetered. For echo, it applies a 60 s workflow timeout and a 120 s client context. A single high-load point on a separate runner cannot establish the saturation curve or distinguish driver capacity from server limits.

## Reproduce the report

Save `gh run view RUN --json databaseId,status,conclusion,headSha,jobs` as `RUN/run.json` and `gh api repos/auenkr/cadence-rust/actions/runs/RUN/artifacts` as `RUN/artifacts.json` under the download root. Download the named artifact ZIP with `gh api repos/auenkr/cadence-rust/actions/artifacts/ARTIFACT_ID/zip > RUN/artifact.zip`. The extractor verifies the archive digest before unpacking it. For a failed run, save the diagnostic to `RUN/failure.txt`. Run `python3 -B memory/evidence/frozen-benchmark-report-20261209.py DOWNLOAD_ROOT`.
