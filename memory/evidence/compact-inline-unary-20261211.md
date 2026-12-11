# Service-local inline messages for compact gRPC

The boxed shared-unary experiment saved 1,148,672 installed bytes
compared with the sealed compact rustls build. Echo CPU fell in all
four pairs. Ten-activity p99 increased 1.92–8.16% in all four pairs.
This evaluation asks whether the unary transport can still share code
while carrying messages directly, without erasure allocations.
[Boxed evaluation](compact-shared-unary-20261211.md)

The opt-in feature generates private request and response enums for
each client service. Requests use their original Prost encoder.
Method-specific decode callbacks produce the corresponding response
variant while Tonic consumes the body. Each service shares one
transport implementation for unary calls. Tonic still handles
readiness, method extensions, compression, framing, deadlines, size
limits and status. The generator leaves streaming methods alone.

The release comparisons use two separate sealed controls. Each of
the four hosted jobs runs four alternating pairs on one runner, with
fresh file-backed SQLite, separate server and SDK CPU sets, the pinned
Go SDK and live ELF digest checks. The echo and ten-activity workloads
each run against both controls. Cross-control conclusions use the
paired results since relative runner capacity varies.

| Check | Run | Source |
| --- | --- | --- |
| Uncached default workspace fmt, Clippy and tests | [48774160355](https://github.com/auenkr/cadence-rust/actions/runs/48774160355) | `3c6045776162ff022efc0f39ff726dda101f8ab9` |
| Focused opt-in Clippy/tests, compact package, native SQLite recovery | [48774159749](https://github.com/auenkr/cadence-rust/actions/runs/48774159749) | `3c6045776162ff022efc0f39ff726dda101f8ab9` |
| Durable Go SDK crossover | [48774824670](https://github.com/auenkr/cadence-rust/actions/runs/48774824670) | `d02e6fabd99949515d2a7d214c9c674111afbd83` |
| Sealed compact rustls control | [48746950259](https://github.com/auenkr/cadence-rust/actions/runs/48746950259) | `1ce78b5c00d24b274110abe2758ef1850697cbb4` |
| Sealed boxed-unary control | [48766150822](https://github.com/auenkr/cadence-rust/actions/runs/48766150822) | `e0a2f7100cbb61d67d191c1d4c4124f5da7dd446` |

The qualified compact archive remains the baseline for deployment.
Its original Go SDK benchmark reached 2.555× median paired throughput
versus frozen Rust/MySQL, with a 44.52 MiB server executable and a
13.53 MiB archive. The durable target is 3,899 echoes/s on two server
logical CPUs, corresponding to 0.513 server CPU-ms per echo.
[Deployment and full validation evidence](performance-closeout-20261211.md)

The first feature run exposed Tonic's extra `Sync` bounds on unary
request and response messages. The corrected source passed the focused
job, including the direct stock Tonic differential and native Matching
transport tests. The first crossover was blocked by the unavailable
candidate archive. It reached no timed workload.
[Initial feature run](https://github.com/auenkr/cadence-rust/actions/runs/48773456359) · [Initial crossover](https://github.com/auenkr/cadence-rust/actions/runs/48773504144)

## Package size

| Package | Installed ELF bytes | Compressed server bytes |
| --- | ---: | ---: |
| Sealed compact rustls | 41,688,336 | 12,777,988 |
| Boxed shared unary | 40,539,664 | 12,491,816 |
| Service-local inline unary | 40,516,880 | 12,484,920 |

The inline package saved 1,171,456 installed bytes and 293,068
compressed bytes against stock compact rustls. Its savings against
the boxed control were 22,784 installed bytes and 6,896 compressed
bytes. The ELF retains static PIE, packed relative relocations and
unwind sections. The three launch paths resolve to one hard-linked ELF.

The installed ELF SHA-256 is
`768cb0936e797c0f9418f60037cff4404fb59cd98792f1d60096b80c6ff14c98`.
The tool-free tar.xz SHA-256 is
`7eaa290c61851c6a38973c18db5072d91f6bb553ade14782e2a8a1cbe43f9389`.
[Package files and measurements](https://github.com/auenkr/cadence-rust/actions/runs/48774159749/artifacts/16518952552) · [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48774159749/artifacts/16519996329)

## Test and recovery results

The default workspace run concluded **success** at
`3c6045776162ff022efc0f39ff726dda101f8ab9`. Formatting passed. Clippy
and workspace tests used the fresh runner-local `cargo-target-final`
directory. The workspace reported 4,094 passed, zero failed and 45
ignored. The separate Worker SQL housekeeping and PostgreSQL pool
contention checks passed.
[Workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48774160355/artifacts/16518913148)

The feature, package and recovery run concluded **success** at the same
source. All 47 feature tests passed. The standalone package resumed the
same SDK signal-counter run after SIGKILL of all four roles. Its
completed decision count advanced from one to two, both SQLite
database inodes were preserved, and all 20 follow-up echoes completed.
The initial and restarted role executable hashes matched the sealed
ELF.
[Feature logs](https://github.com/auenkr/cadence-rust/actions/runs/48774159749/artifacts/16518460449) · [Recovery evidence](https://github.com/auenkr/cadence-rust/actions/runs/48774159749/artifacts/16518078636)

## Durable SDK crossover

Run [48774824670](https://github.com/auenkr/cadence-rust/actions/runs/48774824670)
concluded **success** at `d02e6fabd99949515d2a7d214c9c674111afbd83`,
Rust tree `24088491b954f506c3583dca7a946add1924b37e`. The four jobs
completed 120,000 timed workflows with zero errors and verified all
256 live role executable digests. Each column shows the median change
from four paired comparisons with the named control. All four jobs
used SDK driver SHA-256
`af38d1fa5ee75b2e83f66a20433b530a17a1a935f37e5b8751b194216de465ca`.
The hosted ext4 mounts used `nobarrier`. The recovery result covers
process loss and same-file reopen.

| Metric | Stock echo | Stock ten activities | Boxed echo | Boxed ten activities |
| --- | ---: | ---: | ---: | ---: |
| Full throughput | −2.98% | +7.60% | +0.99% | −1.00% |
| Middle-half throughput | −8.43% | +16.02% | +2.18% | +11.87% |
| Server CPU per completion | +2.05% | +0.01% | +0.26% | −2.29% |
| p99 | −3.04% | −6.43% | +8.41% | +1.25% |
| Sampled peak stack memory | +4.05% | +4.75% | +2.41% | +6.09% |

The fastest inline cell reached 175.96 echoes/s and used 9.43
server CPU-ms per completion. That was the boxed crossover on an AMD
EPYC 9V45 runner. The fastest inline cell in the stock crossover on
an EPYC 9V74 reached 92.46/s. The difference between runners is larger
than any of the matched echo changes.

The saved package bytes relative to boxed are small. Inline messages
did not resolve the tail tradeoff. Echo p99 rose in three boxed
pairs, and sampled peak memory rose at the median in every comparison.
The deployment remains the qualified compact SQLite package. The inline
implementation stays on the evaluation branch. The 3,899 durable
echoes/s target remains open.

Each reduced result preserves the per-cell measurements, exact runner
and package identities, paired deltas and verified raw ZIP SHA-256.
[Stock echo](compact-inline-unary-20261211/stock-echo.json) · [Stock ten activities](compact-inline-unary-20261211/stock-activities.json) · [Boxed echo](compact-inline-unary-20261211/boxed-echo.json) · [Boxed ten activities](compact-inline-unary-20261211/boxed-activities.json)
