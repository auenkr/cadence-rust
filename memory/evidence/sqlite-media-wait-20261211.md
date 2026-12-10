# SQLite media wait and the two-CPU SDK target

**Decision: change the workflow execution structure first.** Across three runners and 93,600 measured SDK completions, removing the ext4 device path improved paired echo throughput by 28.3–64.6%. The diagnostic still spent 7.24–13.14 server CPU-ms per echo against a 0.513 ms budget. The fastest diagnostic cell reached 256.6 echoes/s, 6.6% of the 3,899/s target. These are tmpfs diagnostic numbers. They carry no durable throughput or power-loss certification.

The target is 3,899 successful durable Go SDK echoes/s on two logical server CPUs. The entire server budget is 0.513 CPU-ms per completion. The equivalent ten-activity workload is a sensitivity check on repeated transitions. This experiment changes the mounted filesystem under the same SQLite workflow and visibility paths. Both arms use the stock Rust runtime, the original TChannel Go SDK driver, the original schema installer, the same four separately launched services, four History shards, and one connection per datastore. SQLite keeps WAL mode and its bundled WAL/FULL default. The tmpfs arm is a diagnostic with a 256 MiB nonswappable mount.

Prior evidence included SDK SQLite CPU attribution, WAL syscall timing, and synthetic durable operations. None of the retained and branch-local evidence inspected matched ext4 and tmpfs with both the same SDK workload and unchanged SQLite FULL sync calls. The earlier two-CPU qualification measured 9.10–9.12 stack CPU-ms per echo, of which Frontend contributed 2.60 ms, Matching 1.48 ms, and History 5.01–5.03 ms. The kernel diagnostic observed concurrent wall intervals and lock attempts. The independent data-sync replay reached 976 synthetic echoes/s in its best cell and spent 0.330 CPU-ms on its subset of durable writes alone. [Capacity and process CPU](low-end-sqlite-capacity-20261210.md) · [Kernel timing](sqlite-contention-20261210.md) · [Durable I/O replay](https://github.com/auenkr/cadence-rust/blob/c132622ee/memory/evidence/durable-io-20261211.md)

## Method

Each workload uses an unpaced closed loop at concurrency 128 and non-sticky workers. Echo uses 6,000 measured and 200 warmup workflows per cell. Ten activities uses 1,800 measured and 100 warmup workflows per cell. The two fresh-store orders are ext4 → tmpfs and tmpfs → ext4 on the same runner. Container CPU sets and live binary hashes are checked on both sides of every measured interval. The SDK and sampler run on logical CPUs outside the stack set. Client CPU headroom is measured at the delivered rates. The target itself would have needed roughly 6.3 SDK cores at the old echo cost, so the hosted driver's two cores do not qualify load generation at 3,899/s.

Both stores use the same container paths and Go migrations. Live executable hashes are checked through `/proc/<pid>/exe`. FULL evidence is the bundled SQLite compile option and the stock constructors' omission of any overriding synchronous setting. The diagnostic also counts successful live sync syscalls. After each primary cell a sampled completed workflow is read through the CLI, all four server containers receive SIGKILL, then the same database inodes are reopened and the same history is read again. That check covers acknowledged history through a same-mount process crash. The underlying virtual device and the tmpfs mount survive that crash.

The four service memory caps total 896 MiB with zero cgroup swap. The diagnostic's 256 MiB mount caps transient WAL, database files and mapped shared memory that might be charged outside those service groups. Evidence records lifetime per-cgroup peaks, a same-snapshot stack peak, mount allocation and an upper bound adding stack memory and mount pages that can double-count some tmpfs pages. A supplemental estimate subtracts cgroup shmem before adding mount usage. This estimate can omit unrelated shmem. The scheduler and syscall profile runs in separate cells. Aggregate syscall wall intervals can overlap across threads and are not an additive throughput model. Time scheduled off CPU during a syscall includes sleeping and waiting to be scheduled. Futex waits include runtime parking and other callers as well as contended mutexes. [Harness](../../evals/benchmark/sqlite-media/) · [Workflow](../../.github/workflows/sqlite-media-wait.yml)

## Hosted checkpoints

| Run | Head | Disposition |
| --- | --- | --- |
| [48639438591](https://github.com/auenkr/cadence-rust/actions/runs/48639438591) | `52a4dd0e1d36a4a3ff4c464a04058b6751544168` | Build failed before measurement because the submodule's Git directory pointer was invalid in the Go container build context. |
| [48640165518](https://github.com/auenkr/cadence-rust/actions/runs/48640165518) | `ba62dda9bcc13422e9fcafeceebdd2ffbdb21d46` | Superseded before measurement. |
| [48640405214](https://github.com/auenkr/cadence-rust/actions/runs/48640405214) | `e633f593b4c64e52e98b5f9b4df5eaf9b27c18cc` | Superseded before measurement when the exact-tree release control became available for reuse. |
| [48640697536](https://github.com/auenkr/cadence-rust/actions/runs/48640697536) | `ae6f3257d315b9e89a345e5c63dabaa18abaabf8` | Build and paired job passed. The run failed because the two completed echo diagnostic cells could not upload a root-owned perf capture. |
| [48641911016](https://github.com/auenkr/cadence-rust/actions/runs/48641911016) | `526b6be923ec3b6e401a72ae48cb26a69bc7fa5a` | Paired job passed with middle-half rates, block counters, and recovered activity counts. Diagnostic upload hit the same error. Overall run marked cancelled when the corrected replay started, after the paired artifact was published. |
| [48642449802](https://github.com/auenkr/cadence-rust/actions/runs/48642449802) | `e036036a8d619d69116aaf7a2614579048b9a517` | Success. Third primary replay and on-CPU profiles passed and published raw evidence. Ubuntu's bpftrace rejected two map aggregation types in the profile job, resolved by the subsequent syscall-only run. |
| [48645389117](https://github.com/auenkr/cadence-rust/actions/runs/48645389117) | `894dddcdd712b77e4dbc0e6855c9d39c7fdd9067` | Successful syscall-only replay with corrected counter types and the same runtime. |

The exact Rust source tree is `cfe29815aab3dab05b81c2a77f2b0819e584e8b6`. It matches the release control built at `bb2d5c49caebc2828e37eb9ad77b74f5e62e8370`, including the Go and Go-overlay build inputs. Actions independently checks the source trees and verifies the pinned ZIP SHA-256 `2a6c0ef7a30c4167a29ee2ff75bcc1e59cc994219cf78fa442142fd29e35eff4` before using its ELFs. Both media use the same packaged image and the same separately built SDK driver. [Release control build job and archive](https://github.com/auenkr/cadence-rust/actions/runs/48615389216/artifacts/16445805155)

Replay with `gh workflow run sqlite-media-wait.yml --ref t3/sqlite-media-wait-experiment -f binary_run=48640697536` while the packaged runtime artifact remains available. Use `-f mode=waits` for the syscall-only comparison. Without the artifact input the workflow reconstructs the runtime from the pinned release control. Use `-f fresh_runtime=true` after the release control archive expires to rebuild the stock tree on Actions. [Immutable runtime archive](https://github.com/auenkr/cadence-rust/actions/runs/48640697536/artifacts/16451309840)

## Primary results on the Xeon 8573C runner

The paired measurement job in run 48640697536 exited zero. All 31,200 measured SDK workflows completed without errors. Each of eight recovery checks reopened the same workflow and visibility inodes after SIGKILL and retrieved the same completed history. Stack and SDK CPU sets were 0–1 and 2–3. Container memory caps and cgroup sandboxes were equal in both arms. The SDK consumed 9.2–14.9% of its CPU set at the delivered rates. The downloaded archive matched registered SHA-256 `d0b4d637fa29079d6edae936208b78d8b396ddeb44648440d02821c89c604dc5`. [Paired job archive](https://github.com/auenkr/cadence-rust/actions/runs/48640697536/artifacts/16453629805) · [Retained raw evidence](sqlite-media-wait-20261211/48640697536/paired-raw.zip) · [Summary](sqlite-media-wait-20261211/48640697536/summary.json)

| Workload | Pair | ext4 → tmpfs workflows/s | Stack CPU-ms/flow | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Echo | 1 | 103.0 → 169.6 | 14.14 → 11.46 | 1,740 → 1,255 | 1,832 → 1,294 |
| Echo | 2 | 104.4 → 168.6 | 14.03 → 11.51 | 2,230 → 1,071 | 2,621 → 1,114 |
| Ten activities | 1 | 22.81 → 33.57 | 63.49 → 57.76 | 7,955 → 6,291 | 8,656 → 7,483 |
| Ten activities | 2 | 22.70 → 33.78 | 62.94 → 57.66 | 7,733 → 5,821 | 8,569 → 6,071 |

Echo gained 61.6–64.6% throughput, and ten activities gained 47.2–48.8%. Echo CPU fell 18.0–18.9%, and ten-activity CPU fell 8.4–9.0%. Echo tmpfs kept 1.94 stack cores busy on average. The two-core ceiling at its measured cost is 174–175 workflows/s, close to the observed 169–170/s and about 4.5% of the target. The faster filesystem changes VFS and kernel work in addition to wait. The 61.6–64.6% throughput gain cannot be assigned entirely to physical device wait.

The ext4 mount was `/dev/sda1` with `journal_async_commit,nobarrier,commit=30,data=writeback`. The virtual device's physical persistence behavior is unknown. The tmpfs mount used `noswap,size=262144k`. Mount allocation peaked at 91.5 MiB for echo and 111.8 MiB for ten activities. The highest same-snapshot stack memory on tmpfs was 383.7 MiB. The conservative stack-plus-mount upper bound reached 493.5 MiB. The cgroup-shmem-adjusted estimate was 384.0 MiB at its peak. The physical memory envelope combines the 896 MiB service caps with up to 256 MiB of separate mount allocation. [Mount options and host memory](sqlite-media-wait-20261211/48640697536/conditions.json)

The service process hashes before and after measurement and after restart matched the package across all cells. The SDK executable was hashed live as well.

| Executable | SHA-256 |
| --- | --- |
| Frontend and Matching | `bb3d040a9bcfa092c55f60629b8f8002f441fd91cdde85ae0698c4863b0562aa` |
| History | `a59248a81692d4b3a1d8b9619e9e6d40eacfc99ec05b7fc3c80ae40e9584d962` |
| Worker | `f36250ef188ca6b120417406befea0dfefed38a7086cafafaa8379c466c3a11a` |
| Go SDK driver | `e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970` |

## Independent replication on the EPYC 7763 runner

The paired measurement job in run 48641911016 exited zero and completed a second 31,200 measured SDK workflows with no errors, the same binary hashes, and identical before/after crash histories with one or ten `ActivityTaskCompleted` events as appropriate. The SDK consumed at most 17.8% of its two CPU set. The downloaded archive matched registered SHA-256 `4ed83f6880afb9cea50253001b774c71ad981abc9eea1f2cda9fb7178bb11029`. [Paired job archive](https://github.com/auenkr/cadence-rust/actions/runs/48641911016/artifacts/16455580449) · [Retained raw evidence](sqlite-media-wait-20261211/48641911016/paired-raw.zip) · [Summary](sqlite-media-wait-20261211/48641911016/summary.json)

| Workload | Pair | ext4 → tmpfs workflows/s | Middle-half workflows/s | Stack CPU-ms/flow | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Echo | 1 | 109.4 → 147.7 | 110.7 → 145.5 | 15.42 → 13.14 | 1,678 → 1,479 | 1,771 → 1,531 |
| Echo | 2 | 109.1 → 150.4 | 109.2 → 150.7 | 15.72 → 12.95 | 1,944 → 1,563 | 1,991 → 1,608 |
| Ten activities | 1 | 23.73 → 26.51 | 23.36 → 26.32 | 71.24 → 73.70 | 7,498 → 7,498 | 8,476 → 7,926 |
| Ten activities | 2 | 23.71 → 28.46 | 23.46 → 30.24 | 71.54 → 68.44 | 7,133 → 7,302 | 7,896 → 8,330 |

Echo gained 34.9–37.8% throughput on this runner and ten activities gained 11.7–20.0%. Ten-activity p99 and CPU changed direction between pairs. The diagnostic echo still needed 25.2–25.6 times the target CPU budget and averaged about 1.94–1.95 stack cores. The SDK echo cost extrapolates to 8.76–8.84 client cores at target, versus 6.00–6.09 using the Xeon diagnostic cost. Matching CPU per ten-activity workflow increased again, from 16.71–17.06 ms to 23.42–23.68 ms.

The ext4 and tmpfs mount options matched the first runner. On the whole `sda` block device each disk-backed interval saw approximately 230,000–271,000 completed writes and zero additional flush requests. Those counters cover the guest-visible device and can include unrelated traffic. They leave physical-media and power-loss guarantees outside the experiment. The reduction therefore measures the effect of substituting this storage substrate under unchanged application sync calls. [Mount and cgroup conditions](sqlite-media-wait-20261211/48641911016/conditions.json) · [Raw block snapshots in paired archive](sqlite-media-wait-20261211/48641911016/paired-raw.zip)

## Final replication on the Xeon 6975P-C runner

The paired measurement job in run 48642449802 completed another 31,200 successful SDK workflows with zero errors and verified recovery and identical executable hashes in every cell. The SDK used at most 21.3% of its two CPU set. This runner used `/dev/mapper/cow-root` with the same ext4 options. The tmpfs mount peaked at 111.1 MiB, and the conservative simultaneous stack-plus-mount bound peaked at 523.8 MiB. The downloaded archive matched registered SHA-256 `e519f77032df10c1bbfbafa26de5e6a9ad4ed580f9ca4ae5c62edc3876de4a6f`. [Paired job archive](https://github.com/auenkr/cadence-rust/actions/runs/48642449802/artifacts/16456736983) · [Raw evidence](sqlite-media-wait-20261211/48642449802/paired-raw.zip) · [Summary](sqlite-media-wait-20261211/48642449802/summary.json)

| Workload | Pair | ext4 → tmpfs workflows/s | Middle-half workflows/s | Stack CPU-ms/flow | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Echo | 1 | 197.0 → 252.7 | 194.4 → 247.5 | 8.51 → 7.33 | 1,099 → 724 | 1,270 → 771 |
| Echo | 2 | 195.6 → 256.6 | 194.5 → 254.9 | 8.48 → 7.24 | 907 → 690 | 949 → 719 |
| Ten activities | 1 | 42.65 → 55.22 | 43.74 → 57.37 | 39.35 → 33.55 | 3,882 → 3,124 | 4,161 → 3,271 |
| Ten activities | 2 | 42.50 → 54.95 | 42.84 → 57.57 | 39.28 → 33.62 | 4,006 → 3,223 | 4,262 → 3,303 |

Echo improved 28.3–31.2%, and ten activities improved 29.3–29.5%. On this runner Matching CPU per ten-activity workflow fell from 10.02–10.10 to 9.54–9.56 ms. The opposite direction on the two older runners shows that the Matching response is runner-dependent. The best echo arm kept 1.86 of two server cores busy and would reach 276/s if it filled both cores at its observed CPU cost.

## On-CPU diagnostic

An independent EPYC 9V45 runner recorded software CPU-clock samples at 97 Hz from the verified executables for 6,000 successful echoes per medium. The perf probe reported individual thread attachment warnings. In tmpfs it represented 92.8% of History, 97.4% of Frontend and 94.6% of Matching cgroup CPU by summed sample periods. In ext4, History coverage was only 5.8%, so its perf proportions cannot estimate a paired History CPU difference. The ext4 Frontend and Matching coverage was 96.5% and 94.3%, respectively. The downloaded diagnostic archive matched registered SHA-256 `cf227121a09cffc40374e508823fb86f6132bf8b674f96d606e001e4f3fe4899`. [Profile archive](https://github.com/auenkr/cadence-rust/actions/runs/48642449802/artifacts/16456256638) · [Raw stacks and evidence](sqlite-media-wait-20261211/48642449802/profile-raw.zip) · [CPU reduction](sqlite-media-wait-20261211/48642449802/profile-reduction.json)

| Named frames in tmpfs samples | Stack share | History share | Frontend share | Matching share |
| --- | ---: | ---: | ---: | ---: |
| SQLite VM, B-tree, pager or WAL | 6.24% | 8.99% | 4.79% | 1.55% |
| VFS or syscall sync | 0.10% | 0.21% | 0.00% | 0.00% |
| HTTP/2, Hyper or tonic | 13.41% | 11.89% | 11.60% | 20.00% |
| Scheduler or mutex | 14.95% | 17.45% | 9.79% | 16.37% |

Each category counts a sample weight once if any frame matches. Categories overlap, and some truncated stacks have no named SQLite frame even when storage work is active. In tmpfs about 1.11 sampled CPU-ms per echo carried HTTP/2 frames and about 1.24 carried scheduler or mutex frames. These are attribution estimates. They include nested work and cannot be read as removable CPU. The earlier typed dispatch A/B supplies the separate causal evidence. The CPU profiles exclude time asleep and the independent syscall diagnostic measures elapsed and off-CPU intervals.

## Syscall and off-CPU diagnostic

The separate syscall-only run used an Intel Xeon 6975P-C standard runner and completed 6,000 echoes per medium, all successful. The observer attached syscall entry/exit and scheduler-switch tracepoints to the live process IDs recorded by the harness. It counted the time between syscall entry and exit, and accumulated the parts of that time when the calling thread was scheduled away. Subtracting the second interval from the first approximates on-CPU syscall time. The two elapsed intervals can include scheduler delay as well as device or mutex waits. The artifact verified against registered SHA-256 `eb812b3365e6a7ccaa9f2ad9bbd8d61d2a6b840e2a8fa0ddddda180284585f21`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48645389117/artifacts/16454683520) · [Raw evidence](sqlite-media-wait-20261211/48645389117/waits-raw.zip) · [Syscall reduction](sqlite-media-wait-20261211/48645389117/waits-reduction.json)

| History per successful echo | ext4 | tmpfs |
| --- | ---: | ---: |
| Successful sync calls | 14.383 | 14.338 |
| Sync elapsed ms | 2.8570 | 0.00875 |
| Sync off-CPU ms | 2.5450 | 0.000014 |
| Sync on-CPU ms | 0.3120 | 0.00874 |
| Futex wait calls | 41.39 | 31.74 |
| Futex wait off-CPU ms | 325.59 | 261.38 |
| Futex wait on-CPU ms | 0.160 | 0.222 |

The total across services was 14.64 versus 15.01 sync calls per completion, all successful. The negligible shift in History call count confirms that the faster medium retained the sync calls. The duration reduction was concentrated off CPU, with about 0.303 fewer on-CPU sync ms per echo in History. History's accounting also showed 0.497 fewer cgroup system CPU-ms per echo, consistent with a smaller syscall contribution and other filesystem or scheduling changes. Futex intervals include concurrent thread parking and unrelated waits, so they cannot be summed into workflow latency or attributed to the SQLite connection mutex. The earlier instrumented build measured that mutex directly. [SQLite mutex timing](sqlite-contention-20261210.md)

## Decision

The diagnostic removes the ext4/device path from commits, yet the remaining echo consumes 14.1–25.6 times the entire CPU budget. Reaching 3,899/s would require cutting roughly 92.9–96.1% of the remaining stack CPU. Even with all History process CPU removed, Frontend, Matching and Worker would still consume 3.71–6.60 ms per echo, 7.2–12.9 times the target budget. That calculation includes any SQLite work in the remaining roles. The opposing changes in Matching CPU on ten activities show the need to measure the entire execution path when removing work from a single stage.

The strongest measured removable class is repeated inter-service work. The previous co-located History experiment removed about 1.60–2.40 stack CPU-ms per durable echo, including about 1.05 ms of reduced HTTP/2 sample weight in its diagnostic. The metadata-safe equivalent still needs its own qualification. The prior Frontend-to-Matching poll-only experiment removed about 0.55–0.66 stack CPU-ms per echo. These effects are from separate comparisons and may overlap. Neither implies that the remaining CPU is all transport. [History dispatch experiment](https://github.com/auenkr/cadence-rust/blob/33985424d/memory/evidence/frontend-history-colocation-20261210.md) · [Matching poll experiment](frontend-matching-local-poll-20261210.md)

The next structural experiment should count each workflow transition across the local Frontend, Matching and History path, then compare a single admitted owner-side work item with the existing sequence of transport, queue and scheduler handoffs. Start with the repeated decision-complete → committed transfer task → Matching offer → decision-start path. Use the preexisting durable transfer row and queue read-level/fence as the source of truth. A local post-commit handoff can carry the committed task identity, avoid rematerialization only when the owning shard can certify that row and position, and fall back to the normal reader on gaps, backpressure, unknown commit outcome or ownership churn. Compare exact SDK histories, task IDs, acknowledgment and retry outcomes. Inject a crash after commit before notification and after dispatch before acknowledgment. Keep remote Go peer routing, admission, deadline and error behavior in the comparison. Count transport submissions, durable reads, wakeups and CPU per successful transition in both workload shapes before pursuing another SQLite statement or compiler change.
