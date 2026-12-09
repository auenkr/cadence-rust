# Active-active child failover, December 9

Work is on `t3/active-child-failover-simulation`. The branch applies the checkpoint through `672f5f282e05a773c991d9fb089bf120d169f566` as linear commits on the prepared base. The Preparing and semaphore evidence is in [the checkpoint record](resync-live-gates-20261209.md).

## Artifact finding

The [previous mixed run](https://github.com/auenkr/cadence-rust/actions/runs/48193060093) created Rust replacement run `e8bc233f-eec7-489b-8559-05b3a27691ec` for `aa-stale-branch-running-child-0` at 00:24:37.795 UTC. At 00:24:38.526 Go on cluster0 applied its version-2 `WorkflowExecutionStarted` and logged `attributes.activecluster-sel-policy-nil:true`. Go resolved the new run to the domain default, cluster0/version 10, at 00:24:38.537. The same run was receiving decisions on cluster0 less than a second later, after having received its first decision from Go Matching on cluster1. The other three replacement run start events also lacked the policy. This is direct evidence of the start-history compatibility defect and the resulting assignment of the new runs to the wrong cluster on the Go peer.

Go constructs the start event with the policy before applying it to mutable state. The live Rust start path copied the request policy to mutable state but omitted it from the event. `650f90f432b6f4d4a7052f7ea879e3b6474cf27f` adds the field and a test that reads the persisted start event of a child. The normal decision and queue paths are unchanged by this fix. Whether it resolves both parent closures, the old-child completion retries and NDC warnings is pending live evidence. [Pinned Go event builder](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/service/history/execution/history_builder.go#L111)

The [pinned Go baseline](https://github.com/auenkr/cadence-rust/actions/runs/48197107833) passed in 218.05s. Cluster1 started replacement `067701f2-77f3-4492-b41b-225ac0184e10` at 00:47:12.561 UTC. On cluster0 its version-2 start event logged `attributes.activecluster-sel-policy-nil:false` at 00:47:16.351 and resolved to cluster1/version 2 at 00:47:16.359. The cluster1 worker logged stale-parent completion at 139.5s and adoption-parent completion at 173.8s. The simulator verified the failover decision and four child completions for each parent. The Go baseline detected the adoption initiations at 105.6s versus 126.9s in the prior mixed run. Stale replacements started at about 79s in Go and 81s in mixed, before the region0 failover in both runs.

## Reproduction and CI

Dispatch `replication-simulation.yml` with `scenarios=["child_failover_activeactive"]` and either `go_baseline=true` or `mixed_history=true`. Both modes use the same Compose topology and pinned Go source without the Go overlay. The Go baseline uses the pinned all-in-one Go image on both clusters. The mixed topology uses standalone Rust History on cluster1 with its original Go Frontend, Matching and Worker peers. The scenario and dynamic config are hashed and retained with both head SHAs. The upstream Go test executes the original YAML and keeps its 170s, 171s, 172s, 185s and 186s assertions. The 300s test-process timeout covers setup as well as operations.

The mixed gate exports persisted histories to check four version-0 adopted child runs whose parent recorded the same runs at version 2, and four version-2 replacements with their original parent and initiation links. It also checks the inherited region and retains the four replacement log marker requirement. The separate chain-adoption metric measures the existing continued-chain branch. A regular single-run adoption can use the same-request shortcut, so its count is diagnostic for this scenario. [Pinned scenario](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/simulation/replication/testdata/replication_simulation_child_failover_activeactive.yaml)

| Lane | Head SHA | GitHub Actions run | Conclusion |
| --- | --- | --- | --- |
| Pinned Go baseline | `3eba563b470a0c3744cc1b3a2518ac2f80c5bc2e` | [48197107833](https://github.com/auenkr/cadence-rust/actions/runs/48197107833) | Success, both parents and all pinned assertions passed |
| Mixed replay without the policy fix | `3eba563b470a0c3744cc1b3a2518ac2f80c5bc2e` | [48197113148](https://github.com/auenkr/cadence-rust/actions/runs/48197113148) | Cancelled after dispatching the policy fix |
| Clean History CI | `650f90f432b6f4d4a7052f7ea879e3b6474cf27f` | [48197435779](https://github.com/auenkr/cadence-rust/actions/runs/48197435779) | Failed formatting, applied CI's diff in the next commit |
| Clean History CI | `8db90ef76990d2eeb6e5de4ee5bc0fbf30b7df77` | [48197795587](https://github.com/auenkr/cadence-rust/actions/runs/48197795587) | Success, 1,002 History tests including the new regression |
| First mixed simulation dispatch with the policy fix | `8db90ef76990d2eeb6e5de4ee5bc0fbf30b7df77` | [48197797955](https://github.com/auenkr/cadence-rust/actions/runs/48197797955) | Queued without jobs, superseded by 48198474859 |
| Mixed simulation with policy fix and lineage checks | `11cf5dc73093a031826756356171d844642764a3` | [48198474859](https://github.com/auenkr/cadence-rust/actions/runs/48198474859) | Pending, same code as clean History and workspace CI |
| Fresh workspace CI | `8db90ef76990d2eeb6e5de4ee5bc0fbf30b7df77` | [48197891174](https://github.com/auenkr/cadence-rust/actions/runs/48197891174) | Pending |

The baseline artifact identifies Go `1942827eba428917911824b8b701d0ff9861fb73`, scenario SHA256 `9c93c614b30e096f0a5e2ddd9880eb551b366816b7e882a46fefcfa843535aa5` and dynamic config SHA256 `02557951a49a11cd93b8096ba6093f71322375ac50ad8de8dea105a748e8a67b`.
