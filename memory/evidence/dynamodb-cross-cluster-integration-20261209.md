# DynamoDB cross-cluster History index follow-up

Branch `t3/dynamodb-cross-cluster-integration` starts from
`20526378fb95c2f103e9e6bf55c7a9e6f83e3ffd` and adds the five incremental
commits from `f682c4cab` through `8e6e4929` on
`t3/history-cross-cluster-queue-index`. The integration kept both the
cross-cluster and Matching catalog restart fixtures, including the base
fixture's atomic imports. The ordinary History index still uses the same
pending, owner and acknowledgement keys and the shard-fenced publication
path. The cross-cluster index shares reservation, ordered reads and
acknowledgement helpers with it. The diff from the base is confined to
DynamoDB History queue persistence, its restart fixture and evidence.
The base head passed the [SDK restart](https://github.com/auenkr/cadence-rust/actions/runs/48227317293)
and [planned failover](https://github.com/auenkr/cadence-rust/actions/runs/48227296782)
before this follow-up.

The merge into `master` matches tested commit
`b2364d5b1336e4bd4079284a46a9de634fb2d997` across the tree outside `memory/`,
as verified with `git diff --exit-code` against the staged merge tree.

## Hosted validation

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust --ref t3/dynamodb-cross-cluster-integration -f clean_target=true -f dynamodb_local=true
gh workflow run dynamodb-failover.yml --repo auenkr/cadence-rust --ref t3/dynamodb-cross-cluster-integration
```

| Run | Exact head | Conclusion |
| --- | --- | --- |
| [Fresh workspace and DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/48229551543) | `b2364d5b1336e4bd4079284a46a9de634fb2d997` | Success. Formatting, uncached workspace Clippy, workspace tests, both DynamoDB restart fixtures and the remaining compatibility checks passed. |
| [Native DynamoDB planned failover](https://github.com/auenkr/cadence-rust/actions/runs/48229551693) | `b2364d5b1336e4bd4079284a46a9de634fb2d997` | Success. All 48 checks passed. |

The restart fixture directly exercises the cross-cluster persistence API.
It imports retained batches for two targets with overlapping task IDs and
1,024 pre-existing acknowledgements. After a database restart it checks
ordered bounded reads without decoding the old batch, recovery of a stale
reservation, replay after acknowledgement, conflicting replay, and target
and shard isolation. [Worker fixture and prior validation](history-dynamodb-cross-cluster-index-20261209.md).

| Restart test binary | SHA256 | Write / read |
| --- | --- | --- |
| `dynamodb_local` | `33053fbfd150d0773229168cca558010be23cb8a682c09cf473febdcf6070a09` | 25.67 s / 60.81 s |
| `cadence_persistence` staging recovery | `9dda8d2a0715744ca53ba4d3e16dc47b2ebba1eb48a1be9a55ffbab1fac80366` | 0.35 s / 32.53 s |

All six build, write and read exit codes were 0.

The live gate uses two healthy Rust clusters backed by separate native
tables in DynamoDB Local. It registers a global domain with one active
cluster, replicates a parked SDK run, switches the active cluster, and
completes that original run through the destination SDK. This exercises
domain and history replication and the ordinary History queue path. The
gate issues no standalone cross-cluster task writes, polls or
acknowledgements. The before, after and final DynamoDB snapshots contained
ordinary History index rows and zero `history-cross-*` rows on both
clusters. Both Go and Rust History handlers
mark `GetCrossClusterTasks` and `RespondCrossClusterTasksCompleted` as
deprecated. Managed AWS DynamoDB, unplanned failover and the active-active
cross-cluster task lifecycle through running services remain unverified.

The destination completed SDK run `54e4ac0c-e528-456f-9d9c-49826581be08`
at failover version 10. All eight process hashes matched their fresh
builds. The gate exit code was 0.

| Binary | SHA256 |
| --- | --- |
| `cadence-server` (Frontend and Matching) | `43854680eb1c53f571de025c03581afc7d426421a22fb48f6e918ebebb30a518` |
| `cadence-history` | `e9d1d8211e051b9ec2b25599b80f2c405e21365f7816fd057736ef8b4371bdc7` |
| `cadence-worker` | `07281673984a6e030cd2e28b7632e223f852c478647495034e69814ce1ce6fc2` |

## Rollout on populated tables

Drain legacy processes that write or acknowledge cross-cluster tasks
before any upgraded History process performs a cross-cluster task read
or write on a shard. The first indexed read or write imports that shard's
retained batches for every target and publishes the activation marker only
if the legacy revision matches. Existing acknowledgements apply during
import. Acknowledgements written before activation also carry forward.
Keep all History writers on the upgraded code after activation. A pre-index
process would miss new indexed tasks and could write legacy batches after
the activation marker.
Retain the legacy batches and committed payload chunks. The base
candidate's separate ordinary History index and Matching catalog rollout
requirements still apply. [Base rollout](dynamodb-large-record-integration-20261209.md).
