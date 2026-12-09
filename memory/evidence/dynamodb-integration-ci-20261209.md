# Native DynamoDB integration validation

Branch `t3/dynamodb-integration-ci` starts at native topology
`d55e7cf2f60212250cb6070fe370413263474c21`, including the SDK harness
correction that waits for closed visibility before checking timer history.
All ten requested commits were absent from the base by ancestry and patch
comparison. They applied in this order without conflicts.

| Source commit | Integration commit | Change |
| --- | --- | --- |
| `036fa82bd` | `9eae42308` | Workflow update receipts |
| `8caa42488` | `49e62ae6f` | Hosted receipt formatting |
| `9b50c07af` | `dc0b9e074` | Update receipt evidence |
| `6f31cb437` | `d2b086e71` | Conflict-resolution receipts |
| `f4d48e951` | `6355a1335` | Combined receipt evidence |
| `7079f9858` | `f9b4223d6` | Receipt workspace validation |
| `b49d742c6` | `89e120e9b` | History deletion recovery on fenced writes |
| `8ea89b2f0` | `473a09564` | Hosted deletion recovery formatting |
| `20cfa0a11` | `a78046082` | History reader fixture token conversion |
| `2cdff98e1` | `fe27fdc0b` | History deletion recovery evidence |

## Reproduce the hosted gates

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust \
  --ref t3/dynamodb-integration-ci -f clean_target=true -f dynamodb_local=true
gh workflow run sqlite-e2e.yml --repo auenkr/cadence-rust \
  --ref t3/dynamodb-integration-ci -f dynamodb_workflow_store=true
```

Both dispatches use standard Ubuntu runners. DynamoDB Local is pinned to
`amazon/dynamodb-local:2.6.1@sha256:1856c05cc66a0e49dc1099e483ad2851477eeebe2135250ac11a1d1227db54b1`.

| Gate | Run | Exact head | Conclusion |
| --- | --- | --- | --- |
| Format, fresh workspace Clippy and tests, DynamoDB Local write/restart/read | [48222881635](https://github.com/auenkr/cadence-rust/actions/runs/48222881635) | `fe27fdc0bcf63fdc8adfd07f8e7b7b8b127b0f04` | Success. Format, Clippy, workspace tests, DynamoDB Local phases and cross-backend checks passed. |
| Fresh native all-Rust SDK and restart | [48222886402](https://github.com/auenkr/cadence-rust/actions/runs/48222886402) | `fe27fdc0bcf63fdc8adfd07f8e7b7b8b127b0f04` | Success. Build, samples and restart exited 0. |

## Workspace and DynamoDB Local evidence

The `dynamodb-local-evidence` artifact records test binary SHA256
`aab193b18c28c3d6d3774b15fc44f99bf74b046eda23a364c3fcf5f4c747f3b8`.
The binary was built under the dedicated runner target
`/home/runner/work/_temp/cargo-target-final`. Build, write and read exited 0.
`dynamodb_local_restart` passed in 10.63 seconds for the write phase and
17.41 seconds for the restart/read phase. The `workspace-format` and
`rust-ci-logs` artifacts record zero exits for formatting, Clippy, workspace
tests and Worker SQL queue checks.

## SDK restart evidence

The `sqlite-e2e-out` artifact reports Go source
`1942827eba428917911824b8b701d0ff9861fb73` and samples
`cc365fe999740e61b1bca45816fedd5b6adaa876`. The activity and timer histories
contain `ActivityTaskCompleted` and `TimerFired`, respectively. The signal
run `59e2fd00-e9da-4ae7-b067-d3416b77fec5` advanced from one completed
decision before restart to two after restart. The before and after database
checkpoints matched at 18 execution, 68 history, 33 Matching and 22 visibility
rows. The SQLite file count was zero.

| Binary | SHA256 |
| --- | --- |
| `cadence-server` | `48eb5f4a2b401133499b8b21bfdb072bd987b32f9853f24feb1ab0cda556bd0c` |
| `cadence-history` | `1de2927c0ab20e597f0b9c550dffeb7c1f534cd0286b0efc28f090667d1f25f8` |
| `cadence-worker` | `29f549b634a89c50ca059ba954795acea319af2d9e0676157adb8e63b4d1f828` |

## Test scope

- The persistence write phase covers logical update and conflict-resolution
  receipt identity, equal-payload A/B/A sequences, loss of a successful commit
  response, legacy receipts and stale shard ownership. The update fixture
  verifies one buffered event, transfer task and physical task batch.
  [Receipt evidence](dynamodb-receipt-validation-20261209.md)
- The write phase also persists a History branch deletion intent. The read
  phase resumes after the database restart through a fork and append on the
  surviving branch. The fixture checks the transaction work bound, inherited
  events and eventual removal of shared nodes.
  [History recovery evidence](dynamodb-history-delete-recovery.md)
- The SDK gate runs the pinned Go SDK samples against Rust Frontend, Matching,
  History and Worker. It checks activities, fired timers, child workflows and
  signals, then follows the same execution by run ID through an SDK worker,
  database and service restart. It also checks DynamoDB row counts and the
  absence of SQLite files.
  [Topology evidence](../dynamodb-workflow-topology-20261209.md)
- The prior MongoDB control passed on harness commit
  `8d03ad5ee5f0ca5ba7485e0838c35edb0cf959bb`.
  [48221391411](https://github.com/auenkr/cadence-rust/actions/runs/48221391411)

## Upgrade and operational limits

- Quiesce History writers and reconcile ambiguous v1 update and conflict
  results from persisted state before switching writers. A rollback restores
  v1 matching. Existing workflow rows and task batches retain their formats.
- Mutation IDs live in the persistence request and its retry context.
  Reconstructing a request after process loss allocates a new ID. Create
  retains v1 receipts. A direct create that reuses an identical run ID
  and payload after deleting the run and current pointer in the same shard
  range can acknowledge a terminal receipt without creating a run.
- Fenced History writes may return `ServiceBusy` until pending deletion
  completes. A helper removes up to 99 eligible nodes per transaction and
  reads the affected tree's catalog. Pending deletion progresses on
  explicit deletion or subsequent fenced writes.
- Native deployments use standalone `cadence-history`. The gates use
  DynamoDB Local in a single cluster. Managed AWS IAM, TTL setup, multi-cluster
  failover and production-scale behavior still need qualification. The
  async-workflow queue remains unsupported in this topology.
- History task query and publication bounds, Matching metadata scans, large
  single-item records and staging reclamation are open work. Their parallel
  development branches are outside this checkpoint. Committed chunk sets,
  receipts and task completion rows also need a safe reclamation policy.
