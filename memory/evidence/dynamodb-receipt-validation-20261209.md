# DynamoDB mutation receipt integration

Branch `t3/dynamodb-receipt-validation` combines topology
`2bf8bc2282409538b1748b51c54af54d8fa6b42e` with the following
commits, in cherry-pick order.

| Commit | Change |
| --- | --- |
| `036fa82bd9d7a9dd9067804514ddd85f7f1cca61` | Update receipts, preserving the topology and receipt test imports |
| `8caa424882cbbbebebcbc5ae390466f71f274059` | Hosted formatting for update receipts |
| `9b50c07afeb66fb7fe354e8a35b128b1e92551d6` | Original receipt evidence |
| `6f31cb437f2b3551d6c66994f7610ec14349a397` | Conflict-resolve receipts and live regression |

The topology dependency includes its semaphore waiter pagination fix.
Combined code SHA is `8fb27fc6122f42e502368ae9bfb7f15050d17f01`.

## Conflict reset behavior

The NDC existing-workflow transaction manager can rebuild the current run
and choose `ConflictResolveAsCurrent` with no successor and no current-run
mutation. `WorkflowContext::conflict_resolve_inner` closes the rebuilt state
as a passive snapshot. The persistence builder in `engine_ndc.rs` submits
`UpdateCurrent` with the reset run as the expected current run. The conflict
resolver carries over the stored update condition when it rebuilds state.
The DynamoDB adapter compares the existing run's NextEventID with that
condition and can commit a replacement snapshot whose NextEventID is the
same. A later reset with the same snapshot as an earlier reset therefore has
a valid condition even after an intervening reset changes mutable state.
The regression exercises this persistence contract directly. NDC branch
selection also applies replication version ordering before reaching it.

DynamoDB uses `v2#resolve#<uuid>` for conflict resets and
`v2#update#<uuid>` for updates. The persistence builder allocates one UUID
after task allocation for each conflict resolve. The DynamoDB adapter reuses
that identity through publication attempts and writes the receipt with the
snapshot, current pointer and any task batch in one transaction. The receipt
validates the payload digest. The attempt's timestamp and shard range are
excluded from the digest. Ownership remains checked and fenced on each
attempt. History still calls conflict resolution once, as the Go shard
context does, and uses its existing write-failure path for an unresolved error.

The live write phase covers A/B/A conflict resets with the same condition,
NextEventID and timestamp. It confirms that replaying the first A leaves B
in place, seeds an exact v1 receipt for A, and drops the success response and
immediate receipt read for a new A after DynamoDB commits. After another B
and a range change, it checks that replay is fenced under the old range and
that the same ID under the new range acknowledges A without reapplying it.
The original update fixture also checks a single buffered event and task
batch after a lost commit response.

## Upgrade limits

- Update and reset v1 receipts lack an operation identity. Quiesce History
  writers and resolve ambiguous v1 outcomes from persisted state before
  switching writers. A rollback uses v1 matching again.
- IDs are kept in the in-memory persistence request or retry loop. Rebuilding
  an operation after process loss allocates a new ID. These receipts cover
  retries that retain the request identity.
- Create still uses v1. SDK starts and active resets and continue-as-new
  allocate fresh run IDs. NDC can receive an existing logical run's ID from
  replication. A direct adapter create using an identical request after
  deleting the run and its current pointer in the original shard range can
  acknowledge the old receipt without recreating the run. This case has no
  identified caller intentionally recreating a deleted run ID.

## Hosted validation

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust \
  --ref t3/dynamodb-receipt-validation -f clean_target=true -f dynamodb_local=true

gh workflow run rust-ci.yml --repo auenkr/cadence-rust \
  --ref t3/dynamodb-receipt-validation -f clean_target=true -f dynamodb_local=true \
  -f package=cadence-persistence
```

The earlier dispatches
[48219571592](https://github.com/auenkr/cadence-rust/actions/runs/48219571592)
and [48219782236](https://github.com/auenkr/cadence-rust/actions/runs/48219782236)
were superseded after the topology pagination fix was incorporated. Their
format checks succeeded before cancellation.

| Run | Exact head | Conclusion |
| --- | --- | --- |
| [Fresh persistence and DynamoDB Local](https://github.com/auenkr/cadence-rust/actions/runs/48219899996) | `8fb27fc6122f42e502368ae9bfb7f15050d17f01` | Success. Formatting, Clippy, crate tests and both DynamoDB Local phases passed. Build, write and read exited 0. Test binary SHA256 `00e6321c329bfc33c301eb18ebb061d4c35018d9cd9c29cffdb9006040c68e40`. |
| [Fresh workspace and DynamoDB Local](https://github.com/auenkr/cadence-rust/actions/runs/48219899214) | `8fb27fc6122f42e502368ae9bfb7f15050d17f01` | Success. Formatting, workspace Clippy, workspace tests, both DynamoDB Local phases and cross-backend checks passed. Build, write and read exited 0. Test binary SHA256 `00e6321c329bfc33c301eb18ebb061d4c35018d9cd9c29cffdb9006040c68e40`. |
