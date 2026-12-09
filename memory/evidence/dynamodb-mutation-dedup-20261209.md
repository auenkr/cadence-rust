# DynamoDB workflow update receipts

Branch `t3/dynamodb-mutation-dedup` starts at
`origin/t3/native-dynamodb-topology` commit
`31154ae6d43768c99e02214b6893ab34092215aa`. Cherry-pick
`d4efad2f9ff0130a52fdf9987c385801e8906113` and
`b36c5cb00637f3945bdbd4717126ab3df11ad87a` in that order.
An integration preview against topology head
`d44d7dce84e03e7111842b2ec81191edb9494f02` found one import conflict in
`dynamodb_local.rs`. Keep `std::sync::atomic::{AtomicBool, Ordering}`,
`std::sync::Arc`, and `std::time::Duration` in the merged import.

The Rust History callers allocate a UUID per logical update. The NDC retry loop
keeps that UUID and its allocated task IDs while refreshing the ownership range
and timestamp. DynamoDB writes the `v2#update#<uuid>` receipt in the same
transaction as mutable state and task publication. The receipt stores the
digest of the update payload. Range and timestamp describe the attempt and are
excluded from the digest. The store still checks current ownership and fences
publication on the requested range. Reuse of a committed ID with a different
payload fails.

Existing workflow rows, staged chunks and task batches keep their formats.
The updated store ignores v1 update receipts because those rows cannot
distinguish a logical retry from a new equal-payload mutation. An upgrade
therefore needs a quiesced History cutover with ambiguous old-writer outcomes
resolved first. Update IDs live in the caller's retry context. A new process
that rebuilds an operation has no prior ID to recover. A rollback to an old
writer also reintroduces v1 matching. The SDK and Go wire formats are unaffected.

## Related receipt paths

- A normal create carries a fresh run ID, so distinct runs produce different
  v1 keys. A direct create that reuses an identical run ID and payload after
  deleting both the concrete run and the current pointer can still encounter
  the old v1 receipt. This is separate from a normal SDK start with a newly
  allocated run ID.
- Conflict resolution has the same structural risk for a valid reset without a
  new run. An `UpdateCurrent` reset can keep NextEventID and alter snapshot data
  while the same run stays current. If A and B preserve NextEventID and target
  the same current run, a third reset with A's exact payload can hit A's v1
  receipt and leave B applied. This finding is from the planner and conditions.
  Conflict resolution keeps its existing v1 behavior in this change.

## Hosted validation

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust \
  --ref t3/dynamodb-mutation-dedup -f package=cadence-persistence \
  -f dynamodb_local=true -f clean_target=true
```

The live fixture exercises equal-NextEventID and equal-timestamp A/B/A writes,
a replay of the first A between B and the third write, rejection of changed
payload under a committed ID, and a pre-existing exact v1 update receipt.
An AWS SDK interceptor drops a successful publication response and the
immediate receipt read. The caller observes an error after the real commit.
The same ID is fenced under its old range, then succeeds under the new range
and refreshed timestamp. The fixture verifies one buffered event, one visible
transfer task and one physical task batch.

| Run | Exact head | Conclusion |
| --- | --- | --- |
| [Formatting preflight](https://github.com/auenkr/cadence-rust/actions/runs/48218115659) | `d4efad2f9ff0130a52fdf9987c385801e8906113` | Formatting failed before build. The next commit applies the CI formatter output. |
| [Clean persistence and DynamoDB Local](https://github.com/auenkr/cadence-rust/actions/runs/48218249601) | `b36c5cb00637f3945bdbd4717126ab3df11ad87a` | Success. Formatting, Clippy, crate tests and both live DynamoDB phases passed. Build, write and read exited 0. Rust test binary SHA256 `463d644a7558112f4f39e06468c055a4ffc6e4a3252ef392acd636a40c05e784`. |
