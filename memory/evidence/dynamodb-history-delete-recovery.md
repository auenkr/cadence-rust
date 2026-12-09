# DynamoDB History branch deletion recovery

The fix uses topology snapshot `31154ae6d43768c99e02214b6893ab34092215aa`.
Its History event store and DynamoDB Local fixture match native store
checkpoint `ac0dab61efc21645b4bf6e16de8d51be6a8b01b5`. The cherry-pick
commits, in order, are `b49d742c63277cc698946b02eee3ebe7daeb324e`
(recovery and regression), `8ea89b2f0b9faa7c95f179c2d6d5fc5b6f504066`
(hosted formatting), and `20cfa0a11ec01f8f35bd08114452f681529d3772`
(test token conversion).

A fenced append or fork reads the pending intent and helps its recorded
generation. Each write attempt may remove one transaction of up to 99 node
rows. If more nodes remain, the tree stays fenced and the operation returns
`ServiceBusy`. Later writes resume from the remaining nodes. A helper uses the
same branch catalog, ancestor cutoffs, generation checks and atomic tombstone
as an explicit deletion. Recovery reads the affected tree's branch catalog
to compute the cutoffs. The original write remains fenced on retry.

The DynamoDB Local fixture writes 100 eligible root nodes and commits a
deletion intent in the first process. After the database restarts, a new
process sends only writes to the surviving branch. The first fork reports
`ServiceBusy` with the branch catalog still fenced. Concurrent append and fork
then succeed. The reader walks the new fork's inherited ranges and decodes the
shared root event and both surviving events. A subsequent explicit deletion of
the remaining branches checks reclamation of the shared range.

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust \
  --ref t3/dynamodb-history-crash-recovery -f package=cadence-persistence \
  -f clean_target=true -f dynamodb_local=true
```

The combined topology gate uses the same dispatch with the integrated branch
ref and no `package` input. Its evidence should record the integrated head and
applied cherry-pick SHAs alongside the fresh workspace and restart results.

| Run | Exact head | Result |
| --- | --- | --- |
| [Formatting preflight](https://github.com/auenkr/cadence-rust/actions/runs/48218114732) | `b49d742c63277cc698946b02eee3ebe7daeb324e` | Formatting rejected one call layout. Clippy and tests were skipped. |
| [Clippy preflight](https://github.com/auenkr/cadence-rust/actions/runs/48218244803) | `8ea89b2f0b9faa7c95f179c2d6d5fc5b6f504066` | Formatting passed. Clippy rejected the regression fixture's use of persistence ranges in the API branch token. |
| [Focused clean persistence and DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/48219049710) | `20cfa0a11ec01f8f35bd08114452f681529d3772` | Success. Formatting, Clippy, crate tests and DynamoDB Local passed. Build, write and read exited 0. Rust test binary SHA256 `ecda011535a8d9946218e26a4055f4e05b0d0757dd8710b6bb57519fb0e769b2`. |

The gate used
`amazon/dynamodb-local:2.6.1@sha256:1856c05cc66a0e49dc1099e483ad2851477eeebe2135250ac11a1d1227db54b1`.

## Remaining DynamoDB qualification

- History task paging and publication conflict checks currently read and
  decode lifetime batch partitions. Publication compares a shared revision
  to serialize those checks. Cross-cluster tasks use the same pattern.
  Bounded ordered task reads and transactional key-level uniqueness still
  need qualification. See `dynamodb/executions.rs` and
  `dynamodb/executions/queues.rs`.
- `dynamodb/publish.rs` reaps stale staging and abandoned chunk sets.
  Committed chunk sets, write receipts and task completion rows need a
  reclamation policy that preserves live pointers and replay safety.
- Single-item data remains subject to DynamoDB's 400 KiB item ceiling. The
  staged History event path covers large event nodes. Matching's
  `checked_blob` deliberately caps single-item blobs at a lower threshold.
  Dynamic configuration blobs and visibility memo bytes are still inline.
- All-tree History listing, execution listing, Matching queue metadata listing
  and abandoned History stage discovery use filtered table scans. See
  `dynamodb/history.rs`, `dynamodb/executions/contracts.rs`,
  `dynamodb/matching.rs` and `dynamodb/publish.rs`.
