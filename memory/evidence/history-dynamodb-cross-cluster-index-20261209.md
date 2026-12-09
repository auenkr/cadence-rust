# DynamoDB History cross-cluster task index

Branch `t3/history-cross-cluster-queue-index` is based on the verified ordinary
queue index at `1483cfefb51a975740bbe768122ca3ab8d738cb3`. The standalone
cross-cluster task API carries a shard and target, with no caller-supplied
range ID. The ordinary workflow publications still commit their shard fence
with the publication guard.

Pending and owner partitions are scoped by shard and the same target digest
as the legacy acknowledgement partition. Reads use a strongly consistent
sort-key query for the requested half-open task ID range and load only the
returned committed tasks. Acknowledgement atomically writes the existing
completion key and deletes the pending pointer. Durable owners preserve
conflict detection and deduplication after acknowledgement. All new tasks
from one call become visible with the same publication guard.

Drain legacy cross-cluster writers before activation. The first indexed read
or write on a shard imports retained batches for all targets. The activation
transaction compares the legacy batch revision. Retained acknowledgements
apply during import, and retrying an interrupted import reuses any committed
owners. Acknowledgements can be written before activation. Keep all History
writers on the indexed implementation after activation. The change retains
legacy payloads and committed payload chunks.

The DynamoDB Local restart fixture uses 1,024 acknowledged legacy rows and
two targets sharing a task ID. It poisons the old batch pointer after import,
leaves an uncommitted reservation, restarts DynamoDB Local, and verifies
bounded ordered pages, lease recovery, late replay, repeat acknowledgement,
conflict detection and target/shard isolation. The test queries each target's
pending partition to verify only two rows remain.

## Hosted validation

```sh
gh workflow run rust-ci.yml --ref t3/history-cross-cluster-queue-index -f clean_target=true -f dynamodb_local=true
```

| Run | Exact head | Conclusion |
| --- | --- | --- |
| [Hosted formatting](https://github.com/auenkr/cadence-rust/actions/runs/48224496599) | `f682c4cabc7bd0cba4e1caa11e6cdbcab1b70ae2` | Success. Applied the workflow's formatting patch. |
| [First clean workspace attempt](https://github.com/auenkr/cadence-rust/actions/runs/48224581901) | `dc5657a556b7b9d9c64c8e2cd245dc866c63615a` | Formatting passed. Clippy found a missing `Task` import in the shared index. The restart step was skipped. |
