# Cadence upstream master sync

The previous Go server reference was `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`, with Cadence IDL `bfbf273b41b9e36ce21e47a49600d22d73e4614c`. The candidate branch `upstream-master-sync-20261207` pins upstream `master` as fetched on December 7, 2026, `fd34efe3ff2314cd1c719cfb0fb918f260fa1ce9`, and its IDL `19b37edb042d365f994161deaa32ef9b7aec29c4`. The range contains 140 commits and 648 changed Go repository files. Reproduce the list with `git -C go log --reverse --format='%h %s' bb4833c865..fd34efe3ff`.

## Port coverage

| Area | Candidate and remaining work |
| --- | --- |
| Go baseline | Advanced the gitlink and rebased the local Go test overlay without reverting upstream dependencies. The Go wire and dependency oracles use the new Go toolchain. |
| Matching | Ported #8755 (final-ack lease log level), #8771 (Ringpop cleanup skips task lists owned by the shard distributor), and the token-row scan and cache changes from #8834. The newer bucket manager's range, locking, release, waiter and History notification behavior still needs parity work, as do task-list routing, shard-manager behavior and forwarded poll cancellation. |
| Frontend | Pending matched-port validation of Batch Operations, workflow export, async admission and shutdown poll handling. |
| History | Pending port and validation of the new queue processors, workflow import and preparing state, child reconciliation, DLQ budgeting and semaphore events. |
| Worker | Pending port and validation of diagnostics across retry and cron, scanner repair behavior, scheduler subsecond starts and rebalance timeouts. |
| Shared persistence and configuration | Ported the bounded Cassandra session retry from #8842 and configured-client startup error propagation from #8670 in the shared selector and supported launcher paths. Worker still uses only the file-based provider. The Cassandra `v0.55` and `v0.56` compatibility changes and the Rust API mappings for the advanced IDL need verification. |

## Cassandra outbound replication

[Go PR #5001](https://github.com/cadence-workflow/cadence/pull/5001) describes updates falling behind an acknowledgment and predates both pins. The outbound NoSQL enqueue, Cassandra queue implementation and CQL, and domain purger have no diff between the two pins. The source-derived race and upstream search are recorded in [the dedicated audit](worker-cassandra-queue-upstream-20261207.md). Cassandra outbound purge remains disabled in Rust. The new Cassandra startup retry does not change the queue write or cleanup protocol.

## Validation

- [Initial Matching CI](https://github.com/auenkr/cadence-rust/actions/runs/47875322914) for `6294fdcba2c03f0ddeae3bd876593a7747d5f579` passed formatting and failed in the Go raw-byte oracle. The runner used Go 1.25.14 with `GOTOOLCHAIN=local` and the new Go workspace requires at least 1.26.2.
- [Matching CI after tooling adjustment](https://github.com/auenkr/cadence-rust/actions/runs/47875805087) for `b867a6a4b2ad789a6c8b64ec5893faf3f1d82b01` passed formatting and the raw-byte oracle. It failed before Rust Clippy when the regenerated Go History Thrift fixture differed on the decision-started and activity-started responses. This attempt predates the dynamic-config changes. The workflow now uploads the observed fixture on mismatch for field-by-field comparison and keeps a mismatch fatal.
- [Matching CI with the observed fixture](https://github.com/auenkr/cadence-rust/actions/runs/47876868810) for `8a7bdb7f106c9ab108cec5c26b55771891d13fb3` produced the updated Go wire artifact and found an uninitialized task-list router in the owner-order oracle fixture. A recursive comparison verified that the only wire changes were the workflow import attributes at Thrift field IDs 190, 200 and 210. The oracle now exercises the new production router on the original Ringpop scenarios. The revised checked-in wire fixture matches the observed artifact.
- [Matching CI after the oracle fixes](https://github.com/auenkr/cadence-rust/actions/runs/47877711348) at `651fccc94a5188364455c9eee9e84ad99a464641` passed the Go oracles and failed Clippy on four generated API mapping gaps. Subsequent changes mapped workflow-started import fields and acquire control across the shared transports, carried control into newly produced Rust History events, and added wire support for the semaphore failure and token-loss events. Workflow import execution and semaphore execution/replay parity remain open.
- [Clean workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/47879171281) on `937bf8797` passed formatting and the Go oracles. Clippy failed because the two semaphore cause enums were missing from the Thrift enum macro. Commit `cda71509f` registers both. This run also predates the optional DataBlob checksum mapping and the Matching request updates for the new acquire deadline in `bf9f79a80`.
- [Clean workspace CI on the codec fix](https://github.com/auenkr/cadence-rust/actions/runs/47880472890) targets `cda71509f`. [Clean workspace CI on the token-row scan](https://github.com/auenkr/cadence-rust/actions/runs/47880866945) targets `2f7e6e465`. Both were started with `clean_target=true`.
- The full paired benchmark follows Rust parity, mixed-service compatibility and fresh workspace validation. The [dispatch guide](final-validation-dispatch-20261207.md) specifies the all-four-service MySQL topology, the three concurrency levels and required binary hashes.
