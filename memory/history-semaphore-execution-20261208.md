# History semaphore execution

The port follows Cadence Go `1a6c60a635692bcf024483204b2e339f09aef7be`. The main reference files are `go/service/history/decision/task_handler.go`, `go/service/history/execution/mutable_state_builder_methods_semaphore.go`, and the active and standby transfer and timer executors in `go/service/history/task`.

- `cb06f9700e99d110b22562cdd09fe1d615c4c01a` moves semaphore metadata lookup to the acquire transfer. The decision records the initiation, one hold per run, its millisecond deadline, and the transfer and timeout in one transaction. History routes Matching RPCs by the stored bucket size, owner fingerprint and Go Ringpop key. It records immediate grants, accepts queued grants through the existing callback, and schedules a decision for a missing or timed-out hold. Release and workflow close generate a durable release using the original owner ID.
- `c91f49df5bc7ed7cb2137e897bada8c99078ad98` replays acquire, grant, failure, release and token loss, adds standby handling and task refresh, and clears inherited tokens on reset with a deadline-free reacquire. Its engine test submits an acquire without writing metadata, observes the durable tasks and pending hold, verifies queued grant idempotency after cache reload, and submits a release decision.
- Transfer task types 12 and 13 and timer type 7 match the pinned Go storage format. The release name uses Cassandra transfer task UDT field `semaphore_name`. The timeout uses `event_id` and the regular scheduled-task visibility time.
- Cassandra outbound replication purge remains disabled. The mixed Cassandra gate is tracked on the integration branch.

## GitHub Actions

- [Initial clean History CI](https://github.com/auenkr/cadence-rust/actions/runs/47970989027) on `cb06f9700e99d110b22562cdd09fe1d615c4c01a` passed enforced formatting and failed Clippy on two test fixtures that referenced the removed History metadata dependency.
- [Clean History CI and runner formatting patch](https://github.com/auenkr/cadence-rust/actions/runs/47971704013) on `c91f49df5bc7ed7cb2137e897bada8c99078ad98` includes the fixture corrections and recovery work.
