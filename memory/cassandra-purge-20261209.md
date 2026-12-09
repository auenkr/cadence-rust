# Cassandra outbound domain replication purge

The pinned Go checkout is `1942827eba428917911824b8b701d0ff9861fb73`. The relevant queue allocator, CQL, Worker purge and Frontend cursor code is identical to the code at `1a6c60a635692bcf024483204b2e339f09aef7be` used for the live failure probe. A delayed writer chooses ID 11 while the tail and ack are 10. Another writer commits IDs 11 and 12 and the consumer acknowledges 12. Go's exclusive range delete removes 11. The delayed writer's `IF NOT EXISTS` then accepts its previously chosen ID 11, and the consumer's strictly increasing cursor skips it. The no-purge control rejected the same write. [Probe and exact CQL](worker-cassandra-queue-purge-probe-20261207.md) · [GitHub Actions probe](https://github.com/auenkr/cadence-rust/actions/runs/47987669163)

Rust persists an initial standby acknowledgment before the first outbound write, matching Go's metadata initialization. Rust Worker keeps the mixed-writer fallback by default. Each source keyspace can opt into the fence after its legacy writers and Go purgers are stopped and drained, the static-column migration has been applied, and every Rust outbound writer and purger has restarted with the startup `domainReplicationQueueFencing` store setting. This includes Frontend domain and semaphore publishers. Go peers can consume from the guarded source, and their own databases remain on the Go schema. [Deployment and rollback](../rust/README.md)

## How the fence closes the race

- Each guarded allocation reads the watermark before consulting the existing acknowledgment map and tail. Its conditional batch compares and advances the static watermark and inserts the message in a single Paxos operation on the outbound partition. A rejected batch is retried with a fresh ID. An execution error returns to the caller because the prior batch may have committed.
- The purger takes the minimum of the persisted acknowledgments, including negative values. Empty maps and all-`MaxInt64` maps skip deletion. Before deleting IDs strictly below that boundary, it advances the watermark to at least the boundary with a same-partition conditional update. Both the writer and purger use global serial consistency for the fence. The delete itself follows the existing configured consistency and Go's ALL-to-LOCAL_QUORUM fallback on Cassandra unavailable. Static watermarks, ack metadata and the DLQ survive the range delete.
- A delayed guarded writer that started before a relevant watermark change cannot commit even if the originally selected row was deleted. A writer that sees the watermark allocates above it. The first purge still runs after five minutes, independent of the inbound replicator. The existing consumer registration and ack snapshot rules follow the Go queue.
- The regression injects a delay between the production adapter's allocation and conditional insert. It covers both a retained boundary row and a full purge where the ack advances beyond the queue tail. The live parity arms compare Go Frontend and Worker, Rust Frontend and Worker with the fence, and legacy Go Frontend with Rust Worker in fallback mode. Go Worker on standby applies every published domain, and the gate compares retained IDs, persisted acks and DLQ state.

## Verification

```sh
scripts/ci/gh-run.sh dispatch rust-ci.yml master clean_target=true
scripts/ci/gh-run.sh dispatch matching-cassandra-mixed-gate.yml master worker_cassandra_purge=true
```

- Initial live gate [48186721522](https://github.com/auenkr/cadence-rust/actions/runs/48186721522) on `b5f77c7072ad1da2ed74fb4d7b53f8d997f77074` was superseded and cancelled.


- Fresh-target [workspace CI 48187218245](https://github.com/auenkr/cadence-rust/actions/runs/48187218245) passed on `d8e0eb71e5f19e029870b37ce45b6b9e7c4950a7`. Formatting, Clippy, workspace tests and the Worker SQL queue integration test passed.
- [Live gate 48187224294](https://github.com/auenkr/cadence-rust/actions/runs/48187224294) failed on the same head. The Go control and mixed legacy-writer fallback passed. The fenced lane stopped before running the Rust regression because `cqlsh -e` treated the terminated statement with trailing whitespace as two statements. The runner built Rust Frontend SHA256 `08f04ee9e755886a4fcaefbc433b968a1ff73c5695608a95142c40a4b354ef93`, Rust Worker `011f1c908734b816ae485ce05773cf1e2aaab499e5bfa777f18521761815c7f3` and the adapter test `bba1264c3f3f0b1c78741068cc0861e4bbb120e6197893676fb5b1170a13528c`. The fallback launched the matching Worker binary.

- [Live gate 48191447302](https://github.com/auenkr/cadence-rust/actions/runs/48191447302) on `aa1fb75fae9ea9dae96bff23030b683592e7fa88` reproduced the setup failure after the header was removed. This isolated trailing whitespace as the cause. The Rust binary hashes were identical to run 48187224294.

### Passing evidence

- Fresh-target workspace CI passed on `941967bc52d6de0b59438b9ff5487644584f8491`, including formatting, Clippy, workspace tests and the Worker SQL purge integration. The previous workspace run on `848ff18181c0c42cbd1c475b8e3fb5ed2304fe94` failed Clippy's type complexity lint. The only source change between those commits names the same tuple with the `QueueMetadata` type alias. [Passing workspace run](https://github.com/auenkr/cadence-rust/actions/runs/48193919660) · [Clippy diagnostic](https://github.com/auenkr/cadence-rust/actions/runs/48193024963)
- The live gate passed on `848ff18181c0c42cbd1c475b8e3fb5ed2304fe94` and Go pin `1942827eba428917911824b8b701d0ff9861fb73`. Both Go and fenced Rust retained IDs `[1, 2, 3]` from `[0, 1, 2, 3]` at a minimum ack of 1. They appended ID 4 after cleanup. The fallback retained `[0, 1, 2, 3]` across the first purge interval and then appended ID 4. In all three lanes the Go standby applied all five domain registrations and its DLQ remained empty. The source DLQ row and acknowledgment map survived. [Passing Cassandra gate](https://github.com/auenkr/cadence-rust/actions/runs/48193020484)
- The Rust adapter regression passed on live Cassandra. It persisted the initial ack at -1, rejected the paused writes after both a partial and full purge, and verified that their retries appeared at IDs 3 and 10. The runner checked the launched Rust Frontend and both launched Rust Workers against the built executables. The gate uploaded its digests and the three lane oracles. [Gate artifacts](https://github.com/auenkr/cadence-rust/actions/runs/48193020484#artifacts)

| Live gate executable | SHA256 |
|---|---|
| Rust Frontend (`cadence-server`) | `79f0fea61a7064b9ab1a587d830faa2e1757bf65bef536dfc40bc70829068456` |
| Rust Worker | `598d8b34dc88b2e85baa12171bd37d0fc8593901d398d3e85861fa46109940c3` |
| Rust persistence regression | `1e259de36b33652f53f409756937dfe7956d1baa659550ba206bf7c21d98070e` |
| Pinned Go Server | `84e4d58ae534f87f36ad92fe3f80e050bc4013c03b9a878055bdb37be4477fcd` |
| Pinned Go CLI | `1495bc0b38e39a9db98dec1bdee3937eb8a4e1dfaca5a818e0c453c6afbabdf1` |

The guarded implementation and gate are merged at `38fe72d959404161522d274d0465c12318826b54`. [Fresh workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48197875399) and the [live Cassandra purge gate](https://github.com/auenkr/cadence-rust/actions/runs/48197875052) both passed on attempt 1. The built and launched Rust Frontend SHA256 matched at `dbf46a40dedcf4a5c65df786751fa35c0deff68775688b18d0727f0119f1b0a9`. The built Rust Worker and both launched Workers matched at `08549ec80dafc30bef22610252bba2014f9cafadbc8ea4d4788797b49e6100bc`. The adapter regression executable SHA256 was `a574987156cff687498459441d1eba497cb72763e6f7d6386868cb4b37654f21`.
