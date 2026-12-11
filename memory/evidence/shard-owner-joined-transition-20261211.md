# One durable frame for an append and its execution mutation

The active target is 3,899 durable Go SDK echoes/s using two server
logical CPUs. With the captured activity routing mix, the split
journal issues 12.156 writes per echo and requires 47,396 writes/s.
The previous direct I/O experiment saved about 39% journal CPU while
reaching roughly 19,600 writes/s. One frame per transition would
halve the requirement to 23,698 writes/s. Each of the 13 captured
transitions fits in one 4 KiB frame.
[Direct I/O crossover](shard-owner-direct-io-20261211.md)

## Existing boundary

Go persists the event batches and then submits the fenced execution
update. Rust awaits the history store in `prepare_update` before
entering its fenced execution write. The two steps have separate
storage outcomes. A successful append followed by a known-unwritten
mutation leaves a history node and the preceding execution state;
the original queue rows remain authoritative. Raw history through
the public admin handler is bounded by version history selection.
This evaluation compares stored recovery state and supplies no
user-facing raw-history difference claim.
[Go update path](https://github.com/auenkr/cadence-rust/blob/7bf934114/go/service/history/execution/context.go#L803)
· [Rust prepare path](https://github.com/auenkr/cadence-rust/blob/7bf934114/rust/crates/cadence-history/src/wiring/assembly/engine_cache.rs#L592)
· [Rust raw-history read](https://github.com/auenkr/cadence-rust/blob/7bf934114/rust/crates/cadence-service-core/src/admin.rs#L2587)

## Evaluation

The joined arm checks the lease and execution condition before it
writes. One checksummed record contains the original event batch,
execution row, and task rows. The owner acknowledges after the
`O_DIRECT | O_DSYNC` write and publishes the in-memory task view.
The replay recognizes the joined record, validates the fence, and
rebuilds both indexes from the same receipt. The two arms use the
same aligned direct writer, two pinned CPUs, 32 owners, fresh
initialized extents and the same captured local and Matching routes.

The failure differential tests storage outcomes explicitly. It
compares a known-unwritten or uncertain partial mutation after a
split append against the corresponding failed joined write. A
negative result on append recovery identifies a semantic boundary
even if the successful execution rows and SDK histories match.
A SIGKILL after the joined write verifies durable recovery before
the in-memory handoff. Timing follows the correctness checks.

[Hosted comparison](https://github.com/auenkr/cadence-rust/actions/runs/48782779211)
started at `492cb98c4fb27227140650895fdc55d0ecbfd63f`. The server Rust
tree remains `2f9ff9347f9490ebfccb294c7ce3fcbc1f46c127`.

## Hosted result

The first dispatch failed compilation because the direct benchmark
entry point lacked the new mode argument. The corrected
[run 48782959011](https://github.com/auenkr/cadence-rust/actions/runs/48782959011)
concluded **success** at `878b3280e5a1c850846598884c67bdfec7584b1a`.
Hosted formatting produced an empty diff. Fresh Clippy, the eval
test command, the optimized build and both fault matrices passed.
The two logical CPUs were 0 and 2 on an Intel Xeon Platinum 8573C
runner with initialized ext4 extents on a single virtual disk.

| Metric | Two direct records | One joined direct record |
| --- | ---: | ---: |
| Median synthetic replays/s | 1,568.25 | 3,107.80 |
| Median durable records/s | 19,063.50 | 18,888.75 |
| Journal process CPU-ms per replay | 0.107–0.113 | 0.060–0.061 |
| Replay p99 ms | 30.33–32.10 | 21.29–21.85 |

Joined throughput rose **98.2%**. The fastest cell reached **3,112
synthetic replays/s**, 79.8% of the target SDK rate. Both arms still
issued approximately one 4,096-byte guest write per record. Adding
0.246 CPU-ms for the independently measured native History replay
leaves 0.206–0.207 CPU-ms per workflow for the remaining server work
under the 0.513 ms budget. The synthetic timing excludes the live SDK,
production transport, Matching task delivery and Frontend admission.

Reopen verified the captured append bytes, execution rows and task
rows for both routes. All 13 joined transitions occupied exactly one
slot. In the SIGKILL test after the joined write, the recovered task
IDs were 35, 36 and 37. The four timing cells recovered 140,470
replays and 1,286,162 ordered task IDs, including warmup and drain.
A completed write with a lost acknowledgment recovered both the
append and execution mutation in either arm. A known failure or uncertain
partial mutation left an append in the split arm and no append in
the joined arm. Both kept the preceding mutation and task state.
This difference remains observable through the storage recovery
interface, so the joined arm stays a benchmark counterfactual.
The mount used `nobarrier`, which limits the durability evidence to
same-mount process recovery and software faults.

The optimized ELF SHA-256 was
`c7b0f713a854fc96ae568d6dd7c345b57877dd0eed202b881d4aebf8adbf5812`.
The artifact ZIP matched GitHub's SHA-256
`3f2aaf73f81c96a05e1331ecb90d3ee416dba2f3aec3a6c2f13c6acab230ff22`.
[Verified Actions artifact](https://github.com/auenkr/cadence-rust/actions/runs/48782959011/artifacts/16521718771)
· [Measured cells](shard-owner-joined-transition-20261211/48782959011/joined-transition.json)
· [Failure outcomes](shard-owner-joined-transition-20261211/48782959011/joined-faults.log)
