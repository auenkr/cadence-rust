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
