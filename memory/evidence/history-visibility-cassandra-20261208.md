# Cassandra category 4 visibility replay

Dispatch `history-mixed-gate.yml` with `database=cassandra`, `two_history=false`,
`history_visibility=true` and `fresh=true`. The lane builds standalone Rust
History in an uncached runner target and starts the pinned Go Frontend, Matching
and Worker against Go's Cassandra schema. It records the built History SHA256
and checks the executable mapped by each of the initial and restarted processes.

The Go pin is `1a6c60a635692bcf024483204b2e339f09aef7be`. Its ordinary workflow
producer uses transfer tasks for visibility. The probe first starts and
terminates workflows through Go Frontend, then waits for the normal transfer
rows to drain. With History stopped, it clears the disposable visibility tables
and writes three category 4 tasks in the retiring shard ranges, using the pinned
Go serializer and Cassandra row keys. On restart the probe requires the start
row and both close rows to match the baseline fields and the
`CadenceChangeVersion` upsert to leave basic visibility unchanged. The pinned Go
parser reads each shard's persisted category 4 acknowledgment, which must
advance beyond its fixture IDs, and the corresponding task rows must be gone.
This lane covers Cassandra basic visibility. Search-attribute indexing would
require a separate advanced-visibility lane.

| GitHub Actions run | Head | Conclusion | History SHA256 |
| --- | --- | --- | --- |
| [47974551990](https://github.com/auenkr/cadence-rust/actions/runs/47974551990) | `098a1c26c1d09435921820d47ed9955ec188bd73` | Failed at Go fixture formatting | Build skipped |
| [47974884388](https://github.com/auenkr/cadence-rust/actions/runs/47974884388) | `233961af128acfa5cacf5ca97c42909c7a67f836` | Cancelled after startup assertion was strengthened | Build skipped |
| [47975016349](https://github.com/auenkr/cadence-rust/actions/runs/47975016349) | `2240693a63d1f32da622c4fa034fcd44edc31c7c` | Success | `3dc46b95f042185f85d8e3d865c7ffa455a0a801849d0e4992eae55b31a07a1b` (build, initial process and restarted process) |

The successful run had 12 passing gate steps. On shard 2, the three fixtures
had IDs 3145724–3145726. The restarted History acquired range 3 (from 2),
persisted exclusive category 4 acknowledgment 3145728, and deleted all three
task rows. The open record and both closed records matched the baseline fields,
and the upsert produced no basic visibility row. The
`history-visibility-cassandra` artifact contains the three hash files, fixture
IDs, process layout, visibility records, acknowledgment and gate summary.
