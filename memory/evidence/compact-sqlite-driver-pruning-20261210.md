# SQLite deployment driver pruning

This experiment uses branch `t3/trim-optional-backends` and starts from the SQLite startup profile at `ab6695376db7982a0f694e7c981903e9785694c2` with evidence at `b63a02586`. Use the `compact` target in `rust/Dockerfile` with build arguments `COMPACT_FEATURES=sqlite-only` and `COMPACT_LLD_RELR=1`. Cargo selects the package with `--no-default-features --features sqlite-only` and builds the same static PIE under three hardlinked launch names for four processes. The production defaults enable the full Kafka, Cassandra and remote SQL adapters. MongoDB and DynamoDB retain their existing feature policies.

The deployment uses the existing SQLite workflow and visibility stores, SQLite build configuration, wire protocols and panic unwinding. Startup validates the selected default and visibility stores, rejects an advanced visibility store or DynamoDB overrides, and rejects Kafka configuration and Kafka async queue declarations. History-backed async queues use the shared ThriftRW codec. The negative gate checks all four role launch paths. The native gate installs the pinned Go SQLite schema, checks both databases with the stock SQLite WAL pragma, starts the existing Go SDK signal-counter workflow, records its pending signal and open visibility row, and sends SIGKILL to all four Rust processes. Restart must preserve both database inodes, both WAL modes and the open visibility row, let the original workflow run complete another decision, then complete 20 fresh TChannel Go SDK echo workflows with zero failures. The gate checks the ELF SHA256 of each process before and after restart.

## Attribution and experiment design

The baseline artifact was verified against its original archive and ELF checksums. The normal musl Cargo graph contained both Kafka clients, Scylla, both MySQL clients, PostgreSQL and OpenSSL. The stripped baseline ELF carries Kafka and Scylla source markers, PostgreSQL client strings and OpenSSL implementation names. An earlier symbolized compact sample attributed 1,876,614 named bytes to librdkafka, 171,541 to rskafka and 922,782 to Scylla. Those values guide the experiment. Per-stage savings use measured installed byte deltas from the packaged ELF. [Baseline graph and ELF inspection](https://github.com/auenkr/cadence-rust/actions/runs/48492594796) · [Prior symbol attribution](https://github.com/auenkr/cadence-rust/actions/runs/48481154863)

Three builds use the same source, pinned Rust image, lld safe ICF and RELR options, fat LTO, optimization level `z`, one codegen unit, panic unwind and symbol stripping. They are `sqlite-only,cassandra,remote-sql`, then `sqlite-only,remote-sql`, then `sqlite-only`. Intermediate builds keep the listed dependencies for comparison while applying the same startup restrictions. The build checks each profile's normal dependency graph. OpenSSL can still appear through shared HTTPS clients. The package workflow uses public `auenkr/cadence-rust` standard Ubuntu runners, fresh Docker builds and three-day artifacts. Archives use the same deterministic tar metadata and xz settings as the original baseline and report download size separately from installed size.

## Hosted evidence

| Stage | Installed ELF bytes | ELF bytes saved at stage | Tool-free tar.xz bytes | Archive bytes saved at stage |
| --- | ---: | ---: | ---: | ---: |
| SQLite startup baseline | 54,466,192 | | 16,646,748 | |
| Remove Kafka clients | 50,357,136 | 4,109,056 | 15,358,656 | 1,288,092 |
| Remove Cassandra client | 47,921,936 | 2,435,200 | 14,598,192 | 760,464 |
| Remove MySQL and PostgreSQL clients | 46,668,048 | 1,253,888 | 14,182,280 | 415,912 |

| Stage | ELF SHA256 | Archive SHA256 |
| --- | --- | --- |
| SQLite startup baseline | `800d924c2b8bcb352a737c78f737fd2703b852b4c2c4dcd30f6a4040cdbfbe6d` | `186c097059e50e3c1b5130f096a0612f083f00bdc82bc097886111d31cead766` |
| Remove Kafka clients | `4516c2373b6b1e594932a5efb5af7e1ddae1aa80493d88e4a3dc18630f7acc22` | `c5b879397d75f0ed4928a579ac02bb794fc100ea41877f18e6590daa2a3a04e5` |
| Remove Cassandra client | `26c8c786407fd1d4e60e9307281ca10630a4e5c4a44096121b932f6325c5990b` | `50052b4eccb828e51a6ad373d0ed6e16776397d582d014f7fcbf5331dd38e301` |
| Remove MySQL and PostgreSQL clients | `38bf8837685f2ba539b97a41d5ee572ad7585c6e94e732dc1128f50fea3c56db` | `e41613385afc7294d158caf83a7fa6fca184cb080d3e21cb36eda4571b761be8` |

The installed budget is 35,578,183 bytes. The baseline exceeds it by 18,888,009 bytes. [Baseline package and recovery](https://github.com/auenkr/cadence-rust/actions/runs/48487412274)

The comparison and recovery run [48495313431](https://github.com/auenkr/cadence-rust/actions/runs/48495313431) uses source `14fce2a342f0d6f0cf89b336172a2a17001b48c6`. All three package jobs and the native recovery gate passed.

The driver-free ELF is **46,668,048 bytes**, saving **7,798,144 installed bytes** and **2,464,468 archive bytes** from the baseline. It exceeds the installed target by **11,089,865 bytes**. lld 22.1.3 emitted a static PIE with a 39,688-byte `.relr.dyn`, a 5,042,664-byte `.eh_frame`, and a 2,141,800-byte `.gcc_except_table`. The final dependency check excludes both Kafka clients, Scylla, MySQL and PostgreSQL and reports the remaining OpenSSL/native TLS stack.

[Kafka-free measurement](https://github.com/auenkr/cadence-rust/actions/runs/48495313431/artifacts/16380730267) · [Kafka- and Cassandra-free measurement](https://github.com/auenkr/cadence-rust/actions/runs/48495313431/artifacts/16377918434) · [Driver-free ELF and build evidence](https://github.com/auenkr/cadence-rust/actions/runs/48495313431/artifacts/16379240632) · [Tool-free archive](https://github.com/auenkr/cadence-rust/actions/runs/48495313431/artifacts/16378955798)

Fresh default workspace [48495312861](https://github.com/auenkr/cadence-rust/actions/runs/48495312861) passed at the same source SHA. Formatting passed. The uncached dedicated target passed workspace Clippy with `-D warnings`, then workspace tests with 4,092 passed, 0 failed and 45 ignored. [Workspace evidence](https://github.com/auenkr/cadence-rust/actions/runs/48495312861/artifacts/16379010844)

The native run checked the archive and all eight running ELF hashes across two launch phases. All 20 launches with unavailable backends or clients exited with status 1 and named Cassandra, MySQL, PostgreSQL, global Kafka configuration or a Kafka async queue. Both SQLite files retained their inodes and reported WAL mode under the stock SQLite client before and after restart. The restored visibility database still held the signal-counter workflow's open row. Workflow `signal_counter_dfbacab9-ce57-4966-a603-a64d2a44f6cc`, run `0e6ce500-aed9-4792-9bfc-da23986ab514`, advanced from one to two completed decisions after all four Rust processes were killed. The TChannel SDK then recorded five warmups and 20 measured echo workflows with zero failures. [Native recovery and rejection evidence](https://github.com/auenkr/cadence-rust/actions/runs/48495313431/artifacts/16379990992)

Rerun the exact package and default workspace source revisions on GitHub Actions.

```sh
gh run rerun 48495313431 --repo auenkr/cadence-rust
gh run rerun 48495312861 --repo auenkr/cadence-rust
```

The earlier candidate [48494073570](https://github.com/auenkr/cadence-rust/actions/runs/48494073570) exposed an implicit dependency on Chrono Serde support through the removed drivers. The final revision declares that required feature on the persistence crate. The earlier package jobs were superseded.
