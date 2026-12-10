# SQLite deployment driver pruning

This experiment uses branch `t3/trim-optional-backends` and starts from the SQLite startup profile at `ab6695376db7982a0f694e7c981903e9785694c2` with evidence at `b63a02586`. Use the `compact` target in `rust/Dockerfile` with build arguments `COMPACT_FEATURES=sqlite-only` and `COMPACT_LLD_RELR=1`. Cargo selects the package with `--no-default-features --features sqlite-only` and builds the same static PIE under three hardlinked launch names for four processes. The production defaults enable the full Kafka, Cassandra and remote SQL adapters. MongoDB and DynamoDB retain their existing feature policies.

The deployment uses the existing SQLite workflow and visibility stores, SQLite build configuration, wire protocols and panic unwinding. Startup validates the selected default and visibility stores, rejects an advanced visibility store or DynamoDB overrides, and rejects Kafka configuration and Kafka async queue declarations. History-backed async queues use the shared ThriftRW codec. The negative gate checks all four role launch paths. The native gate installs the pinned Go SQLite schema, checks both databases with the stock SQLite WAL pragma, starts the existing Go SDK signal-counter workflow, records its pending signal and open visibility row, and sends SIGKILL to all four Rust processes. Restart must preserve both database inodes, both WAL modes and the open visibility row, let the original workflow run complete another decision, then complete 20 fresh TChannel Go SDK echo workflows with zero failures. The gate checks the ELF SHA256 of each process before and after restart.

## Attribution and experiment design

The baseline artifact was verified against its original archive and ELF checksums. The normal musl Cargo graph contained both Kafka clients, Scylla, both MySQL clients, PostgreSQL and OpenSSL. The stripped baseline ELF carries Kafka and Scylla source markers, PostgreSQL client strings and OpenSSL implementation names. An earlier symbolized compact sample attributed 1,876,614 named bytes to librdkafka, 171,541 to rskafka and 922,782 to Scylla. Those values guide the experiment. Per-stage savings use measured installed byte deltas from the packaged ELF. [Baseline graph and ELF inspection](https://github.com/auenkr/cadence-rust/actions/runs/48492594796) · [Prior symbol attribution](https://github.com/auenkr/cadence-rust/actions/runs/48481154863)

Three builds use the same source, pinned Rust image, lld safe ICF and RELR options, fat LTO, optimization level `z`, one codegen unit, panic unwind and symbol stripping. They are `sqlite-only,cassandra,remote-sql`, then `sqlite-only,remote-sql`, then `sqlite-only`. Intermediate builds keep the listed dependencies for comparison while applying the same startup restrictions. The build checks each profile's normal dependency graph. OpenSSL can still appear through shared HTTPS clients. The package workflow uses public `auenkr/cadence-rust` standard Ubuntu runners, fresh Docker builds and three-day artifacts. Archives use the same deterministic tar metadata and xz settings as the original baseline and report download size separately from installed size.

## Hosted evidence

| Stage | Installed ELF bytes | Tool-free tar.xz bytes | ELF SHA256 | Archive SHA256 |
| --- | ---: | ---: | --- | --- |
| SQLite startup baseline | 54,466,192 | 16,646,748 | `800d924c2b8bcb352a737c78f737fd2703b852b4c2c4dcd30f6a4040cdbfbe6d` | `186c097059e50e3c1b5130f096a0612f083f00bdc82bc097886111d31cead766` |

The installed budget is 35,578,183 bytes. The baseline exceeds it by 18,888,009 bytes. [Baseline package and recovery](https://github.com/auenkr/cadence-rust/actions/runs/48487412274)

The comparison and recovery run [48494073570](https://github.com/auenkr/cadence-rust/actions/runs/48494073570) and fresh default workspace Clippy followed by tests [48494073842](https://github.com/auenkr/cadence-rust/actions/runs/48494073842) use source `c22495f717542c8649db0a83c248e8cbdc84c253`. Results are pending.
