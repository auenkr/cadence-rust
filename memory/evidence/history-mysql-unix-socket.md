# History default-store MySQL TCP versus Unix socket

Runtime base `b34870353`. The stock SQL configuration already supports `connectProtocol: unix` and an explicit path in `connectAddr`. History uses the synchronous MySQL pool. Its option builder passes the path to the pinned `mysql` 26.0.1 driver's socket builder, and the driver selects the socket branch before attempting TCP. The async companion option builder also accepts the same path. Cadence Go builds its DSN using the protocol and address directly with go-sql-driver/mysql v1.10.1. SQL `connectAttributes` carry session settings such as isolation and are unnecessary for selecting this transport. The Go and Rust Cadence TLS configuration expects a TCP host and port when enabled. The synchronous driver applies read and write timeouts to Unix streams, and uses its connect-timeout option on the TCP branch. The tested configuration uses the stock timeout defaults. A filesystem socket is local to the host and needs an accessible parent directory, a shared mount across containers, and matching MySQL account host rules. [Rust options](../../rust/crates/cadence-persistence/src/matching_mysql.rs#L1378) · [Rust transport selection](../../rust/vendor/mysql-26.0.1/src/conn/mod.rs#L535) · [Go DSN builder](../../go/common/persistence/sql/sqlplugin/mysql/plugin.go#L192)

The opt-in benchmark uses the same History default-store password and single schema-scoped `caching_sha2_password` account in both arms. MySQL's root accounts can match different host records for local and remote clients, so using one benchmark account makes the authenticated identity comparable and identifies History's default-store connections in `performance_schema.threads`. A separate, read-only mount of the socket directory is available to History in both arms. The MySQL data volume remains writable at `/var/lib/mysql` and is recreated for each cell. History schema bootstrap, visibility, and the other Cadence services retain their original TCP paths. The pinned driver uses the socket's local password exchange for full authentication and RSA over unencrypted TCP. Each arm uses the same account and plugin for both cached and full authentication. [Driver authentication](../../rust/vendor/mysql-26.0.1/src/conn/mod.rs#L936)

The harness reuses the two-arm runner from `3fa49c92a`. It runs TCP, Unix, Unix, TCP on the same runner with all CPUs eligible, stock durability, 1 CPU and 1,400 MiB per Cadence service, and 1.5 CPUs and 1,800 MiB for MySQL. History's default store keeps 20 idle connections with max-open and lifetime left at the prior benchmark defaults. Each cell uses concurrency 128, 100 successful warmups, and 6,000 successful measured non-sticky TChannel echo workflows with a 1 KiB payload. MySQL session snapshots bracket the driver outside the measurement window. Afterward a live attributed History session must show the expected server-side connection type and prepared-statement execution. Peer and visibility sessions must remain TCP. [Affinity benchmark](history-mysql-affinity.md) · [Durable write bounds](history-mysql-durable-write-bound.md)

```sh
gh workflow run frontend-matching-benchmark.yml --repo auenkr/cadence-rust \
  --ref t3/history-mysql-unix-socket-benchmark -f trace_decision=history-mysql-socket
```

## Hosted validation

| Run | Head | Scope | Status |
| --- | --- | --- | --- |
| [48423155517](https://github.com/auenkr/cadence-rust/actions/runs/48423155517) | `b339a6af3a864b277bc5e2e8ce3251eabcf47548` | Standard hosted Ubuntu, uncached thin-LTO build with 16 codegen units, then the four benchmark cells | Socket preflight passed and workload results pending |
| [48423348056](https://github.com/auenkr/cadence-rust/actions/runs/48423348056) | `b339a6af3a864b277bc5e2e8ce3251eabcf47548` | Dedicated uncached target, workspace Clippy followed by workspace tests | Pending |

The runtime tree is `639998614d0c00c0b3943555dcbc35955f6fccd5`, the same as `b34870353`; the branch changes benchmark harness and evidence files. The 37 existing Python benchmark-tool tests passed before dispatch.
