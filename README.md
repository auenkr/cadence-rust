# Cadence Rust

> **Maintenance ended in December 2026.** This experiment is no longer maintained. No further fixes or security updates are planned. For ongoing support, see [upstream Cadence](https://github.com/cadence-workflow/cadence).

This experiment ports the [Cadence workflow server](https://github.com/cadence-workflow/cadence) to Rust. Frontend, Matching, History and the system Worker run in Rust. The image includes Go tools for schema setup and the CLI. You still run your own application workers with a Cadence SDK.

## Run the published release

Use Docker with Compose v2.20 or newer on Linux x86-64. The [Compose file](compose.yaml) pins the [v0.5.1 server image](https://github.com/auenkr/cadence-rust/releases/tag/v0.5.1) by digest and starts MySQL 8.0. You need free ports 7933 and 7833. No compiler or Go checkout is required.

```sh
git clone --depth 1 https://github.com/auenkr/cadence-rust.git
cd cadence-rust
docker compose up -d --wait --wait-timeout 300
docker compose exec -T cadence cadence --address cadence:7833 --transport grpc --domain demo domain register --rd 1
docker compose exec -T cadence cadence --address cadence:7833 --transport grpc --domain demo domain describe
```

Look for `Name: demo`, `Status: REGISTERED` and `RetentionInDays: 1` in the last command’s output. Register it once. On subsequent starts, skip registration and run the describe command again.

Point your SDK client and application worker at the same domain and task list. From the host, use `127.0.0.1:7933` for Thrift over TChannel or `127.0.0.1:7833` for gRPC. The server's system Worker does not execute your application code.

This example uses local development credentials, unencrypted RPC and automatic schema setup. Only the two client ports are published, both on loopback. Use a disposable database and keep the example isolated from production data.

| Task | Command |
| --- | --- |
| Diagnose startup | `docker compose ps -a` and `docker compose logs --tail 100 mysql cadence` |
| Stop and keep the database | `docker compose down` |
| Start again | `docker compose up -d --wait --wait-timeout 300` |
| Delete the demo database and all workflow history | `docker compose down -v` |

## What was tested

The [release qualification record](memory/evidence/stable-candidate-20261222/README.md) lists the tested revisions, executable hashes, failures and reruns. The [earlier closeout](memory/evidence/maintenance-closeout-20261222.md) covers the published quickstart.
**The candidate is unreleased.** Frontend, Matching, History and the system Worker all ran in Rust. The Go SDK supplied the external application worker and test traffic. In the [latest benchmark](memory/evidence/four-service-20261222/README.md#sql-candidate-arrival-rates), Rust met the one-second p99 and backlog targets in all three runs at both 25 and 50 starts/s. At 100 starts/s, all 9,000 Rust workflows completed correctly, but p99 rose to 28 seconds and each run ended its arrival window with over 1,870 workflows outstanding.

- **Local demo** passed the [restart check](https://github.com/auenkr/cadence-rust/actions/runs/51005378807). The Go SDK completed an echo workflow on each side of a server restart. The CLI then read the original workflow’s completion event.
- **Published v0.5.1** passed [release checks](memory/evidence/v051-release-candidate/README.md) including SQLite upgrade and restart, MongoDB interoperability and DynamoDB Local restart. The [image build](https://github.com/auenkr/cadence-rust/actions/runs/48289866016) exercised the Go SDK against MySQL and DynamoDB Local.
- **Source canaries** passed all 12 basic and advanced jobs on MySQL, PostgreSQL and Cassandra for Go and Rust [on the first attempt after the startup fix](memory/evidence/four-service-20261222/README.md#canary-readiness-verification). The latest runs completed 3,508 workflows. An earlier MySQL visibility archival failure remains unexplained. These runs used a zero-retention test domain and a two-minute deletion jitter range. They do not cover cross-cluster archival or certify the published image.
- **Compatibility** depends on the service mix, storage backend and workload. The [evaluation guide](evals/README.md) maps checks to those configurations. For Cassandra replication, read the [queue fencing instructions](rust/README.md#cassandra-domain-replication-queue-cleanup) before changing writers.

## Source and license

The [Rust workspace](rust/README.md) contains the services and their crate tests. The [Go reference](https://github.com/cadence-workflow/cadence/tree/1942827eba428917911824b8b701d0ff9861fb73) is pinned as a submodule. The [overlay](go-overlay/) adds compatibility fixtures and test hooks. For a source checkout, run `git submodule update --init --recursive go` followed by `scripts/go-overlay.sh` from the repository root. The overlay modifies the submodule working tree.

Derived from Cadence and distributed under the [Apache License 2.0](LICENSE).
