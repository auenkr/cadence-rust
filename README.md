# Cadence Rust

Cadence Rust ports the [Cadence workflow server](https://github.com/cadence-workflow/cadence) to Rust. Frontend, Matching, History and the system Worker run in Rust. The image includes Go tools for schema setup and the CLI. You still run your own application workers with a Cadence SDK.

## Run the published release

Use Docker with Compose v2.20 or newer on Linux x86-64. The [Compose file](compose.yaml) pins the [v0.6.0 server image](https://github.com/auenkr/cadence-rust/releases/tag/v0.6.0) by digest and starts MySQL 8.0. You need free ports 7933 and 7833. No compiler or Go checkout is required.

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

For an existing cluster, read the [local upgrade and rollback guide](docs/release-upgrade.md) before switching images. Keep the old image digest and a verified backup of both workflow and visibility data.

## What was tested

The [v0.6.0 qualification record](memory/evidence/stable-20261223/README.md) lists the tested commits, executable hashes, failures and reruns. Clean workspace checks passed 4,114 tests with both the default and DynamoDB-enabled builds. The [RustSec audit](https://github.com/auenkr/cadence-rust/actions/runs/51407051709) found zero known vulnerabilities in the Rust lockfile and five unmaintained dependency warnings.

- **Upgrade and restart** checks advanced existing workflow runs after an [in-place SQLite upgrade from v0.5.1](https://github.com/auenkr/cadence-rust/actions/runs/51406386676), [MongoDB restart](https://github.com/auenkr/cadence-rust/actions/runs/51406668152) and [DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/51406675524).
- **SDK compatibility** checks covered MySQL, PostgreSQL and Cassandra. Twelve basic and advanced Go and Rust canary jobs completed 3,506 required executions with none incomplete. [Live Matching tests](https://github.com/auenkr/cadence-rust/actions/runs/51406653973) included delivery to Go History.
- **Recovery** tests blocked MySQL traffic for three seconds. Rust and Go each completed all 450 measured workflows and recovered in the first [five-second observation window](https://github.com/auenkr/cadence-rust/actions/runs/51413417507).

## Operating limits

**Use positive retention when archival matters.** With zero-day retention, deletion can run before visibility archival. The [archive file checks](memory/evidence/stable-20261223/README.md#drop-in-and-archival-checks) found a missing visibility match on Rust with MySQL and another on Go with PostgreSQL despite passing probes. Jitter alone cannot guarantee a delay.

**Measure capacity on your own deployment.** In [short MySQL benchmarks](memory/evidence/stable-20261223/README.md#fixed-arrivals), Rust met the latency and backlog targets in all three runs at both 25 and 50 starts/s. At 100 starts/s all 18,000 Rust workflows completed, but only three of six runs met both targets. The slowest p99 was 22.85 seconds. The four services shared two logical CPUs with MySQL, which used relaxed durability settings. The paired workflow also requires Go to meet the targets and failed at both 50 and 100 starts/s.

The [evaluation guide](evals/README.md) maps checks to service mixes, storage backends and workloads. For Cassandra replication, read the [queue fencing instructions](rust/README.md#cassandra-domain-replication-queue-cleanup) before changing writers. For ongoing project support, see [upstream Cadence](https://github.com/cadence-workflow/cadence).

## Source and license

The [Rust workspace](rust/README.md) contains the services and their crate tests. The [Go reference](https://github.com/cadence-workflow/cadence/tree/1942827eba428917911824b8b701d0ff9861fb73) is pinned as a submodule. The [overlay](go-overlay/) adds compatibility fixtures and test hooks. For a source checkout, run `git submodule update --init --recursive go` followed by `scripts/go-overlay.sh` from the repository root. The overlay modifies the submodule working tree.

Derived from Cadence and distributed under the [Apache License 2.0](LICENSE).
