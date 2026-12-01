# cadence-rust

[![rust-ci](https://github.com/auenkr/cadence-rust/actions/workflows/rust-ci.yml/badge.svg?branch=master)](https://github.com/auenkr/cadence-rust/actions/workflows/rust-ci.yml)
[![Release](https://img.shields.io/github/v/release/auenkr/cadence-rust)](https://github.com/auenkr/cadence-rust/releases)
[![Docker Pulls](https://img.shields.io/docker/pulls/auenkr/cadence-rust-history)](https://hub.docker.com/r/auenkr/cadence-rust-history)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](#license)

**A drop-in Rust implementation of the [Cadence](https://github.com/cadence-workflow/cadence) workflow server.** Frontend, Matching and History run in Rust; existing Cadence SDKs, the Go Worker service, Cadence Web and your existing database work unchanged. Switching is a change of Docker image name.

- **Faster:** up to 2.8× the throughput of Go Cadence on MySQL, 1.5× on PostgreSQL, 1.3× on Cassandra, with lower p95 latency ([benchmarks](#benchmarks)).
- **Lighter:** 23–69% less CPU; Frontend uses half the memory, Matching about 40% less.
- **Compatible:** same Thrift/TChannel and gRPC APIs, same persistence schemas (MySQL, PostgreSQL, Cassandra), same dynamic config and defaults. Go behaviour is kept; deviations are tracked in [docs/rust-vs-go-differences.md](docs/rust-vs-go-differences.md) (currently none).
- **Tested against Go:** every service is validated in mixed Go/Rust clusters with the official SDKs, including kill/restart recovery and soak runs, on every database ([evidence](memory/evidence/)).

```sh
docker pull auenkr/cadence-rust-frontend:latest
docker pull auenkr/cadence-rust-matching:latest
docker pull auenkr/cadence-rust-history:latest
docker pull auenkr/cadence-go-worker:latest

# or everything in one container for local development
docker pull auenkr/server:master-auto-setup
```

See [switching from Go Cadence](#switching-from-go-cadence-or-updating-to-the-rust-images) for the one-line change per service.

## Status

- **Rust:** Frontend, Matching, and History.
- **Go:** Worker service.
- **Persistence:** MySQL, PostgreSQL, and Cassandra.
- **Project progress:** [progress dashboard](memory/progress-dashboard.html) and [test and validation evidence](memory/evidence/).

## Repository layout

- `rust/` — Rust server workspace, service implementations, configuration, SQL, and container build.
- `go/` — upstream Cadence Go reference implementation as a submodule, pinned at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`.
- `go-overlay/` — project-owned Go tests and oracle changes applied to the reference checkout.
- `tests/` — SDK compatibility checks, mixed-service gates, recovery and soak harnesses, and fixtures.
- `Benchmark/` — fixed-arrival service benchmark drivers and report tools.
- `scripts/` — Go overlay application and compatibility/oracle helpers.
- `memory/` — migration notes, progress, and reproducible validation evidence.
- `cadence-web/` — pinned Cadence Web submodule, including its upstream Node gRPC client and IDL inputs.

## Getting started

Clone the repository and initialize its submodules, then apply the Go test overlay:

```sh
git clone --recursive https://github.com/auenkr/cadence-rust.git
cd cadence-rust
git submodule update --init --recursive
scripts/go-overlay.sh
```

Build the Rust server:

```sh
cargo build --release --manifest-path rust/Cargo.toml
```

The Docker Hub publish workflow publishes per-service images under the `auenkr` namespace: `auenkr/cadence-rust-frontend`, `auenkr/cadence-rust-matching`, `auenkr/cadence-rust-history`, and `auenkr/cadence-go-worker`, plus the all-in-one `auenkr/server:<tag>-auto-setup` (and `master-auto-setup`). Tags default to the short commit SHA; the workflow can also publish `latest`.

### Run locally (all-in-one, like `ubercadence/server:master-auto-setup`)

`auenkr/server:master-auto-setup` is a drop-in for `ubercadence/server:master-auto-setup`: one container, same ports and environment variables, creates the schema and the `default` domain on start. Inside, History, Matching and Frontend run as Rust processes and the Worker runs the Go binary. Use it for local development; use the per-service images below for production.

In an existing compose file, change only the image:

```yaml
services:
  cassandra:
    image: cassandra:4.1.1
    environment: ["MAX_HEAP_SIZE=256M", "HEAP_NEWSIZE=128M"]
    healthcheck:
      test: ["CMD", "cqlsh", "-u cassandra", "-p cassandra", "-e describe keyspaces"]
      interval: 15s
      timeout: 30s
      retries: 10
  cadence:
    image: auenkr/server:master-auto-setup   # was ubercadence/server:master-auto-setup
    ports: ["7933:7933", "7934:7934", "7935:7935", "7939:7939", "7833:7833"]
    environment:
      - CASSANDRA_SEEDS=cassandra
      - DYNAMIC_CONFIG_FILE_PATH=dynamicconfig/development.yaml
    depends_on:
      cassandra: { condition: service_healthy }
  cadence-web:
    image: ubercadence/web:latest
    environment: ["CADENCE_GRPC_PEERS=cadence:7833"]
    ports: ["8088:8088"]
    depends_on: [cadence]
```

MySQL and PostgreSQL work the same way as with the Go image (`DB=mysql`/`postgres`, `MYSQL_SEEDS`/`POSTGRES_SEEDS`, user and password variables). Pin a build with `auenkr/server:<short-sha>-auto-setup`; update with `docker compose pull && docker compose up -d`.

### Switching from Go Cadence (or updating) to the Rust images

The images use the same layout as the upstream `ubercadence/server:<version>-auto-setup` image (entrypoint, config template, environment variables, schema tools). The only change in your deployment is the image name; keep your existing environment variables, ports, database and volumes.

| Service | Go image (before) | Rust image (after) |
|--|--|--|
| Frontend | `ubercadence/server:<version>-auto-setup` | `auenkr/cadence-rust-frontend:<tag>` |
| Matching | `ubercadence/server:<version>-auto-setup` | `auenkr/cadence-rust-matching:<tag>` |
| History | `ubercadence/server:<version>-auto-setup` | `auenkr/cadence-rust-history:<tag>` |
| Worker | `ubercadence/server:<version>-auto-setup` | `auenkr/cadence-go-worker:<tag>` |

`<tag>` is `latest` or a short commit SHA. Each image presets `SERVICES` for its service (override with `-e SERVICES=...`).

To update to a newer build, change the tag (or `docker compose pull` with `latest`) and restart the services one at a time; persisted workflows continue.

```yaml
# docker-compose.yml
services:
  cadence-frontend:
    image: auenkr/cadence-rust-frontend:latest   # was ubercadence/server:<version>-auto-setup
  cadence-matching:
    image: auenkr/cadence-rust-matching:latest
  cadence-history:
    image: auenkr/cadence-rust-history:latest
  cadence-worker:
    image: auenkr/cadence-go-worker:latest
```

## CI and compatibility workflows

- `rust-ci` — Rust formatting, Clippy, and workspace or selected-crate tests.
- `*-mixed-gate` — run a Rust service with the other Go services and a selected database to check SDK and service interoperability.
- `*-soak` — sustained workflow traffic with service restart and resource monitoring.
- `sdk-matching-benchmark` — paired Go/Rust fixed-arrival service and cluster benchmarks.
- `docker-hub-publish` — builds and publishes per-service Docker Hub images.

## Differences from Go

The Rust port keeps Go behaviour and defaults. Deliberate deviations (currently none) and
rejected candidates are tracked in [docs/rust-vs-go-differences.md](docs/rust-vs-go-differences.md).

## Benchmarks

The [2026-11-30 benchmark report](memory/benchmark-results-3e051a4d0-20261130.md) ([HTML](memory/benchmark-report-20261130.html)) compares Go and Rust (Frontend, Matching and History in Rust, Worker in Go) in the same CI job on GitHub-hosted runners (4 vCPU). No workflow failed in any run.

| Setup | Concurrency | Throughput Go → Rust (wf/s) | p95 latency | CPU Rust/Go | Peak memory Go → Rust (MiB, FE+Matching+History) |
|--|--|--|--|--|--|
| MySQL | 1 | 18.9 → 23.3 (+23%) | −32% | 0.41× | 138 → 100 |
| MySQL | 16 | 39.9 → 67.2 (+68%) | −45% | 0.62× | 165 → 126 |
| MySQL | 64 | 23.3 → 64.7 (+178%) | −64% | 0.34× | 179 → 149 |
| PostgreSQL | 16 | 85.6 → 122.7 (+43%) | −35% | 0.77× | 170 → 128 |
| PostgreSQL | 64 | 77.1 → 115.6 (+50%) | −37% | 0.74× | 185 → 147 |
| Cassandra | 16 | 86.3 → 92.8 (+8%) | −8% | 0.73× | 176 → 127 |
| Cassandra | 64 | 93.2 → 118.7 (+27%) | −18% | 0.74× | 216 → 147 |

| Workload (MySQL) | Rust throughput vs Go | p95 latency | Memory Go → Rust (MiB, FE / Matching / History) |
|--|--|--|--|
| Activities | 1.46× | −36% | 40/31/76 → 18/20/61 |
| Signal and timer | 1.04× | −9% | 33/30/50 → 16/18/34 |
| Child workflows | 1.37–1.51× (5 of 6 runners) | −25 to −33% | 36/31/103 → 17/18/93 |
| Long history | 1.33× | −25% | 97/36/61 → 64/33/52 |

- **Memory:** Frontend uses about half of Go's memory, Matching about 40% less, History 0–25% less.
- **Since that report:** Matching now hands pollers the oldest waiting task first, as Go does, which lowered p95 by 7–11% on MySQL with `transferProcessorMaxPollRPS=1000` at concurrency 16 (the one cell where Rust trailed Go). See [the evidence](memory/evidence/fix-mysql-rps1000-c16-20261130.md).
- **One workflow at a time, unpaced:** Rust runs fast enough to reach History's default 20 permits/s per-shard limiter, which Go stays just under; at the same pace Rust's p95 is lower. See [the root-cause evidence](memory/evidence/fix-c1-root-cause-20261130.md).

## License

Apache License 2.0. This project is derived from Cadence, maintained upstream by [Uber and cadence-workflow](https://github.com/cadence-workflow/cadence). See the upstream license in `go/LICENSE` and the Rust license files.
