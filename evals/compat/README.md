# Compatibility checks

Start with the [evaluation guide](../README.md) for the published release, full workspace and mixed-service tests. The checks here isolate specific wire, storage and workflow behavior. Each uses its own fixtures and service topology.

## Reproduce a check

Dispatch one of these workflows from the repository root. GitHub Actions initializes the dependencies each job needs. The commands require write access to the public repository.

| Check | Command |
| --- | --- |
| Probe syntax, lint, path resolution, SDK drivers and the pinned Ringpop SWIM fixture | `gh workflow run eval-checks.yml --ref master` |
| Native History TChannel calls against Go, PostgreSQL TLS, row compatibility and lease fencing | `gh workflow run matching-dependency-oracles.yml --ref master` |
| Matching HTTP and TLS interoperability | `gh workflow run matching-http-tls-interop.yml --ref master` |
| Restart and ownership transfer with real Go peers | `gh workflow run matching-mixed-gate.yml --ref master -f fresh=true` |

For a live CLI check against the published image, follow the [Compose quickstart](../../README.md#run-the-published-release). It uses the CLI inside the container. The [restart check](../../.github/workflows/quickstart.yml) registers a domain over gRPC, starts workflows using the Go SDK over TChannel and retrieves the original execution after restart.

## Find the relevant probe

| Area | What the probe checks |
| --- | --- |
| [Public gRPC](grpc-compat.cjs) and [internal gRPC](internal-grpc-compat.cjs) | Protobuf requests, typed errors, pagination and service calls using the pinned Go IDLs |
| [Go SDK](go-sdk/main.go) | Existing TChannel client and worker, large payloads, activity retry, visibility and history |
| [CLI](cli-compat.sh) | Domain registration, retry and timeout histories by run ID across both transports. The script checks output because the CLI can return zero on errors. |
| [Service workflow](service-workflow-compat.cjs) | Direct Matching partition calls and the workflow and activity event sequence |
| [Scheduling](run-scheduler-compat.py) | Boundaries, missed starts, backfill accounting, deterministic request IDs and overlap policies |
| [History](run-version-history-compat.py) and [serialization](run-history-blob-compat.py) | Version branches, ancestor clipping, branch tokens and binary blobs |
| [Domain updates](run-domain-update-compat.py) and [active-active](run-active-active-compat.py) | Go handler results, errors and persistence interactions |
| [Matching storage](run-matching-storage-compat.py) and [MySQL](matching-mysql-interop/README.md) | Task store rows, paging, range IDs and cross-language reads and writes |
| [Ringpop](run-ringpop-swim-runtime-go-oracle.py) and [shard distribution](shard-distributor-interoperability/README.md) | Membership traces and ownership changes |

## Interpreting results

The [Go submodule](../../.gitmodules) pins the reference implementation. The [overlay](../../go-overlay/) supplies test hooks. The [shared fixtures](../fixtures/) are inputs or expected results. For Ringpop, the workflow regenerates the trace with the pinned Go module and fails if the tracked fixture changes. Investigate any difference before updating a fixture.

The [combined diagnostic runner](run-compatibility.py) uses isolated ports, an embedded server and Go boundary probes. Its logs and `results.json` identify the checks it actually ran. For deployment evidence, use the service-specific workflows and record each binary digest, database and service mix. See the [archived validation results](../../memory/evidence/performance-snapshot-20261211.md) for examples.

The [original migration notes](https://github.com/auenkr/cadence-rust/blob/67e46351114563628e4a8b9a96324b68b0531013/evals/compat/README.md) describe earlier fixture implementations and development environments.
