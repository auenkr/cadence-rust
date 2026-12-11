# Cadence evaluations

The GitHub Actions workflows live in [`.github/workflows/`](../.github/workflows/). Run builds, Docker gates, and Go and Cargo validation on the public repository's standard GitHub-hosted runners as described in [AGENTS.md](../AGENTS.md).

| Previous path | Current location |
| --- | --- |
| `Benchmark/` | [`benchmark/fixed-arrival/`](benchmark/fixed-arrival/README.md) for fixed-arrival SDK benchmarks, capacity runs, and reports |
| Two-CPU throughput goal | [`benchmark/sdk-capacity/`](benchmark/sdk-capacity/README.md) for synchronized, CPU-isolated clients using the frozen echo workflow |
| `tests/benchmark/` | [`benchmark/paired/`](benchmark/paired/README.md) for paired-run comparison, resource collection, and report verification |
| `tests/frontend-gate/benchmark/` | [`e2e/frontend-gate/benchmark/`](e2e/frontend-gate/benchmark/) for the paired runner and Go SDK driver within the Frontend gate's Go module |
| `tests/gates/`, `tests/docker-drop-in/`, `tests/replication/` | [`e2e/`](e2e/) for mixed-service, drop-in Docker, and replication gates |
| `tests/frontend-gate/`, `tests/frontend-soak/`, `tests/history-{repl,swap,soak}/` | [`e2e/`](e2e/) for the existing Go gate and recovery modules |
| `tests/run-go-service-baseline.py`, Matching process probes and evidence collectors | [`e2e/matching/`](e2e/matching/) |
| `rust-cadence-version-workflow/` | [`e2e/version-workflow/`](e2e/version-workflow/) for the existing version-workflow starter and worker |
| `tests/fixtures/` | [`fixtures/`](fixtures/) for parity data shared by the runners and Rust crates |
| `tests/{package.json,package-lock.json,eslint.config.cjs}` | [`evals/`](.) for the npm package shared by compatibility and end-to-end Node probes |
| Other `tests/` compatibility drivers and Go oracles | [`compat/`](compat/README.md) |
| Evaluation-only `scripts/{emit,verify,compare}-*` | [`compat/tools/`](compat/tools/) |

Run `npm ci --prefix evals` to install the shared Node dependencies. The probes load the pinned IDLs from `go/`.

Archived runs remain under [`memory/evidence/`](../memory/evidence/) and [`artifacts/`](../artifacts/). Use the recorded source SHA when reproducing an archived run. For active performance branches based on the previous layout, rebase after their in-flight runs finish, then use this map to update any new workflow or script paths before dispatching against the reorganized tree.
