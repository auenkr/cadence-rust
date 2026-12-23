# Cadence evaluations

Use the [published quickstart](../README.md#run-the-published-release) to try the server. Use the checks below to reproduce release or source results. The quickstart tests a pinned image. Building a branch exercises its source, which can differ from that image.

## Select a check

Run one command at a time from the repository root with GitHub CLI access to the public `auenkr/cadence-rust` repository. The commands dispatch existing workflows on standard hosted Linux runners. See [project instructions](../AGENTS.md) for resource limits.

| Question | GitHub Actions command |
| --- | --- |
| Do the analysis tests, probe lint, observer self-check and SDK driver checks pass? | `gh workflow run eval-checks.yml --ref master` |
| Does the published Compose example run a Go SDK echo before and after restart? | `gh workflow run quickstart.yml --ref master` |
| Does the workspace pass formatting, strict Clippy and tests in a fresh target? | `gh workflow run rust-ci.yml --ref master -f clean_target=true` |
| Can SQLite reopen v0.5.0 state and advance the existing workflow? | `gh workflow run sqlite-e2e.yml --ref master -f sqlite_v050_upgrade=true` |
| Can SQLite reopen v0.5.1 state and advance the existing workflow? | `gh workflow run sqlite-e2e.yml --ref master -f sqlite_v051_upgrade=true` |
| Do Go History calls, PostgreSQL TLS and native storage interoperability pass? | `gh workflow run matching-dependency-oracles.yml --ref master` |
| Can two Rust Matching nodes recover with Go peers? | `gh workflow run matching-mixed-gate.yml --ref master -f fresh=true` |
| Does the Frontend mixed cluster pass SDK checks? | `gh workflow run frontend-mixed-gate.yml --ref master -f fresh=true` |
| Can History recover across process and MySQL restarts? | `gh workflow run history-mysql-socket-recovery.yml --ref master` |
| Does Rust Worker recover from SIGKILL against a Go baseline? | `gh workflow run docker-dropin-e2e.yml --ref master -f worker_impl=rust -f worker_only=true -f canary=false` |

Find the run with `gh run list --branch master --limit 10`. Inspect it with `gh run view RUN_ID --json url,headSha,conclusion,jobs`. Record the URL, head SHA, conclusion, service mix, backend and executable SHA-256 values for mixed runs in [evidence](../memory/evidence/). Check individual job logs for skipped tests, allowed failures and retries. The [December snapshot](../memory/evidence/performance-snapshot-20261211.md) includes the archived hashes and exceptions.

## Test and benchmark sources

- [Compatibility probes](compat/README.md) compare SDK and wire behavior against the pinned Go reference. [Shared fixtures](fixtures/) serve multiple runners. Crate-specific tests and fixtures stay in the [Rust workspace](../rust/).
- [Matching harness](e2e/gates/README.md) documents its launch flags and database choices. [Docker scenarios](e2e/docker-drop-in/) cover split-service deployments.
- [Fixed-arrival benchmarks](benchmark/fixed-arrival/README.md) measure behavior at a specified offered rate. [SDK capacity](benchmark/sdk-capacity/README.md) isolates the load generator. [Paired comparisons](benchmark/paired/README.md) collect resource and latency data for matched runs.
- Compare runs with the same workload, storage durability, CPU allocation and client settings. Check completions, failures and dropped requests alongside latency. The [History polling experiment](../docs/rust-vs-go-differences.md) shows why a single concurrency level can mislead.

## Check the single-cluster canaries

Run `gh workflow run docker-dropin-e2e.yml --ref master -f worker_impl=rust -f db=mysql -f canary=true`. Repeat with `db=postgres` and `db=cassandra`. Each run includes the SDK sample and restart job plus basic and advanced canaries against both Go and Rust. The advanced suite adds search attributes, batch operations and filestore history and visibility archival. Both suites exclude the cross-cluster parent because they start one cluster.

The [result checker](e2e/docker-drop-in/check_canary.py) requires a completion and zero failed, cancelled, terminated or timed-out executions for sanity and each enabled direct child. Nested cancellation and batch targets deliberately end without completing. An empty result, malformed status or unsuccessful CLI query fails the check. To inspect an advanced artifact, run `python3 evals/e2e/docker-drop-in/check_canary.py closed.json --advanced` from the repository root with the extracted JSON path. Omit `--advanced` for a basic artifact.
