# Evaluation tooling layout validation

Branch `t3/organize-evaluation-tooling` builds on `6fc806df4400246cf9a8f023c57154ce9345fe4f`, which removed the Cadence Web submodule. The [evaluation directory map](../../evals/README.md) covers the relocated workflows' inputs, compatibility oracles, fixtures, and benchmarks.

## Checks

Local checks covered 37 paired-tool and 15 fixed-arrival Python tests, the Matching MySQL probe's offline self-check, evaluation Bash/Node/Python/JSON syntax, 40 YAML files, 255 shell workflow steps, and relative Markdown links and Rust fixture includes. Cargo, Go, and Docker validation ran through GitHub Actions.

| Hosted check | Head SHA | Inputs | Conclusion |
| --- | --- | --- | --- |
| [Fixed-arrival SDK benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48462850934) | `b1e41203bc748d662508d0c71b7c641e52cd518a` | `service=matching, source_ref=a43681e9bdd025dc644827884647b971f8d69809, fresh_build=true, duration=6, warmup=2, rate=5` | Failed during the Rust image build. The Python preflight, Go driver build, and Go image build passed. Vendored librdkafka needed Bash in the Alpine builder. |
| [Fixed-arrival SDK benchmark retry](https://github.com/auenkr/cadence-rust/actions/runs/48464943750) | `ebd0b36d2bfd85c074e08c0dbc5e0dbd037c2297` | Same benchmark inputs, with Bash and zlib added to the benchmark-only image build | Success. Both arms completed 5 workflows/s with zero outstanding at the end of arrivals. |
| [MySQL mixed Matching and SDK gate](https://github.com/auenkr/cadence-rust/actions/runs/48462850651) | `b1e41203bc748d662508d0c71b7c641e52cd518a` | `fresh=true`; default restart, failure recovery, and idle checks | Success. Locked npm installation, Node probe checks, SDK workflows, restart, failure recovery, and idle checks passed. |
| [Fresh Rust workspace](https://github.com/auenkr/cadence-rust/actions/runs/48462851953) | `b1e41203bc748d662508d0c71b7c641e52cd518a` | `clean_target=true`; full-workspace clippy and tests | Format and clippy passed. The workspace test step stalled. See the integration check below. |
| [Fresh integration workspace](https://github.com/auenkr/cadence-rust/actions/runs/48467264550) | `182e66636807179096b6484c9889f017883ce9e5` | `clean_target=true`, workspace with the evals move and separate MongoDB test and packaging fixes | Fresh-target selection, clippy, and workspace tests passed. Additional DynamoDB validation running. |

The successful `sdk-matching-benchmark` artifact has `ci.exit=0` and `report.exit=0`. Its manifest records source SHA `a43681e9bdd025dc644827884647b971f8d69809`, Go server SHA256 `849af752b1ec11f2b2989a7082eaa65a3c03852495fdf45254ab7ad404f9313e`, and Rust server SHA256 `a780a3b6dbd0b408ad9074f0ca98d0af5e18dea8e3c952253b20331ed7bbcf5b`. The report identifies this single short pair as pipeline evidence.

The successful `sdk-matching-benchmark` artifact has `ci.exit=0` and `report.exit=0`. Its manifest records source SHA `a43681e9bdd025dc644827884647b971f8d69809`, Go server SHA256 `849af752b1ec11f2b2989a7082eaa65a3c03852495fdf45254ab7ad404f9313e`, and Rust server SHA256 `a780a3b6dbd0b408ad9074f0ca98d0af5e18dea8e3c952253b20331ed7bbcf5b`. The report identifies this single short pair as pipeline evidence.

The mixed gate recorded Rust Matching binary SHA256 `1c5d037d706486c1f04d1425823b0e18fc6dfa5e6a42c4f67b369b2f61bcb7ff` and reported `GATE SUMMARY failed: []`. The `matching-mixed-gate` artifact contains the hash and gate logs.

The workspace and mixed gate exercise the same evaluation paths as the benchmark retry. The watcher-path correction is in `d22212e6b08968cd8aff3533db625eea0e821b4a` and affects the local artifact watcher only.

## Performance branch integration

- `t3/postgres-mysql-capacity-compare` at `25ff26c0b` adds `tests/benchmark/sql_backend_pair.py` and edits `tests/frontend-gate/benchmark/{main.go,paired-run.py}`. After its current run, move the added reporter to `evals/benchmark/paired/` and carry the driver edits into `evals/e2e/frontend-gate/benchmark/`. Reconcile its workflow's added inputs and commands against the relocated paths. [Current run](https://github.com/auenkr/cadence-rust/actions/runs/48463155544)
- `t3/low-end-throughput-memory` at `ee30505d7` adds `tests/benchmark/low_end_runtime.py` and edits `tests/benchmark/collect_resources.py` and `tests/frontend-gate/benchmark/paired-run.py`. Carry the runtime helper and resource changes into `evals/benchmark/paired/` and the runner changes into `evals/e2e/frontend-gate/benchmark/` after its current run. Check import paths and workflow cache/artifact inputs during the rebase. [Current run](https://github.com/auenkr/cadence-rust/actions/runs/48459862965)
