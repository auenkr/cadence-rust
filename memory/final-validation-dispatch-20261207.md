# Final Cadence Rust validation dispatch

Workflow contracts audited against `origin/master` at `6d37fd1fca469a25f5b184d014d4f583df0fc493` on 2026-12-07. This is a dispatch guide. The final master SHA is pending, and this audit produced no new CI results. Row numbers match the [December 2 revalidation](master-revalidation-20261202-post-canary.md).

## Dispatch and evidence

1. Once the final master commit is selected, set `FINAL_SHA` to its full commit ID. Freeze master for the run or use a dedicated validation branch pointing to that exact master commit. Set `REF` to that branch name, check its remote tip against `FINAL_SHA` before dispatch, and check the Actions run's `headSha` afterward. Recheck these workflow contracts if `.github/workflows/` or the harnesses changed after the audited commit. Keep the same SHA across all groups.
2. Use `gh workflow run <workflow>.yml -R auenkr/cadence-rust --ref "$REF"` with one `-f key=value` per table input. Double-quote `"rust_ref=$FINAL_SHA"` and single-quote JSON inputs where shown. Run row 1 first and require fresh workspace Clippy followed by workspace tests. Then submit rows 2–29 in order in manageable batches, with row 30 and the long release lanes scheduled after workspace CI. The ordinary manual dispatches have distinct run IDs and can overlap on standard hosted runners. Each drop-in dispatch already runs both canary workflows in parallel. Finish the release lanes before publishing.
3. Record each run URL, exact `headSha`, attempt, conclusion, and Rust SHA256s before the three-day artifacts expire. Read run metadata with `gh run view "$RUN_ID" -R auenkr/cadence-rust --json url,headSha,attempt,conclusion,jobs` and fetch evidence with `gh run download "$RUN_ID" -R auenkr/cadence-rust -n "$ARTIFACT" -D "$DEST"`. For the Frontend rows, also verify both commits in `commit.txt`. Paths below are relative to the named downloaded artifact unless stated otherwise.

## Revalidation matrix

| # | Workflow | Dispatch inputs |
|---|---|---|
| 1 | rust-ci | `clean_target=true` |
| 2 | history-mixed-gate | `fresh=true database=mysql outbound=grpc two_history=true` |
| 3 | history-mixed-gate | `fresh=true database=mysql outbound=grpc two_history=false` |
| 4 | history-mixed-gate | `fresh=true database=mysql outbound=tchannel two_history=true` |
| 5 | history-mixed-gate | `fresh=true database=mysql outbound=tchannel two_history=false` |
| 6 | history-mixed-gate | `fresh=true database=postgres outbound=grpc two_history=true` |
| 7 | history-mixed-gate | `fresh=true database=postgres outbound=grpc two_history=false` |
| 8 | history-mixed-gate | `fresh=true database=postgres outbound=tchannel two_history=true` |
| 9 | history-mixed-gate | `fresh=true database=postgres outbound=tchannel two_history=false` |
| 10 | history-mixed-gate | `fresh=true database=cassandra outbound=grpc two_history=true` |
| 11 | history-mixed-gate | `fresh=true database=cassandra outbound=grpc two_history=false` |
| 12 | history-mixed-gate | `fresh=true database=cassandra outbound=tchannel two_history=true` |
| 13 | history-mixed-gate | `fresh=true database=cassandra outbound=tchannel two_history=false` |
| 14 | history-mixed-gate | `fresh=true database=postgres outbound=grpc two_history=true queue_v2=true` |
| 15 | history-mixed-gate | `fresh=true database=mysql outbound=grpc two_history=true all_rust_recovery=true` |
| 16 | history-mixed-gate | `fresh=true database=mysql outbound=grpc two_history=false s3_archival=true gcs=true` |
| 17 | frontend-mixed-gate | `fresh=true rust_ref=$FINAL_SHA database=mysql two_cluster=true rust_history=true two_history_graceful=true rust_history_side=active` |
| 18 | frontend-mixed-gate | `fresh=true rust_ref=$FINAL_SHA database=mysql two_cluster=true rust_frontend_active=true` |
| 19 | frontend-mixed-gate | `fresh=true rust_ref=$FINAL_SHA database=postgres two_cluster=true rust_history=true two_history_graceful=true rust_history_side=active` |
| 20 | frontend-mixed-gate | `fresh=true rust_ref=$FINAL_SHA database=postgres two_cluster=true rust_frontend_active=true` |
| 21 | frontend-mixed-gate | `fresh=true rust_ref=$FINAL_SHA database=cassandra two_cluster=true rust_history=true two_history_graceful=true rust_history_side=active` |
| 22 | frontend-mixed-gate | `fresh=true rust_ref=$FINAL_SHA database=cassandra two_cluster=true rust_frontend_active=true` |
| 23 | frontend-mixed-gate | `fresh=true rust_ref=$FINAL_SHA database=mysql repl_rust_cluster=A` |
| 24 | frontend-mixed-gate | `fresh=true rust_ref=$FINAL_SHA database=mysql repl_rust_cluster=B` |
| 25 | history-es-visibility | `es_flavor=elasticsearch kafka_auth=true kafka_tls=false` |
| 26 | history-es-visibility | `es_flavor=elasticsearch kafka_auth=false kafka_tls=true` |
| 27 | matching-mixed-gate | `fresh=true` |
| 28 | matching-production-validation | `lane=postgres` |
| 29 | matching-cassandra-mixed-gate | Defaults |
| 30 | frontend-soak | `rate=10 duration_minutes=70 lanes=["go-baseline","rust"]` |

| Rows | Effective defaults and evidence |
|---|---|
| 1 | Empty `package` selects the workspace. Leave special-purpose switches false and `heap_profile_run_id` empty. `clean_target=true` disables Rust caching and sets `$RUNNER_TEMP/cargo-target-final`. Check `rust-ci-logs` for `commit.txt`, `target-dir.txt`, `clippy.exit` and `test.exit` (both 0). Workspace CI has no mixed service process hash. `workspace-format.exit` reports the separate non-gating workspace format check. |
| 2–16 | `mysql`, `grpc`, `two_history=true`, debug (`release=false`), `history_jemalloc=false`. `queue_v2` is a string choice. Default `false` inherits dynamic config, `true` fills in missing enable flags, and `off` forces queue v1. Row 14 repeats the explicit v2 case. Row 15 retains Go Worker despite the input name. Row 16 selects the archival-only path, which forces two-History testing off. Keep the Worker-only switches and unused archival/recovery switches false. Artifact `history-mixed-gate-<db>-<outbound>-s3<bool>-gcs<bool>-q2<value>` contains `rust-binaries.sha256` (server and standalone History), `head-sha.txt` and `gate.log`; require `GATE SUMMARY failed: []`. |
| 17–24 | `kafka=true`, `es=false` (Elasticsearch flavor), `s3=false`, `gcs=false`, `two_history=false`, `outbound_transport=grpc`, empty `repl_run_tag` and Worker-only switches false. Default `rust_history_side=standby` applies unless overridden. The graceful harness requires `rust_history=true` and `rust_history_side=active`. A nonempty `repl_rust_cluster` selects the separate History replication harness before the two-cluster branch. `rust_ref` otherwise follows the branch name. Artifact `frontend-mixed-gate` contains `binary.sha256` (server build), `logs/rust-history-binary.sha256` (History in 17/19/21/23/24), `commit.txt` and `gate.log`. Read the harness summary and check `gate.exit`. Rows 23/24 use the standalone History hash for the runtime under test. |
| 25–26 | `two_history=false`; Kafka auth and mTLS are separate runs. A run-specific target builds all three Rust binaries, now including Worker. Artifact `history-es-visibility-elasticsearch-kafka-auth-<bool>-tls-<bool>` contains `rust-binaries.sha256`, `head-sha.txt` and `gate.log`. |
| 27–29 | MySQL default extra args are `--matching-restart --matching-failure-recovery --matching-idle-check-seconds 3`; Cassandra defaults to `--matching-restart --matching-idle-check-seconds 3`. PostgreSQL diagnostics default to false. Rows 28 and 29 already build in fresh targets. Artifacts `matching-mixed-gate`, `matching-production-postgres` and `matching-cassandra-mixed-gate` each contain `binary.sha256`, `gate.log` and `gate.exit`. |
| 30 | MySQL Go baseline and Rust Frontend+Matching arms with Go History/Worker. Debug and profiling switches stay at defaults. Use `soak-rust/rust-binary.sha256` and `soak-rust/SHA256SUMS`. Check `soak-verdict/verdict.md` for `RUST OVERALL: PASS` as well as both arm results, since the comparison command is piped through `tee`. |

For row 8, the historical retry followed a Prometheus scrape exception. For row 28, it followed a Go baseline failure. Preserve the original attempt and failure stage if either recurs. An input correction requires a new dispatch. A failed-job rerun retains the original run SHA.

## End-to-end and benchmark before release

| Lane | Workflow and inputs | Required evidence |
|---|---|---|
| MySQL | `docker-dropin-e2e` with `db=mysql worker_impl=rust worker_only=false archival=true canary=true` | Drop-in, basic canary Go/Rust, advanced canary Go/Rust all pass. |
| PostgreSQL | `docker-dropin-e2e` with `db=postgres worker_impl=rust worker_only=false archival=true canary=true` | Same five jobs. Basic canary uses PostgreSQL; advanced canary uses MySQL. |
| Cassandra | `docker-dropin-e2e` with `db=cassandra worker_impl=rust worker_only=false archival=true canary=true` | Same five jobs. Basic canary uses Cassandra; advanced canary uses MySQL. |
| Full paired benchmark | `frontend-matching-benchmark` with `sdk_openloop=false database=mysql shape=echo rust_services=frontend,matching,history,worker requests=1000 warmup=10 repetitions=5 concurrency=1,16,64 payload_bytes=1024` | `frontend-matching-paired-benchmark-echo` contains `rust-binary.sha256`, `go-binary.sha256`, `drivers.sha256`, `head-sha.txt`, `source-head.txt`, `artifact-verification.json` and the workload results under `paired-benchmark/`. Check the strict verification step and compare throughput, latency and resource measurements from the paired run. |

- Drop-in defaults to `db=mysql worker_impl=go worker_only=false archival=false canary=true`, with samples pinned to `cc365fe999740e61b1bca45816fedd5b6adaa876`. With the inputs above, the split Compose lane checks image-only substitution, SDK samples and restart with Rust Frontend, Matching and Worker and Go History. The parallel Rust canary arms exercise the all-Rust server image. Both canaries default to 12 minutes. Collect the embedded server, History and Worker hashes from `rust-binary.sha256` in `docker-dropin-e2e-out`, `canary-rust` and `canary-advanced-rust`. Record any difference with build inputs. The split lane and canaries exercise distinct server topologies even when their Rust image hashes agree. A green advanced canary can include tolerated archival visibility failures. Read its summary and errors alongside the conclusion.
- Both called canaries currently use the default `fresh_build=false` and may reuse a Rust binary cache keyed from source inputs. The parent workflow exposes no freshness input. For separately forced canary rebuilds, the standalone workflows accept `fresh_build=true` (`canary` also accepts `database`).
- Leave `control_ref` empty for the MySQL benchmark to execute the strict artifact verifier on the dispatch SHA. The prior release also used a three-arm comparison with a control. That comparison is supplementary because setting `control_ref` skips strict verification. The paired path builds a fat-LTO Rust image with BuildKit caching. `fresh_build`, `source_ref` and `service=all` apply to the SDK open-loop path, so select all four Rust services via `rust_services` and pin the dispatch ref for the paired run. Defaults used above include no sticky execution, profiling, tracing or explicit rate cap. [Prior release gates](progress-20261203-pause.md) · [Three-database release checklist](progress-20261205-pause.md)
- For final integrated coverage beyond the release checklist, `sqlite-e2e` uses the pinned samples ref by default and records `sqlite-e2e-out/rust-binaries.sha256`. `replication-simulation` defaults to the five all-Rust cross-cluster scenarios (`default`, `activeactive`, `activepassive_to_activeactive`, `activityretryfailover`, `clusterredirection`). Use one dispatch and collect each `replication-<scenario>/rust-binary.sha256`, `head-sha.txt` and `sim.exit`.

## Concurrency and Worker variants

- All matrix and release workflows above set `cancel-in-progress: true`. Ordinary manual `rust-ci` uses ref/event/package/run ID; its push group ends in `push`. History mixed uses ref, DB, outbound, two-History, S3, GCS, queue mode, all-Rust recovery, SHA and run ID. Frontend mixed uses ref, DB, ES flavor/flag, GCS, graceful/History/two-cluster flags, History side, active Frontend, replication cluster/tag and run ID, plus multipart terms. History ES uses ref, ES flavor, Kafka auth/TLS and run ID. MySQL/Cassandra Matching and Frontend soak use ref/run ID, while production Matching uses run ID alone. Drop-in, SQLite and the two canaries have separate prefixes with ref/run ID. The paired benchmark adds a mode term (`legacy` for the paired path) to ref/run ID. A new ordinary dispatch therefore leaves earlier manual samples running.
- Current Worker-only dispatches can cancel earlier work on the same ref. History's `worker_parent_close`, `worker_parent_close_transfer` and `worker_domain_deprecation` replace the ordinary History job and have a ref+mode job group. Frontend's `worker_s3_redelivery`, `worker_gcs_multipart_checkpoint`, `worker_scheduler` and `worker_async_recovery` replace the normal gate and use a fixed mode suffix in place of the run ID. The S3/GCS checkpoint combinations also affect the group. `rust-ci worker_live_rebalance=true` uses a fixed live-rebalance suffix and selects the focused job. Keep these off in the historical rows and serialize dispatches with the same Worker group. Replication Simulation also uses a fixed ref group, `replication-sim-<ref>`. Run the full scenario array together to avoid cancelling a previous subset.
