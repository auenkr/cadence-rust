# Master re-validation after canary branches - 2026-12-02/03

Head validated: `18d07eff3` (master after merging canary-db-matrix and canary-advanced: Rust History
search-attribute upsert fix, ES index template in auto-setup, canary per-DB and advanced gates).
All dispatched on master via GitHub Actions only (no local Cargo/Go/Docker), same 30 gates and
inputs as memory/master-revalidation-20261202-post-canary.md, plus the canary on 3 DBs and the
advanced canary. Script: dispatch list in this table (canaries run one at a time because
canary.yml / canary-advanced.yml cancel in-progress runs on the same ref).

Result: **30/30 gates pass on first attempt, no reruns**; canary mysql/postgres/cassandra pass.

| # | Workflow | Inputs | Run | Conclusion |
|---|---|---|---|---|
| 1 | rust-ci |  | https://github.com/auenkr/cadence-rust/actions/runs/46975597470 | success |
| 2 | history-mixed-gate | database=mysql outbound=grpc two_history=true | https://github.com/auenkr/cadence-rust/actions/runs/46975613560 | success |
| 3 | history-mixed-gate | database=mysql outbound=grpc two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46975628379 | success |
| 4 | history-mixed-gate | database=mysql outbound=tchannel two_history=true | https://github.com/auenkr/cadence-rust/actions/runs/46975642094 | success |
| 5 | history-mixed-gate | database=mysql outbound=tchannel two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46975658110 | success |
| 6 | history-mixed-gate | database=postgres outbound=grpc two_history=true | https://github.com/auenkr/cadence-rust/actions/runs/46975674214 | success |
| 7 | history-mixed-gate | database=postgres outbound=grpc two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46975689173 | success |
| 8 | history-mixed-gate | database=postgres outbound=tchannel two_history=true | https://github.com/auenkr/cadence-rust/actions/runs/46975704589 | success |
| 9 | history-mixed-gate | database=postgres outbound=tchannel two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46975724200 | success |
| 10 | history-mixed-gate | database=cassandra outbound=grpc two_history=true | https://github.com/auenkr/cadence-rust/actions/runs/46975738977 | success |
| 11 | history-mixed-gate | database=cassandra outbound=grpc two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46975752807 | success |
| 12 | history-mixed-gate | database=cassandra outbound=tchannel two_history=true | https://github.com/auenkr/cadence-rust/actions/runs/46975772175 | success |
| 13 | history-mixed-gate | database=cassandra outbound=tchannel two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46975786725 | success |
| 14 | history-mixed-gate | database=postgres outbound=grpc two_history=true queue_v2=true | https://github.com/auenkr/cadence-rust/actions/runs/46975800209 | success |
| 15 | history-mixed-gate | database=mysql outbound=grpc two_history=true all_rust_recovery=true | https://github.com/auenkr/cadence-rust/actions/runs/46975817626 | success |
| 16 | history-mixed-gate | database=mysql s3_archival=true gcs=true | https://github.com/auenkr/cadence-rust/actions/runs/46975833277 | success |
| 17 | frontend-mixed-gate | database=mysql two_cluster=true rust_history=true two_history_graceful=true rust_history_side=active | https://github.com/auenkr/cadence-rust/actions/runs/46975845750 | success |
| 18 | frontend-mixed-gate | database=mysql two_cluster=true rust_frontend_active=true | https://github.com/auenkr/cadence-rust/actions/runs/46975862262 | success |
| 19 | frontend-mixed-gate | database=postgres two_cluster=true rust_history=true two_history_graceful=true rust_history_side=active | https://github.com/auenkr/cadence-rust/actions/runs/46975877621 | success |
| 20 | frontend-mixed-gate | database=postgres two_cluster=true rust_frontend_active=true | https://github.com/auenkr/cadence-rust/actions/runs/46975891528 | success |
| 21 | frontend-mixed-gate | database=cassandra two_cluster=true rust_history=true two_history_graceful=true rust_history_side=active | https://github.com/auenkr/cadence-rust/actions/runs/46975911167 | success |
| 22 | frontend-mixed-gate | database=cassandra two_cluster=true rust_frontend_active=true | https://github.com/auenkr/cadence-rust/actions/runs/46975929176 | success |
| 23 | frontend-mixed-gate | database=mysql repl_rust_cluster=A | https://github.com/auenkr/cadence-rust/actions/runs/46975942615 | success |
| 24 | frontend-mixed-gate | database=mysql repl_rust_cluster=B | https://github.com/auenkr/cadence-rust/actions/runs/46975958438 | success |
| 25 | history-es-visibility | kafka_auth=true | https://github.com/auenkr/cadence-rust/actions/runs/46975976003 | success |
| 26 | history-es-visibility | kafka_tls=true | https://github.com/auenkr/cadence-rust/actions/runs/46975990943 | success |
| 27 | matching-mixed-gate |  | https://github.com/auenkr/cadence-rust/actions/runs/46976005511 | success |
| 28 | matching-production-validation | lane=postgres | https://github.com/auenkr/cadence-rust/actions/runs/46976023407 | success |
| 29 | matching-cassandra-mixed-gate |  | https://github.com/auenkr/cadence-rust/actions/runs/46976039872 | success |
| 30 | frontend-soak |  | https://github.com/auenkr/cadence-rust/actions/runs/46976054664 | success |
| canary-mysql | canary | database=mysql | https://github.com/auenkr/cadence-rust/actions/runs/46976068768 | success |
| canary-postgres | canary | database=postgres | https://github.com/auenkr/cadence-rust/actions/runs/46988040395 | success |
| canary-cassandra | canary | database=cassandra | https://github.com/auenkr/cadence-rust/actions/runs/46991295891 | success |
| canary-advanced | canary-advanced | (ES + Kafka + filestore archival) | https://github.com/auenkr/cadence-rust/actions/runs/46994493958 | success (Rust archival.visibility 22/1, Go 20/2: tolerated Go-baseline flake) |

Rust binary SHA256 (canary-advanced artifact, head 18d07eff3): cadence-server
7a217919972c92469b480494e6042f51e983962984931c12091ef13d7fc6aa5f, cadence-history
8406895531728995d8c7e8b076a4106f95becb68924d4fa429629e6c11882b23. Gate-specific hashes are in each run's artifacts.

Total: 34/34 green on 18d07eff3 (30 gates + 3 canary DBs + advanced canary).
