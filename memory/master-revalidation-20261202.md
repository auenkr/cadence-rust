# Master re-validation - 2026-12-02

Validated head: `aaa403bf4ac9e2afc8e37932cd9f49aa554cf1eb` (origin/master). Same 30-gate set as `master-validation-20261118.md`, dispatched by `gh workflow run <file> --ref master` on GitHub Actions only (no local Cargo/Go/Docker). All 30 runs concluded `success` on the first attempt; no reruns, no Rust failures, no flakes, no stale gates.

Notes:
- Inputs were mapped from dispatch order (the API does not expose workflow_dispatch inputs); they follow the 20261118 table order.
- Pass rule is enforced by the workflows: history/frontend gate jobs run `grep -Fx "GATE SUMMARY failed: []" out/gate.log || result=1`, so success implies the summary was empty (spot-checked run 46851917380: `GATE SUMMARY failed: []`). Soak run success includes its PASS check. Binary SHA256 values are in each run's log.

| Gate | Inputs | Run URL | Head SHA | Conclusion | Class |
|---|---|---|---|---|---|
| rust-ci full workspace |  | https://github.com/auenkr/cadence-rust/actions/runs/46851886932 | `aaa403bf` | success | pass |
| history-mixed-gate | mysql grpc two_history=true | https://github.com/auenkr/cadence-rust/actions/runs/46851917380 | `aaa403bf` | success | pass |
| history-mixed-gate | mysql grpc two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46851948123 | `aaa403bf` | success | pass |
| history-mixed-gate | mysql tchannel two_history=true | https://github.com/auenkr/cadence-rust/actions/runs/46851978359 | `aaa403bf` | success | pass |
| history-mixed-gate | mysql tchannel two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46852010151 | `aaa403bf` | success | pass |
| history-mixed-gate | postgres grpc two_history=true | https://github.com/auenkr/cadence-rust/actions/runs/46852042059 | `aaa403bf` | success | pass |
| history-mixed-gate | postgres grpc two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46854920865 | `aaa403bf` | success | pass |
| history-mixed-gate | postgres tchannel two_history=true | https://github.com/auenkr/cadence-rust/actions/runs/46854951387 | `aaa403bf` | success | pass |
| history-mixed-gate | postgres tchannel two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46854983937 | `aaa403bf` | success | pass |
| history-mixed-gate | cassandra grpc two_history=true | https://github.com/auenkr/cadence-rust/actions/runs/46855017254 | `aaa403bf` | success | pass |
| history-mixed-gate | cassandra grpc two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46855050841 | `aaa403bf` | success | pass |
| history-mixed-gate | cassandra tchannel two_history=true | https://github.com/auenkr/cadence-rust/actions/runs/46855082991 | `aaa403bf` | success | pass |
| history-mixed-gate | cassandra tchannel two_history=false | https://github.com/auenkr/cadence-rust/actions/runs/46857724313 | `aaa403bf` | success | pass |
| history-mixed-gate | postgres grpc two_history=true queue_v2=true | https://github.com/auenkr/cadence-rust/actions/runs/46857756800 | `aaa403bf` | success | pass |
| history-mixed-gate | mysql grpc two_history=true all_rust_recovery=true | https://github.com/auenkr/cadence-rust/actions/runs/46857787226 | `aaa403bf` | success | pass |
| history-mixed-gate | mysql s3_archival+gcs | https://github.com/auenkr/cadence-rust/actions/runs/46857818184 | `aaa403bf` | success | pass |
| frontend-mixed-gate | mysql two_cluster rust_history active two_history_graceful | https://github.com/auenkr/cadence-rust/actions/runs/46857851749 | `aaa403bf` | success | pass |
| frontend-mixed-gate | mysql two_cluster rust_frontend_active | https://github.com/auenkr/cadence-rust/actions/runs/46857885081 | `aaa403bf` | success | pass |
| frontend-mixed-gate | postgres two_cluster rust_history active two_history_graceful | https://github.com/auenkr/cadence-rust/actions/runs/46860722758 | `aaa403bf` | success | pass |
| frontend-mixed-gate | postgres two_cluster rust_frontend_active | https://github.com/auenkr/cadence-rust/actions/runs/46860757090 | `aaa403bf` | success | pass |
| frontend-mixed-gate | cassandra two_cluster rust_history active two_history_graceful | https://github.com/auenkr/cadence-rust/actions/runs/46860790111 | `aaa403bf` | success | pass |
| frontend-mixed-gate | cassandra two_cluster rust_frontend_active | https://github.com/auenkr/cadence-rust/actions/runs/46860821836 | `aaa403bf` | success | pass |
| frontend-mixed-gate | mysql replication repl_rust_cluster=A | https://github.com/auenkr/cadence-rust/actions/runs/46860853011 | `aaa403bf` | success | pass |
| frontend-mixed-gate | mysql replication repl_rust_cluster=B | https://github.com/auenkr/cadence-rust/actions/runs/46860884282 | `aaa403bf` | success | pass |
| history-es-visibility | kafka_auth=true | https://github.com/auenkr/cadence-rust/actions/runs/46862336408 | `aaa403bf` | success | pass |
| history-es-visibility | kafka_tls=true | https://github.com/auenkr/cadence-rust/actions/runs/46862367707 | `aaa403bf` | success | pass |
| matching-mixed-gate | MySQL | https://github.com/auenkr/cadence-rust/actions/runs/46862400315 | `aaa403bf` | success | pass |
| matching-production-validation | postgres | https://github.com/auenkr/cadence-rust/actions/runs/46862431273 | `aaa403bf` | success | pass |
| matching-cassandra-mixed-gate |  | https://github.com/auenkr/cadence-rust/actions/runs/46862462319 | `aaa403bf` | success | pass |
| frontend-soak | default lanes | https://github.com/auenkr/cadence-rust/actions/runs/46862493473 | `aaa403bf` | success | pass |

## Result
30/30 gates fresh-green on master. Zero failures.
