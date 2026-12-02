# Drop-in validation plan — 2026-12-02

Target: `auenkr/server:<tag>-auto-setup` (Rust History+Matching+Frontend as separate processes, Go Worker) replaces `ubercadence/server:<tag>-auto-setup` unchanged.
Source: 10 Opus 5.5 slice reviews + GPT 6.2 Sol plan (scores: FE 7, History 7, SDK 6, CLI/Web 6, Docker 6, Persistence 6, Evidence 5, Config/metrics 4; Sol 7).

## Already proven (do not redo)
history-swap-20261113 (Go<->Rust History same DB, 3 DBs), all-rust-cluster-20261114, history-restartgate-20261114 (re-passed 2b2bb8a9c, run 46427522250),
master-validation-20261118 (30 gates), twocluster-alldb-20261114, gate-graceful-deflake-20261114, confirm-cold-restart-20261128, split-image docker drop-in (11-03/11-04, stale).

## Blockers (fix before claiming drop-in)
1. Rust History exports no metrics (registry never scraped; no prometheus/statsd/pprof) — rust/crates/cadence-history/src/wiring/resources/metrics.rs. Verify: curl history metrics port in image.
2. All-in-one image never e2e-passed (ee940315b, 039d2e166 after all gates) — lane docker-allinone-e2e.yml in progress.
3. Cadence Web untested.

## Major
- No startup schema-version check (Go VerifyCompatibleVersion).
- Pinot read store falls back to DB visibility (workflow_visibility.rs:103).
- start-cadence-all.sh: CADENCE_AUTO_SETUP=false unconditionally -> SERVICES without history skips schema/default domain; SIGTERM ignored up to 300 s during startup; history probe hard-codes 7934.
- Matching ~30x more task INSERTs than Go on long histories (perf-long-history-2-20261130).
- Admin history-forward errors mapped to Internal; Thrift undeclared errors may fail encoding.
- Untested: XDC replication with Rust History in gate, Go<->Rust archive read compat, sticky fallback/StickyWorkerUnavailable, query consistency/rejection, blob-size limits, FE/History TLS, admin db scan/membership/rebuild.
- Stale: history-swap (531 commits), history-soak (478, pre-jemalloc pin), docker-drop-in (1332).

## Plan (priority)
P0
1. Merge + pass docker-allinone-e2e (3 DBs, Go vs Rust arm) and java-sdk-e2e; extend with SERVICES subsets, custom config, DB-late-start, SIGTERM during startup, child-death exit, admin CLI calls, cadence-web API curls.
2. Fix History metrics export; scrape-diff metric names/labels vs Go under same workload; run existing dashboard/alert queries.
3. Re-run on master: history-swap, history-soak, frontend-soak, docker-drop-in (all-in-one).
4. Existing-DB upgrade: seed live workflows with current and oldest supported Go tags, swap image on same volumes, finish/query/signal/start, roll back.
5. Upstream suites against the image: go/host (external-cluster fixture, portable shards), cadence-go and cadence-java integration tests.
P1
6. Rolling coexistence: 2 replicas/service, replace one at a time Go<->Rust under load, partition, roll back.
7. Upstream simulations (go/simulation history/replication: queuev2_split, activityretryfailover, activeactive_regional_failover) booting Rust images.
8. Differential traces Go vs Rust (normalized) + SDK replayer on exported histories.
9. SDK edge gates: sticky fallback, strict/rejected query, oversized payload, memo, client-version header, Thrift unknown fields.
10. XDC replication gate (Go active / Rust standby + failover), archive read compat both ways.
P2
11. go/cmd/canary and go/cmd/bench against both images.
12. Pinot read path, schema-version check, TChannel TLS, FE/History TLS lane.
