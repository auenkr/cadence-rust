# Shard distributor port: scope finding (2026-12-04)

Branch `shard-distributor` from origin/master 160f45e65. No code yet, because the brief's premise does not match the pinned Go source.

## What the pinned Go (go submodule bb4833c86) contains
- `go/service/sharddistributor/` has **only `canary/`** (~1.2k LOC test app, `cmd/sharddistributor-canary`).
- The shard distributor **server** (handler, leader election, namespace processor, etcd store, loadbalancer, config, wrappers) and its **clients** (clientcommon, executorclient, spectatorclient, proto `.gen/proto/sharddistributor/v1`) live in the external module `github.com/cadence-workflow/shard-manager v0.0.0-20260610143419-4bef35311802` (go.mod line 12).
- `go/common/service/name.go`: `ShardDistributor = "shard-distributor"` is NOT in `service.List`/`ListWithRing`, so Go cadence-server cannot run `--services=shard-distributor`. Cadence only acts as a client: `cmd/server/cadence/server.go:165-210` (spectator plus `NewShardDistributorResolver` wrapping the matching ring) and matching `handler/engine.go` and `tasklist/shard_processor.go` (executorclient). Gated by `MatchingPercentageOnboardedToShardManager`, which defaults to 0.

## What Rust already has
- Client side is already ported: `rust/crates/cadence-matching/src/matching_shard_distributor.rs` (2.1k LOC: executor, spectator, YARPC gRPC), `matching_shard_routing.rs`, `matching_shard_processor.rs`, `cadence-proto` sharddistributor, plus `tests/shard_distributor_go_interop.rs` (ignored, runs against the Go shard-manager handlers).

## External server size (shard-manager @4bef35311802, cloned to /mnt/storage/service/tmp/sm-src/sm)
- About 10.1k non-test Go LOC under service/sharddistributor, including the canary and clients. The server-only part is roughly 6-7k LOC, plus the etcd client (Rust would need the `etcd-client` crate).

## Decision needed (orchestrator/user)
1. Treat it as out of scope: cadence Go never hosts the shard distributor, and the Rust client side is already at parity. Close the council gap with this note. **Recommended.**
2. Port shard-manager as a separate Rust binary/crate (a new product, not a cadence-server `--services` entry, because adding it there would diverge from Go).
