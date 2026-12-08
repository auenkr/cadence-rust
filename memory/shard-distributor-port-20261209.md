# Shard-distributor server port

Base is Cadence Go `1942827eba428917911824b8b701d0ff9861fb73`. Its `go/go.mod` pins shard-manager `v0.0.0-20261126101855-1f2f7351bc90`. The [Go module archive](https://proxy.golang.org/github.com/cadence-workflow/shard-manager/@v/v0.0.0-20261126101855-1f2f7351bc90.zip) supplies the reference source. The previous [production gate](https://github.com/auenkr/cadence-rust/actions/runs/47945501988) tested Rust Matching against the Go shard-distributor.

## Source inventory

The Go locations below are relative to `service/sharddistributor/` in the module unless shown as module or Cadence paths. Rust paths are relative to `rust/crates/cadence-shard-distributor/src/` unless qualified. Each Go test family maps to tests for its corresponding module. Generated mocks and wrapper templates are represented by Rust test doubles and transport or metrics middleware.

| Go files | Planned Rust modules | Behavior to verify |
| --- | --- | --- |
| Module `proto/internal/uber/cadence/sharddistributor/v1/{service,executor,canary}.proto` | `cadence-proto` bindings from pinned schemas | Unary and streaming descriptors, enum values, field numbers and existing Matching client builds |
| Module `proto/internal/uber/cadence/sharddistributor/store/v1/executor_store.proto` | `cadence-proto::sharddistributor_store` | Wire-compatible persisted protobuf values |
| `store/{store,state,range,rangecover,leaderstore}.go` | `store/{mod,state,range}.rs` | Transaction guard contract, range coverage and namespace state |
| `store/etcd/etcdclient/{client,config,provider}.go`, `store/etcd/module.go` | `store/etcd.rs` | Endpoints, TLS, authentication, timeout, lifecycle |
| `store/etcd/etcdkeys/etcdkeys.go`, `store/etcd/etcdtypes/{state,proto_mappers,time,range}.go` | `store/{keys,values,range}.rs` | Exact etcd key formats, timestamp and enum conversions |
| `store/etcd/executorstore/common/{codec,compression,parse}.go` | `store/codec.rs` | Legacy and current encodings, compression and mixed-format reads |
| `store/etcd/executorstore/{etcdstore,etcdstore_range,namespacewatch,module}.go` | `store/{etcd,watch,range}.rs` | Heartbeats, assignment CAS and revision markers, executor updates, draining, reset, range writes and watch restart |
| `store/etcd/leaderstore/etcdleaderstore.go` | `store/leader.rs` | Election lease, fencing and failover |
| `handler/{handler,executor,interfaces,mappers}.go` | `handler/{mod,executor,mappers}.rs` | Shard and range reads, unary and streaming snapshots, heartbeat and batch RPCs, namespace administration |
| `leader/{election/election,namespace/manager,process/processor}.go` | `leader/{election,namespace,processor}.rs` | Per-namespace elections, processing triggers, reconcile and shutdown |
| `namespaces/{registry,manager/manager,manager/namespace}.go` | `namespaces.rs` | Namespace registry, config synchronization and per-namespace lifecycle |
| `cache/{cache,namespaceshardcache,pubsub}.go` | `cache.rs` | Snapshot versioning, cache initialization, pub/sub and stream updates |
| `ephemeralassigner/{assigner,batcher}.go` | `ephemeral.rs` | Assignment coalescing, batching, guards and throttling |
| `loadbalancer/{loadbalancer,imbalance_metrics,plan/plan}.go` | `balance/{mod,plan}.rs` | Queued assignments, rebalance and placement plan metrics |
| `loadbalancer/strategy/greedy/{assignment_statistics,load,placement,rebalance,statistics}.go`, `loadbalancer/strategy/naive/{placement,rebalance}.go` | `balance/{greedy,naive,statistics}.rs` | Go balancing rules, tie eligibility, load smoothing, limits and cooldown |
| `statistics/stats.go`, `hostname/hostname.go` | `statistics.rs`, `hostname.rs` | Statistics computation and host validation |
| `config/config.go`, module `common/config/*.go`, module `config/{base,development}.yaml` | `config.rs`, server configuration | Defaults and validation, operational configuration, listener and metrics options |
| `wrappers/{grpc,accesscontrolled,metered}/*.go`, `store/wrappers/metered/*.go` | `grpc.rs`, `metrics.rs` | Go status mapping, authorization, RPC and store metrics |
| `sharddistributorfx/sharddistributorfx.go`, Cadence `go/cmd/server/`, gate `go/tests/shard-distributor-real/` | `launcher.rs`, `cadence-server` | Service selection and lifecycle, dependency startup/shutdown and Go-compatible listener |
| `canary/{module,config/*,executors/*,factory/*,faultlog/*,handler/*,latencykind/*,load/*,metrics/*,pinger/*,processor/*,sharddistributorclient/*,sharddistributorexecutorclient/*}.go` | `canary/` | Canary service, ping, load and convergence behavior where enabled |
| `client/{clientcommon,executorclient,spectatorclient}/`, `sharddistributorspectatorclient/factory/` | Existing Matching integration and Go interop drivers | Existing Go executor and spectator clients, and Rust Matching executor and spectator |

## Progress and validation

- Phase 1 inventories the pinned module. Cargo and Go commands run on GitHub Actions.
- Remaining gates are workspace clippy and tests in a fresh runner target directory, a live etcd gate with Go Matching executors plus Go and Rust spectators, and the existing Matching production gate pointed at the Rust distributor. Record head, conclusion, URL and binary SHA256 for each mixed gate.
