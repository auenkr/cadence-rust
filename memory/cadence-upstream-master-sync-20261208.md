# Cadence upstream master sync, December 8, 2026

The Go gitlink advances from `1a6c60a635692bcf024483204b2e339f09aef7be` to `1942827eba428917911824b8b701d0ff9861fb73`. The recursive Cadence IDL pin is `19b37edb042d365f994161deaa32ef9b7aec29c4` at both revisions. Reproduce the audit with `git -C go diff 1a6c60a63 1942827eb` and check the current upstream head with `git ls-remote https://github.com/cadence-workflow/cadence.git refs/heads/master`.

- [#8648](https://github.com/cadence-workflow/cadence/pull/8648) registers the History queue in Frontend and Worker. Frontend accepts predefined YAML and JSON-encoded inline configuration, caches the producer under the ID `history`, and publishes both async APIs using the workflow ID's owning History shard. The producer requires the domain and request ID, wraps the complete versioned ThriftRW envelope in the existing gRPC enqueue request, and preserves typed History errors. The Kafka path includes the same envelope identity fields. Workers retain History queue references during reconciliation without starting a broker consumer.
- [#8661](https://github.com/cadence-workflow/cadence/pull/8661) changes only the Go submodule's GitHub issue validator and its JavaScript tests. The gitlink includes those files. The range has no new RPC schema, generated Thrift definitions or dynamic configuration keys. The enqueue RPC and Thrift envelope field IDs 20 and 22 were already defined upstream at the previous pin.

The unit coverage exercises both request types, queue config decoding, invalid identities, History client creation, shard selection, metrics and typed errors. Rust statically restricts the producer input to the envelope type. The existing Go codec oracle also decodes the complete Rust History envelope, including its nested payload bytes. Go's TChannel client rejects the enqueue RPC with `Feature not supported on TChannel`; Rust returns the same BadRequest when that transport is selected. The pinned Go SQL and NoSQL factories and Rust History inject unsupported stores for this experimental queue. The MySQL drop-in workflow validates normal SDK and canary traffic against the pinned code. Producer coverage uses a recording History client to verify the enqueue boundary.

## GitHub Actions evidence

Use `scripts/ci/gh-run.sh dispatch rust-ci.yml t3/upstream-sync-20261208 package=<crate>` for each affected package. Run the workspace with `clean_target=true` and no package input. Run `scripts/ci/gh-run.sh dispatch docker-dropin-e2e.yml t3/upstream-sync-20261208 db=mysql canary=true worker_impl=rust` for SDK samples, process restart, and the basic and advanced canary matrices.

| Run | Head | Conclusion |
| --- | --- | --- |
| [Rust formatter](https://github.com/auenkr/cadence-rust/actions/runs/48116619083) | `96c5e79f3` | Success. Patch applied in `afee0e638`. |
| [Frontend](https://github.com/auenkr/cadence-rust/actions/runs/48116800394) | `afee0e6385dd2fbf4ca0b03862d882860c6ad91e` | Cancelled after formatting passed. Superseded by the Kafka configuration fix below. |
| [Worker](https://github.com/auenkr/cadence-rust/actions/runs/48116807713) | `afee0e6385dd2fbf4ca0b03862d882860c6ad91e` | Cancelled after formatting passed. Superseded by the Kafka configuration fix below. |
| [Service Core](https://github.com/auenkr/cadence-rust/actions/runs/48116815237) | `afee0e6385dd2fbf4ca0b03862d882860c6ad91e` | Cancelled after formatting passed. Superseded by the Kafka configuration fix below. |
| [Kafka lookup formatter](https://github.com/auenkr/cadence-rust/actions/runs/48117183020) | `1193fd21e` | Success. Patch applied in `dc2500567`. |
| [Frontend](https://github.com/auenkr/cadence-rust/actions/runs/48117421322) | `dc25005674f144147f0c4c9ae04237b880523161` | Success |
| [Worker](https://github.com/auenkr/cadence-rust/actions/runs/48117429437) | `dc25005674f144147f0c4c9ae04237b880523161` | Success |
| [Service Core](https://github.com/auenkr/cadence-rust/actions/runs/48117437536) | `dc25005674f144147f0c4c9ae04237b880523161` | Success |
| [Fresh workspace](https://github.com/auenkr/cadence-rust/actions/runs/48118790011) | `dc25005674f144147f0c4c9ae04237b880523161` | Success |
| [MySQL drop-in and both canaries](https://github.com/auenkr/cadence-rust/actions/runs/48121784463) | `dc25005674f144147f0c4c9ae04237b880523161` | Success on attempt 1. All five jobs passed. |

The Frontend run's `frontend-async-wire-evidence` artifact records `go-decode.exit=0` and `go_decodes_rust_history_envelope=true`. The oracle decodes both History envelopes with the pinned Go codec. The Go formatter patch from that artifact contains spacing only.

The fresh workspace artifact reports exit 0 for formatting, Clippy, workspace tests, the Worker SQL queue check and the Go wire oracle. Clippy ran before tests in the uncached `cargo-target-final` directory. The live comparison built the Matching metrics oracle with SHA256 `7505edc333d52c526e475513c50aa21196864b8f96d38734b0979cce79778ef2`.

The drop-in image passed the SDK sample suite and container restart. Its `docker-dropin-e2e-out/rust-binary.sha256` manifest records:

| Binary | SHA256 |
| --- | --- |
| `cadence-server` | `6c65f6320f1f9c6773466a22ae6022fa238ec6498ccb4924595bdc264b5262cc` |
| `cadence-history` | `fd5f77495ed82cbba99522e10a4c4f81b259494e663d313da5a039ccb0b256ea` |
| `cadence-worker` | `ff8b8fcaee64020c0b513d0251091f2ba95e4c5ef5f4021765279b276906ad6c` |

Both Rust canary jobs reported the same three hashes. The basic Rust canary finished 21 sanity workflows with zero unsuccessful executions. The advanced Rust canary passed the existing thresholds with 21 visibility archival completions and one tolerated failure, and 19 sanity completions and one tolerated failure. The final upstream check returned `1942827eba428917911824b8b701d0ff9861fb73`, matching the gitlink.
