# Combined Worker validation

Branch `t3/combined-worker-validation` starts at `c60ca3ec705c4c89aa9dbb025ea9044f2300aa1b` from `origin/worker-domain-scanner-integration-20261207`. It fast-forwards to History ownership retry tip `7e4481271f8ac24672dedd6a45365a1f74174ae5` and merges live GCS recovery tip `40a9226a780e2c1e0198e563ec6f379db97a6c7e` in `f00cc1e3a39a3ac5170215c2d4e5429a05dfa991`. The Go submodule is pinned to `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`.

| Source validation | Tested head | Conclusion | Rust Worker SHA256 |
| --- | --- | --- | --- |
| [History ownership transfer](https://github.com/auenkr/cadence-rust/actions/runs/47790894906) | `3d73a519c0c79446ea27b3935f8f95b0377c8c27` | Success | `cb3b747d5eaa651e1498a2e0de9cb8fea40f7b846817161282df40acc9fcb306` |
| [Live GCS recovery](https://github.com/auenkr/cadence-rust/actions/runs/47792508216) | `452ca892d0dd944e4e0ba0816bbb7d96562e6b0a` | Success | `cef8c57d59e7477dbc7fe0daf1ccb7f96fe592ce993a4a5d349e8fbeea6e6c4e` |
| [GCS branch workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/47792507658) | `452ca892d0dd944e4e0ba0816bbb7d96562e6b0a` | In progress at handoff | |

Both imported tips add only evidence to their tested source heads. The shared Python harness merged cleanly. Local checks covered workflow YAML parsing, shell and Python syntax, whitespace, and 20 argument cases. The argument cases included both Go and Rust arms for scheduler, deprecation, Kafka recovery, parent close with and without History transfer, and live rebalance, plus Go rebalance capture, S3 plain and multipart, and GCS multipart. The CLI rejects conflicting focused modes and missing modifier prerequisites. The Frontend workflow runs the two cloud backends in separate matrix jobs when both are selected and uses distinct concurrency groups for plain S3, multipart S3, GCS, and dual-backend dispatches. The History workflow passes the transfer flag to both Worker arms and keeps the separate Kafka and Elasticsearch configuration for deprecation. Scheduler, deprecation, Kafka and rebalance received static wiring checks on this head.

## Combined CI

Every dispatch below reports head `44ecd25db9e3cfe0efdd9eaa80e9003bd682b0ad`. Results and combined binary hashes are pending at handoff.

| Gate | CI run | State at handoff |
| --- | --- | --- |
| Fresh uncached workspace Clippy followed by workspace tests | [47794532069](https://github.com/auenkr/cadence-rust/actions/runs/47794532069) | Queued |
| Live Go-to-Rust Worker S3 and GCS multipart recovery | [47794531911](https://github.com/auenkr/cadence-rust/actions/runs/47794531911) | Both backend jobs running |
| Parent-close after Go History ownership transfer | [47794531892](https://github.com/auenkr/cadence-rust/actions/runs/47794531892) | Running |
| Go-to-Rust S3 checkpoint fixture after the runner rename | [47794532024](https://github.com/auenkr/cadence-rust/actions/runs/47794532024) | Running |

```sh
ref=t3/combined-worker-validation
gh workflow run rust-ci.yml -R auenkr/cadence-rust --ref "$ref" -f clean_target=true
gh workflow run frontend-mixed-gate.yml -R auenkr/cadence-rust --ref "$ref" \
  -f worker_s3_redelivery=true -f worker_s3_multipart_checkpoint=true \
  -f worker_gcs_multipart_checkpoint=true
gh workflow run history-mixed-gate.yml -R auenkr/cadence-rust --ref "$ref" \
  -f worker_parent_close_transfer=true -f fresh=true
gh workflow run rust-ci.yml -R auenkr/cadence-rust --ref "$ref" -f worker_s3_checkpoint=true
```

The live cloud artifacts `worker-s3-redelivery` and `worker-gcs-redelivery` record the built Worker hash in `rust-binary.sha256` and validate it against the live process hash. The `worker-parent-close-history-transfer` artifact records the built hash in `rust-worker.sha256` and validates it against the harness copy. The fixture artifact `worker-s3-checkpoint` records the Rust resume test executable hash.
