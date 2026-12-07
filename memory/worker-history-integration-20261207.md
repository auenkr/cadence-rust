# Worker archival deletion and failed-batch handoff integration

Branch `t3/combined-worker-history-integration` starts from `origin/t3/combined-worker-validation` at `f922fc31f93d19718ed46532c85dcbab6f8ca265`. It merges archival deletion tip `064ba7eaa22235e5df5aab868a33b10a5e4ab3c4` and failed-batch handoff retry tip `bf879523579a1bb9c29abd319de901d0a90f5dd4`. The candidate is `11b43da3adcd4c827b185e81492b33921e21653e` with Go pinned at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`.

The shared archival gate checks the exact MySQL source branch in both cloud lanes. It matches the branch token to the scheduled upload, verifies that the source rows persist during the blocked upload, and requires a successful Rust deletion marker and zero matching rows before the pinned Go reader reads the archive. S3 and GCS retain their backend-specific heartbeat checks, unchanged part 0 verification, and archive event and payload comparisons. The live rebalance gate runs both the successful-timer and failed-batch scenarios with Go and Rust replacements. The failed-batch arms bootstrap the Go system domain and compare the next apply and final outcomes. The existing History transfer, Kafka, scheduler and deprecation modes remain wired through the shared harness.

## Passing source runs

| Gate | Tested head | Conclusion | Rust Worker SHA256 |
| --- | --- | --- | --- |
| [S3 multipart redelivery and source deletion](https://github.com/auenkr/cadence-rust/actions/runs/47793346223) | `bf62c31f002ed52693fb2c898368b6a7ea5c2eab` | Success | `60e4c14dc06db705842afe1597ac9918d8b047a60e770638bc22b33bf1ac0eca` |
| [Successful-timer and failed-batch handoff](https://github.com/auenkr/cadence-rust/actions/runs/47793905348) | `bb90b4dace221db7e3a3fd9d822f6d62a693eb0f` | Success | `4834fb30cf809be018d55afe972aeb5393bfda37df8f772f20d2018545e6b193` |

The source artifacts confirm that the Rust executable hashes match the running processes. Both rebalance comparisons exited 0.

## Integration dispatches

All runs report candidate head `11b43da3adcd4c827b185e81492b33921e21653e` and were in progress at handoff. Integration conclusions and executable hashes are pending. This evidence-only commit follows the candidate and was added after dispatch.

| Gate | Run | Artifact and Rust Worker hash file |
| --- | --- | --- |
| S3 and GCS multipart redelivery and source deletion | [47797492105](https://github.com/auenkr/cadence-rust/actions/runs/47797492105) | `worker-s3-redelivery` and `worker-gcs-redelivery`, each with `rust-binary.sha256` |
| Successful-timer and failed-batch rebalance handoff | [47797492160](https://github.com/auenkr/cadence-rust/actions/runs/47797492160) | `worker-live-rebalance`, `live-rust-binary.sha256` |
| Parent close after Go History ownership transfer | [47797492145](https://github.com/auenkr/cadence-rust/actions/runs/47797492145) | `worker-parent-close-history-transfer`, `rust-worker.sha256` |
| Kafka recovery and DLQ | [47797492685](https://github.com/auenkr/cadence-rust/actions/runs/47797492685) | `worker-async-kafka-recovery`, `rust-worker.sha256` |
| Scheduler timer restart | [47797491990](https://github.com/auenkr/cadence-rust/actions/runs/47797491990) | `worker-scheduler-timer-restart`, `rust-worker.sha256` |
| Domain deprecation | [47797492210](https://github.com/auenkr/cadence-rust/actions/runs/47797492210) | `worker-domain-deprecation-mixed`, `rust-worker.sha256` |

```sh
repo=auenkr/cadence-rust
ref=t3/combined-worker-history-integration
gh workflow run frontend-mixed-gate.yml -R "$repo" --ref "$ref" -f fresh=true \
  -f worker_s3_redelivery=true -f worker_s3_multipart_checkpoint=true \
  -f worker_gcs_multipart_checkpoint=true
gh workflow run rust-ci.yml -R "$repo" --ref "$ref" \
  -f package=cadence-worker -f worker_live_rebalance=true
gh workflow run history-mixed-gate.yml -R "$repo" --ref "$ref" -f fresh=true -f worker_parent_close_transfer=true
gh workflow run frontend-mixed-gate.yml -R "$repo" --ref "$ref" -f fresh=true -f worker_async_recovery=true
gh workflow run frontend-mixed-gate.yml -R "$repo" --ref "$ref" -f fresh=true -f worker_scheduler=true
gh workflow run history-mixed-gate.yml -R "$repo" --ref "$ref" -f fresh=true -f worker_domain_deprecation=true
```

Local checks passed for Python and workflow YAML parsing, MySQL lane shell syntax, 22 harness argument cases, and Git whitespace. Build and mixed-cluster validation run on standard hosted Actions runners in the public repository.
