# Worker domain deprecation and task-list scanner integration

Candidate branch: `worker-domain-scanner-integration-20261207`. The validation head is `5c1293147126363091388c5b48de17603a09a03d`. It starts from `worker-scheduler-s3-integration-20261207` at `77e5927fc067d76dfe022b68bbb80fce68f8cbc4` and merges these remote branch tips:

- Domain deprecation retry at `80eab4710d09f88cdba85769b49ba0e584b7f1cb`, including Go ClientBean-compatible Frontend metadata for deprecation and Batcher calls. Its code head `34bcb3619c668b06bc5aae76d1d635be967e017e` passed [clean Worker CI](https://github.com/auenkr/cadence-rust/actions/runs/47781518169) and the [mixed Go/Rust Worker gate](https://github.com/auenkr/cadence-rust/actions/runs/47781517608). The mixed gate matched the build and harness binary SHA256 `b810477e2d03868aa3dab0f68e332bbf22543b5ba5a7a7fdc50bc32fa1564a8c`.
- Scanner activity cancellation at `d1c63129dd2c7e72d4cb35a0ce8a74c9050f332c`. Its code head `ad8bdf76c13a385c502a8a8e4c675ee38f673bda` passed [clean Worker CI](https://github.com/auenkr/cadence-rust/actions/runs/47782580053). Signal-driven daemon shutdown with an active scanner job remains unverified.

The shared harness keeps the Kafka crash/recovery, live multipart S3 checkpoint, scheduler timer restart, and rebalance assertions. Domain deprecation and Kafka recovery share the existing Ringpop readiness check before the standalone Worker starts. Focused gates are mutually exclusive, with multipart checkpoint still a modifier of S3 redelivery. The Go submodule remains pinned at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. Python syntax, 11 focused-mode argument checks, and `git diff --check` passed locally.

## Candidate CI

Both workflow dispatches were verified against head `5c1293147126363091388c5b48de17603a09a03d`. The evidence commit adds only this note.

| Gate | Run | Status at handoff |
| --- | --- | --- |
| Fresh uncached workspace Clippy and tests | [47784472242](https://github.com/auenkr/cadence-rust/actions/runs/47784472242) | In progress, conclusion pending |
| Mixed Go/Rust Worker domain deprecation on MySQL with Kafka and Elasticsearch | [47784472182](https://github.com/auenkr/cadence-rust/actions/runs/47784472182) | In progress, conclusion and Rust Worker SHA256 pending |

```sh
gh workflow run rust-ci.yml -R auenkr/cadence-rust \
  --ref worker-domain-scanner-integration-20261207 -f clean_target=true
gh workflow run history-mixed-gate.yml -R auenkr/cadence-rust \
  --ref worker-domain-scanner-integration-20261207 -f worker_domain_deprecation=true
```

The earlier candidate's [workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/47783449088), [scheduler restart](https://github.com/auenkr/cadence-rust/actions/runs/47783450093), and [live multipart S3 gate](https://github.com/auenkr/cadence-rust/actions/runs/47783449653) run separately at `77e5927fc067d76dfe022b68bbb80fce68f8cbc4`.
