# Live Worker GCS archival recovery

Branch `t3/gcs-live-archival-recovery` starts at `aeb7e0f0ff343e7600e3b93c946a6f3dc3da1b55` from `origin/t3/gcs-archiver-checkpoint-parity`. The Go submodule is `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`.

The [GCS fixture run](https://github.com/auenkr/cadence-rust/actions/runs/47788329907) passed on `b7c90274fc9b26df0323f26479d5d0367e21e8c1`. Its artifact identifies the Go seed test as `39917f57883645fc5859bc5dcb9a994c676ef865400701e825d002de04380fd8` and the Rust resume test as `96bb9c96c557ee7a9aabd6ca84ff699196d3798201cb7017a6a8c24109b9f3ac`. The live gate reuses the separate Worker processes, Go History database heartbeat read and same-activity retry checks from the [passing live S3 run](https://github.com/auenkr/cadence-rust/actions/runs/47779330599) at `07d89e3c812b185d4de9788fb9c55985d003c101`.

The live lane runs the pinned Go Frontend, Matching and History against MySQL. The Go Worker writes part zero to fake-gcs-server. A proxy then holds the Go Worker's upload of part one, and the gate requires that part one is absent in GCS. An admin describe call reads the activity record in the Go History database and verifies that its checkpoint is attached to the started attempt, has `CurrentPageNumber: 1` and points to the event after part zero. After SIGKILL, the Rust Worker has to complete the same scheduled activity on the next attempt, with the expected start-to-close timeout from the prior attempt. The proxy must observe the Rust existence lookup and upload of part one, with no Rust requests for part zero, including a lookup by its bare filename. Part zero's SHA256 must be unchanged. The archive must contain the two object names derived from the pinned Go naming helper, the signal payloads must match, and the pinned Go reader must page through the complete source history including termination.

Local checks covered Python syntax, workflow YAML and shell syntax, whitespace, and a lightweight HTTP probe for chunked forwarding, holding and discarding Go part one, and forwarding the replacement upload. Neither production implementation changed. The live gate uses the existing fake-gcs-server image on a standard GitHub runner with a fresh Cargo target.

## Reproduction

```sh
gh workflow run frontend-mixed-gate.yml -R auenkr/cadence-rust \
  --ref t3/gcs-live-archival-recovery -f worker_gcs_multipart_checkpoint=true
```

The `worker-gcs-redelivery` artifact retains source and run metadata, emulator image ID, stage exit codes, the built Rust Worker SHA256 (`rust-binary.sha256`), and the live executable SHA256 (`gate/run/rust-worker-running-sha256.log`). A successful job requires the two Rust hashes to match and verifies the running Go binaries the same way. It also records the pinned Go reader hash, the database checkpoint, the request trace, part hashes and the Go reader output. Retention is three days.

## Dispatch

Both runs are on `452ca892d0dd944e4e0ba0816bbb7d96562e6b0a`.

| GitHub Actions run | State at handoff |
| --- | --- |
| [Live GCS recovery](https://github.com/auenkr/cadence-rust/actions/runs/47792508216) | In progress. The Rust Worker SHA256 and live conclusion are pending. |
| [Fresh workspace clippy and tests](https://github.com/auenkr/cadence-rust/actions/runs/47792507658) | In progress. Dispatched with `clean_target=true`. |
