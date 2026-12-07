# Worker GCS multipart checkpoint gate

Integration base `c60ca3ec705c4c89aa9dbb025ea9044f2300aa1b`. Pinned Go reference `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`.

Go's `common/archiver/gcloud/historyArchiver.go` stores each iterator blob as a separate object named with the concatenated FarmHash fingerprints of domain, workflow and run, followed by the failover version and part number. Each object contains only the JSON array of history batches. After a successful write or an existence hit, `saveHistoryIteratorState` records the next `CurrentPageNumber` and the iterator state. A failed upload returns its original error before advancing the checkpoint. Without a progress manager, the part number stays at zero. Go's connector checks for the bare filename and writes under the URI path. Rust preserves these details in `cadence-common/src/cloud_archiver/write.rs` and maps the Go heartbeat payload in `cadence-worker/src/archiver/progress.rs`.

The runner reuses the Frontend fake-gcs-server and the S3 fixture gate's build and evidence flow. The pinned Go writer uses its production GCS connector to write part zero, then a connector wrapper returns a retryable 503 for the part-one upload. The Go SDK's converter writes the captured checkpoint bytes. The Rust test loads those bytes through the Worker codec, requires that the Go-written object is the only part before retry, rejects a reread from event 1, and verifies the completed checkpoint and both Go-derived object keys. It compares part zero byte for byte and reads the two pages through Rust's production GCS reader, comparing the complete batches to the Go fixture.

The checkpoint passes through a file between test executables, with fixture history sources on both sides. This covers the writer, checkpoint codec, real emulator storage and the reader. Live activity heartbeat storage, Worker replacement, and deletion remain outside this gate.

## Reproduction

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust \
  --ref t3/gcs-archiver-checkpoint-parity -f worker_gcs_checkpoint=true
```

Add `-f worker_s3_checkpoint=true` to validate the existing S3 fixture gate in the same dispatch. Each backend uses a separate standard Ubuntu runner and a fresh uncached Cargo target. The runner checks formatting for the fixture, runs Worker clippy followed by Worker package tests, then runs the ignored interoperability test against the emulator. The three-day `worker-gcs-checkpoint` artifact records both source SHAs, run URL, target directory, test executable SHA256s, the emulator image ID and logs, stage exit codes, the Go-computed object keys, and both checkpoint payloads. The Rust hash identifies the executable that used the production writer and reader.

## Dispatch

Both checkpoint jobs started on head `b7c90274fc9b26df0323f26479d5d0367e21e8c1`. The conclusion and executable hashes were pending at handoff. Local checks were limited to shell syntax, workflow YAML parsing, and `git diff --check`. [GitHub Actions run 47788329907](https://github.com/auenkr/cadence-rust/actions/runs/47788329907)
