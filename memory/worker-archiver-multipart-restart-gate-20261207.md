# Worker S3 multipart checkpoint gate, 2026-12-07

Integration base `9292ba67e12edda4aecb127a878de0ba197c8e9e`. The Go writer comes from the pinned submodule at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. No production code changes are included.

The runner launches the existing S3 test backend helper with MinIO preferred. A Go test uses the real S3 writer, Go history iterator and SDK default payload converter. Its history source supplies two batches and a started-event payload large enough to exceed the 2 MiB blob target. The first PUT reaches the S3 backend. The S3 client wrapper rejects the second PUT with a retryable 503, and the test asserts that the only saved checkpoint has `BatchIdx=1` and `NextEventID=2`.

A separate Rust test executable loads the Go bytes through the Worker checkpoint codec and drives the production Rust S3 writer and HTTP store. It requires part zero to be the only object before the attempt, rejects a return to event 1, verifies the completed checkpoint and both stored object keys, and compares the original part zero byte for byte. A paginated read compares both complete batches against the Go fixture, including event order, types and payloads.

The Go-side history manager and Rust history source use fixtures. Checkpoints travel through a file between executables. The test does not exercise MySQL, live activity heartbeat storage or redelivery, the archiver workflow, a real Worker restart, or Go Frontend/History/Matching during a Go-to-Rust Worker swap. The existing cloud mixed gate covers History's inline archival, while the existing Worker start/restart harness does not supply cloud archival and a checkpoint fault. A separate live gate is still needed for that path, plus GCS and history deletion.

## Reproduction

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust \
  --ref worker-archiver-multipart-restart-gate-20261207 -f worker_s3_checkpoint=true
```

The runner performs Worker clippy and package tests with a fresh uncached target and runs the cloud regression on `ubuntu-latest`. The three-day `worker-s3-checkpoint` artifact records `head-sha.txt`, `go-head-sha.txt`, `run-url.txt`, `target-dir.txt`, `s3-server-kind.txt`, both checkpoint payloads, exit files and both test executable SHA256s. The Rust hash is for the actual Rust test executable. There is no Cadence server binary in this gate. Local checks were limited to `bash -n` and `git diff --check`.

## Dispatch

[GitHub Actions run 47768997831](https://github.com/auenkr/cadence-rust/actions/runs/47768997831) tests head `661b613adc1579c042aab8b5255859b0088bc04c`. The run was in progress at handoff. The CI conclusion and executable hashes are pending.

[GitHub Actions run 47769502422](https://github.com/auenkr/cadence-rust/actions/runs/47769502422) failed at head `625680b1fa829a2928c25e7b0beb1b59958c3f4b`. The artifact reports `go-compile.exit=0`, `format.exit=0`, and `clippy.exit=101`. Clippy promoted `cloned_ref_to_slice_refs` to an error in the Rust test's pre-resume object-list assertion. The run stopped before the Worker tests, S3 startup, checkpoint seed, and recovery. The repair compares borrowed slices and still requires exactly one object with the Go-written part-zero key. [Checkpoint artifact](https://github.com/auenkr/cadence-rust/actions/runs/47769502422/artifacts/16037951122)
