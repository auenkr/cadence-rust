# Pinot visibility and Worker archival/replay gates

Base `4a4446171e84d2b8eb7dbe406356b87076477afb` on `origin/master`. Go gitlink `1942827eb`. Branch `t3/pinot-archival-lanes-20261209`. All builds and runtime checks run on GitHub Actions. Local checks cover shell syntax, Python parsing and Git whitespace.

## Reproduction

```sh
branch=t3/pinot-archival-lanes-20261209
scripts/ci/gh-run.sh dispatch pinot-visibility.yml "$branch"
scripts/ci/gh-run.sh dispatch frontend-mixed-gate.yml "$branch" worker_s3_redelivery=true worker_s3_multipart_checkpoint=rust-restart worker_gcs_multipart_checkpoint=true
scripts/ci/gh-run.sh dispatch frontend-mixed-gate.yml "$branch" worker_s3_multipart_checkpoint=filestore-restart
scripts/ci/gh-run.sh dispatch rust-ci.yml "$branch" worker_go_system_replay=true
scripts/ci/gh-run.sh dispatch rust-ci.yml "$branch" clean_target=true
```

- The Pinot lane uses MySQL, Kafka, Pinot 1.4.0 and the pinned Go schema/table. Go History publishes to the Pinot Kafka topic, and Pinot consumes the realtime stream directly. The Rust arm starts all four services in one Rust process after the Go server has exited. The SDK seeds equivalent workflows in separate domains and compares List, Scan, Count, pagination boundaries, attribute values and the attribute registry. The Go Worker skips its Elasticsearch indexer in this Pinot mode, per `go/service/worker/service.go`. The separate Pinot-to-ES migration mode is outside this gate.
- The S3 and GCS lanes hold history part 1 and the first visibility write before the initial Rust Worker receives SIGKILL. They check part 0 and its checkpoint in Go History, require the original activities to resume on the new Rust Worker, and use pinned Go readers for history and archived visibility. The history assertion includes ordered event IDs/types and original signal bytes. The original Go-to-Rust gate remains available with `worker_s3_multipart_checkpoint=true`.
- The filestore lane compares an all-Go baseline with a Rust Worker on the same Go core. Filestore writes one history file per run. The initial Rust process loads a test-only I/O barrier to stop before creating the history and visibility files. The replacement process uses ordinary file writes. Go Frontend must return matching normalized history events, signal payload and visibility after the restart, and both original activity IDs must appear as completed retries in Go History.
- Replay captures protobuf histories from Go Frontend for the real task-list scanner, Batcher V2, parent-close-policy and archiver workflow code. The first three use controlled activity handlers. The archiver uses the Go server Worker and a real filestore visibility activity. The Rust test requires the expected activity and terminal event in each capture, then replays all decisions with the Worker SDK. This is an offline replay check.

## Actions evidence

| Lane | Source head | Result |
| --- | --- | --- |
| Pinot visibility | `6295402786b37dcbea009c325bbbb570dccf37c0` | Pending. [48178695995](https://github.com/auenkr/cadence-rust/actions/runs/48178695995) |
| S3 and GCS restart | `913fa3874a552f496b521eb700a6c1c945449164` | Pending. [48178205569](https://github.com/auenkr/cadence-rust/actions/runs/48178205569) |
| Filestore restart | `5435e8b6be20b246bb379f84f15f501386cfd245` | Pending. [48178557579](https://github.com/auenkr/cadence-rust/actions/runs/48178557579) |
| Go system history replay | `913fa3874a552f496b521eb700a6c1c945449164` | Pending. [48178205833](https://github.com/auenkr/cadence-rust/actions/runs/48178205833) |
| Fresh workspace formatting, Clippy and tests | `913fa3874a552f496b521eb700a6c1c945449164` | Pending. [48178205872](https://github.com/auenkr/cadence-rust/actions/runs/48178205872) |

The first cloud dispatch added a 26th input and GitHub rejected the workflow. The lane uses the existing multipart input as a mode selector. The initial cloud run used a history-only probe and was superseded by the history and visibility run. Early Pinot dispatch rejected the job-level runner expression, which now uses `RUNNER_TEMP`. The first replay run stopped at the hosted Go formatter diff. The Rust formatting patch came from [48177774397](https://github.com/auenkr/cadence-rust/actions/runs/48177774397).
