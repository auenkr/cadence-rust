# Pinot visibility and Worker archival/replay gates

Base `4a4446171e84d2b8eb7dbe406356b87076477afb` on `origin/master`. Go gitlink `1942827eba428917911824b8b701d0ff9861fb73`. Branch `t3/pinot-archival-lanes-20261209`. All builds and runtime checks run on GitHub Actions. Local checks cover shell syntax, Python parsing and Git whitespace.

## Reproduction

```sh
branch=t3/pinot-archival-lanes-20261209
scripts/ci/gh-run.sh dispatch pinot-visibility.yml "$branch"
scripts/ci/gh-run.sh dispatch frontend-mixed-gate.yml "$branch" worker_s3_redelivery=true worker_s3_multipart_checkpoint=rust-restart worker_gcs_multipart_checkpoint=true
scripts/ci/gh-run.sh dispatch frontend-mixed-gate.yml "$branch" worker_s3_multipart_checkpoint=filestore-restart
scripts/ci/gh-run.sh dispatch rust-ci.yml "$branch" worker_go_system_replay=true
scripts/ci/gh-run.sh dispatch rust-ci.yml "$branch" clean_target=true
```

- The Pinot lane uses MySQL, Kafka, Pinot 1.4.0 and the pinned Go schema/table. History publishes to the Pinot Kafka topic, and Pinot consumes the realtime stream directly. After the Go server exits, the Rust arm launches Frontend and Matching as separate `cadence-server` instances alongside the standalone `cadence-history` and `cadence-worker` binaries. The SDK seeds equivalent workflows in separate domains and compares List, Scan, Count, pagination boundaries, attribute values and the attribute registry. With migration disabled, both Workers skip Elasticsearch indexer startup.
- The S3 and GCS lanes hold history part 1 and the first visibility write before the initial Rust Worker receives SIGKILL. They check part 0 and its checkpoint in Go History, require the original activities to resume on the new Rust Worker, and use pinned Go readers for history and archived visibility. The history assertion includes ordered event IDs/types and original signal bytes. The original Go-to-Rust gate remains available with `worker_s3_multipart_checkpoint=true`.
- The filestore lane compares an all-Go baseline with a Rust Worker on the same Go core. Filestore writes one history file per run. The initial Rust process loads a test-only I/O barrier to stop before creating the history and visibility files. The replacement process uses ordinary file writes. Go Frontend must return matching normalized history events, signal payload and visibility after the restart, and both original activity IDs must appear as completed retries in Go History.
- Replay captures protobuf histories from Go Frontend for the real task-list scanner, Batcher V2, parent-close-policy and archiver workflow code. The first three use controlled activity handlers. The archiver uses the Go server Worker with real filestore history and visibility activities. The history capture requires the recorded local deletion marker. The Rust test requires the expected activity and terminal event in each capture, then replays all decisions with the Worker SDK. This is an offline replay check.

## Actions evidence

| Lane | Source head | Result |
| --- | --- | --- |
| Pinot visibility | `730424134e9e56354c0d55fbfe05cece68846ccd` | Go visibility assertions passed. Rust startup hit a port conflict. [48182105318](https://github.com/auenkr/cadence-rust/actions/runs/48182105318) |
| Pinot visibility with standalone Rust services | `ffd8572037f044632abbeea057840e588448607b` | Go passed. Rust History and Frontend panicked during Pinot client construction. [48184595989](https://github.com/auenkr/cadence-rust/actions/runs/48184595989) |
| Pinot visibility with lazy HTTP client initialization | `0e4d8e1a3c48e19cc8ca60ce71ed8eaaa178aa0f` | Passed. [48186866974](https://github.com/auenkr/cadence-rust/actions/runs/48186866974) |
| S3 restart | `2159bc2be90b61eb4ed5c82d5b7a04cf09573b53` | Passed. [48180602626](https://github.com/auenkr/cadence-rust/actions/runs/48180602626) |
| GCS restart | `50cd5bdba740f43e569f04326ea1abcb354b3d09` | Passed. [48179929307](https://github.com/auenkr/cadence-rust/actions/runs/48179929307) |
| Filestore restart | `730424134e9e56354c0d55fbfe05cece68846ccd` | Passed. [48182105401](https://github.com/auenkr/cadence-rust/actions/runs/48182105401) |
| Go system history replay | `03d41ce958667dd02e5b84b1606710cf48f0d7bd` | Passed scanner, Batcher V2, parent-close-policy and visibility archiver. [48179073171](https://github.com/auenkr/cadence-rust/actions/runs/48179073171) |
| Go system history replay with local deletion marker | `ba7e030998e36fab5f1a1dac2643a9265d64acca` | Passed all five captured histories. [48180888008](https://github.com/auenkr/cadence-rust/actions/runs/48180888008) |
| Fresh workspace formatting, Clippy and tests | `f65609386a1746c16abaff61f75fef738361dc09` | Passed after the replay formatting fix. [48181127564](https://github.com/auenkr/cadence-rust/actions/runs/48181127564) |
| Fresh workspace CI on the split Pinot revision | `ffd8572037f044632abbeea057840e588448607b` | Passed. [48184676843](https://github.com/auenkr/cadence-rust/actions/runs/48184676843) |
| Fresh workspace CI with the Pinot client fix | `0e4d8e1a3c48e19cc8ca60ce71ed8eaaa178aa0f` | Passed. [48186867230](https://github.com/auenkr/cadence-rust/actions/runs/48186867230) |

Workspace formatting, Clippy, tests and compatibility checks passed using the fresh runner directory `$RUNNER_TEMP/cargo-target-final`. The test log confirms `pinot::client::tests::can_construct_pinot_client_during_async_service_startup` passed. The Rust Matching metrics example used SHA256 `15cc0b6b94eb42c5c9d258e1dde925a600f7c2378e79d3bac7166504ec4f6e17`.

The passing Pinot run kept all four standalone Rust services alive throughout the SDK probe, after stopping the Go server. The two normalized observation JSON files were byte-identical. Count returned 3, 1 and 0 for the three filters. List and Scan matched the same rows and page sizes, including the terminal empty pages, and both clusters returned the same search-attribute registry and values. The running binaries matched the build hashes.

| Pinot process | SHA256 |
| --- | --- |
| Go server | `a63472dfba18018e765f479be6f4a4e73582ba237168247767f09cc343a6cdc2` |
| Rust Frontend and Matching | `10f82539be971bbfb49f38f015b88a4fe86a1be2ef5645b25f2d6652c15178ea` |
| Rust History | `fd6df40992fd4fd5d03055ffef044e331a0f8bb6e8975db0f9de7e76c24e4d90` |
| Rust Worker | `84712200b3dc0dbfe477e5ca9281ec8bd10e97f326b0d61086386f29b204eca0` |

Both cloud runs verified checkpoint resume on the replacement Worker, completion of the original visibility activity, and archived reads through pinned Go. S3 used Rust Worker SHA256 `fba26fdb6b1c71087498d0c1e25e4a8ca65cd126d0220e4b1c8e8e51354f4702` and Go server `51d915cb43cc8b656675100603089e81452472807b0bf0111f48cae2b1e47a69`. GCS used Rust Worker `f43a0ffa363c1a8e283841920962569e4f35b2b71efafca9e93cb9d8677a5a05` and Go server `8c92243580c431179d42c8e83537fe3e6e1b44733b32d16b30221aabaabe4979`. Each Rust hash was verified on both running processes.

Filestore matched the Go baseline's normalized history events, signal input and visibility record after both activities retried on the restarted Worker. The two running Rust processes matched build SHA256 `807ec7b5b48f762804a52f5c463ad62b7de93d11380277ebc56aae40493c568d`. The running Go Worker matched server build SHA256 `e660e58bbb5773443d6961f5abae0ce76f8ab91fa92027ccf2cf02b65c691d3e`.

The extended replay used Rust test executable SHA256 `1c2e1f242ab57e7be43eb7647b146ea9af7cd4f9b683b9f5fb9b3e4743dde06d`, Go server `f70796062e33b49bf1a53b7361d388a82c80993d521cb8576c4a68a06e84b948` and capture driver `a722faa51f85165855ba311d3c00c94e1153afabf962d3e0b556a1be7f100997`.

At `2159bc2be90b61eb4ed5c82d5b7a04cf09573b53`, Pinot's Go arm passed the equality queries for all three rows and panicked in Count on `CustomIntField >= 41`. The broker returned SQL parsing error 150 because Go emits the two-argument form of `JSON_EXTRACT_SCALAR` and Pinot 1.4.0 expects three or four arguments. Go `PinotClient.CountByQuery` then dereferenced the absent result table. The Rust server built as `bdd154659cc4d1d2ff3688c10410701bdaf36bb0a3546fc695cc155f2af89d9e` and the run stopped before launching it. The parity probe exercises equality filters and still verifies integer attribute values in returned rows. [48180602837](https://github.com/auenkr/cadence-rust/actions/runs/48180602837)

At `730424134e9e56354c0d55fbfe05cece68846ccd` the Go Pinot SDK probe completed, including supported List, Scan, Count and attribute queries. The running Go server SHA256 was `2a4d974098928a63564e8803bf5735a2a0478fb3a1987c523995041950cf011c`. Rust built with SHA256 `bdd154659cc4d1d2ff3688c10410701bdaf36bb0a3546fc695cc155f2af89d9e` and exited before readiness with `EADDRINUSE` while trying to serve HTTP on 8080. The retry requests an ephemeral HTTP port. The SDK continues to use the configured Frontend TChannel endpoint. [48182105318](https://github.com/auenkr/cadence-rust/actions/runs/48182105318)

The split run superseded the port-only retry at `09d778baaafd4c0ccc53b70682dcbc57a7f44fcb` because `cadence-server` alone cannot launch the standalone History and Worker implementations. [48184205242](https://github.com/auenkr/cadence-rust/actions/runs/48184205242)

The split gate passed the Go baseline, stopped Go, then found that Rust History and Frontend both panicked when configuring Pinot. Tokio rejected a blocking runtime created by `reqwest::blocking::Client::new` in async startup. Pinot now initializes its shared HTTP client on the first blocking query. A Tokio unit test covers creation during async service startup. The failed build recorded Rust server `ed0372bfc99e903ee499caf5705d56bb840d7c6bdd69327178be7028fbb99146`, History `e746a04bdf6121efab720132326f9d188e5cc18fc2aebaf87806df2763811983` and Worker `09668c5f34247a4b864fa5f264fd3a052ccad84bb9b197d9b51c27a14cafe0b9`. The running Go server matched build SHA256 `378209a61ce1cf21750ffd46dbfb834cd5b33ad37e11fa2051a919d929f31129`. [48184595989](https://github.com/auenkr/cadence-rust/actions/runs/48184595989)

The filestore Go baseline at `2159bc2be90b61eb4ed5c82d5b7a04cf09573b53` read an empty history between source deletion and file creation, then indexed the empty event list. It stopped before Rust startup. The Rust Worker build SHA256 was `807ec7b5b48f762804a52f5c463ad62b7de93d11380277ebc56aae40493c568d`. [48180602608](https://github.com/auenkr/cadence-rust/actions/runs/48180602608)

The passing replay used Rust test executable SHA256 `e8d373f5dce8d830bc84dcd215ce6adccd5542ae5caeea61a2b98cd35177540a`, Go server `f70796062e33b49bf1a53b7361d388a82c80993d521cb8576c4a68a06e84b948` and capture driver `242136b4fa446f78abf7e6a5f5243b96b188494c80a73fdd49709d331834492d`. A prior attempt stopped on duplicate Go SDK workflow registration. [48178205833](https://github.com/auenkr/cadence-rust/actions/runs/48178205833)

The first live GCS run persisted part 1's checkpoint with next event ID 10, then restarted Rust, resumed the same activity without touching part zero, and verified history via the Go reader after source deletion. Rust also completed the original visibility activity and wrote both visibility objects. Go Frontend then received an HTTP 404 while opening the visibility object through the emulator's XML media route. The retry translates that emulator route to JSON media without modifying Cadence. Both Rust processes matched build SHA256 `f43a0ffa363c1a8e283841920962569e4f35b2b71efafca9e93cb9d8677a5a05`. The paired S3 run stopped before the kill after the harness's signed HEAD returned HTTP 403 for the held visibility key. Its initial Rust process matched build SHA256 `fba26fdb6b1c71087498d0c1e25e4a8ca65cd126d0220e4b1c8e8e51354f4702`. The S3 retry uses ListObjectsV2 to look up the exact key. [48178205569](https://github.com/auenkr/cadence-rust/actions/runs/48178205569)

The first filestore baseline returned the expected Go history, signal and visibility. The Rust arm inherited Go's open `cadence-archival-0` run and timed out waiting for both write barriers. The artifacts lack the system workflow history needed to diagnose the live handoff. The passing restart gate terminates the baseline archiver after the Go archive reads, giving Rust its own run to interrupt and resume. Live takeover of this open Go filestore archiver run remains unverified. The initial Rust process matched build SHA256 `807ec7b5b48f762804a52f5c463ad62b7de93d11380277ebc56aae40493c568d`. [48178557579](https://github.com/auenkr/cadence-rust/actions/runs/48178557579)

The Pinot baseline created the realtime table, ran SDK workflows and returned the first List row with the expected attribute values. Its fixture expected `ScheduledWorkflow`; the pinned Go SDK registered `main.ScheduledWorkflow`. The Rust binary built as `bdd154659cc4d1d2ff3688c10410701bdaf36bb0a3546fc695cc155f2af89d9e` and the run stopped before launching it. [48178695995](https://github.com/auenkr/cadence-rust/actions/runs/48178695995)

The first cloud dispatch added a 26th input and GitHub rejected the workflow. The lane uses the existing multipart input as a mode selector. The initial cloud run used a history-only probe and was superseded by the history and visibility run. Early Pinot dispatch rejected the job-level runner expression, which now uses `RUNNER_TEMP`. The first replay run stopped at the hosted Go formatter diff. The Rust formatting patch came from [48177774397](https://github.com/auenkr/cadence-rust/actions/runs/48177774397).
