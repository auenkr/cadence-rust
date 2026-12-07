# Worker async Kafka recovery gate, 2026-12-07

- Candidate tested head `3673d015ce911eb61520e72aa26f3099b3be5a56` on `worker-async-kafka-recovery-gate-20261207`. Based on the requested integration snapshot `d93814f2d659723b3faf08830e46da9fb1e7afae`, with Go pinned at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`.
- CI concluded `failure` before either recovery arm ran. Runner Python 3.14 selected the `confluent-kafka==2.8.0` source distribution, and compilation stopped at the missing `librdkafka/rdkafka.h` header. [GitHub Actions run 47768073202](https://github.com/auenkr/cadence-rust/actions/runs/47768073202)
- The retry pins the Worker gate to Python 3.12 and requires a binary wheel of the same Kafka client version. The dependency install runs before the service builds. [Kafka client wheel files](https://pypi.org/project/confluent-kafka/2.8.0/#files)
- The workflow uploads the `worker-async-kafka-recovery` artifact for three days. Evidence paths under `out/` are `source.txt`, `rust-binary.sha256`, `rust/run/rust-binary.sha256`, `{go,rust}/run/service-stack.json`, `{go,rust}/run/kafka-offsets-and-dlq.json`, and `{go,rust}/run/steps.json`. The Rust build uses a fresh dedicated target directory.

## Reproduction

```sh
gh workflow run frontend-mixed-gate.yml --repo auenkr/cadence-rust \
  --ref worker-async-kafka-recovery-gate-20261207 \
  -f worker_async_recovery=true -f database=postgres -f fresh=true
```

The two sequential arms use disposable, identical PostgreSQL and single-partition Kafka setups. Pinned Go Frontend, Matching and History share one process in each arm. Only the separately launched system Worker changes implementation and receives SIGKILL. The gate configures a predefined Kafka queue on Go Frontend, verifies the original malformed record's key and payload on the DLQ, and reads the real group offset from Kafka before killing the Worker. While the Worker is stopped, it adds a distinct malformed record and submits a valid async start through the existing Go SDK. The SDK confirms the execution is absent while the Worker is down and that the result matches after restart.

The broker oracle checks two source-derived predictions. Go's async queue disables Sarama auto-commit and the handler calls `MarkOffset` without `Commit`. Sarama v1.45.2 updates offsets on the configured periodic commit or an explicit commit, and does not flush them on close with auto-commit disabled. The Go arm expects the first malformed record to be replayed to the DLQ and the broker offset to remain unset. Rust stores offsets for periodic commit, so the Rust arm expects offsets 1 and 3 before and after restart and one DLQ copy of each malformed record. [Sarama offset manager](https://github.com/IBM/sarama/blob/v1.45.2/offset_manager.go)

The source comparison and local shell/Python syntax checks are complete. CI has yet to establish broker behavior or SDK completion. The gate covers plaintext Kafka, malformed payload DLQ behavior, and one async start across a Worker process crash. Signal-with-start, failed DLQ publication, TLS/SASL, and an in-flight Frontend RPC at crash time remain open.

## Runtime failure and candidate correction

- The retry at `44220571adf46de3452d17ab324233500de78421` concluded `failure` with both arms started. Rust Worker SHA256 was `19cbbd3048d20bfc8619edcf61329a58809772bc4315953fb914300c93a6e52b`. The standalone Rust Worker exited during diagnostics startup after the Go gRPC Frontend rejected its missing YARPC envelope. Pollers reported the same InvalidArgument. The Rust arm produced no DLQ record before its timeout. [Runtime run 47769322213](https://github.com/auenkr/cadence-rust/actions/runs/47769322213)
- The Go arm verified the first DLQ record, the unset broker offset, Worker SIGKILL, and SDK submission. The absence probe encountered a refused Frontend TChannel connection. The core log shows History never finished membership startup and then exited fatally after exceeding the 30-second Ringpop bootstrap timeout. The Rust arm core also logged a fatal Ringpop bootstrap timeout for Matching. TCP listen readiness had admitted both runs before membership startup. Ringpop v0.10.0 targets the lesser of three joins and the number of other seed addresses. The old core seed list included the Worker that starts later and gets killed. The candidate uses only the continuously running services as seeds for this lane and waits for each core service's startup marker. The SDK probe still requires `EntityNotExistsError`. [Ringpop join source](https://github.com/uber/ringpop-go/blob/v0.10.0/swim/join_sender.go)
- In the pinned Go source, `cmd/server/cadence/server.go` uses the Worker's dispatcher and `OutboundPublicClient` for SDK requests. Go's SDK supplies its client name, versions, caller type and feature flags. The async consumer calls `GetFrontendClient` via the client bean. That outbound overrides the caller to `cadence-xdc-client`, supplies `internal` as the caller type when absent, and uses stored call headers. YARPC gRPC carries the service, caller and encoding as transport metadata. The Rust Worker now applies those two profiles in its common Frontend client, preserving provided deadlines and async application headers. The endpoint supplies the pinned YARPC product token and Tonic appends its transport version. [Go SDK call options](https://github.com/cadence-workflow/cadence-go-client/blob/v1.4.0-rc.3/internal/internal_utils.go) [YARPC gRPC headers](https://github.com/yarpc/yarpc-go/blob/v1.88.0/transport/grpc/headers.go)
- Recovery remains unverified until a new mixed run proves the exact absence response, post-restart workflow result and both arms' broker offsets and DLQ sequences. The Kafka assertions and producer/consumer behavior are unchanged.

## Validation dispatched

Both runs resolved to candidate source `5d63a87567e3da899893cff480f4615a42b11c64` and were in progress at handoff. Conclusions and the retry's Rust binary SHA256 are pending. The mixed artifact's `source.txt`, `rust-binary.sha256`, and both arms' `run/steps.json` and `run/kafka-offsets-and-dlq.json` are the evidence to check after completion.

- Fresh-target Clippy and tests for `cadence-worker`. [Rust CI run 47771684914](https://github.com/auenkr/cadence-rust/actions/runs/47771684914)
- Fresh-target PostgreSQL Worker-only restart over Kafka with pinned Go Frontend, Matching, and History. [Mixed gate run 47771684666](https://github.com/auenkr/cadence-rust/actions/runs/47771684666)
