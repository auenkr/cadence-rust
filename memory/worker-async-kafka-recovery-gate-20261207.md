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
