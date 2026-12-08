# History async workflow enqueue at the December 7 Go pin

Go source `1a6c60a635692bcf024483204b2e339f09aef7be` includes
[#8647](https://github.com/cadence-workflow/cadence/pull/8647),
[#8789](https://github.com/cadence-workflow/cadence/pull/8789),
[#8630](https://github.com/cadence-workflow/cadence/pull/8630) and
[#8631](https://github.com/cadence-workflow/cadence/pull/8631).

The generated internal History gRPC service now dispatches EnqueueAsyncWorkflowMessage through the production handler and shard registry. Admission checks the request shard, the WorkflowID hash, payload presence, ThriftRW encoding and request type in Go's order. Unknown wire enum values map to absent values. Persistence field validation follows ID allocation. The same per-shard sequence allocates task and message IDs. An async enqueue lock serializes IDs and writes, and the shard retries ownership loss only if it renewed its own range during the write.

The Go SQL and NoSQL execution-store factories both install an unsupported async queue store. Rust uses that placeholder and the shared datastore rate limiter for both backend families. The plain store error maps to gRPC Unknown with message `async workflow queue persistence is not implemented`. Persistence-specific metering and fault injection from #8630 remain pending. The RPC uses the existing History request metrics.

The pinned Go Frontend still publishes async starts and signal-with-start requests through legacy Kafka. Production support for the shard queue still needs a durable store and consumer lifecycle wiring, including reads, acknowledgments, deletion, deduplication and DLQ handling. The Cassandra outbound domain-queue writer gap is tracked separately in [the upstream sync audit](cadence-upstream-master-sync-20261207.md).

## Validation

Run `gh workflow run rust-ci.yml --ref t3/grpc-async-workflow-enqueue -f package=cadence-history -f clean_target=true`. The tests cover the real gRPC route and fields, admission and persistence validation ordering, unsupported storage, and the renewed-range retry and ownership-loss behavior.

The [clean History run](https://github.com/auenkr/cadence-rust/actions/runs/47972519243) targets `d55fc8fcb4cf200216756381bd04c382a98c22b1`. Conclusion pending. The earlier run on `188f381d6` was superseded by the caller metadata and routing-error corrections.
