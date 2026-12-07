# Worker scanner idle poll validation

The mixed gate builds Rust scanner source `90c791f774c0f309f181883982e63b84f319e27f` on `t3/validate-scanner-poll-impact`. The Go server and Worker baseline use submodule `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`, which pins Go SDK `v1.4.0-rc.3`. Both arms use the same MySQL and Go Frontend, Matching, and History topology. The Rust arm changes only the Worker image, and the harness checks the standalone running Worker binary against its build SHA256. The SDK smoke uses cadence-samples `cc365fe999740e61b1bca45816fedd5b6adaa876`.

## Runtime sample

- The test-only Compose overlay enables the pinned Go Matching server's existing Prometheus reporter on loopback. The harness waits for timeout counters to appear for both types on the regular `cadence-sys-tl-scanner-tasklist-0` queue. It takes two scrapes at least 125 seconds apart, before the on-demand scanner workflow starts, and records the interval and end-minus-start counter deltas for activity and decision. An idle sample requires positive timeout deltas and zero new regular-list task matches for both types. `scanner-idle.exit` records sample validity independently of the smoke.
- `poll_timeouts_per_tl` counts Matching task matcher context expirations, including cancellation. The delta measures timeout completions during the scrape window. Poll starts, successful or failed client RPC counts, and simultaneous in-flight client polls require different instrumentation. The accompanying DescribeTaskList snapshots show recent distinct identities and timestamps. Go Matching's `poller_count_per_tl` gauge also counts the identity cache. Multiple loops sharing a Worker identity collapse to one entry.
- Go's two decision pollers share regular and sticky queues. Rust's two decision pollers use the regular queue. Both implementations use the regular queue for scanner activities. Matching's `__sticky__` series aggregates sticky queues across the entire system domain, including unrelated Workers. Its deltas are supplied as context and excluded from the scanner counts. Regular decision-list results therefore cover different proportions of each implementation's decision traffic. Counts from this single sample give observed idle completions without establishing execution saturation or a before/after Rust speedup.
- Each arm runs the pinned SDK helloworld workflow, then starts the production task-list scanner workflow on demand after the idle sample. It checks for a scanner activity heartbeat or a history event confirming completion of that activity. If a metric fails to appear or the sample contains regular task matches, the harness still attempts the smoke and preserves both outcomes.

## Reproduce on GitHub Actions

```sh
gh workflow run docker-dropin-e2e.yml --repo auenkr/cadence-rust \
  --ref t3/validate-scanner-poll-impact \
  -f db=mysql -f worker_impl=rust -f worker_only=true \
  -f worker_scanner_idle=true -f canary=false
```

The `docker-dropin-e2e-out` artifact contains `source.txt`, `rust-binary.sha256`, the Go and Rust running Worker process hashes, per-arm smoke evidence, filtered metric scrapes, and `scanner-idle.tsv`. The Rust image uses a fresh build with Docker caching disabled for this gate.

The mixed validation was in progress at handoff on head `e7feb9f92191adf6cb20d44dc235c9a3192818f0`. The binary hashes, sample and conclusion are pending. [Mixed gate run](https://github.com/auenkr/cadence-rust/actions/runs/47786355915)

The source branch's existing clean-target Worker package dispatch tested scanner source `90c791f774c0f309f181883982e63b84f319e27f` and was also in progress at handoff. [Worker package run](https://github.com/auenkr/cadence-rust/actions/runs/47785326125)
