# Stable release qualification, 23 December 2026

The starting revision was `07d1ddb4720221839770e7170e47fb32beb3a175`.
[Previous results](../four-service-20261222/README.md) supersede the three
Matching gaps listed in the [earlier audit](../stable-candidate-20261222/README.md).
The immediate-deletion visibility archival loss and variable 100 starts/s
latency still need investigation. The previous MySQL measurements shared
two logical CPUs across the database and servers. The paired benchmark
requires both Rust and Go to meet the target. Record the two arms separately
as well as the overall conclusion.

## Release checks

- [Initial audit](https://github.com/auenkr/cadence-rust/actions/runs/51401971260)
  at `898e3b23ee397ec49dd3e4dcb8f39182b9419470` failed workflow validation.
  The runner context was unavailable in job-level environment variables.
- [RustSec audit](https://github.com/auenkr/cadence-rust/actions/runs/51402084441)
  at `db4f2a9765182a11558e5864d07f4d075a35f410` uses step-level paths.
  Run `gh workflow run rustsec-release.yml --ref master`. The lockfile
  SHA-256 is `9ff76d07d437c47950871514c09fa9cc8146b0ccc0f9dad9d62f968a4ba1f132`.
- [Image rehearsal](https://github.com/auenkr/cadence-rust/actions/runs/51402434769)
  at `c85e72e304066cf32de166d7e3e154c1f87d944c` uses
  `gh workflow run docker-hub-publish.yml --ref master -f verify_only=true -f push_latest=false`.
  It skips Docker Hub login and both push steps. The packaged SDK check requires
  the same domain and first workflow history to survive a server restart and
  a second SDK workflow to complete on both MySQL and DynamoDB Local.

The audit passed. The downloaded artifact checksums verified and its lockfile
matched the working copy byte for byte. Both [baseline](baseline-summary.md)
and [current](current-summary.md) scans covered 520 packages and returned
zero vulnerability matches and five unmaintained warnings. See the
[scanner and database revisions](provenance.txt).

## Visibility close path

Go's `processCloseExecutionTaskHelper` and Rust's
`process_close_execution_locked` load mutable state before recording closure.
The independent deletion timer can remove that state before either reads it.
The [immediate deletion diagnostic](../four-service-20261222/README.md#archival-timing-on-mysql)
failed on both servers. Keep positive retention where archives matter.

The new ownership change only affects a loaded record. If archival is off,
the visibility writer receives the original allocation. With archival on and
a sampled visibility write, persistence still runs first and the archive
receives the same data. No retention or deletion ordering changed.
