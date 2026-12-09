# Release v0.5.1 (2026-12-09)

Release source is `a66533a4959aaade2a209ef8a8789b04c36be6a8`. Cargo.lock
SHA-256 is `9ff76d07d437c47950871514c09fa9cc8146b0ccc0f9dad9d62f968a4ba1f132`.
The Go submodule is `1942827eba428917911824b8b701d0ff9861fb73`.

## Verified before dispatch

- The exact lockfile had zero vulnerability matches on both the original and
  current RustSec snapshots, down from 20 vulnerability matches in the
  v0.5.0 lock. Five unmaintained warnings remained. No advisories were ignored.
  [RustSec](https://github.com/auenkr/cadence-rust/actions/runs/48281284209)
- Fresh workspace formatting, Clippy, and tests passed with 4,092 tests
  passed and 47 ignored. DynamoDB Local restart and the DNS fixture passed.
  [Workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48281284902)
- The SQLite SDK restart, in-place SQLite upgrade from v0.5.0, MongoDB
  SDK restart and Go interoperability, and DynamoDB Local SDK restart
  all passed at the same release source.
  [Candidate evidence](https://github.com/auenkr/cadence-rust/blob/238b0098c15149c63f4f8bd9a08fd4798312e80f/memory/evidence/v051-release-candidate/README.md)

## Publication started

`master` fast-forwarded to the release source. The [Docker Hub publish run](https://github.com/auenkr/cadence-rust/actions/runs/48289866016)
was dispatched from that exact commit with `tag=v0.5.1`, `namespace=auenkr`,
and `push_latest=false`. Its packaged Go SDK checks on MySQL and DynamoDB
Local run before registry pushes. The five versioned image tags were absent
at preflight.

The run was in progress at handoff. Verify the final packaged smoke results,
the three Rust executable hashes, the five registry manifest digests, and
the matching source revision and service selectors before creating the
GitHub release at the exact source commit. The GitHub tag and release were
absent when the run was dispatched.
