# Lazy callback construction for Schedule redirection

In the shared Thrift Workflow dispatch, the optional local Schedule
callback used to be allocated before checking whether the request was
for an applicable Schedule method. Its closure cloned the decoded
Thrift body, caller headers, method, and application state. This ran
on the frozen echo workload's ordinary public calls, even though these
calls never use the Schedule callback.

The dispatcher now passes a factory and borrows the caller context for
the Schedule check. The factory runs only after a Schedule method has
passed the existing selection checks and its request has decoded. The
local callback owns the same data as before and still runs inside the
redirection policy. Ordinary Workflow RPCs skip the extra callback and
the accompanying clones. The shared public dispatcher still supplies
the original headers and deadline to the selected handler.

The old code constructs a Schedule callback once for each Workflow hook
dispatch. The frozen SDK census averages 7.078 public calls per echo.
At 3,899 echoes/s this would construct about 27,597 unused callbacks/s
for that request mix. This is a source-based work count. CPU, package
size and sustainable throughput have not been measured for this change.
[SDK route census](https://github.com/auenkr/cadence-rust/blob/34a313911/memory/evidence/local-activity-dispatch-20261211.md)

[Initial CI](https://github.com/auenkr/cadence-rust/actions/runs/48785423038)
at `7583aa6757b63cb061eafd9ce958aff226308159` stopped at formatting.
[Fresh service-core validation](https://github.com/auenkr/cadence-rust/actions/runs/48785581602)
was dispatched at `83df40407` after applying the hosted rustfmt diff.

The fresh service-core run concluded **success** at
`83df40407bdbae7a7f4c3c2acc37e5dc7e9eb7a5`. The runner checked
workspace formatting, then ran Clippy and 352 service-core tests
(322 unit and 30 integration) with the dedicated
`/home/runner/work/_temp/cargo-target-final` directory. No tests in
those targets failed or were ignored.
[Run](https://github.com/auenkr/cadence-rust/actions/runs/48785581602)
· [Clippy and test logs](https://github.com/auenkr/cadence-rust/actions/runs/48785581602/artifacts/16522683001)
· [Format log](https://github.com/auenkr/cadence-rust/actions/runs/48785581602/artifacts/16522509669)

Fresh [workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48787278353)
and the [Frontend-only mixed Go/MySQL gate](https://github.com/auenkr/cadence-rust/actions/runs/48787278428)
were dispatched from the evidence-only successor `b285f4689`. The
mixed gate explicitly builds the scoped test's source revision.
The [compact package](https://github.com/auenkr/cadence-rust/actions/runs/48785911112)
and [durable split-role benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48786078365)
use the same dispatch change on the qualified SQLite-only package
source.

The [mixed Go/MySQL gate](https://github.com/auenkr/cadence-rust/actions/runs/48787278428)
concluded **success** at workflow revision
`b285f4689955422a076825ae7b2134ef4000c98b`, building Rust revision
`83df40407bdbae7a7f4c3c2acc37e5dc7e9eb7a5` from a fresh target. Rust
Frontend ran with Go Matching, History and Worker. All 299 steps
passed, including SDK child workflow, completed backfill, API coverage
and IPv6 gRPC. The build and gate executable records agree on SHA-256
`0a6b4e6eabcbab84daec89a921a4857e5afc3c6ae8f55c415574064e657df213`.
The workflow and lane exit codes were zero. The downloaded
[evidence ZIP](https://github.com/auenkr/cadence-rust/actions/runs/48787278428/artifacts/16525250195)
matched its published SHA-256
`09d2dd887d9fb9298657e72f79b1b0634bdd81e56749ce68d3cc40268b7cb114`.

The [fresh workspace run](https://github.com/auenkr/cadence-rust/actions/runs/48787278353)
concluded **success** at `b285f4689955422a076825ae7b2134ef4000c98b`.
Formatting passed, then Clippy and the workspace tests ran in the
dedicated runner-local target. All 59 workspace test summaries
reported 4,094 passed, zero failed and 45 ignored. The separate
Worker SQL housekeeping test also passed. All three recorded Clippy
and test exit codes were zero. The
[workspace evidence ZIP](https://github.com/auenkr/cadence-rust/actions/runs/48787278353/artifacts/16524664667)
matched SHA-256
`5baedbe5a9c042bd5542de677d22634029bb2a9af29ef5d47acd878304e6cc26`.
