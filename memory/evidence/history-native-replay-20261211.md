# Native History echo replay

This diagnostic measures the Rust History engine on the fixed nonsticky Go SDK echo shape. The service target is 3,899 sustained durable SDK echoes/s on two logical server CPUs, which allows 0.512952 CPU-ms per successful workflow for the whole server. The replay begins from origin/master `531efebc617373abe6e0b6b5b5a1cdd8fca7d9a0`. The crate-native fixture and replay compile only as tests.

## Capture

[Capture run 48692072932](https://github.com/auenkr/cadence-rust/actions/runs/48692072932) succeeded at `38927e936`. It ran the unchanged Go SDK driver over the four-role pinned Rust SQLite deployment from [bundle run 48640697536](https://github.com/auenkr/cadence-rust/actions/runs/48640697536). The fixture uses the same 1,024-character echo, TChannel, stickiness disabled, and SDK version as the throughput work. The capture ran 200 warmups and 256 measured requests at concurrency 128, with all 256 results equal to the input and zero SDK errors. The capture operated on distinct server and SDK CPU pairs. It selected one run with the activity start in the decision completion batch and one with a standalone Matching start. Both have 11 events. The script read the API history, the original version-0 ThriftRW batches, and the closed execution row from SQLite. It repeated the physical and API reads after SIGKILL of all four roles and reopen on the same SQLite files, and checked equality.

| Capture identity | SHA-256 |
| --- | --- |
| Capture archive | `796057b1b367494aa37a4e569bd3adbb161865dadc6993504fcc095d3c67e4ef` |
| Retained capture | `397810b1fc58c125715a6fd2a18a0f90a8f46e89d0f2294f48747f0688c3eb41` |
| SDK driver | `e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970` |
| Live History | `a59248a81692d4b3a1d8b9619e9e6d40eacfc99ec05b7fc3c80ae40e9584d962` |
| Live Frontend and Matching | `bb3d040a9bcfa092c55f60629b8f8002f441fd91cdde85ae0698c4863b0562aa` |
| Live Worker | `f36250ef188ca6b120417406befea0dfefed38a7086cafafaa8379c466c3a11a` |

[Capture artifact](https://github.com/auenkr/cadence-rust/actions/runs/48692072932/artifacts/16475829319)

## Scope and reproduction

The test drives the same native engine entry points as the live workflow. The timed run exercises active-domain checks, workflow and shard guards, mutable-state preparation, decision validation and application, event construction, append batch encoding, task row encoding, and the synchronous-ready fixture stores. The fixture stores apply the real requests, check the next-event condition and retain the resulting state and batch bytes. Capture verification verifies the batch boundaries, event order, links, payloads, persisted closed-state fields and blob round trips. Separate untimed inputs exercise condition failure after an append, retry, stale shard ownership, duplicate and conflicting starts, premature or stale outcomes, and decision rollback. Test clocks replay recorded progress within a workflow and the engine allocates fresh workflow run and task IDs.

The measurement excludes the service RPC and SDK request paths, queue polling and actual task delivery, notification fanout, competing shard writers, SQL execution and durability. It includes in-memory fixture and request construction CPU. A separate row measures the SQL execution-state encoder over the snapshots from each successful transition. That row is the only standalone codec cost added to the engine envelope. The event-batch encoding and history-read decoding measurements use captured batches to give scale. Event encoding already runs inside the engine envelope, and the engine may avoid decoding some batches via its cache. Do not add those figures to the envelope.

Start the hosted measurement with `gh workflow run history-replay.yml --ref t3/diagnostic-history-replay`. It builds with thin LTO and 16 codegen units in a fresh runner target. The test executable checks both captures before any timed batch. Each worker has its own current-thread Tokio runtime and an assigned logical CPU, reuses 32 workflow harnesses, and clears execution and history state outside the timed intervals. The measurement alternates CPU assignment and balances batch sizes and order of clocked versus unclocked modes. The primary number uses one thread CPU and wall sample around each group of 32 workflows. Per-transition estimates come from a separate paired run with thread CPU timestamps at engine-call boundaries. The reducer is `python3 evals/benchmark/history-replay/summarize.py <artifact>/replay.log`. Archived fixtures allow repeating the measurement after the capture artifact expires.

To recapture, dispatch with `-f capture=true`. The capture step uses the read-only runtime bundle from run 48640697536 and verifies its runtime and SDK hashes and the source trees of the Go driver, Go submodule and overlay. If the bundle expires, regenerate it using the pinned [media workflow](https://github.com/auenkr/cadence-rust/blob/b1a99c65a7d29914e82874ee1e85133b7677628b/.github/workflows/sqlite-media-wait.yml) and update the download run ID.
