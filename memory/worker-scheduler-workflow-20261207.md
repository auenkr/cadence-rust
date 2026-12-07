# Worker scheduler workflow audit, 2026-12-07

Sources are the Go gitlink `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`, including `service/worker/scheduler/{workflow,backfill,activity,types}.go`, `common/types/schedule.go`, and the proto mappers. The pinned dependencies are robfig/cron v3.0.1 and cadence-client v1.4.0-rc.3.

- Compared initial policy defaults, start/end boundaries, missed-run watermarks and caps, backfill cursor and budget, selector ordering, delete handling, ContinueAsNew boundaries, BUFFER FIFO handling, bounded CONCURRENT tracking, and activity/watcher retry and timeout options. The Go workflow carries jitter and pause-on-failure fields but does not apply either.
- The cron port now preserves the input location through both calendar and fixed-delay schedules, including a local offset of zero before DST. RFC3339 decoding distinguishes a UTC designator from a numeric offset and rejects leap seconds. The London DST regression covers a cron expression that inherits the input location and an interval that crosses the transition.
- Typed signals now discard malformed payloads as the Go SDK does. A selected typed signal waits for a valid message on its own channel and buffered drains skip invalid messages. Delete signals still ignore their payload. A selected timer only fires the action when its future succeeds.
- Workflow visibility upserts now compact raw JSON and apply Go's HTML escaping while preserving number spellings and string escapes. Unknown task-list kinds in scheduled start requests map to the gRPC INVALID value.
- Added a scheduler replay test with a Go-shaped local-activity marker. It checks the activity result updates the describe query without running the fire handler again. Added a corrupt-pause workflow regression and a raw search-attribute JSON regression.

Go SDK corruption metrics and preservation of the original time-zone location in the replay clock across local-activity markers are shared SDK follow-ups. The Rust replay clock stores nanoseconds alone and emits UTC marker timestamps. The scheduler cron uses the Rust process time zone and chrono-tz for named zones, so host-local or named-zone database differences remain possible. The malformed `TZ=` prefix without a space returns an error in Rust where robfig/cron v3.0.1 panics. The replay fixture is synthetic. A live history handoff or mixed Go/Rust scheduler run was outside this worker's gate.

Validation is the fresh-target `cadence-worker` dispatch of `rust-ci.yml`. Record its exact head, run URL and conclusion when integrating the branch.
