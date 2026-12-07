# Worker scheduler timer restart gate, 2026-12-07

The existing Frontend SDK gate backfills schedules using a Go Worker. The
scheduler workflow audit records a synthetic Rust replay with a Go-shaped local
activity marker. This runtime gate exercises the real scheduler timer and
same-implementation process restart with each sole Worker implementation.

Both arms use the pinned Go server at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`
for Frontend, Matching and History on a fresh PostgreSQL database per arm. The
application Go SDK worker polls only the target workflow task list. The pinned
Go CLI creates a bounded UTC schedule with two future ticks. The driver checks
the first target result and finds its local activity marker and the second timer
in scheduler history. After SIGKILL of the system Worker, Go History must fire
the existing timer while the target workflow still returns EntityNotExists.
After restart, the second target must complete and the original scheduler run
must close with two fire markers. The first target's run ID must stay unchanged.
The harness records server PIDs before, during and after the restart, and
matches the launched Rust executable hashes to the fresh build. CI compares
the normalized SDK assertions from both arms.

Dispatch from the public repository:

```bash
gh workflow run frontend-mixed-gate.yml -R auenkr/cadence-rust \
  --ref worker-scheduler-runtime-gate-20261207 -f worker_scheduler=true
```

The `worker-scheduler-timer-restart` artifact contains `source.txt` with the
tested Git SHA and run URL, `rust-binary.sha256`, per-arm launched binary
hashes, scheduler checkpoint, process and outcome evidence.

## Dispatched run

- Tested head `b464aea53ad05ec85ab561081e2663af19ea5a58`
- Integration base `05b136eaa` from `origin/worker-validated-integration-20261207`
- Run [47778212687](https://github.com/auenkr/cadence-rust/actions/runs/47778212687)
- Status at handoff: in progress. Conclusion and Rust binary SHA256 are pending.
