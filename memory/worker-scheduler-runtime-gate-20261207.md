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

## Failed run and retry

- Run [47778212687](https://github.com/auenkr/cadence-rust/actions/runs/47778212687)
  failed at head `b464aea53ad05ec85ab561081e2663af19ea5a58` with Go pinned to
  `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. The Go arm exited `1` at
  `sdk-scheduler-checkpoint`. Its CLI reported `DefaultDomainCache encounter
  case where domain exists but cannot be loaded` immediately after domain
  registration and Worker startup. It never reached the outage.
- The Rust arm exited `0`. Its fresh build and both launched Worker executables
  had SHA256 `fd7dcb2f2a93a49c77e70afb5e731c1cd241131c59002fd7f9f165999a218078`.
  Timer-start event `12` fired while the Worker was down and the second target
  was absent. Scheduler run `00201919-2a37-48fd-bbb5-ca3d17682097` completed
  after restart with two fire markers. The first target kept run ID
  `4ab59322-caf2-4d5b-bc2b-d19d81186791`. The second target completed as run
  `35d56a1b-ecc7-4e2b-aab6-50644b8b5184`.
- In the pinned Go source, `CreateSchedule` starts the scheduler through
  `StartWorkflowExecution`. The Frontend cache lookup by name and the History
  cache lookup by ID precede workflow creation. The cache can find the domain
  in persistence but skip the load during its one-second minimum refresh
  interval. The scheduler itself uses durable timers and dispatches a local
  activity for each fire. The retry handles only that specific pre-start error
  in the SDK gate, with up to six attempts two seconds apart and identical CLI
  arguments. Both Worker arms and all three checkpoint, outage and resume
  assertions still run through the original gate.

```bash
gh workflow run frontend-mixed-gate.yml -R auenkr/cadence-rust \
  --ref worker-scheduler-runtime-retry-20261207 -f worker_scheduler=true
```

Retry run [47780806145](https://github.com/auenkr/cadence-rust/actions/runs/47780806145)
is in progress at head `3471884c057ff60f7bbed6ec5d41a229076ac0ac`. Its conclusion,
fresh Rust binary SHA256 and launched executable hashes are pending. The
`worker-scheduler-timer-restart` artifact is the source for the new hashes.
