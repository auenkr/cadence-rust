# Task-list scanner cancellation with active jobs

Base is `origin/worker-s3-integration-20261207` at `b363e55baded2d315943f8c60b45651ea82a2a1d`. The Go scanner is pinned at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b` and its SDK is `go.uber.org/cadence v1.4.0-rc.3`.

- In the pinned Go `scanner/workflow.go::TaskListScavengerActivity`, the activity starts the scavenger, heartbeats every ten seconds while it is alive, and checks its context after each heartbeat. Rust already followed that heartbeat cadence and handled workflow cancellation observed through the heartbeat response.
- On cancellation, Go `tasklist/scavenger.go::Scavenger.Stop` stops submissions and waits for both the executor's workers and the scan loop. `executor/executor.go::fixedPoolExecutor.Stop` closes the stop channel and waits for workers already executing jobs. The Go persistence wrappers pass the activity context into each call, and `common/backoff/retry.go::ThrottleRetry.Do` selects on that context during retry delays, including the service-busy retry in `deleteTaskList`.
- Rust had returned the cancellation response as soon as it flipped the scavenger's alive flag. Its scan loop and workers were detached, and a busy conditional delete could keep retrying after the flag flipped. The activity now joins the scan loop and executor before returning. Shutdown wakes blocked submissions, idle workers, and persistence retries. The synchronous Rust task-store interface still requires already-running persistence calls to return before they can be joined.
- `stop_joins_active_delete_without_retrying_after_cancellation` holds a persistence delete open, verifies that the stop path yields while the delete is running, then releases it with a throttling error and requires stop to complete without another delete. The queue and executor wakeup tests also run in the Worker package.

## Worker daemon shutdown

The SDK's explicit `activityWorker.Stop` closes its stop channel. `baseWorker.Stop` waits up to `WorkerStopTimeout` (default zero) and then cancels its background activity context. The SDK activity task poller skips reporting activity completion while shutting down. In the pinned Go server, `scanner.Scanner.Start` starts SDK workers without retaining a handle, and `service/worker.Service.Stop` does not invoke SDK stop for those scanners. Go daemon shutdown therefore provides no scanner executor join guarantee.

Rust `service::stop_modules` joins its poller handles. The shared Rust `ActivityWorker::run` selects on stop around `poll_and_process`. That can drop the poller future while the separately spawned activity is running, and it does not pass daemon shutdown into that activity's context. This change covers cancellation delivered to the scanner activity. Signal-driven behavior with a verified active cleanup job remains unmeasured. A mixed-cluster daemon test would need to hold or observe such a job through SIGTERM and compare what Go History records. The existing `tests/docker-drop-in/worker-restart.sh` uses SIGKILL and verifies a fresh activity attempt and heartbeat after restart.

The [follow-up audit](worker-scanner-sigterm-gate-audit-20261207.md) records the passing mixed crash test and why a locked MySQL delete and the current process and History observations leave the scanner shutdown lifecycle unresolved.

## CI

```bash
gh workflow run rust-ci.yml -R auenkr/cadence-rust \
  --ref worker-scanner-graceful-shutdown-20261207 \
  -f package=cadence-worker -f clean_target=true
```

[Focused Worker CI](https://github.com/auenkr/cadence-rust/actions/runs/47782580053)
succeeded at `ad8bdf76c13a385c502a8a8e4c675ee38f673bda`.
