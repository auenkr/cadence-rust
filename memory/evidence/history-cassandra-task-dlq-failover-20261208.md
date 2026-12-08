# Cassandra History timer DLQ failover

The Go cluster starts active. The standby runs standalone Rust History with real Go
Frontend, Matching and Worker processes. Both clusters use separate keyspaces on one
disposable Cassandra container. The Go SDK schedules a two-minute user timer. Once
the same run has replicated to the Rust standby, the harness identifies the exact Go
timer queue row by its workflow ID, run ID and timer type, then removes that row before
its deadline. The workflow and its pending timer remain intact. The harness does not
write the standby DLQ or invoke the reinjector.

The gate requires the Rust standby to persist the category 2 payload and initial ack
for that run. It then verifies the timer is still pending on Go, changes the domain's
active cluster through Go Frontend, and waits for Rust History to advance the same
DLQ ack and delete the row. The one-hour periodic sweep leaves failover as the DLQ
processing trigger during the gate. The SDK must get the expected workflow result,
and the same run's history must contain exactly one TimerFired in the new version.

Run on the public repository:

```sh
gh workflow run frontend-mixed-gate.yml --repo auenkr/cadence-rust \
  --ref t3/history-dlq-failover-test -f database=cassandra -f fresh=true \
  -f repl_rust_cluster=A -f repl_task_dlq=true
```

The workflow records the source revisions and built Rust History SHA256. The harness
records the SHA256 from the launched process and checks that it matches the build.
The artifact includes the CQL reads, exact deleted key, workflow histories, SDK output,
process logs and step outcomes.

| Run | Tested head | Go pin | Conclusion |
| --- | --- | --- | --- |
| [47978033160](https://github.com/auenkr/cadence-rust/actions/runs/47978033160) | `641bf2206db6c22c3dfa923ca1f8db3a87bf14c2` | `1a6c60a635692bcf024483204b2e339f09aef7be` | Queued. The built and launched hashes are pending. |
