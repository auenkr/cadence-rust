# Live legacy rebalance Worker handoff

The gate starts from integration head `8a15d385eea8390be7403f074daa1153f5029eb5` and pins Go through the checkout's submodule at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. The [offline Go history replay](https://github.com/auenkr/cadence-rust/actions/runs/47767288803) previously verified replay across two preferred destinations and a failed batch activity.

Each live arm starts one MySQL instance, a Go core serving Frontend, Matching, and History, and a separate pinned Go Worker. The SDK driver uses the production failover-manager task list and seeds two managed global domains. An enabled logical source cluster points to the same physical Frontend. Both domains start assigned to that source and prefer the local cluster, so one target bucket and batches of size one give a controlled handoff without Go map-order selection. The real Go Worker runs the collection, first apply, and timer decision. The driver checks that exactly one domain has moved and that the persisted history ends at the first 30-second timer, written by that Go Worker.

The launcher kills and reaps that Worker, verifies that the core is the only pinned Go server process left, and starts a fresh Go Worker in the control or the standalone Rust Worker in the replacement arm. Neither the Go core nor MySQL restarts. The SDK driver reopens the exact execution and verifies that its closed history extends the checkpoint, that the replacement's PID owns the next decision after the same timer fires and owns the next apply activity, and that it completes the workflow. It checks the actual domain metadata and compares the normalized SDK result across arms. The Rust arm also hashes the executable through `/proc/<pid>/exe` and compares it with the clean build.

The `worker-live-rebalance` artifact records both arms' workflow/run IDs and event IDs, raw protobuf histories, Go process inventories, process and probe exit statuses, and the Rust build and process SHA256s. It uploads on failure as well. The gate exercises a single physical core and successful batch failover into the local cluster. Two physical clusters, replication correctness, and takeover after a failed or cross-target apply remain separate runtime coverage.

```sh
gh workflow run rust-ci.yml -R auenkr/cadence-rust \
  --ref worker-live-failover-gate-20261207 \
  -f package=cadence-worker -f worker_live_rebalance=true
```

The [first live CI run](https://github.com/auenkr/cadence-rust/actions/runs/47774333423) is in progress at handoff for head `d6621b9c0550fee75703a322ffd383f29de8174a`. Its conclusion, runtime evidence and final workspace validation are pending.
