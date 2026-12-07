# Two-cluster Worker rebalance resume

[Run 47796930681](https://github.com/auenkr/cadence-rust/actions/runs/47796930681) failed at `resume` in both arms at head `b5da2b65d7c61268bc1b3b488b9dbf6e7ec86b2a`. Go was pinned at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b` with SDK `v1.4.0-rc.3`. Both resumed histories extended the first Go timer checkpoint and passed the replacement decision and apply ownership checks. The SDK and persisted results agreed in both arms. The original Worker moved `live-rebalance-a` and the replacement marked `live-rebalance-b` failed.

The `worker-two-cluster-rebalance` artifact shows that both replacements started a scheduler worker for `live-rebalance-b` and then reported zero destination pollers on the `cadence-scheduler` decision task list. The pre-handoff observer saw the expected named SDK pollers in both clusters. Pinned Go's `FailoverActivity` in `go/service/worker/failovermanager/workflow.go` requires destination pollers for every source decision or activity list with a poller. The source replacement can discover registered domains before the next batch, while the fixed destination Worker can discover them on a different schedule.

The fix disables `worker.enableScheduler` in both arms' two-cluster rebalance fixture. Both physical Go cores, the destination Go Worker, and the SDK poller identities are retained. The gate still checks the replacement's decision and apply ownership, the destination's remote task-list API counter, converged domain metadata, and completion of the original parked SDK run at the new failover version.

The failed run's Rust build and launched executable both hashed to `4834fb30cf809be018d55afe972aeb5393bfda37df8f772f20d2018545e6b193`. The pinned Go server hashed to `888f6ca9899dc27d9f2284b87f31e417ae098d36c9508fa1c749356c8bfe2f8b`. Both artifact manifests verified with `sha256sum -c`. The Go arm's resumed history hashed to `6608d3ff42305891f073fc6f692cf8b5ffe19a14dcdfef6fc3a7372d52f09eae`, and the Rust arm's hashed to `becbd327464233bc95a39b42516c8a561495e708646fd919a9fd83f4b148fc9a`.

```sh
gh workflow run rust-ci.yml -R auenkr/cadence-rust \
  --ref t3/worker-rebalance-resume-gate-fix \
  -f package=cadence-worker -f worker_two_cluster_rebalance=true
```

[Retry 47799667784](https://github.com/auenkr/cadence-rust/actions/runs/47799667784) is in progress at head `3e3022979af6ad1ca0944d9ae08ccc926d64b12c`. The retry's conclusion and Rust executable hash are pending. Local checks covered the Python configuration transformation against the pinned Go file and `git diff --check`. The focused CI run provides the runtime validation.
