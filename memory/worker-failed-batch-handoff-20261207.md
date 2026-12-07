# Live Worker handoff after a failed rebalance batch

Branch `worker-failed-batch-handoff-20261207` starts from `c60ca3ec705c4c89aa9dbb025ea9044f2300aa1b` and uses the pinned Go core at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. The previous [success-timer gate](https://github.com/auenkr/cadence-rust/actions/runs/47774583147) passed at `76e3cce4a521b400ddec23e1fd3d17ec53ed7583`.

The live gate runs both scenarios against fresh MySQL databases, with Go and Rust replacements for each. The success-timer scenario starts with the real Go Worker. In the failed-batch scenario, a pinned Go SDK Worker runs the original legacy workflow on its production task list. Two registered domains share one preferred destination. The stub orders them and fails the first apply with the same generic Go error as the [offline replay fixture](https://github.com/auenkr/cadence-rust/actions/runs/47767288803). The checkpoint requires the corresponding failed activity event, its Go Worker identity, the following persisted 30-second timer, and both domains still on the logical source cluster.

The launcher kills and reaps the original Go Worker and keeps the same Go Frontend, Matching, History, and MySQL running. Each real replacement resumes its own arm's exact workflow and run IDs and must extend the saved history. Its first completed decision after the timer fires must schedule the next failover activity, and the same replacement must complete that activity and the workflow. The failed-batch arms compare the decoded next apply parameters and final result. Both must report `live-rebalance-a` as failed and `live-rebalance-b` as successful, with the corresponding persisted domain clusters. The success-timer arms retain their comparison of two successful domains.

```sh
gh workflow run rust-ci.yml -R auenkr/cadence-rust \
  --ref worker-failed-batch-handoff-20261207 \
  -f package=cadence-worker -f worker_live_rebalance=true
```

The `worker-live-rebalance` artifact records the tested head and Go source SHA, the run URL, and the Rust build SHA256. The `success-timer/{go,rust}/run` and `failed-batch/{go,rust}/run` directories hold the raw history and execution protobufs, event and PID logs, and normalized SDK outcomes. Each Rust arm verifies the SHA256 of its running executable against the fresh build. The failed-batch arms also write `next-apply.json` for comparison. The test uses one physical Go core and a logical source cluster. A two-physical-cluster handoff remains open.

Python syntax, workflow YAML and shell syntax, and `git diff --check` passed locally. The [focused GitHub Actions run](https://github.com/auenkr/cadence-rust/actions/runs/47790199052) was queued at handoff on `4a5ce286ae5e11ede733a6844cf5f9a7d02e4c24`. Its conclusion and Rust binary SHA256 are pending.
