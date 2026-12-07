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

## Failed dispatch and retry

[Run 47790199052](https://github.com/auenkr/cadence-rust/actions/runs/47790199052) failed at `4a5ce286ae5e11ede733a6844cf5f9a7d02e4c24`. Both success-timer arms passed and their comparison exited 0. Both failed-batch arms timed out at checkpoint with `wait for Go system domain: code:deadline-exceeded message:timeout`. Their MySQL dumps contained only `default`, and neither arm started the workflow or reached replacement.

At the pinned Go SHA, `go/service/worker/service.go` calls `ensureDomainExists(constants.SystemLocalDomainName)` during Worker startup. It creates the local `cadence-system` domain with the fixed Go system-domain ID. The failed-batch setup replaced that Worker with the SDK stub, which waits for the domain before starting its pollers. The retry starts the real Go Worker on each failed-batch database, waits for its startup marker, reaps it, and proves that only the core Go process remains before launching the stub. The existing checkpoint, handoff, and comparison steps then run against that same database and core.

| Run 47790199052 provenance | SHA256 |
| --- | --- |
| Go server | `888f6ca9899dc27d9f2284b87f31e417ae098d36c9508fa1c749356c8bfe2f8b` |
| Go capture driver | `0fd3de195ecb71640029fe53547240a35c2003fd45cee2408f73681fc08feba3` |
| Rust Worker build and successful-timer process | `4834fb30cf809be018d55afe972aeb5393bfda37df8f772f20d2018545e6b193` |
| Successful-timer Go resumed history | `50e3bae4405df2a286a6bae67ae59288b4bd897c43d8aa6af37332bb55a0571c` |
| Successful-timer Rust resumed history | `bfd8a52054e4921b387275e40a53e18c87482dd68c7d5560d30455f6f6c4de51` |

Dispatch the same focused command above with `--ref worker-failed-batch-handoff-retry-20261207`. The retry evidence includes the bootstrap log, process exit, and `before-stub-go-pids.json` for each failed-batch arm.

[Retry 47793905348](https://github.com/auenkr/cadence-rust/actions/runs/47793905348) is running against `bb90b4dace221db7e3a3fd9d822f6d62a693eb0f` on the retry branch. Its conclusion and binary and history hashes were pending at handoff. Python parsing and `git diff --check` passed locally. All build and mixed-cluster validation runs on Actions.
