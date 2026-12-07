# Worker parent-close policy after Go History shard transfer

Branch `worker-history-ownership-move-20261207` starts at `c60ca3ec705c4c89aa9dbb025ea9044f2300aa1b` from `origin/worker-domain-scanner-integration-20261207`. The prior two-Go-History [parent-close run](https://github.com/auenkr/cadence-rust/actions/runs/47775894223) passed both Worker arms on `1178199809e6299dcee6d9ccaf0b6ede08e7b61b`, with stable, distinct child owners and Rust Worker SHA256 `a6726e82c70bccbbf18ea22786c9d99524034bc8f1bbc2a67951c7e5fd5a85a8`.

The transfer scenario starts the same three child policies on MySQL and assigns the terminate child to the standalone second Go History host and the cancel child to the Go History host running with Frontend and Matching. The SDK driver saves the exact child run IDs from the parent history and holds the parent open for the transfer. The harness checks that the live children route to distinct owners with disjoint inventories covering all 16 shards. It sends SIGTERM to the standalone host using the History gate's process helper, checks the Go eviction, drain and stop log messages and clean exit, and waits for the surviving host to report all 16 shards and route both children. Both arms configure an eight-second Go History shutdown drain and a two-second shard acquisition interval.

The harness then releases the parent and the SDK asserts the matching system-workflow signal and completed activity, processor identity on the exact child runs' terminate and cancel-request events, and a still-open abandoned child. The same Frontend, Matching and server Worker processes run through the transfer. The departing History process stays down through policy verification. This exercises a transfer with live child runs before the parent emits the policy batch.

```sh
gh workflow run history-mixed-gate.yml --repo auenkr/cadence-rust --ref worker-history-ownership-move-20261207 -f worker_parent_close_transfer=true -f fresh=true
```

[Focused CI run](https://github.com/auenkr/cadence-rust/actions/runs/47787333141) is in progress on `3fc36e127c7eac789e275d91c68a4dba4aaf5fba`. Conclusion and new Rust Worker SHA256 are pending. The `worker-parent-close-history-transfer` artifact records both arm exits, the owner snapshots before transfer, after transfer and after the policy events, SDK and service logs, and the built and launched Rust Worker SHA256. Local checks covered Python syntax, argument registration, and `git diff --check`. Go, Cargo, and the MySQL lane run on CI.
