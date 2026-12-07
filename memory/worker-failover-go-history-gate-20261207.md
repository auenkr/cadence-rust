# Legacy rebalance history captured from Go

The candidate lane starts an all-Go Cadence cluster on MySQL using the existing Frontend MySQL gate launcher and Go configuration. The pinned SDK runs `service/worker/failovermanager.RebalanceWorkflow` by its production registration name. A separate SDK activity worker serves controlled collection and failover handlers on a dedicated system-domain task list. It supplies one zeta domain and two alpha domains, fails the zeta activity and succeeds for alpha. No domain failover updates are made.

Go can choose either map iteration order. The capture driver tries up to 16 executions and keeps the first history whose initial apply targets zeta. It retrieves that persisted history by workflow and run ID over the Go Frontend gRPC API. It writes the API protobuf history and execution identity without constructing history events. The artifact includes source and binary identities, history hashes, logs and exit codes.

The ignored Rust SDK test replays two prefixes of that same history, each ending at an actual Go decision-task start. After the zeta activity failure, it compares Rust's next activity with Go's recorded alpha activity, including the activity ID and decoded input. At the final task it compares the completed Rust aggregate with the result recorded by Go. This exercises offline fixture replay. The Go activity implementations and a live Go-to-Rust Worker handoff still need their own mixed-cluster evidence.

Reproduce on GitHub Actions

```sh
gh workflow run rust-ci.yml -R auenkr/cadence-rust \
  --ref worker-failover-go-history-gate-20261207 \
  -f package=cadence-worker -f worker_go_rebalance_replay=true
```

The dedicated job uses a fresh Rust target and records the Rust test binary SHA256. It is a targeted regression gate. Full workspace validation and runtime handoff remain open.

[Candidate CI run](https://github.com/auenkr/cadence-rust/actions/runs/47767288803) is in progress at handoff for head `063aef44670e6489f82025570eef9b6d6d6f41e3`. The [initial dispatch](https://github.com/auenkr/cadence-rust/actions/runs/47767211297) failed workflow parsing at head `b83fc6d87dad85e156b17eeb3555521236db1bf2`. The candidate moved runner-temporary paths into step initialization and reached execution.

The candidate run passed Go capture, Rust Clippy, and `sdk::tests::rebalance_v1_replays_captured_go_history`. The `worker-go-rebalance-replay` artifact records the Rust test executable SHA256 `29755176086d6f614d3ee62e2dc53745005ef0231cc559306c6860330a8ce1b5`, the Go-produced history SHA256 `84f51c09fc5391c4428a07bcec27821911d82944c20087657149178497ebe7f7`, and zero exit codes for capture and replay. This verifies offline replay of the next activity and final result. Live Worker handoff remains open.
