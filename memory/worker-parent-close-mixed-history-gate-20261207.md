# Worker parent-close mixed History gate

Base is Worker integration commit `2c7f692f4dc98698cd03273b09ca2e3c120e0b1e`. The [routing audit](worker-parent-close-discovery-parity-20261207.md) covers direct and redirected Worker-to-History calls at the component level.

Dispatch from the candidate branch with:

```sh
gh workflow run history-mixed-gate.yml -R auenkr/cadence-rust \\
  --ref worker-parent-close-mixed-history-gate-20261207 -f worker_parent_close=true
```

The gate runs two sequential, fresh MySQL arms against Go Frontend, Go Matching and two Go History hosts. Each arm starts one standalone Worker process, first Go and then Rust. The process commands, service stack and live History owner lookups are saved per arm. History uses threshold 1 and one processor workflow. The SDK driver completes a parent with terminate, request-cancel and abandon children. It checks for a signal containing both actionable children and a completed parent-close activity in the system workflow history. Each child's history must attribute the expected mutation to the system processor. The abandoned child must still be open.

Both child workflow IDs must resolve to different live History hosts, and each resolved address must agree before and after the SDK scenario. This tests routing across an established shard split. Deliberate ownership transfer and stale-owner redirects remain separate coverage.

The artifact `worker-parent-close-mixed-history` records the candidate in `head-sha.txt`, the compiled Worker hash in `rust-worker.sha256`, and the launched binary hash in `rust/run/rust-binary.sha256`. Per-arm SDK outcomes, owner snapshots and process logs are under `go/run/` and `rust/run/`.

GitHub Actions accepted candidate head `bc48ae8109953ded1bc4c9e57da2c0d7b38e32fa`. The run was in progress at handback, so the compiled binary hash and both arm results were pending. Local checks covered the diff and Python and shell syntax. [GitHub Actions run](https://github.com/auenkr/cadence-rust/actions/runs/47770445660)
