# Live Worker diagnostics query and completion comparison

The comparison branches from `e523be0a27e8ad10737bac18de60720ad44cb59a`. The prior diagnostics package run passed at `1874c1afcc1b7e80ac3925f73c400c8f039b2680` and exercised replay tests. The downloaded scanner restart artifact identified checkout `b5e0fbf1bcdc0177c8b31977753036bd9d8170bb` and Go gitlink `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b` in `source.txt`. Its histories and logs cover the Go SDK sample and scanner, and its gate stopped in the Go arm. [Diagnostics package run](https://github.com/auenkr/cadence-rust/actions/runs/47758812156) · [Scanner restart artifact](https://github.com/auenkr/cadence-rust/actions/runs/47764228112)

The new mode reuses the Worker-only MySQL harness, checks the pinned Go checkout and the running executable in each arm, and runs the pinned Go SDK sample. It calls the real Go Frontend diagnostics API for a separate execution that times out on an unpolled task list. The gate queries the exact closed diagnostics starter run and compares its report with the persisted completion payload. It checks the timeout and missing-pollers root cause against the target history, then compares reports across arms after validating and removing the per-run elapsed duration, timestamp, and task ID. The Go Frontend, Matching, and History containers and the sole Worker remain up throughout each arm. This dispatch exercises closed-query replay and completion.

```bash
gh workflow run docker-dropin-e2e.yml -R auenkr/cadence-rust \
  --ref worker-live-diagnostics-query-20261207 \
  -f worker_only=true -f worker_diagnostics=true -f worker_impl=rust \
  -f db=mysql -f archival=false -f canary=false
```

Dispatched at `ab4f81156788c68e9cf36ca1a791e2184a749f56`. The head SHA was confirmed in Actions. The run was in progress at handoff and had published zero artifacts. The Rust binary SHA256 will be in `docker-dropin-e2e-out/worker-build.txt` if the gate reaches the comparison, and the build manifest is uploaded as `rust-binary.sha256` if the Rust image build succeeds. Raw query, completion and history files are under `worker-go/` and `worker-rust/`. [Mixed diagnostics run 47777349314](https://github.com/auenkr/cadence-rust/actions/runs/47777349314)

Local checks passed for Bash syntax, whitespace, and a lightweight Python fixture that verifies nanosecond precision and rejection of a mismatched query. Cargo, Go builds and Docker validation are on Actions.
