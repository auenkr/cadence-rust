# SQLite end-to-end validation dispatch

GitHub Actions run [47802575677](https://github.com/auenkr/cadence-rust/actions/runs/47802575677) was in progress at handoff, with the conclusion and binary hashes pending. GitHub reported head `80ca0728472fa997554fec685b58042a67f932c6` on `t3/integrate-worker-live-query-diagnostics`. The only change since code commit `b2ab3de8349f1ccac8edf5ff372ee9501505867f` is a memory note. The existing workflow was dispatched as-is on the public repository.

```sh
gh workflow run sqlite-e2e.yml -R auenkr/cadence-rust --ref t3/integrate-worker-live-query-diagnostics
```

## Coverage verified from source

- The workflow builds Rust `cadence-server`, `cadence-history`, and `cadence-worker` in the runner's `cadence-target` directory. It launches History, Matching, Frontend, and `cadence-worker start --services worker` as four processes with the Go development SQLite configuration and databases initialized by the Go SQL tool. Worker checks look for the process, scan its log for panic text, describe `cadence-system`, and require the open `cadence-sys-tl-scanner` workflow to appear in visibility. [Workflow source](https://github.com/auenkr/cadence-rust/blob/80ca0728472fa997554fec685b58042a67f932c6/.github/workflows/sqlite-e2e.yml#L35-L104)
- The pinned Go SDK samples commit is `cc365fe999740e61b1bca45816fedd5b6adaa876`. The lane checks that visibility reports completion for Hello World, Timer, and the parent of the Child Workflow sample. It sends a signal through the SDK and checks for a signal event in workflow history. The restart phase reuses the SQLite databases, relaunches History, Matching, and Frontend, and requires at least two completed Hello World rows. [Workflow source](https://github.com/auenkr/cadence-rust/blob/80ca0728472fa997554fec685b58042a67f932c6/.github/workflows/sqlite-e2e.yml#L105-L156)
- The three executed binaries are hashed from `${CARGO_TARGET_DIR}/debug/{cadence-server,cadence-history,cadence-worker}`. CI writes `out/rust-binaries.sha256`, `out/head-sha.txt`, `out/cargo-build.exit`, and, when reached, `out/samples.exit`. The `sqlite-e2e-out` artifact uploads the `out` directory with three-day retention. [Workflow source](https://github.com/auenkr/cadence-rust/blob/80ca0728472fa997554fec685b58042a67f932c6/.github/workflows/sqlite-e2e.yml#L35-L42) · [Upload step](https://github.com/auenkr/cadence-rust/blob/80ca0728472fa997554fec685b58042a67f932c6/.github/workflows/sqlite-e2e.yml#L157-L168)

The restart phase leaves Worker stopped, so Worker restart and recovery remain open. The initial scanner visibility check covers startup only. Live diagnostics queries, scanner task execution, and mixed Go/Rust service interoperability require separate evidence.
