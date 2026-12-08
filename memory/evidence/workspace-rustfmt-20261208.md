# Workspace rustfmt gate

Rustfmt reformatted 125 Rust files without changing program logic. The `rust-ci-logs` artifact from run `48001862236` contains the full formatter diagnostics for `b2af62a77a85b7fe52c220bea23a490ce7b51671`. Its Rust tree `eba742b561b8dd8ce3e0ba64634e70cf361ea89d` matches the migration base `56ca96557841142053cac15afb1f37906eeec180`. Each diagnostic hunk was checked against the source before conversion to a unified patch and application with `git apply`. [Source artifact run](https://github.com/auenkr/cadence-rust/actions/runs/48001862236)

The `fmt` job runs `cargo fmt --all -- --check` before Clippy and tests. To generate a new formatter patch on a branch, dispatch `scripts/ci/gh-run.sh dispatch rust-ci.yml <branch> format_all=true` and download the `format-all-patch` artifact.

Both validation workflows checked out `c84123f3d951fd53a5b14e7056c2258bd7c31169`.

- Full workspace CI passed with `clean_target=true`. The workspace formatting, Clippy, workspace tests, and Worker SQL integration checks each recorded exit `0`. The `rust-ci-logs` artifact records the fresh target at `/home/runner/work/_temp/cargo-target-final`. [Workspace run](https://github.com/auenkr/cadence-rust/actions/runs/48006698293)
- Docker drop-in was dispatched with `worker_impl=rust db=mysql` and both default canary suites. The drop-in job passed the SDK samples and the Frontend, Matching, and Worker restart checks with the Go History service running. Both canary suites passed with Go and Rust. The workflow concluded successfully. [MySQL drop-in run](https://github.com/auenkr/cadence-rust/actions/runs/48006698330)

The drop-in artifact records these image binary SHA256 values.

| Binary | SHA256 |
| --- | --- |
| `cadence-server` | `594b992bb14c13a9000ec720e17c32500b89aae9343593bc2ad4f35dee1424bb` |
| `cadence-history` | `a91667c612a296b7e2b5194740a84e6df5595a099a6b1d7e7e610f9b4403befb` |
| `cadence-worker` | `92ef04724c912dd534e35c90a96ea8074597558bf7abdf6a5f2caf2f5bd663d9` |
