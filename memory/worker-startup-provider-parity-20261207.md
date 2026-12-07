# Worker async provider startup parity

Integration base `48b0f9e0cc5981fbf5eb2fc57b7961af1ee29634`, pinned Go `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`.

- Go `cmd/server/cadence/server.go:271` constructs the predefined queue provider in service parameters. An unknown provider type or an error decoding its config is fatal before service construction and `resource.Impl.Start`. An empty provider map is valid. The Kafka queue constructor decodes YAML and sorts brokers. Connection, TLS and SASL setup happen when the queue creates its consumer.
- Rust Worker now constructs the provider once, after building its lazy Frontend client and ahead of metrics, membership, persistence and module startup. The final async manager receives that provider and retains its existing live consumption gate. The regression test checks unknown type and malformed Kafka config, both taking precedence over a deterministic Worker bind configuration error, and confirms the empty provider map reaches that bind check.
- The standalone binary uses `cadence_worker::launcher::run`. The all-in-one image starts the same binary from `rust/docker/start-cadence-all.sh` alongside the other service processes. The image dispatcher also execs it for `--services=worker`. The bare legacy `cadence-server` Rust binary delegates to the Matching/Frontend launcher and has no Worker implementation. The all-in-one supervisor now preserves a nonzero child status through sibling termination and reaping. Bash syntax passed. A shell probe with stub `cadence-worker` (exit 17), `cadence-server-real` (records TERM), and `dockerize` (no-op) verified exit status 17 and the sibling's TERM marker using `SERVICES=frontend,worker`.
- The shared Go server parameter check also covers the other Go services. The corresponding Rust launchers need their own provider parity audit. Go SDK `v1.4.0-rc.3` verifies the domain before each registered workflow/activity worker starts, propagating missing/invalid domain and tolerating other DescribeDomain errors. Go's aggregate starter also rolls back a workflow worker if activity startup fails. Rust has a domain check for Diagnostics and generally uses retrying pollers for the other modules. The wider SDK startup contract and mixed-cluster startup/restart with existing SDK workflows remain open.

## CI evidence

`gh workflow run rust-ci.yml -R auenkr/cadence-rust --ref worker-startup-provider-parity-20261207 -f package=cadence-worker -f clean_target=true`

- Source SHA `3549ab0dab317cf133b928206988e1325e890bd0`. The fresh Worker package gate was in progress with no conclusion at handoff. It runs Clippy before package tests on `ubuntu-latest`. [Run 47774929023](https://github.com/auenkr/cadence-rust/actions/runs/47774929023)
