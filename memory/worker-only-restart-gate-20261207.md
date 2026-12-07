# MySQL Worker crash and recovery gate

The gate starts from Worker integration commit `de48d85ae4a49f925d18daf8d1e6eefe323c81e9`, a descendant of the requested `abec96627cf5618bfd847d9921c65eaaff4d88e8`. It uses the existing split MySQL Compose topology and the pinned upstream Go submodule. Each arm gets a fresh database. The Go baseline uses Go for all four Cadence services. The replacement arm has the same topology with the Rust Worker image as its sole image change.

Run the gate on the public repository with this dispatch.

```bash
gh workflow run docker-dropin-e2e.yml -R auenkr/cadence-rust \
  --ref worker-only-restart-gate-20261207 \
  -f worker_only=true -f worker_impl=rust -f db=mysql -f archival=false -f canary=false
```

In each arm, the pinned Go SDK hello-world sample must complete a distinct run before the outage, while Worker is down, and after it starts. The CLI verifies the exact workflow and run IDs from the sample and checks both activity and workflow completion in history. The gate requires a heartbeat from the SQL task-list scanner before killing Worker. After starting the same container, it waits for Go History to retry the abandoned scanner activity and requires a fresh start and heartbeat in the same scanner run.

The `docker-dropin-e2e-out` artifact contains the source SHAs, Docker image IDs, the container identities and start times at each phase, the scanner timestamps, and the SDK histories. The gate matches the running Rust Worker executable's SHA256 before and after the outage to the fresh image build manifest. It checks that the image's revision matches the Actions checkout SHA and that MySQL, frontend, history, and matching retain their container IDs and start times across the outage.

The runtime verdict is pending the first Actions run. [Worker-only gate runs](https://github.com/auenkr/cadence-rust/actions/workflows/docker-dropin-e2e.yml?query=branch%3Aworker-only-restart-gate-20261207)
