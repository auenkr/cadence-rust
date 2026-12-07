# Worker domain-deprecation startup race

The mixed gate runs Go Frontend, Matching and History with one standalone Worker per arm. Both runs pinned Go at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`. Each run's build and Rust launch SHA256 entries match.

| Run | Candidate head | Go / Rust | Rust Worker SHA256 |
| --- | --- | --- | --- |
| [47784472182](https://github.com/auenkr/cadence-rust/actions/runs/47784472182) | `5c1293147126363091388c5b48de17603a09a03d` | Pass / pass | `7fe12bd145dbdbdebc49fea5e8f1c8019f50945d19f44895fcdd78ff29cb22c4` |
| [47797492210](https://github.com/auenkr/cadence-rust/actions/runs/47797492210) | `11b43da3adcd4c827b185e81492b33921e21653e` | Pass / fail | `51f2c1096b1de116ca183bafb118c5ecc43a5d034e88ee22273b69e5cdd24545` |

Download `worker-domain-deprecation-mixed` with `gh run download <id> -R auenkr/cadence-rust -n worker-domain-deprecation-mixed`. Compare each arm's `run/service-stack.json`, `run/steps.json`, `run/sdk-domain-deprecation.log`, Worker log and `mysql-domains-dump.txt`.

- All three successful arms decoded the parent history through the SDK and logged the five completions in pinned Go order: `checkActivePollers`, `disableArchival`, `deprecateDomain`, `cadence-sys-batch-workflow-v2`, `checkOpenWorkflows`. They reported `DEPRECATED` and both archival modes `DISABLED`. Their SQL snapshots list the parent and batch child. These artifacts contain the history-derived step names and SQL history node indexes. They do not contain full successful event payloads for independent decoding.
- The failed Rust arm logged `Failed to update domain metadata. <>1 rows affected.` during its `cadence-system` registration and exited 1. The SDK then got `EntityNotExistsError` for `cadence-system` from Go Frontend on the initial start. The SQL snapshot has only `default` and the disposable domain, and no deprecation execution or history. Failure history collection begins after a successful start, so there are no decoded failure events.
- The gate previously started the Worker and immediately registered its disposable domain. A fixture write can advance the singleton MySQL notification version after the Worker reads it and before it applies its update. Both pinned Go `sqlDomainStore.CreateDomain` and Rust `MySqlDomainMetadataStore::create_domain` read the version before the insert transaction and conditionally increment it after acquiring the metadata lock. The failed insert rolls back. Pinned Go Worker also treats that registration error as fatal. There are no production changes in either path between the focused pass and combined failure.
- The gate now waits for the selected Worker's startup marker before registering the disposable domain. Both implementations emit it after system domain creation. The new readiness check reports an early Worker exit or missing marker. The five SDK history steps, archival and deprecation assertions, and sole-Worker topology are preserved in both arms.
- A lightweight Python check ran the readiness helper against the two successful Worker logs and the failed Rust arm's exit status. Both successful logs were accepted and the failed arm was rejected. Python parsing and `git diff --check` passed. Cargo, Go and Docker validation use Actions.

```sh
gh workflow run history-mixed-gate.yml --repo auenkr/cadence-rust \
  --ref t3/diagnose-worker-deprecation-failure -f worker_domain_deprecation=true
```

Recheck [47800334530](https://github.com/auenkr/cadence-rust/actions/runs/47800334530) is in progress at handoff on `b60574e3fc56562437badfad7ba6f3ead24797ed`. Record the conclusion and the digest from its build and launch artifacts after it finishes.
