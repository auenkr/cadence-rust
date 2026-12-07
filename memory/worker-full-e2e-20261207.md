# Worker integrated end-to-end validation

Candidate `e8a33b0a1ee83f0f1eba43767c2c817cc01dbc3e` on `t3/worker-full-e2e-20261207` combines `master` at `a9def2b45e47f78137586e407460396e166dd57e` with the scanner poll limits and diagnostics codec fix at `b52ad9c6a4531336da29cbcd247cb92b35576311`. The diagnostics encoder applies Go's zero-value omissions locally and keeps the shared archival history encoding intact. The candidate leaves `master` untouched.

| Check | Run | Conclusion |
| --- | --- | --- |
| Fresh workspace Clippy and tests | [47804755020](https://github.com/auenkr/cadence-rust/actions/runs/47804755020) | Passed |
| MySQL drop-in, SDK, restart and both canaries | [47804755418](https://github.com/auenkr/cadence-rust/actions/runs/47804755418) | Passed |
| PostgreSQL drop-in, SDK, restart and both canaries | [47804754907](https://github.com/auenkr/cadence-rust/actions/runs/47804754907) | Passed |
| Cassandra drop-in, SDK, restart and both canaries | [47804755392](https://github.com/auenkr/cadence-rust/actions/runs/47804755392) | Passed |
| All-Rust SQLite E2E | [47804756697](https://github.com/auenkr/cadence-rust/actions/runs/47804756697) | Passed |
| Five all-Rust replication simulations | [47804912956](https://github.com/auenkr/cadence-rust/actions/runs/47804912956) | Four scenarios passed. Default failed its 41-second completion check. |
| Default replication exact-SHA retry | [47819022796](https://github.com/auenkr/cadence-rust/actions/runs/47819022796/attempts/2) | Passed on attempt 2 |
| Sole Rust Worker live diagnostics against Go core | [47804755186](https://github.com/auenkr/cadence-rust/actions/runs/47804755186) | Passed |
| Live S3 and GCS multipart recovery and source deletion | [47804754903](https://github.com/auenkr/cadence-rust/actions/runs/47804754903) | Passed in both backends |

Workspace CI recorded the exact candidate SHA, target directory `/home/runner/work/_temp/cargo-target-final`, and exit `0` for Clippy and tests.

The live archive artifacts record exit `0` and matching built and launched Rust Worker hashes. S3 used `15e007f67599cbf8d425b6467b3b972a6c5c03bdfe40dae5f8aceffc269f6b22` and GCS used `f26edf0d8665ef0110a2f8761ac4907b2c4c519a2e460c7e7093b15a29669b57`.

The SQLite artifact records `cadence-server` SHA256 `d4ae55c7e05a6fd92138ade5bf4b411ad9dcb92e66d210816095b8c0345904fc`, `cadence-history` SHA256 `e9897fe502ace65c0d8735e0e84b05b1ae782581d9fb58baba3054256705515e`, and `cadence-worker` SHA256 `65f5b2c3c9d9d9397a67f6413f76bcfaf71657111a0abf1a9b88c8bab3ff9365`. Worker startup, SDK samples, and the restart phase passed. The restart phase relaunches Frontend, Matching, and History.

The three drop-in artifacts, the three database lanes’ basic and advanced Rust canaries, and all five original replication jobs and the successful default retry have matching manifests. The release SHA256s are `430cde93226521fc34447c9ac16cebe28d9973ab52fad2afe8e5a089f4c2af0c` for `cadence-server`, `61d78f26cba046939adb8b649feb9767ba6a3f88f7ceeba321f8600d2a82c9af` for `cadence-history`, and `e877becb5ea18a5e959fe1029638e10f0682f72bc5701237aaf82ec61b0faac8` for `cadence-worker`.

The Cassandra lane’s Rust advanced canary passed with one tolerated archival visibility failure and one tolerated sanity failure. The MySQL and PostgreSQL lane reports recorded no tolerated failures. Each Rust advanced canary completed 23 ordinary visibility workflows. The advanced canary uses MySQL independently of the drop-in database.

The live diagnostics gate recorded the exact candidate and matching normalized Go and Rust reports. The Rust Worker process hash matched the image manifest at `2ff952b4a4d9a22cfe30eb3207ae3c5647b59202ef81cf4b371b39c67996aa61`. This gate built with thin LTO and 16 codegen units.

The split Docker topology uses Go History. The Rust canary arms and replication simulations use all four Rust server services. SQLite uses Go SDK samples and schema tools with the Rust server. The Docker image still sources Go-built CLI and schema tools from the Go image.

The initial default simulation checked the destination 41 seconds after workflow start. Its failure message printed `COMPLETED` with an epoch close time. The Go getter maps an absent close status to enum zero, which formats as `COMPLETED`. The available evidence establishes that no close time was returned at the check. It does not establish that a completed workflow lost its timestamp. The simulation entrypoint exited `0`, but the CI step correctly failed on the `FAIL: TestReplicationSimulation` line in `test.log`. The exact-SHA retry runs the same scenario and assertions on a separate ref so it cannot cancel the original matrix. The four other simulations passed on this SHA: active-passive to active-active, active-active, activity retry failover, and cluster redirection. Each artifact recorded the tested head, exit `0`, and a passing Go simulation test verdict.

The first retry attempt stopped in the Go tools image build when Alpine’s package mirror returned a TLS error. It never started the simulation. Attempt 2 passed the unchanged simulation at the exact candidate SHA. Artifact `replication-default` (ID `16064366552`) records `sim.exit` of `0`, `PASS: TestReplicationSimulation`, and the same Rust image hashes as the original run. The root cause of the original timing miss remains unconfirmed.

The replication workflow had been disabled when the path carried an imported Go push trigger. Both `master` and the candidate now define a dispatch-only Rust simulation at that path. The workflow was enabled for the manual dispatch and restored to its disabled state immediately afterward.

The [fresh Worker package run](https://github.com/auenkr/cadence-rust/actions/runs/47804004870) passed Clippy and tests at `b52ad9c6a4531336da29cbcd247cb92b35576311`.

The focused [two-cluster rebalance run](https://github.com/auenkr/cadence-rust/actions/runs/47803237448) passed at `87ecc22bd3311d3f224aeb749d60363468b7d0e8`. Both arms replaced only the source Worker and completed the original SDK run on the destination. The built and launched Rust SHA256 matched `4834fb30cf809be018d55afe972aeb5393bfda37df8f772f20d2018545e6b193`. The CI harness for that scenario is on its own branch and shares a fixture with the existing failed-batch gate. The preceding [SQLite E2E](https://github.com/auenkr/cadence-rust/actions/runs/47802575677) passed at `80ca0728472fa997554fec685b58042a67f932c6` with Rust Worker SHA256 `8b7c89c6d96aefaa450eb0afb07dae3cd9441e6ec2166be551cb3f181adc94e0`.

Outbound domain replication queue purging remains disabled. The persistence audit identified a Cassandra writer-ordering problem that must be resolved before enabling the purge in mixed deployments. The scanner's active-cleanup cancellation has focused test coverage. A daemon-level SIGTERM gate that proves the cleanup job was active remains open.
