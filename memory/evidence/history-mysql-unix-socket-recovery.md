# Co-located History MySQL socket recovery

This qualification follows the [four-cell throughput comparison](history-mysql-unix-socket.md), which found +4.41% to +5.86% full throughput and 7.97% to 8.97% lower History CPU per echo completion with mixed latency tails. The recovery gate uses the same Rust source tree, `639998614d0c00c0b3943555dcbc35955f6fccd5`, on top of `b07e04fc52cd235be87802ac72d8b7fc0e6f4357`. It uses a fresh standalone debug build with symbols disabled, original Go Frontend, Matching and Worker, and the existing TChannel Go SDK compatibility driver. The original Go schema bootstrap runs over TCP through the existing MySQL lane. Throughput, tails and CPU numbers come from the earlier optimized all-Rust benchmark.

## Configuration and prerequisites

The test uses one Linux host. MySQL gets a named writable volume at `/var/lib/mysql` and a separate bind-mounted directory at `/cadence-mysql-server`. History runs as the unprivileged runner and sees the same socket directory through the host path `$GITHUB_WORKSPACE/history-mysql-socket`. MySQL advertises `/cadence-mysql-server/mysql.sock`, which is deliberately inaccessible at that path to History. The driver’s async companion can attempt an opportunistic switch to the server-advertised socket path after connecting over TCP. The separate client path prevents that switch for visibility and during TCP fallback.

The socket directory is owned by the MySQL image’s numeric mysql UID and the runner’s group, with mode `2750`. The MySQL owner can create and remove the socket. History can traverse the directory and connect but has no directory write permission. The socket inode needs write permission for History to connect on Linux. A containerized History can use a read-only directory mount under the client path, as in the [benchmark mount](history-mysql-unix-socket.md). The parent directory must remain stable across MySQL restarts, including any container mount. The administering user must be able to set numeric UID/GID ownership and, in environments using a mandatory access control policy, permit the database and History to use the shared socket. Keep path length within Linux’s Unix socket limit. Separate hosts cannot share this transport.

Both History accounts are scoped to four DML privileges on their respective schemas with password-authenticated `caching_sha2_password`. The gate uses disposable credentials on a runner-local database bound to `127.0.0.1:3306`. Account host rules must select the intended identity for both the local socket and the TCP source if using fallback. Account grants, credentials, and DB transport settings should follow the deployment’s existing security requirements. The benchmark establishes no result for a TLS-required TCP policy. It uses default local socket authentication and does not enable passwordless authentication or weaken the MySQL plugin. For a TCP fallback in a TLS-required environment, use the existing authorized TCP endpoint and TLS settings.

| Store or process | Address / protocol | Database account | Max open / max idle |
| --- | --- | --- | --- |
| Rust History default | `$GITHUB_WORKSPACE/history-mysql-socket/mysql.sock` / Unix | `history_socket_default@%` | `0` / `20` |
| Rust History visibility | `127.0.0.1:3306` / TCP | `history_socket_visibility@%` | `2` / `2` |
| Go peers default | `127.0.0.1:3306` / TCP | fixture root for Go bootstrap and service use | `20` / `20` |
| Go peers visibility | `127.0.0.1:3306` / TCP | fixture root | `2` / `2` |
| Rust History default after fallback | `127.0.0.1:3306` / TCP | `history_socket_default@%` | `0` / `20` |

The gate has four History shards, enables History gRPC outbound, keeps stock SQL timeout and lifetime settings, and requires MySQL durability `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1` and `log_bin=1`. MySQL is limited to 1.5 CPUs, 1,800 MiB of memory with equal memory+swap limit and 2,048 PIDs. The recovery gate does not impose the benchmark’s Cadence service CPU quotas. History max-open `0` inherits the benchmark’s unlimited synchronous pool, with the async companion’s existing 1,024 ceiling. Idle 20 is a retention setting. Preserve the deployment’s existing max-open and lifetime policy when evaluating the opt-in. A finite budget is split between sync and async pools and can change the effective idle retention. [Pool churn measurements](mysql-pool-churn-20261209.md) · [Pool limits](../../rust/crates/cadence-persistence/src/matching_mysql.rs#L108)

## Gate

Each fault starts with a pending Echo workflow and verifies the same workflow/run ID, expected echo payload and exactly one activity completion and one workflow completion using the Go SDK. An additional pending run is carried through all faults and completed after the config-only TCP fallback. Performance Schema attributes live sessions to the distinct History accounts and checks prepared-statement execution, TCP visibility and TCP Go peers. The database fault stops and starts the same MySQL container and volume, checks that shutdown removes the socket, observes History attempting to connect to the missing socket through strace, then verifies recreation and re-opened Unix sessions while the same History process stays alive. Fallback restarts History with only the default store’s address and protocol changed.

The gate covers controlled MySQL shutdown and restart with retained data on one host. Abrupt database power loss, machine or storage loss, cross-host rescheduling and multi-History cluster recovery require separate evidence. The benchmark percentages apply to its CPU quotas, all-Rust service stack and c128 echo workload.

## Hosted runs

| Run | Head SHA | Outcome |
| --- | --- | --- |
| [48448648228](https://github.com/auenkr/cadence-rust/actions/runs/48448648228) | `c1de85a7cb192cffe58a03779f41444ba24b3fd3` | Workflow validation failed before runner allocation. Job-level paths now use the workspace context. |
| [48448732158](https://github.com/auenkr/cadence-rust/actions/runs/48448732158) | `f5631dff527bef4f1c204c884b7b6c7115abc813` | Passed. Rust build and gate both exited 0. [30 KB artifact](https://github.com/auenkr/cadence-rust/actions/runs/48448732158/artifacts/16356875223) |

The standard `ubuntu-latest` runner used Ubuntu 26.04 image `20261129.15.1` on four AMD EPYC 9V74 vCPUs, rustc 1.100.1, Go server source `1942827eba428917911824b8b701d0ff9861fb73` and Go SDK `v1.4.0-rc.3`. MySQL 8.0.46 ran as image ID `sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b`. The same container and named data volume survived the database fault. The gate removed both during teardown.

| Hosted executable | SHA256 |
| --- | --- |
| Standalone Rust History | `09beca7c050d837f5a498ca2fd1b49348630243c79cddd67450bd98b3f3c6f58` |
| Go Frontend, Matching and Worker | `66a1cedb2e587e9ef6effe55e70fbf447d5719435d37f70bc9432c6dd779c909` |
| Go SDK driver | `beb7bcb8d5ff0f8bbd9e2011406f21b412c44cd6269b53e74e8f7c2885336af0` |

All five workflows passed. The SDK read their original run histories and found one successful workflow completion and one activity completion per run. The carried run `b6f1b39a-501d-4807-8610-28da8e8565ab` started before the first kill and completed after TCP fallback. Both explicit SIGTERM stops logged `History shutdown complete` and returned exit code zero. During MySQL downtime, strace recorded `ENOENT` from History thread 20862 against its configured Unix socket and a successful connect by the same thread after restart, with History PID 20856 alive throughout. The socket inode changed from 9558360 to 9558357 while the directory kept inode 9558274. Directory and socket ownership stayed `999:1001`, with modes `2750` and `0777` respectively. The directory controls which local processes can reach the socket.

| After fault | History default transport | Live History default sessions / surviving prepared executions | History visibility TCP sessions / surviving prepared executions | Go peer TCP sessions |
| --- | --- | ---: | ---: | ---: |
| History SIGKILL | Unix | 7 / 116 | 1 / 3 | 29 |
| History SIGTERM | Unix | 7 / 128 | 1 / 4 | 29 |
| MySQL stop/start | Unix | 2 / 40 | 1 / 1 | 5 |
| History restart with TCP config | TCP | 8 / 175 | 1 / 3 | 22 |

The artifact verification checked the rendered config diff, exact run IDs and SDK exit codes, session account plugins and transport, the failed and successful connects, distinct mounts, and teardown. The committed [results JSON](history-mysql-unix-socket-recovery.json) matches the artifact byte for byte with SHA256 `5d5c8de9d0c1311d8e820985dd778f455282caff4a9db0983307582520039d0c`.

The opt-in is qualified for this co-located configuration and recovery scope. The earlier same-run A/B already isolated the transport benefit across reversed pairs on the identical Rust source tree. The separate recovery runner validates operational behavior, so the throughput experiment was left at its existing scope. A release or deployment rollout would retain its existing durability and security settings and evaluate the configured connection budget and workload-specific tail latency.
