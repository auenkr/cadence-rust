# SDK load generator capacity for the two-CPU target

The benchmark starts from `009acd3995e218517a4fd8d21c62fb1cc5e0a77f`. The server runtime,
fixed-arrival soak workload, and frozen paired driver and workflow are preserved.
The frozen paired driver's source blob is `45ead32bbb0746f1afa02732fc3d075c3eaa76e6`.
The fixed-arrival soak driver source blob is `70798d6eed41d8066a239955c243afdcf2a14695`.

The previous durable Rust/SQLite measurements recorded 1.609–1.616 SDK CPU-ms per
successful workflow on two SDK-only logical CPUs. This projects 1,238–1,243
completions/s on those client CPUs if cost stays constant. The measured rates of
184.85–185.75/s used about 0.30 CPU equivalents in the SDK and 1.68–1.69 in the
stack. At 3,899/s the client cost projects
6.27–6.30 fully occupied logical CPU equivalents. Five two-CPU client shards
would leave roughly 37% client CPU budget at the same per-workflow cost.
These projections use the frozen echo measurements. See [the source evidence](low-end-sqlite-capacity-20261210.md).

The fixed-arrival soak driver is a different workload. It wraps the input in
a struct, defaults to a 10 ms activity timer, verifies each full history with
an extra RPC, hashes expected and observed outputs on every result, and encodes
a JSONL ledger under a mutex during measurement. The echo capacity driver
keeps the original echo payload, SDK worker, TChannel operations and
result equality check. The primary accounting changes are indexed results
with one writer per workflow and a post-measurement ledger and global history
audit. In closed loop, workers claim indices directly. In fixed arrival, a
bounded scheduler assigns one global sequence and deadline to every offer.

## Hosted checkpoints

| Run | Head | State | Scope |
| --- | --- | --- | --- |
| [48588712560](https://github.com/auenkr/cadence-rust/actions/runs/48588712560) | `b8904e4215eb5a005e3ddb3c88cbf8c477921805` | Failure | Docker build failed before measurement because the Go submodule's .git pointer referred outside the context. |
| [48589197019](https://github.com/auenkr/cadence-rust/actions/runs/48589197019) | `b80b8daeeb6d03f911d20b592251f2359d287ca9` | Failure | Go image and Go SDK drivers built. Domain registration used container-local loopback while Frontend bound to the container's network address. No workflow measurements. |
| [48590120648](https://github.com/auenkr/cadence-rust/actions/runs/48590120648) | `e92ec07dbbcee8bd54ebebc4e7504d682f30ec3c` | Cancelled | Superseded by the domain registration fix. |
| [48591003531](https://github.com/auenkr/cadence-rust/actions/runs/48591003531) | `07d6999d1880d4b7aad59244961461899816d378` | In progress | CPU affinity probe, current Go/Rust SDK compare, and two-shard fixed arrivals with unique and shared task lists. |

The target-rate launch recipe, global accounting and private client topology
are described in the [SDK capacity README](../../evals/benchmark/sdk-capacity/README.md).
A full target qualification still requires a persistence-backed server
capable of that completion rate and enough separate SDK CPU capacity.
