# History scheduling on the durable two-CPU SQLite stack

This lane starts from master at \`7145ea38b\`. Its Rust, Go, and Go overlay inputs match the serialized SQLite adapter in hosted profile [48509178537](https://github.com/auenkr/cadence-rust/actions/runs/48509178537). The throughput goal is 3,899 durable SDK completions per second on two CPUs, equivalent to 0.513 stack CPU-ms per completion.

## Checkpoint

- \`841d172a8\` adds a diagnostics-only build. [48538271826](https://github.com/auenkr/cadence-rust/actions/runs/48538271826) runs the same binary twice with the recorder off and on, recording actual Tokio worker-core offers and reclaims, queue turns and empty outcomes, and Linux cgroup context switches. The scheduler receives only the two stack CPUs. SQLite durability, service images, live binary hashes and SDK outcomes are checked by the shared harness.
- \`4cee95688\` is the separately reversible candidate. Task submission awaits the priority lookup in the existing future. The normal cached-domain lookup can resolve without allocating a blocking handoff, while the existing queue adapter still handles pending submissions. This retains priority classification, the scheduler and rate limits, the commit and task-write gates, and the active-active policy lookup.
