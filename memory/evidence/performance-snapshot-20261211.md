# Saved Cadence performance snapshot

The validated standard runtime is saved at
[`ad7dcd992e8d026671d82ea327d85c266e4ef895`](https://github.com/auenkr/cadence-rust/commit/ad7dcd992e8d026671d82ea327d85c266e4ef895)
on `t3/validated-performance-20261211`. The snapshot was pushed
before dispatching the benchmark. Its Rust tree
`2f9ff9347f9490ebfccb294c7ce3fcbc1f46c127`, Go revision
`1942827eba428917911824b8b701d0ff9861fb73`, and overlay tree
`1d104a2efe6ef478c8a9d0f5e9844d57e3195d9d` match the
[passing release closeout](performance-closeout-20261211.md).
The snapshot pins the standard benchmark to the SHA-256-verified
Rust executables from the passing Docker and SDK canary checks.

| Check | Run |
| --- | --- |
| Fresh workspace formatting, Clippy, and tests | [48796214829](https://github.com/auenkr/cadence-rust/actions/runs/48796214829) |
| Fixed-arrival SDK evaluation harness | [48796215464](https://github.com/auenkr/cadence-rust/actions/runs/48796215464) |
| SQLite SDK and v0.5.0 recovery | [48796214876](https://github.com/auenkr/cadence-rust/actions/runs/48796214876) |
| MySQL Docker drop-in, restart, and both Go SDK canaries | [48796215296](https://github.com/auenkr/cadence-rust/actions/runs/48796215296) |
| Rust Matching with original Go peers | [48796311610](https://github.com/auenkr/cadence-rust/actions/runs/48796311610) |
| Rust Frontend with original Go peers | [48796311543](https://github.com/auenkr/cadence-rust/actions/runs/48796311543) |
| Rust History with original Go peers and MySQL restart | [48796311553](https://github.com/auenkr/cadence-rust/actions/runs/48796311553) |
| Rust Worker with original Go peers and SIGKILL recovery | [48796311621](https://github.com/auenkr/cadence-rust/actions/runs/48796311621) |
| Standard Go/Rust MySQL SDK benchmark | [48796215048](https://github.com/auenkr/cadence-rust/actions/runs/48796215048) |

The compact replay uses the separately qualified Linux amd64 SQLite
archive at `cbfaef1cf53faf18afbe0e02f02fd96ea7f29921`, SHA-256
`ddb2a2a2b79402155fc08711d121ddb5def08837a25e64310d981c367cc45222`.
The replay is the third attempt of the pinned benchmark workflow at
`a4b4975f9b406a81969357df2aa4acd5ce1c23d3`. It compares that archive
with the frozen Rust/MySQL control on two server logical CPUs.
[Compact benchmark replay](https://github.com/auenkr/cadence-rust/actions/runs/48673832392/attempts/3)
