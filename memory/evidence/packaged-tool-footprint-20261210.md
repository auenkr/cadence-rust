# Packaged Cadence tool footprint, 2026-12-10

The [published-image qualification](https://github.com/auenkr/cadence-rust/actions/runs/48473933461)
at `e69f4bd5d942e76bc55515e1befcb96445668d24` used the Linux amd64 v0.5.1
image at `sha256:106103bd60f616e23cdd865155dc95ca07e31b98ad0563e228439b8a31daf6a5`.
All four tools kept their loaded section contents, memory layout, and
entry points. The original and candidate Rust executable hashes matched.
The Cassandra schema tool help command passed. The bundled config
renderer, SQL schema tool, and CLI worked in the packaged MySQL SDK smoke.
The DynamoDB Local SDK smoke also passed. A Cassandra database was
outside this run's scope.

| Executable | Original bytes | Stripped bytes |
| --- | ---: | ---: |
| `cadence` | 97,536,238 | 70,350,856 |
| `cadence-cassandra-tool` | 56,401,651 | 41,003,656 |
| `cadence-sql-tool` | 61,817,537 | 45,051,304 |
| `dockerize` | 12,751,793 | 8,635,992 |
| **Total** | **228,507,219** | **165,041,808** |

The deterministic tooling tar.gz fell from 94,263,230 to 48,564,465 bytes
(48.5%). The original run overlaid the candidate files onto the published
image for functional checks. This kept the original layers in the test
image, so the archive measures the four tools in isolation.
[Raw evidence](https://github.com/auenkr/cadence-rust/actions/runs/48473933461/artifacts/16366993179)

The [assembled package comparison](https://github.com/auenkr/cadence-rust/actions/runs/48474321183)
at `c2215646d` builds both images from the same published Rust binaries
and compares their compressed layer sums. It enables the optional
`STRIP_PACKAGED_TOOLS=1` in the candidate and runs the packaged SDK gate.
Validation is in progress.
