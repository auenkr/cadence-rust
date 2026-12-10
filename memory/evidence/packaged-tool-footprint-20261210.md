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
passed at `c2215646dd4e8c8f5f5f79db4daa44f2fa71956f`. Both images
used the same published Rust binaries and v0.5.1 Go tools. The build
enabled `STRIP_PACKAGED_TOOLS=1` in the candidate. Both packaged
MySQL and DynamoDB Local SDK smoke tests and the Cassandra tool help
probe passed. All three Rust executable SHA-256s matched the published
binaries in both images.

| Compressed local OCI layers | Original bytes | Stripped bytes | Savings |
| --- | ---: | ---: | ---: |
| Tool layer | 97,826,458 | 51,815,863 | 47.0% |
| Complete auto-setup image | 273,382,722 | 227,372,128 | 16.8% |

The SHA-256 of the downloaded evidence ZIP was
`c793fa652b01261cf7ed76523a0a48ab0f09c69c2309118dbf07b892dc49be60`,
matching GitHub's artifact record. The manifest layer sums were
recomputed from the ZIP. The release workflow uses the verified flag at
the next build. Its build also strips the Rust binaries, which makes the
combined release size a separate measurement.
[Assembled image evidence](https://github.com/auenkr/cadence-rust/actions/runs/48474321183/artifacts/16367935691)

The release packaging change landed at `c209c07e3`. The automatic
[master workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48475084540)
passed formatting, Clippy, and tests. The
[uncached workspace repeat](https://github.com/auenkr/cadence-rust/actions/runs/48477765001)
was dispatched on `391ae4168`, which adds evidence to the same runtime and
packaging source.
