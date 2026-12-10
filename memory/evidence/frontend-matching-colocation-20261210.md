# Frontend and Matching in one process, 2026-12-10

The [published-image baseline](https://github.com/auenkr/cadence-rust/actions/runs/48475480378)
at `ed78622ba7d2fe67063e3c65eefef799aeee3f5f` used the Linux amd64 v0.5.1
image at `sha256:106103bd60f616e23cdd865155dc95ca07e31b98ad0563e228439b8a31daf6a5`.
Separate Rust Frontend, Matching, History and Worker processes passed the
packaged MySQL and DynamoDB Local SDK smokes. The experimental image
changed the launcher to start Frontend and Matching in one process and
verified identical Rust executable SHA-256s.

The experimental MySQL startup repeatedly tried to join the Frontend
TChannel address on port 7933. The launcher awaited Matching Ringpop
bootstrap before starting the Frontend listener. History timed out
after joining Matching and Worker, and the container exited before the
SDK could register its domain. The experiment collected no throughput or
memory comparison. [Startup logs](https://github.com/auenkr/cadence-rust/actions/runs/48475480378/artifacts/16367219568)

The [single-seed follow-up](https://github.com/auenkr/cadence-rust/actions/runs/48475964017)
at `47f22a54803d372f4b2445a04c4ff551923e7871` uses the History TChannel
listener as the only seed in both process layouts. Both passed the MySQL
and DynamoDB Local SDK smokes, and the artifact shows one process
serving Frontend and Matching in the combined layout. It retains
separate History and Worker processes. The downloaded evidence ZIP
matched GitHub's SHA-256. [SDK smoke logs and executable hashes](https://github.com/auenkr/cadence-rust/actions/runs/48475964017/artifacts/16366759701)

The [paired capacity run](https://github.com/auenkr/cadence-rust/actions/runs/48476577357)
passed at `77dba3a0ec98ecee72e361c2f39e236f544c8b5c`. It alternated the
layouts across two pairs, each with 6,000
measured c128 workflows per arm after 200 warmups. The two layouts use
the same seed, binaries and durable MySQL settings. The stack shares two
logical CPUs and 1,920 MiB of container memory caps, with the SDK and
resource sampler on the other CPUs. All 24,000 measured workflows
completed with zero errors.

| Pair | Layout | Full / middle-half workflows/s | p99 ms | Peak Cadence cgroup MiB |
| --- | --- | ---: | ---: | ---: |
| 1 | Separate | 41.24 / 40.72 | 3,927 | 261.9 |
| 1 | Combined | 41.03 / 40.56 | 3,951 | 256.7 |
| 2 | Combined | 41.66 / 41.19 | 3,822 | 249.4 |
| 2 | Separate | 40.67 / 39.64 | 4,039 | 260.0 |

The combined layout saved 5.2 and 10.6 MiB of peak memory in the Cadence
container. MySQL peaked around 1,024 MiB in every cell. Throughput changed
by −0.5% and +2.4%, and p99 also moved in both directions. The experiment
keeps the process layout off the release path. The dataset covers a
single host using History as the only Ringpop seed.

The downloaded ZIP matched GitHub's SHA-256
`d3235e6d8584f9285740972cd17de6067c4fd986b85930aff4b7076c211a1833`.
The table uses raw SDK outputs and sample completion times. Docker
metadata verified CPU eligibility, container caps and zero OOMs in
every cell. [Raw benchmark evidence](https://github.com/auenkr/cadence-rust/actions/runs/48476577357/artifacts/16368189473)
