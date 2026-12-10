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
at `77dba3a0e` alternates the layouts across two pairs, each with 6,000
measured c128 workflows per arm after 200 warmups. The two layouts use
the same seed, binaries and durable MySQL settings. The stack shares two
logical CPUs and 1,920 MiB of container memory caps, with the SDK and
resource sampler on the other CPUs. The capacity run is in progress.
