# v0.5.1 compatible Rust dependency updates

The update is based on `5e2b2817cc6de73a9c923826e9ea783f39b915b6`. Commit `752c6922c` carries the lock-only updates. Commit `7ae90c4a2bec57e20b2e8928b6e3ceac61763c09` moves the vendored synchronous MySQL driver onto the workspace's existing `lru 0.18.5`. The final `rust/Cargo.lock` SHA-256 is `29ff97ca255a417084652b8eeb270e1d36aa1a632b0b3c8c083d8af590adebc4`. [Implementation branch](https://github.com/auenkr/cadence-rust/tree/t3/v051-compatible-deps)

| Crate | From | Resolved | Advisories |
| --- | --- | --- | --- |
| `ctutils` | 0.4.3 | 0.4.4 | RUSTSEC-2026-0385 |
| `rustls-webpki` | 0.103.15 | 0.103.16 | RUSTSEC-2026-0382 |
| `serde_json` | 1.0.154 | 1.0.157 | RUSTSEC-2026-0649, RUSTSEC-2026-0650, RUSTSEC-2026-0659 |
| `url` | 2.5.8 | 2.5.9 | RUSTSEC-2026-0592 |
| `rustix` | 1.1.5 | 1.1.6 | RUSTSEC-2026-0486 |
| `lru` | 0.12.5 and 0.18.5 | 0.18.5 | RUSTSEC-2026-0002, RUSTSEC-2026-0253 |

`url 2.5.9` requires `form_urlencoded ^1.2.3`, so the lock also moves `form_urlencoded` from 1.2.2 to 1.2.3. The MySQL manifest retains its existing default-feature setting for `lru` and raises the minimum to 0.18.2. The async driver already uses 0.18.5 and enables the shared crate's `hashbrown` feature in the workspace. The synchronous driver's statement-cache call sites and eviction logic required no change.

## Reproducing the lock

Run the following in `rust/` on a standard hosted GitHub Actions runner with the repository's pinned Rust 1.100.1 toolchain and the original lockfile. [Targeted update and intermediate artifacts](https://github.com/auenkr/cadence-rust/actions/runs/48262839626)

```bash
cargo update -p ctutils@0.4.3 --precise 0.4.4
cargo update -p rustls-webpki@0.103.15 --precise 0.103.16
cargo update -p serde_json@1.0.154 --precise 1.0.157
cargo update -p url@2.5.8 --precise 2.5.9
cargo update -p rustix@1.1.5 --precise 1.1.6
```

For the LRU change, update the vendored synchronous MySQL driver's `[dependencies.lru]` version requirement to `"0.18.2"` and run `cargo update -p mysql@26.0.1`. It selects the already locked 0.18.5. The hosted generation and intermediate audit concluded **success** at workflow head `e8ec8129dd1ed2247ba24a5e69384d50d5c9b041`. After the desired updates, run `python3 ../memory/evidence/v051-compatible-dependency-updates/restore-lock-edges.py Cargo.lock` from `rust/`. The resolver moved unrelated broad dependency edges among already selected versions. The script restores the baseline Windows dependency edges for `errno`, `nu-ansi-term`, `rustix`, and `tempfile`, as well as `tempfile`'s `getrandom` edge. The final diff has only the six version bumps and the LRU deduplication above.

## Validation

The official scanner is cargo-audit 0.23.0, installed from crates.io with its published lockfile. The audit uses the official RustSec database at `35cac1c5054654c38bccc4e77818412dd03f1f3d`, the same snapshot as the [release baseline](../rust-release-cargo-audit-48258146862/README.md). The terminal and JSON scans use `--no-fetch --no-yanked` and retain all advisory IDs. The original lock-only generation at workflow head `0a5120b32d1edc78478013bcf1f9690797b674d9` concluded success and confirmed 14 vulnerabilities and seven warnings after removing all six in-scope vulnerability findings and the `rustix` warning. [Lock-only generation and audit run](https://github.com/auenkr/cadence-rust/actions/runs/48262605106)

- Exact-lock Linux and Windows Cargo resolution and audit concluded **success** at workflow head `f031b99e3f4ed601b68092d97a1a9708648307b8`. Both locked metadata commands exited 0. Both audit formats reported 14 vulnerabilities and five warnings across 501 package entries, with no remaining in-scope advisories. The downloaded artifact matched SHA-256 `467a3f5fece8fe481781684a438304185195d88e85fda8ffa816e2702b015537` and all extracted files passed the checksum manifest. [Run 48263187902](https://github.com/auenkr/cadence-rust/actions/runs/48263187902) · [Artifact 16263579397](https://github.com/auenkr/cadence-rust/actions/runs/48263187902/artifacts/16263579397) · [Raw evidence](audit/).
- Fresh uncached workspace validation concluded **success** on `7ae90c4a2bec57e20b2e8928b6e3ceac61763c09`. Formatting, workspace Clippy, workspace tests, Worker queue housekeeping on Go MySQL and PostgreSQL schemas, PostgreSQL pool contention, the Go Frontend wire decoder, and the Matching metrics comparison all passed. The uploaded lockfile matched the exact audited lock. [Run 48263125588](https://github.com/auenkr/cadence-rust/actions/runs/48263125588) · [Exit codes, checksums, and test totals](workspace-ci.txt)

## Residual advisories

The release's Hickory and SQLite work is tracked separately. This branch leaves 13 vulnerability findings across `hickory-proto 0.24.4` and `hickory-resolver 0.24.4`, plus one in `libsqlite3-sys 0.30.1`. The five informational advisories below concern unmaintained dependencies and have no fixed upgrade in the pinned database.

| Crate | Version | Advisory |
| --- | --- | --- |
| `chrono` | 0.4.45 | [RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543.html) |
| `chrono-tz` | 0.10.4 | [RUSTSEC-2026-0555](https://rustsec.org/advisories/RUSTSEC-2026-0555.html) |
| `paste` | 1.0.15 | [RUSTSEC-2024-0436](https://rustsec.org/advisories/RUSTSEC-2024-0436.html) |
| `rustls-pemfile` | 2.2.0 | [RUSTSEC-2025-0134](https://rustsec.org/advisories/RUSTSEC-2025-0134.html) |
| `unsafe-libyaml` | 0.2.11 | [RUSTSEC-2024-0449](https://rustsec.org/advisories/RUSTSEC-2024-0449.html) |
